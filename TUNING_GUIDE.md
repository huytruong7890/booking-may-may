# Tuning Guide — Tối ưu cấu hình CDC Pipeline

## Tổng quan các tham số đã cấu hình và lý do lựa chọn

---

## 1. Debezium SQL Server Source Connector

| Tham số | Giá trị hiện tại | Lý do chọn | Giá trị khuyến nghị khi scale |
|---|---|---|---|
| `poll.interval.ms` | `1000` | Poll CDC log mỗi 1s → latency thấp | Giảm xuống `500` nếu cần real-time hơn |
| `max.batch.size` | `2048` | Số event tối đa mỗi lần poll | Tăng lên `4096` nếu volume cao |
| `max.queue.size` | `8192` | Buffer queue giữa CDC reader và producer | = 4× `max.batch.size` là tối ưu |
| `heartbeat.interval.ms` | `5000` | Gửi heartbeat mỗi 5s để giữ LSN tiến | Không nên nhỏ hơn 1000ms |
| `snapshot.mode` | `initial` | Snapshot toàn bộ data lần đầu | Dùng `schema_only` nếu chỉ cần event mới |
| `snapshot.isolation.mode` | `snapshot` | SQL Server SNAPSHOT isolation → không lock table | Giữ nguyên |
| `tasks.max` | `1` | SQL Server CDC chỉ hỗ trợ 1 task/database | Không thay đổi |

### Kết quả benchmark tham chiếu
- **Throughput INSERT**: ~15–25 PNR/s (4 threads, development env)
- **CDC Latency** (SQL → Kafka): ~1–3s
- **CDC Latency** (SQL → MinIO): ~30–60s (phụ thuộc `flush.size` và `rotate.interval.ms`)

---

## 2. Kafka Connect S3 Sink (JSON)

| Tham số | Giá trị hiện tại | Lý do chọn | Khi nào thay đổi |
|---|---|---|---|
| `flush.size` | `50` | Ghi file sau 50 records → file nhỏ, latency thấp | Tăng lên `500–1000` khi volume cao để giảm file count |
| `rotate.interval.ms` | `30000` | Ghi file sau 30s dù chưa đủ 50 records | Tăng lên `60000` nếu muốn file ít hơn |
| `rotate.schedule.interval.ms` | `60000` | Force rotate sau 60s nếu connector idle | Giữ nguyên |
| `s3.part.size` | `5242880` (5MB) | Minimum part size cho S3 multipart upload | Không đổi (MinIO yêu cầu ≥5MB) |
| `tasks.max` | `1` | 1 task đủ cho development | Tăng lên `3–6` khi có nhiều topic |

### Trade-off flush.size vs latency
```
flush.size=10  → latency thấp (~10 events × avg_interval), nhiều file nhỏ → tốn MinIO overhead
flush.size=50  → BALANCE ✅ (hiện tại)
flush.size=500 → latency cao (500 events cần ~25–50s với 20 PNR/s), ít file → analytics tốt hơn
```

---

## 3. Kafka Connect S3 Sink (Parquet)

| Tham số | Giá trị hiện tại | Lý do chọn |
|---|---|---|
| `flush.size` | `1000` | Parquet nén tốt hơn với file lớn → batch 1000 records |
| `rotate.interval.ms` | `60000` | 60s flush để giảm số file Parquet nhỏ |
| `rotate.schedule.interval.ms` | `300000` | Force flush sau 5 phút nếu chưa đủ records |
| `parquet.codec` | `snappy` | Tốc độ nén/giải nén tốt nhất, CPU thấp |

### Snappy vs Gzip vs Zstd
| Codec | Tỷ lệ nén | Tốc độ đọc | Tốc độ ghi | Dùng khi |
|---|---|---|---|---|
| `snappy` | ~40% | ⭐⭐⭐ | ⭐⭐⭐ | Default — balance |
| `gzip` | ~60% | ⭐⭐ | ⭐ | Lưu trữ lâu dài, ít query |
| `zstd` | ~55% | ⭐⭐⭐ | ⭐⭐ | Query nhiều với Spark/Trino |

---

## 4. Kafka Broker

| Tham số | Giá trị hiện tại | Lý do chọn |
|---|---|---|
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `1` | Development (1 broker) — phải = 1 |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `1` | Như trên |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | `1` | Như trên |

> [!IMPORTANT]
> **Production**: Replication factor phải ≥ 3 với ít nhất 3 Kafka brokers.

---

## 5. Partitioning Strategy

Hiện tại dùng **TimeBasedPartitioner**:
```
topics/FlightBookingCDC.dbo.<table>/year=YYYY/month=MM/day=dd/hour=HH/
```

**Ưu điểm**: Query theo thời gian hiệu quả (date filter pushdown trong Spark/Trino).

**Nhược điểm**: Partition không đều nếu volume không đồng đều theo giờ.

### Khi nào dùng FieldPartitioner
```json
"partitioner.class": "io.confluent.connect.storage.partitioner.FieldPartitioner",
"partition.field.name": "status"
```
→ Tốt hơn nếu thường query theo `status` (CONFIRMED/CANCELLED).

---

## 6. Performance tổng kết

| Metric | Giá trị đo được | Điều kiện |
|---|---|---|
| INSERT throughput | ~15–25 PNR/s | 4 threads, local dev |
| UPDATE throughput | ~80–120 UPDATE/s | Single thread |
| CDC lag (SQL→Kafka) | ~1–3s | `poll.interval.ms=1000` |
| CDC lag (SQL→MinIO JSON) | ~30–60s | `flush.size=50, rotate=30s` |
| CDC lag (SQL→MinIO Parquet) | ~60–300s | `flush.size=1000, rotate=60s` |
| MinIO write speed | ~1–5 MB/s | Local Docker networking |

> Chạy `python scripts/benchmark.py` để có số liệu thực tế trên môi trường của bạn.

---

## 7. Khuyến nghị tối ưu theo quy mô

### Development (hiện tại)
```
flush.size=50, rotate.interval=30s, max.batch.size=2048
```

### Production nhỏ (<1000 PNR/ngày)
```
flush.size=200, rotate.interval=60s, max.batch.size=4096
poll.interval.ms=2000
```

### Production lớn (>10000 PNR/ngày)
```
flush.size=1000, rotate.interval=300s, max.batch.size=8192
poll.interval.ms=500
tasks.max=3 (cho sink connectors)
Cần nhiều Kafka broker (≥3) và Kafka Connect worker (≥2)
```

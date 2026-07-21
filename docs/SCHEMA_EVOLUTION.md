# Schema Evolution — Hướng dẫn xử lý thay đổi schema trong CDC Pipeline

## Tổng quan

Khi schema SQL Server thay đổi (thêm/sửa/xóa cột), pipeline CDC cần được xử lý đúng để tránh mất data hoặc lỗi connector.

---

## 1. Các loại schema change và tác động

| Loại thay đổi | Tác động lên CDC | Tác động lên MinIO | Mức độ nguy hiểm |
|---|---|---|:---:|
| Thêm cột (`ADD COLUMN`) | Debezium tự detect qua schema history | File JSON có thêm field | 🟡 Thấp |
| Xóa cột (`DROP COLUMN`) | Debezium lỗi nếu cột đang được track | File JSON thiếu field cũ | 🔴 Cao |
| Đổi kiểu dữ liệu (`ALTER COLUMN`) | Debezium lỗi schema mismatch | Incompatible Parquet schema | 🔴 Cao |
| Đổi tên cột (`RENAME COLUMN`) | Debezium xem như DROP + ADD | Field mới, mất field cũ | 🔴 Cao |
| Thêm cột NOT NULL không có DEFAULT | INSERT cũ không có giá trị → lỗi | N/A | 🔴 Cao |

---

## 2. Cấu hình hiện tại

```json
"schema.history.internal.kafka.bootstrap.servers": "kafka:29092",
"schema.history.internal.kafka.topic": "schema-changes.flightbooking.v2",
"schema.compatibility": "NONE"
```

- **`schema.history.internal`**: Debezium lưu lịch sử schema vào topic `schema-changes.flightbooking.v2`
- **`schema.compatibility=NONE`**: Sink connector không validate schema — chấp nhận mọi thay đổi (phù hợp cho JSON sink)

---

## 3. Quy trình thêm cột mới (ADD COLUMN) — An toàn nhất

### Bước 1: Thêm cột có DEFAULT vào SQL Server
```sql
-- Luôn thêm cột với DEFAULT để không break INSERT cũ
ALTER TABLE dbo.pnr_records
    ADD loyalty_tier VARCHAR(20) NULL DEFAULT 'STANDARD';
```

### Bước 2: Kiểm tra Debezium tự detect
```bash
# Xem log Debezium xử lý schema change
docker compose logs connect --tail 50 | grep -i "schema"
```

### Bước 3: Kiểm tra topic schema history
```bash
# Xem schema history events trong Kafka
docker exec <kafka-container> \
  /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic schema-changes.flightbooking.v2 \
  --from-beginning --max-messages 5
```

### Bước 4: Verify data trong MinIO có field mới
```python
# Chạy sau khi thêm cột và có data mới
python validation/validate_minio_structure.py
```

### Kết quả kỳ vọng:
- File JSON cũ: không có field `loyalty_tier`
- File JSON mới: có field `loyalty_tier`
- Sink connector tự xử lý (schema.compatibility=NONE)

---

## 4. Quy trình DROP/RENAME cột — Cần thận trọng

> [!CAUTION]
> DROP COLUMN khi Debezium đang track có thể làm connector bị lỗi và dừng.

### Bước 1: Pause connector trước khi xóa cột
```python
# Pause Debezium source connector
import urllib.request, json

req = urllib.request.Request(
    "http://localhost:8083/connectors/sqlserver-source-pnr-v2/pause",
    method="PUT"
)
urllib.request.urlopen(req, timeout=10)
print("Connector paused")
```

### Bước 2: ALTER TABLE trên SQL Server
```sql
-- Đảm bảo không có pending CDC log cho cột này
EXEC sys.sp_cdc_disable_table
    @source_schema = N'dbo',
    @source_name   = N'pnr_records',
    @capture_instance = N'dbo_pnr_records';

-- Xóa cột
ALTER TABLE dbo.pnr_records DROP COLUMN old_column;

-- Re-enable CDC với schema mới
EXEC sys.sp_cdc_enable_table
    @source_schema      = N'dbo',
    @source_name        = N'pnr_records',
    @role_name          = NULL,
    @capture_instance   = N'dbo_pnr_records';
```

### Bước 3: Reset Debezium schema history

> [!WARNING]
> Cần xóa topic schema history và restart connector để Debezium học lại schema mới.

```bash
# Xóa schema history topic
docker exec <kafka-container> \
  /kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --delete --topic schema-changes.flightbooking.v2

# Restart connector với snapshot.mode=schema_only_recovery
```

### Bước 4: Deploy lại connector với cấu hình recovery
```python
# Tạm thời đổi snapshot.mode
import json, urllib.request

with open("connectors/debezium_sqlserver_source.json") as f:
    config = json.load(f)

config["config"]["snapshot.mode"] = "schema_only_recovery"
body = json.dumps(config).encode()

# DELETE cũ
req = urllib.request.Request(
    "http://localhost:8083/connectors/sqlserver-source-pnr-v2",
    method="DELETE"
)
urllib.request.urlopen(req)

# POST mới
req2 = urllib.request.Request(
    "http://localhost:8083/connectors",
    data=body,
    headers={"Content-Type": "application/json"},
    method="POST"
)
urllib.request.urlopen(req2)
print("Connector re-deployed with schema_only_recovery")
```

### Bước 5: Khôi phục snapshot.mode=initial sau khi connector RUNNING
```python
# Đổi lại về initial để next restart không re-snapshot toàn bộ
# (chỉ cần update connector config)
config["config"]["snapshot.mode"] = "initial"
# ... re-PUT config
```

---

## 5. Mapping kiểu dữ liệu SQL Server → MinIO

| SQL Server Type | JSON (Debezium) | Parquet (Sink) | Ghi chú |
|---|---|---|---|
| `INT`, `BIGINT` | number | INT32/INT64 | ✅ Tự động |
| `VARCHAR`, `NVARCHAR` | string | STRING | ✅ Tự động |
| `DECIMAL(18,2)` | string (Base64) | DECIMAL | ⚠️ Cần decode: `base64 → int → /100` |
| `DATETIME`, `DATETIME2` | number (epoch ms) | INT64 (timestamp-millis) | ✅ Dùng `pd.to_datetime(x, unit='ms')` |
| `DATE` | number (days since epoch) | INT32 (date) | ⚠️ Cần `pd.to_datetime(x, unit='D', origin='unix')` |
| `BIT` | boolean | BOOLEAN | ✅ Tự động |
| `UNIQUEIDENTIFIER` | string (UUID format) | STRING | ✅ Tự động |

### Code decode Decimal trong Python (dashboard.py đã có):
```python
import base64

def decode_debezium_decimal(val, scale=2):
    if isinstance(val, (int, float)):
        return float(val)
    decoded  = base64.b64decode(val)
    unscaled = int.from_bytes(decoded, byteorder='big', signed=True)
    return float(unscaled) / (10 ** scale)
```

---

## 6. Schema Evolution trong Parquet Sink

Parquet không hỗ trợ schema evolution dễ dàng như JSON. Khi schema thay đổi:

### Option A: Dùng 2 `topics.dir` riêng theo version
```json
"topics.dir": "topics-v2"   // đổi khi schema thay đổi lớn
```

### Option B: Dùng Hive Metastore / Glue Catalog (nâng cao)
- Dùng Delta Lake hoặc Apache Iceberg thay Parquet thuần
- Hỗ trợ schema evolution native

### Option C (hiện tại): `schema.compatibility=NONE`
- Chấp nhận schema không nhất quán giữa các file
- Spark đọc với `mergeSchema=true`:
```python
df = spark.read.option("mergeSchema", "true").parquet(path)
```

---

## 7. Checklist khi thay đổi schema

- [ ] Thêm cột mới với `DEFAULT` value để tránh break data cũ
- [ ] Kiểm tra Debezium log sau khi ALTER TABLE
- [ ] Chạy `validate_minio_structure.py` để verify file mới có schema đúng
- [ ] Nếu DROP/RENAME: pause connector trước, disable/re-enable CDC, reset schema history
- [ ] Cập nhật `table.include.list` nếu thêm bảng mới vào connector
- [ ] Cập nhật `validate_data.py` và `dashboard.py` nếu cần đọc field mới

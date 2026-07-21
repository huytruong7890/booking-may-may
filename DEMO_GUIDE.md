# Hướng Dẫn Demo — CDC Pipeline FlightBooking PNR

> **Thời gian demo:** ~15-20 phút | **Môi trường:** Docker Compose Local

---

## 🗺️ Tổng Quan Pipeline

```
PNR Simulator → SQL Server 2022 → Debezium CDC → Kafka → MinIO Data Lake
                     ↓                                          ↓
              Transaction Log                          JSON + Parquet
              (realtime <3ms)                        (year/month/day/hour)
```

| Service | URL | Credentials |
|---------|-----|-------------|
| **Kafka UI** | http://localhost:8080 | — |
| **Kafka Connect** | http://localhost:8083 | — |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin |
| **Streamlit Dashboard** | http://localhost:8501 | — |
| **Ticket UI** | http://localhost:5000 | — |
| Prometheus | http://localhost:9090 | — |
| Grafana | http://localhost:3000 | admin / admin |

---

## Bước 1 — Khởi Động Hệ Thống

```powershell
# Khởi động toàn bộ stack (lần đầu ~3-5 phút)
.\scripts\start_pipeline.ps1
```

Script tự động:
1. `docker compose up -d --build` — Build & start 9 containers
2. Chờ SQL Server healthy (60s + 15s)
3. Chạy `sql/init_db.sql` — Tạo schema + CDC enable
4. Chờ Kafka Connect ready
5. Deploy 3 connectors (Debezium source + 2 MinIO sink)

Kiểm tra nhanh sau khi start:
```powershell
.\scripts\check_status.ps1
```

**Kỳ vọng:** Tất cả services RUNNING, 3 connectors RUNNING.

---

## Bước 2 — Import Dữ Liệu Nền (Optional)

```powershell
# Sinh và import ~10,000 records để có dữ liệu nền
python scripts\import_data.py
```

---

## Bước 3 — Demo Kafka UI

**URL:** http://localhost:8080

### Điểm trình bày:
1. **Topics** → Thấy 6 topics `FlightBookingCDC.dbo.*`
2. Click vào `FlightBookingCDC.dbo.pnr_records` → **Messages** tab
3. Xem raw CDC message với fields: `pnr_code`, `status`, `__op`, `__ts_ms`
4. **Connectors** → 3 connectors RUNNING

> 💬 *"Debezium đọc Transaction Log SQL Server và push mỗi thay đổi vào Kafka topic riêng cho từng bảng. Field `__op` cho biết loại operation: `c`=CREATE, `u`=UPDATE, `d`=DELETE."*

---

## Bước 4 — Chạy PNR Simulator (LIVE Demo)

Mở terminal mới:
```powershell
python simulator\main.py
```

Terminal sẽ hiển thị dashboard real-time:
```
CDC PIPELINE SIMULATOR - LIVE | 2026-07-16 13:45:00
┌─────────────────────────┐  ┌──────────────────────────────────────┐
│  Real-time Metrics       │  │  Transaction Logs                    │
│  Total Bookings:  125    │  │  [13:45:01] SUCCESS - PNR: A1B2C3   │
│  Total Passengers: 312   │  │  [13:45:02] CHANGED - PNR: X9Y8Z7   │
│  Database: Connected     │  │  [13:45:03] REFUNDED - PNR: P3Q4R5  │
└─────────────────────────┘  └──────────────────────────────────────┘
```

Để simulator chạy **30-60 giây**, rồi Ctrl+C.

> 💬 *"Simulator mô phỏng hệ thống đặt vé thực tế: 70% tạo booking mới, 15% đổi chuyến bay, 15% hủy và hoàn tiền. Mỗi giao dịch trigger CDC events xuất hiện trong Kafka Topics trong vòng 1-3 giây."*

---

## Bước 5 — Demo MinIO Data Lake

**URL:** http://localhost:9001 → Login: `minioadmin` / `minioadmin`

### Điều hướng:
1. **Buckets** → `flight-booking-datalake`
2. **Object Browser** → `topics/` → `FlightBookingCDC.dbo.pnr_records/`
3. Thấy cấu trúc: `year=2026/month=07/day=16/hour=13/`
4. Download một file JSON, mở bằng VS Code:

```json
{
  "pnr_code": "A1B2C3",
  "booking_channel": "Web",
  "status": "CONFIRMED",
  "created_at": 1789000000000,
  "__op": "c",
  "__table": "pnr_records",
  "__ts_ms": 1789000001234
}
```

5. **topics-parquet/** → Thấy file `.parquet` (Snappy compressed)

> 💬 *"Dữ liệu được lưu theo partition year/month/day/hour theo múi giờ Asia/Ho_Chi_Minh. Mỗi file JSON tương ứng 50 CDC events. Format Parquet tối ưu cho analytics queries — cùng dữ liệu nhưng đọc nhanh hơn 10-100x."*

---

## Bước 6 — Kiểm Tra Debezium Connector Status

```powershell
# Trạng thái source connector
Invoke-RestMethod http://localhost:8083/connectors/sqlserver-source-pnr-v2/status | ConvertTo-Json

# Trạng thái sink connectors
Invoke-RestMethod http://localhost:8083/connectors/minio-s3-sink-pnr-v2/status | ConvertTo-Json
Invoke-RestMethod http://localhost:8083/connectors/minio-s3-sink-parquet/status | ConvertTo-Json
```

**Kỳ vọng:**
```json
{
  "connector": { "state": "RUNNING" },
  "tasks": [{ "state": "RUNNING" }]
}
```

---

## Bước 7 — Validation Report

```powershell
python validation\validate_data.py
```

**Kỳ vọng output:**
```
══════════════════════════════════════════════════════════════════════
  CDC DATA VALIDATION REPORT — 2026-07-16 13:50:00
══════════════════════════════════════════════════════════════════════

Kết nối SQL Server và MinIO...
  ✅ PASS  SQL Server connected
  ✅ PASS  MinIO bucket 'flight-booking-datalake' accessible

──────────────────────────────────────────────────────────────────────
  [1] Kafka Connect Connector Status
──────────────────────────────────────────────────────────────────────
  ✅ PASS  sqlserver-source-pnr-v2        RUNNING  (tasks: RUNNING)
  ✅ PASS  minio-s3-sink-pnr-v2           RUNNING  (tasks: RUNNING)
  ✅ PASS  minio-s3-sink-parquet          RUNNING  (tasks: RUNNING)

──────────────────────────────────────────────────────────────────────
  [2] Row Count Comparison: SQL Server vs. MinIO CDC Events
──────────────────────────────────────────────────────────────────────
  Table                      SQL Server   MinIO Events   Status
  ──────────────────────────────────────────────────────────────────
  pnr_records                    12,345         12,400   ✅ PASS
  passengers                     31,290         31,420   ✅ PASS
  ...

  [7] Overall CDC Coverage: 100.0%
══════════════════════════════════════════════════════════════════════
  VALIDATION SUMMARY — 3.2s
  ✅ PASS: 12   ⚠️  WARN: 1   ❌ FAIL: 0
  Score: 92%  (EXCELLENT)
══════════════════════════════════════════════════════════════════════
```

Kiểm tra cấu trúc MinIO:
```powershell
python validation\validate_minio_structure.py
```

> 💬 *"Validation Report so sánh số lượng bản ghi ở SQL Server với CDC events trên MinIO. MinIO count ≥ SQL count là đúng vì MinIO chứa cả snapshot ban đầu + incremental changes."*

---

## Bước 8 — Analytics Dashboard

```powershell
streamlit run analytics\dashboard.py
```

Mở: **http://localhost:8501**

### Điểm demo trên dashboard:
- **KPI Cards:** Total PNR, Revenue (VND), Cancel Rate
- **Pipeline Status:** Real-time connector health
- **Route Performance:** Top routes SGN→HAN, HAN→SGN, etc.
- **CDC Latency:** Lag hiện tại (kỳ vọng < 30s = HEALTHY)
- **Event Types:** PNR_CREATED, PAYMENT_SUCCESS, TICKET_ISSUED, etc.

---

## Bước 9 — Ticket UI

```powershell
python ticket_ui\app.py
```

Mở: **http://localhost:5000**

### Demo:
1. Click **🎲 Random** để tải một PNR ngẫu nhiên
2. Xem **Flight Route** visualization
3. Xem **Passengers** list
4. Xem **Payment** status
5. Xem **Event Timeline** (CDC audit trail)

---

## Checklist Trước Khi Chấm

### Docker Services
- [ ] `docker compose ps` → 9 services `running (healthy)`

### Kafka
- [ ] http://localhost:8080 → Thấy 6 topics `FlightBookingCDC.dbo.*`
- [ ] Topics có messages (số lượng > 0)

### Connectors
- [ ] `sqlserver-source-pnr-v2` → **RUNNING**
- [ ] `minio-s3-sink-pnr-v2` → **RUNNING**
- [ ] `minio-s3-sink-parquet` → **RUNNING**

### MinIO
- [ ] http://localhost:9001 → Bucket `flight-booking-datalake` tồn tại
- [ ] `topics/FlightBookingCDC.dbo.*/year=.../month=.../day=.../hour=.../` → File JSON
- [ ] `topics-parquet/FlightBookingCDC.dbo.*/` → File Parquet

### Pipeline Verification
- [ ] Simulator chạy → Refresh MinIO → Thấy file mới xuất hiện (< 60s)
- [ ] Validation: **CDC Coverage ≥ 95%**

### Visualization
- [ ] Streamlit Dashboard → Charts hiển thị dữ liệu thực
- [ ] Ticket UI → Tra cứu PNR thành công

---

## Troubleshooting

### Connector FAILED
```powershell
# Xem log chi tiết
docker compose logs connect --tail 50
# Xóa và tạo lại connector
Invoke-RestMethod -Uri http://localhost:8083/connectors/sqlserver-source-pnr-v2 -Method Delete
Start-Sleep 5
Invoke-RestMethod -Uri http://localhost:8083/connectors -Method Post -Headers @{"Content-Type"="application/json"} -Body (Get-Content -Raw connectors\debezium_sqlserver_source.json)
```

### MinIO không có dữ liệu
```powershell
# Kiểm tra bucket đúng tên không
Invoke-RestMethod http://localhost:9000/minio/health/live
# Xem log connect
docker compose logs connect --tail 20 | Select-String "ERROR"
```

### Reset hoàn toàn
```powershell
python scripts\clean_db.py          # Xóa SQL Server data
python scripts\clear_minio.py       # Xóa MinIO data
python scripts\import_data.py       # Import lại dữ liệu
```

### SQL Server Agent chưa chạy
```powershell
docker compose exec sqlserver /opt/mssql/bin/mssql-conf set sqlagent.enabled true
docker compose restart sqlserver
```

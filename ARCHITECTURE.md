# Kiến trúc Hệ thống CDC Pipeline — FlightBooking PNR

## Tổng quan

Hệ thống xây dựng pipeline CDC (Change Data Capture) mã nguồn mở hoàn chỉnh, đồng bộ dữ liệu đặt vé máy bay theo mô hình PNR từ cơ sở dữ liệu quan hệ (SQL Server) sang S3-Compatible Data Lake (MinIO) theo thời gian thực, sử dụng Debezium, Apache Kafka, Kafka Connect.

---

## Sơ đồ kiến trúc tổng thể

```mermaid
flowchart LR
    subgraph SOURCE["📦 Nguồn dữ liệu"]
        SIM["🤖 PNR Simulator\nsimulaor/main.py"]
        SQL["🗄️ SQL Server 2022\nlocalhost:1433\n\nTables:\n- pnr_records\n- passengers\n- flight_segments\n- tickets\n- payments\n- booking_events"]
    end

    subgraph CDC["🔍 CDC Layer"]
        DBZ["⚡ Debezium\nSQL Server Connector\n\nCapture: INSERT/UPDATE/DELETE\ntừ Transaction Log"]
    end

    subgraph BROKER["📮 Message Broker"]
        ZK["🔧 Zookeeper\nlocalhost:2181"]
        KFK["📨 Apache Kafka\nlocalhost:9092\n\nTopics:\n- FlightBookingCDC.dbo.pnr_records\n- FlightBookingCDC.dbo.passengers\n- FlightBookingCDC.dbo.flight_segments\n- FlightBookingCDC.dbo.tickets\n- FlightBookingCDC.dbo.payments\n- FlightBookingCDC.dbo.booking_events"]
        KUI["🖥️ Kafka UI\nlocalhost:8080"]
    end

    subgraph SINK["💾 Data Lake"]
        KC["🔄 Kafka Connect\nlocalhost:8083\n\nConnectors:\n- minio-s3-sink (JSON)\n- minio-s3-sink-parquet"]
        MIO["🪣 MinIO S3\nlocalhost:9001\n\nBucket: flight-booking-datalake\n├── topics/ (JSON)\n└── topics-parquet/ (Parquet)"]
    end

    subgraph MONITORING["📊 Monitoring & Analytics"]
        PROM["📈 Prometheus\nlocalhost:9090"]
        GRF["📊 Grafana\nlocalhost:3000"]
        STR["🎛️ Streamlit Dashboard\nanalytics/dashboard.py"]
    end

    SIM -->|INSERT/UPDATE| SQL
    SQL -->|Transaction Log| DBZ
    DBZ -->|CDC Events| KFK
    ZK -.->|Cluster Management| KFK
    KFK -->|Subscribe| KC
    KC -->|Write JSON/Parquet| MIO
    KFK -.->|Monitoring| KUI
    KFK -.->|Metrics| PROM
    PROM -->|Data Source| GRF
    MIO -->|Read Data| STR
```

---

## Mô tả chi tiết từng component

### 1. SQL Server 2022 — Nguồn dữ liệu (OLTP)

| Thuộc tính | Giá trị |
|---|---|
| Image | `mcr.microsoft.com/mssql/server:2022-latest` |
| Port | `1433` |
| Database | `FlightBooking` |
| User | `sa` / `Password123!` |
| CDC | Được kích hoạt trên toàn bộ 6 bảng |

**Mô hình dữ liệu PNR:**
```
pnr_records (pnr_code PK)
    ├── passengers (passenger_id PK, pnr_code FK)
    ├── flight_segments (segment_id PK, pnr_code FK)
    │       └── tickets (ticket_number PK, passenger_id FK, segment_id FK)
    ├── payments (payment_id PK, pnr_code FK)
    └── booking_events (event_id PK, pnr_code FK)
```

### 2. Debezium SQL Server Connector — CDC Source

| Thuộc tính | Giá trị |
|---|---|
| Connector class | `io.debezium.connector.sqlserver.SqlServerConnector` |
| Topic prefix | `pnrdb` |
| Tables | 6 bảng nghiệp vụ |
| Transform | `ExtractNewRecordState` + `RegexRouter` |
| CDC metadata | `__op` (c/u/d), `__ts_ms` (timestamp), `__table` |

**Loại sự kiện CDC:**
- `c` = CREATE (INSERT mới)
- `u` = UPDATE (cập nhật bản ghi)
- `d` = DELETE (xóa bản ghi)

### 3. Apache Kafka — Message Broker

| Thuộc tính | Giá trị |
|---|---|
| Image | `quay.io/debezium/kafka:2.7` |
| External Port | `9092` |
| Internal Port | `29092` |
| Zookeeper | `2181` |
| Topics | 6 topics tương ứng 6 bảng |

### 4. Kafka UI — Giao diện quản lý Kafka

| Thuộc tính | Giá trị |
|---|---|
| Image | `provectuslabs/kafka-ui:latest` |
| Port | `8080` |
| URL | `http://localhost:8080` |
| Chức năng | Xem Topics, Messages, Consumer Groups, Connectors |

### 5. Kafka Connect — ETL Sink

| Thuộc tính | Giá trị |
|---|---|
| Image | Custom (Debezium + Confluent S3 Sink) |
| Port | `8083` |
| Connectors | 3 connectors (source + 2 sink) |

**Danh sách connectors:**

| Connector | Format | Thư mục MinIO |
|---|---|---|
| `sqlserver-source-pnr-v2` | Source (CDC) | — |
| `minio-s3-sink-pnr-v2` | JSON | `topics/` |
| `minio-s3-sink-parquet` | Parquet (Snappy) | `topics-parquet/` |

### 6. MinIO — S3-Compatible Data Lake

| Thuộc tính | Giá trị |
|---|---|
| Image | `minio/minio` |
| API Port | `9000` |
| Console Port | `9001` |
| Bucket | `flight-booking-datalake` |
| Credentials | `minioadmin` / `minioadmin` |

**Cấu trúc lưu trữ:**
```
flight-booking-datalake/
├── topics/                            ← JSON format
│   ├── FlightBookingCDC.dbo.pnr_records/
│   │   └── year=YYYY/month=MM/day=dd/hour=HH/
│   │       └── *.json
│   └── FlightBookingCDC.dbo.passengers/
│       └── ...
└── topics-parquet/                    ← Parquet format (Snappy)
    ├── FlightBookingCDC.dbo.pnr_records/
    │   └── year=YYYY/month=MM/day=dd/hour=HH/
    │       └── *.parquet
    └── ...
```

### 7. Prometheus + Grafana — Monitoring

| Component | Port | URL |
|---|---|---|
| Prometheus | `9090` | `http://localhost:9090` |
| Grafana | `3000` | `http://localhost:3000` (admin/admin) |

### 8. Streamlit Dashboard — Analytics

| Thuộc tính | Giá trị |
|---|---|
| File | `analytics/dashboard.py` |
| Chạy | `streamlit run analytics/dashboard.py` |
| Chức năng | Biểu đồ booking theo route, status, event type, doanh thu |

---

## Luồng dữ liệu (Data Flow)

```
[1] PNR Simulator tạo booking ngẫu nhiên
         ↓ INSERT/UPDATE/DELETE
[2] SQL Server FlightBooking Database
         ↓ CDC Transaction Log (realtime, ms)
[3] Debezium bắt sự kiện → enrichment metadata (__op, __ts_ms)
         ↓ Push to Kafka Topic
[4] Kafka FlightBookingCDC.dbo.* Topics
         ↓ Kafka Connect S3 Sink subscribe
[5] Kafka Connect ghi song song:
    ├── JSON → MinIO /topics/          (cho demo & validation)
    └── Parquet → MinIO /topics-parquet/  (tối ưu query analytics)
```

**Độ trễ thực tế:** ~1-3 giây từ SQL Server → MinIO

---

## Cổng dịch vụ (Service Ports Summary)

| Service | Port | URL | Credentials |
|---|---|---|---|
| SQL Server | 1433 | `sqlserver:1433` | sa / Password123! |
| Kafka | 9092 | `localhost:9092` | — |
| **Kafka UI** | **8080** | **http://localhost:8080** | — |
| Kafka Connect | 8083 | http://localhost:8083 | — |
| MinIO API | 9000 | http://localhost:9000 | minioadmin / minioadmin |
| **MinIO Console** | **9001** | **http://localhost:9001** | minioadmin / minioadmin |
| Prometheus | 9090 | http://localhost:9090 | — |
| Grafana | 3000 | http://localhost:3000 | admin / admin |

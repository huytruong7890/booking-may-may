# Hệ thống Pipeline CDC (Change Data Capture) Dữ liệu Đặt vé máy bay (PNR)

Dự án này xây dựng một Data Pipeline tự động luân chuyển dữ liệu thay đổi từ SQL Server sang S3-Compatible Data Lake (MinIO) sử dụng Debezium, Kafka và Kafka Connect, dựa trên mô hình dữ liệu PNR (Passenger Name Record) trong lĩnh vực hàng không.

## 🌟 Các tính năng chính

- **Real-time Change Data Capture (CDC)**: Sử dụng Debezium để bắt các sự kiện thay đổi dữ liệu từ SQL Server (Insert, Update, Delete) theo thời gian thực.
- **Message Broker & Connectors**: Sử dụng Apache Kafka làm message broker và Kafka Connect để quản lý luồng dữ liệu vào/ra.
- **Data Lake Integration**: Lưu trữ dữ liệu dưới định dạng JSON/Parquet trên MinIO (S3-Compatible Object Storage).
- **Web UI & Dashboard**: Giao diện mô phỏng hệ thống Booking (Ticket UI) để tạo và tra cứu dữ liệu PNR. Dashboard theo dõi tình trạng dữ liệu và CDC theo thời gian thực.
- **Medallion Architecture (Bronze -> Silver -> Gold)**: Phân lớp dữ liệu để phục vụ cho các mục đích phân tích (ETL/ELT).

## 🚀 Cấu trúc dự án

- `/simulator`: Ứng dụng mô phỏng dữ liệu tạo/sửa đổi đặt vé máy bay liên tục vào SQL Server.
- `/ticket_ui`: Ứng dụng Web (Flask) đóng vai trò làm giao diện Front-end phục vụ tra cứu mã PNR và hiển thị tiến trình CDC.
- `/connect`: Chứa các cấu hình của Kafka Connect (Source Connector: Debezium SQL Server, Sink Connector: MinIO/S3).
- `/analytics`: Các đoạn script ETL xử lý và dọn dẹp dữ liệu theo mô hình Medallion (Bronze/Silver/Gold).
- `/monitoring`: Cấu hình JMX Exporter, Prometheus, và Grafana để giám sát toàn bộ pipeline.
- `ARCHITECTURE.md`: Tài liệu mô tả chi tiết về kiến trúc hệ thống và luồng dữ liệu.
- `TUNING_GUIDE.md`: Tài liệu hướng dẫn tối ưu hiệu suất Kafka, Debezium và Database.

## 🛠 Hướng dẫn triển khai

### Yêu cầu hệ thống
- Docker & Docker Compose
- Python 3.9+
- Microsoft SQL Server (hoặc sử dụng container đi kèm)

### Các bước cài đặt

1. **Khởi động các dịch vụ hạ tầng (Kafka, SQL Server, MinIO)**
   ```bash
   docker-compose up -d
   ```

2. **Cấu hình Database và Bảng**
   Chạy các script trong thư mục `/sql` để khởi tạo database, schema, và bật tính năng CDC cho các bảng.

3. **Đăng ký Kafka Connectors**
   Sử dụng API của Kafka Connect để đăng ký Source Connector (Debezium) và Sink Connector.
   ```bash
   curl -X POST -H "Content-Type: application/json" --data @connect/source-connector.json http://localhost:8083/connectors
   curl -X POST -H "Content-Type: application/json" --data @connect/sink-connector.json http://localhost:8083/connectors
   ```

4. **Khởi chạy ứng dụng mô phỏng và Web UI**
   ```bash
   # Cài đặt thư viện
   pip install -r simulator/requirements.txt
   
   # Chạy web UI
   cd ticket_ui
   python app.py
   ```

## 📝 Tài liệu tham khảo

Để biết thêm chi tiết, vui lòng xem:
- [Kiến trúc hệ thống (ARCHITECTURE.md)](./ARCHITECTURE.md)
- [Hướng dẫn tối ưu hiệu năng (TUNING_GUIDE.md)](./TUNING_GUIDE.md)

## 🤝 Tác giả

Dự án Đồ án Tốt nghiệp - Ứng dụng CDC cho dữ liệu Booking Vé máy bay.

import pyodbc

# Đây là thông số kết nối chính xác theo cấu hình Docker của bạn
conn_str = "DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost;DATABASE=FlightBookingDB;UID=sa;PWD=Password123!;TrustServerCertificate=yes"

print("Đang thử kết nối với mật khẩu: Password123! ...")

try:
    conn = pyodbc.connect(conn_str, timeout=5)
    print("✅ KẾT NỐI THÀNH CÔNG! Mật khẩu đã đúng.")
    conn.close()
except Exception as e:
    print(f"❌ KẾT NỐI THẤT BẠI. Lỗi chi tiết: {e}")
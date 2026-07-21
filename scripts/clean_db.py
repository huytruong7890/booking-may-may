"""
clean_db.py — Xóa toàn bộ dữ liệu trong FlightBooking (giữ lại schema & CDC).
Thứ tự xóa đúng theo FK: booking_events → payments → tickets → flight_segments → passengers → pnr_records
"""
import sys
import io

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

# Thử ODBC Driver 18 trước, fallback sang 17
for driver in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"]:
    try:
        import pyodbc
        conn = pyodbc.connect(
            f"DRIVER={{{driver}}};SERVER=localhost,1433;DATABASE=FlightBooking;"
            "UID=sa;PWD=Password123!;TrustServerCertificate=yes",
            timeout=10,
        )
        print(f"Kết nối OK ({driver})", flush=True)
        break
    except Exception as e:
        print(f"Thử {driver}: {e}", flush=True)
        conn = None

if conn is None:
    print("Không kết nối được SQL Server!", flush=True)
    sys.exit(1)

cursor = conn.cursor()
conn.autocommit = True

# Xóa theo thứ tự FK (child trước, parent sau)
TABLES = [
    "booking_events",
    "payments",
    "tickets",
    "flight_segments",
    "passengers",
    "pnr_records",
]

for table in TABLES:
    try:
        cursor.execute(f"DELETE FROM dbo.{table}")
        print(f"  ✓ Cleared {table}", flush=True)
    except Exception as e:
        print(f"  ✗ Error clearing {table}: {e}", flush=True)

conn.close()
print("\nDọn dẹp Database hoàn tất!", flush=True)

import pyodbc

conn_str = "DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost,1433;UID=sa;PWD=Password123!;TrustServerCertificate=yes"
conn = pyodbc.connect(conn_str, autocommit=True)
cursor = conn.cursor()

try:
    cursor.execute('DROP DATABASE IF EXISTS FlightBookingDB')
    print("Dropped FlightBookingDB")
except Exception as e:
    print("Error dropping DB:", e)

cursor.execute('USE FlightBooking')

tables = ['booking_events', 'payments', 'tickets', 'flight_segments', 'passengers', 'pnr_records']
for table in tables:
    cursor.execute(f'DELETE FROM {table}')
    print(f"Cleared table {table}")

conn.close()
print("Dọn dẹp Database thành công!")

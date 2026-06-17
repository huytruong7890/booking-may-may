# -*- coding: utf-8 -*-
import sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

"""
sql_query.py - Ket noi va truy van SQL Server trong container Docker
Usage:
    python sql_query.py              # Xem toàn bộ thống kê
    python sql_query.py "SELECT ..."  # Chạy câu lệnh SQL tuỳ ý
"""
import sys
import pyodbc
from datetime import datetime

# ─── Cấu hình kết nối ───────────────────────────────────────────
CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=localhost,1433;"
    "DATABASE=FlightBooking;"
    "UID=sa;"
    "PWD=Password123!;"
)

def get_conn():
    return pyodbc.connect(CONN_STR, timeout=5)

def banner(text):
    print(f"\n{'─'*50}")
    print(f"  {text}")
    print('─'*50)

def table_stats(cur):
    banner("Row counts per table")
    tables = ['pnr_records', 'passengers', 'flight_segments',
              'tickets', 'payments', 'booking_events']
    for t in tables:
        cur.execute(f"SELECT COUNT(*) FROM {t}")
        print(f"  {t:<25} : {cur.fetchone()[0]:>6} rows")

def recent_pnrs(cur, n=5):
    banner(f"Latest {n} PNR bookings")
    cur.execute("""
        SELECT TOP (?) pnr_code, booking_channel, status, created_at
        FROM pnr_records
        ORDER BY created_at DESC
    """, n)
    cols = [d[0] for d in cur.description]
    print("  " + "  ".join(f"{c:<20}" for c in cols))
    print("  " + "  ".join("─"*20 for _ in cols))
    for row in cur:
        print("  " + "  ".join(f"{str(v):<20}" for v in row))

def payment_summary(cur):
    banner("Revenue by payment method")
    cur.execute("""
        SELECT payment_method,
               COUNT(*)          AS bookings,
               ROUND(SUM(amount),2) AS total_revenue,
               ROUND(AVG(amount),2) AS avg_revenue
        FROM payments
        GROUP BY payment_method
        ORDER BY total_revenue DESC
    """)
    cols = [d[0] for d in cur.description]
    print("  " + "  ".join(f"{c:<20}" for c in cols))
    print("  " + "  ".join("─"*20 for _ in cols))
    for row in cur:
        print("  " + "  ".join(f"{str(v):<20}" for v in row))

def run_custom(cur, sql):
    banner(f"Custom query")
    print(f"  SQL: {sql}\n")
    cur.execute(sql)
    if cur.description:
        cols = [d[0] for d in cur.description]
        print("  " + "  ".join(f"{c:<20}" for c in cols))
        print("  " + "  ".join("─"*20 for _ in cols))
        for row in cur:
            print("  " + "  ".join(f"{str(v):<20}" for v in row))
    else:
        print(f"  Affected rows: {cur.rowcount}")

def main():
    print(f"\n{'='*50}")
    print(f"  FlightBooking SQL Server – {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"  Server: localhost:1433 | DB: FlightBooking")
    print(f"{'='*50}")

    try:
        cnxn = get_conn()
        cur = cnxn.cursor()
        print("  [OK] Connected successfully!\n")

        if len(sys.argv) > 1:
            # chạy SQL tuỳ ý truyền từ command line
            run_custom(cur, " ".join(sys.argv[1:]))
        else:
            # mặc định hiện toàn bộ thống kê
            table_stats(cur)
            recent_pnrs(cur)
            payment_summary(cur)

        cnxn.close()
    except Exception as e:
        print(f"\n  [ERROR] Connection error: {e}")
        print("  - Đảm bảo container sqlserver đang chạy: docker ps")
        print("  - Kiểm tra port 1433 không bị firewall chặn")
        sys.exit(1)

if __name__ == "__main__":
    main()

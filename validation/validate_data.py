import pyodbc
from minio import Minio
import json

# ── Config ──────────────────────────────────────────────────────────────
MINIO_ENDPOINT  = "localhost:9000"
MINIO_ACCESS    = "minioadmin"
MINIO_SECRET    = "minioadmin"
BUCKET          = "datalake"

SQL_CONN = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
)

TABLES = ['pnr_records', 'passengers', 'flight_segments', 'tickets', 'payments', 'booking_events']

# ── Helpers ──────────────────────────────────────────────────────────────
def get_sql_counts(cursor):
    counts = {}
    for t in TABLES:
        cursor.execute(f"SELECT COUNT(*) FROM dbo.{t}")
        counts[t] = cursor.fetchone()[0]
    return counts

def get_minio_counts(client):
    counts = {}
    for t in TABLES:
        prefix = f"topics/{t}/"
        n = 0
        try:
            for obj in client.list_objects(BUCKET, prefix=prefix, recursive=True):
                resp = client.get_object(BUCKET, obj.object_name)
                for line in resp.data.decode('utf-8').splitlines():
                    if line.strip():
                        n += 1
                resp.close(); resp.release_conn()
        except Exception:
            pass
        counts[t] = n
    return counts

def get_pnr_status_breakdown(cursor):
    cursor.execute("SELECT status, COUNT(*) FROM pnr_records GROUP BY status")
    return dict(cursor.fetchall())

def get_payment_summary(cursor):
    cursor.execute("""
        SELECT payment_status, COUNT(*) as cnt, SUM(amount) as total
        FROM payments GROUP BY payment_status
    """)
    return cursor.fetchall()

def check_orphan_events(cursor):
    cursor.execute("""
        SELECT be.pnr_code FROM booking_events be
        LEFT JOIN pnr_records pr ON be.pnr_code = pr.pnr_code
        WHERE pr.pnr_code IS NULL
    """)
    return cursor.fetchall()

def check_tickets_without_payment(cursor):
    cursor.execute("""
        SELECT DISTINCT t.ticket_number, p.pnr_code
        FROM tickets t
        JOIN passengers ps ON t.passenger_id = ps.passenger_id
        JOIN pnr_records p ON ps.pnr_code = p.pnr_code
        LEFT JOIN payments pay ON p.pnr_code = pay.pnr_code
        WHERE pay.pnr_code IS NULL
    """)
    return cursor.fetchall()

# ── Main ─────────────────────────────────────────────────────────────────
def main():
    PASS = "[PASS]"
    WARN = "[WARN]"
    FAIL = "[FAIL]"

    print("=" * 65)
    print("  CDC DATA VALIDATION REPORT")
    print("  FlightBooking PNR Pipeline — Source vs. Target")
    print("=" * 65)

    # Connect
    conn = pyodbc.connect(SQL_CONN)
    cursor = conn.cursor()
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)

    # 1. Row counts
    print("\n[1] Row Count Comparison: SQL Server vs. MinIO S3")
    print(f"  {'Table':<25} {'SQL Server':>12} {'MinIO Events':>14} {'Status'}")
    print("  " + "-" * 58)
    sql_counts   = get_sql_counts(cursor)
    minio_counts = get_minio_counts(client)
    for t in TABLES:
        s = sql_counts[t]
        m = minio_counts[t]
        # MinIO should have >= sql count (may have extra due to snapshots)
        status = PASS if m >= s else (WARN if m > 0 else FAIL)
        print(f"  {t:<25} {s:>12,} {m:>14,}   {status}")

    # 2. PNR status breakdown
    print("\n[2] PNR Status Breakdown")
    status_map = get_pnr_status_breakdown(cursor)
    for st, cnt in status_map.items():
        print(f"  {st:<20}: {cnt:>8,}")

    # 3. Payment summary
    print("\n[3] Payment Summary")
    for row in get_payment_summary(cursor):
        pay_status, cnt, total = row
        print(f"  {pay_status:<20}: {cnt:>6,} records | Total = ${float(total or 0):>12,.2f}")

    # 4. Orphan events
    print("\n[4] Data Integrity Checks")
    orphans = check_orphan_events(cursor)
    if orphans:
        print(f"  {FAIL} {len(orphans)} orphan booking_events (no matching PNR)")
    else:
        print(f"  {PASS} No orphan booking_events found")

    # 5. Tickets without payment
    no_pay = check_tickets_without_payment(cursor)
    if no_pay:
        print(f"  {WARN} {len(no_pay)} tickets belong to PNRs with no payment record")
    else:
        print(f"  {PASS} All tickets have an associated payment")

    # 6. Overall score
    total_sql   = sum(sql_counts.values())
    total_minio = sum(minio_counts.values())
    coverage    = (total_minio / total_sql * 100) if total_sql else 0
    print(f"\n[5] Overall CDC Coverage: {coverage:.1f}%")
    print(f"  Total SQL rows  : {total_sql:,}")
    print(f"  Total MinIO rows: {total_minio:,}")

    conn.close()
    print("\n" + "=" * 65)
    print("  Validation complete.")
    print("=" * 65)

if __name__ == '__main__':
    main()

"""
validate_data.py — Báo cáo validation đầy đủ
CDC Pipeline: SQL Server → MinIO (flight-booking-datalake)

Kiểm tra:
  1. Row count: SQL Server vs MinIO CDC events
  2. PNR status breakdown
  3. Payment summary (VND)
  4. Integrity: orphan events, tickets without payment
  5. Event sequence: PNR_CREATED → PAYMENT_SUCCESS → TICKET_ISSUED
  6. CDC coverage tổng thể
  7. CDC latency ước lượng từ __ts_ms
"""

import sys
import json
import time
import urllib.request
from datetime import datetime, timezone

import sys
import io
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')


try:
    import pyodbc
    import boto3
    from botocore.client import Config
    from botocore.exceptions import ClientError
except ImportError as e:
    print(f"[ERROR] Missing dependency: {e}")
    print("  pip install pyodbc boto3")
    sys.exit(1)

# ── Config ──────────────────────────────────────────────────
MINIO_ENDPOINT  = "http://localhost:9000"
MINIO_ACCESS    = "minioadmin"
MINIO_SECRET    = "minioadmin"
BUCKET          = "flight-booking-datalake"       # ← tên bucket ĐÚNG
TOPICS_DIR      = "topics"                         # JSON files từ JSON sink

SQL_CONN = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
    r'TrustServerCertificate=yes;'
)

TABLES = [
    'pnr_records', 'passengers', 'flight_segments',
    'tickets', 'payments', 'booking_events'
]

KAFKA_CONNECT_URL = "http://localhost:8083"
CONNECTORS = [
    "sqlserver-source-pnr-v2",
    "minio-s3-sink-pnr-v2",
    "minio-s3-sink-parquet",
]

PASS = "✅ PASS"
WARN = "⚠️  WARN"
FAIL = "❌ FAIL"
INFO = "ℹ️  INFO"

# ── Helpers ─────────────────────────────────────────────────
def header(title):
    print()
    print("─" * 70)
    print(f"  {title}")
    print("─" * 70)


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def get_sql_counts(cursor):
    counts = {}
    for t in TABLES:
        cursor.execute(f"SELECT COUNT(*) FROM dbo.{t}")
        counts[t] = cursor.fetchone()[0]
    return counts


def get_minio_counts_and_sample(s3, table_name, max_files=30):
    """
    Đọc files JSON từ MinIO theo prefix chuẩn của TimeBasedPartitioner.
    Trả về (count, sample_ts_ms_list)
    """
    prefix = f"{TOPICS_DIR}/FlightBookingCDC.dbo.{table_name}/"
    count = 0
    ts_ms_samples = []
    try:
        paginator = s3.get_paginator("list_objects_v2")
        keys = []
        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        # Chỉ đọc N files gần nhất
        for key in sorted(keys)[-max_files:]:
            resp = s3.get_object(Bucket=BUCKET, Key=key)
            raw = resp["Body"].read().decode("utf-8")
            for line in raw.strip().split("\n"):
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                    count += 1
                    ts = rec.get("__ts_ms") or rec.get("ts_ms")
                    if ts and isinstance(ts, (int, float)) and ts > 0:
                        ts_ms_samples.append(int(ts))
                except Exception:
                    pass
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchBucket":
            return -1, []
        return 0, []
    except Exception:
        return 0, []
    return count, ts_ms_samples


def get_pnr_status_breakdown(cursor):
    cursor.execute("SELECT status, COUNT(*) FROM pnr_records GROUP BY status ORDER BY 2 DESC")
    return cursor.fetchall()


def get_payment_summary(cursor):
    cursor.execute("""
        SELECT payment_status, payment_method,
               COUNT(*) AS cnt,
               SUM(amount) AS total_vnd
        FROM payments
        GROUP BY payment_status, payment_method
        ORDER BY total_vnd DESC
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
        JOIN passengers ps  ON t.passenger_id = ps.passenger_id
        JOIN pnr_records p  ON ps.pnr_code = p.pnr_code
        LEFT JOIN payments pay ON p.pnr_code = pay.pnr_code
        WHERE pay.pnr_code IS NULL
    """)
    return cursor.fetchall()


def check_event_sequences(cursor):
    """Kiểm tra PNR nào không có đủ PNR_CREATED + PAYMENT_SUCCESS + TICKET_ISSUED."""
    cursor.execute("""
        SELECT p.pnr_code,
            MAX(CASE WHEN be.event_type='PNR_CREATED'     THEN 1 ELSE 0 END) AS has_created,
            MAX(CASE WHEN be.event_type='PAYMENT_SUCCESS' THEN 1 ELSE 0 END) AS has_payment,
            MAX(CASE WHEN be.event_type='TICKET_ISSUED'   THEN 1 ELSE 0 END) AS has_ticket
        FROM pnr_records p
        LEFT JOIN booking_events be ON be.pnr_code = p.pnr_code
        WHERE p.status = 'CONFIRMED'
        GROUP BY p.pnr_code
        HAVING MAX(CASE WHEN be.event_type='PNR_CREATED'     THEN 1 ELSE 0 END) = 0
            OR MAX(CASE WHEN be.event_type='PAYMENT_SUCCESS' THEN 1 ELSE 0 END) = 0
            OR MAX(CASE WHEN be.event_type='TICKET_ISSUED'   THEN 1 ELSE 0 END) = 0
    """)
    return cursor.fetchall()


def check_connector_status(name):
    try:
        url = f"{KAFKA_CONNECT_URL}/connectors/{name}/status"
        with urllib.request.urlopen(url, timeout=3) as r:
            data = json.loads(r.read())
            state  = data["connector"]["state"]
            tasks  = [t["state"] for t in data.get("tasks", [])]
            return state, tasks
    except Exception:
        return "UNREACHABLE", []


# ── Main ────────────────────────────────────────────────────
def main():
    start_time = time.time()
    passed = 0
    warnings = 0
    failed = 0

    print("=" * 70)
    print("  CDC DATA VALIDATION REPORT")
    print(f"  FlightBooking PNR Pipeline — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 70)

    # ── Kết nối ──────────────────────────────────────────────
    print("\nKết nối SQL Server và MinIO...")
    try:
        conn   = pyodbc.connect(SQL_CONN)
        cursor = conn.cursor()
        print(f"  {PASS} SQL Server connected")
    except Exception as e:
        print(f"  {FAIL} SQL Server: {e}")
        sys.exit(1)

    try:
        s3 = get_s3_client()
        s3.head_bucket(Bucket=BUCKET)
        print(f"  {PASS} MinIO bucket '{BUCKET}' accessible")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code in ("404", "NoSuchBucket"):
            print(f"  {FAIL} MinIO bucket '{BUCKET}' KHÔNG tồn tại!")
            print("       Hãy kiểm tra: minio-create-bucket service đã chạy chưa.")
        else:
            print(f"  {FAIL} MinIO error: {e}")
        s3 = None

    # ── [1] Connector Status ──────────────────────────────────
    header("[1] Kafka Connect Connector Status")
    for name in CONNECTORS:
        state, tasks = check_connector_status(name)
        icon = PASS if state == "RUNNING" else (WARN if state == "UNREACHABLE" else FAIL)
        task_str = ", ".join(tasks) if tasks else "—"
        print(f"  {icon}  {name:<35}  {state}  (tasks: {task_str})")
        if state == "RUNNING":
            passed += 1
        elif state == "UNREACHABLE":
            warnings += 1
        else:
            failed += 1

    # ── [2] Row Count: SQL vs MinIO ───────────────────────────
    header("[2] Row Count Comparison: SQL Server vs. MinIO CDC Events")
    print(f"  {'Table':<25} {'SQL Server':>12} {'MinIO Events':>14}  {'Status'}")
    print("  " + "─" * 58)

    sql_counts = get_sql_counts(cursor)
    minio_total_ts = []
    minio_counts = {}

    for t in TABLES:
        s = sql_counts[t]
        if s3:
            m, ts_list = get_minio_counts_and_sample(s3, t)
            minio_total_ts.extend(ts_list)
        else:
            m, ts_list = 0, []
        minio_counts[t] = m
        if m == -1:
            status = FAIL
            m_str = "bucket N/A"
            failed += 1
        elif m >= s:
            status = PASS
            m_str = f"{m:,}"
            passed += 1
        elif m > 0:
            status = WARN
            m_str = f"{m:,}"
            warnings += 1
        else:
            status = FAIL
            m_str = "0"
            failed += 1
        sql_str = f"{s:,}"
        print(f"  {t:<25} {sql_str:>12} {m_str:>14}   {status}")

    # ── [3] PNR Status Breakdown ──────────────────────────────
    header("[3] PNR Status Breakdown (SQL Server)")
    status_rows = get_pnr_status_breakdown(cursor)
    total_pnr = sum(r[1] for r in status_rows)
    for st, cnt in status_rows:
        pct = cnt / total_pnr * 100 if total_pnr else 0
        bar = "█" * int(pct / 2)
        print(f"  {st:<20}: {cnt:>8,}  ({pct:5.1f}%)  {bar}")
    print(f"  {'TOTAL':<20}: {total_pnr:>8,}")

    # ── [4] Payment Summary ────────────────────────────────────
    header("[4] Payment Summary by Status & Method (VND)")
    print(f"  {'Status':<15} {'Method':<20} {'Count':>8} {'Total (VND)':>18}")
    print("  " + "─" * 65)
    for row in get_payment_summary(cursor):
        pay_st, method, cnt, total = row
        print(f"  {pay_st:<15} {method:<20} {cnt:>8,} {float(total or 0):>18,.0f}")

    # ── [5] Data Integrity Checks ─────────────────────────────
    header("[5] Data Integrity Checks")

    orphans = check_orphan_events(cursor)
    if orphans:
        print(f"  {FAIL} {len(orphans)} orphan booking_events (không có PNR tương ứng)")
        failed += 1
    else:
        print(f"  {PASS} Không có orphan booking_events")
        passed += 1

    no_pay = check_tickets_without_payment(cursor)
    if no_pay:
        print(f"  {WARN} {len(no_pay)} tickets thuộc PNR không có payment record")
        warnings += 1
    else:
        print(f"  {PASS} Tất cả tickets đều có payment tương ứng")
        passed += 1

    bad_seq = check_event_sequences(cursor)
    if bad_seq:
        print(f"  {WARN} {len(bad_seq)} PNR CONFIRMED thiếu event PNR_CREATED/PAYMENT_SUCCESS/TICKET_ISSUED")
        warnings += 1
    else:
        print(f"  {PASS} Event sequence hợp lệ cho tất cả PNR CONFIRMED")
        passed += 1

    # ── [6] CDC Latency ───────────────────────────────────────
    header("[6] CDC Latency Estimate (từ __ts_ms trong MinIO)")
    if minio_total_ts:
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        latest_ts = max(minio_total_ts)
        lag_sec = (now_ms - latest_ts) / 1000
        avg_ts  = sum(minio_total_ts) / len(minio_total_ts)
        oldest_ts = min(minio_total_ts)
        print(f"  Số lượng __ts_ms mẫu  : {len(minio_total_ts):,}")
        print(f"  Timestamp cũ nhất     : {datetime.fromtimestamp(oldest_ts/1000).strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"  Timestamp mới nhất    : {datetime.fromtimestamp(latest_ts/1000).strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"  Lag hiện tại (giây)   : {lag_sec:.1f}s")
        if lag_sec < 30:
            print(f"  {PASS} CDC lag thấp — pipeline đang hoạt động tốt")
            passed += 1
        elif lag_sec < 300:
            print(f"  {WARN} CDC lag ~{lag_sec:.0f}s — có thể pipeline đang backfilling")
            warnings += 1
        else:
            print(f"  {FAIL} CDC lag {lag_sec:.0f}s — pipeline có thể bị dừng")
            failed += 1
    else:
        print(f"  {WARN} Không tìm thấy __ts_ms samples trong MinIO (có thể chưa có dữ liệu)")
        warnings += 1

    # ── [7] Overall CDC Coverage ──────────────────────────────
    header("[7] Overall CDC Coverage")
    total_sql   = sum(sql_counts.values())
    total_minio = sum(v for v in minio_counts.values() if v >= 0)
    coverage    = (total_minio / total_sql * 100) if total_sql else 0

    print(f"  Total SQL rows    : {total_sql:>12,}")
    print(f"  Total MinIO rows  : {total_minio:>12,}")
    print(f"  CDC Coverage      : {coverage:>11.1f}%")

    cov_icon = PASS if coverage >= 95 else (WARN if coverage >= 50 else FAIL)
    print(f"  {cov_icon} CDC Coverage đạt {coverage:.1f}%")

    # ── Summary ───────────────────────────────────────────────
    elapsed = time.time() - start_time
    print()
    print("=" * 70)
    print(f"  VALIDATION SUMMARY — {elapsed:.1f}s")
    print(f"  ✅ PASS: {passed}   ⚠️  WARN: {warnings}   ❌ FAIL: {failed}")
    score = passed / max(passed + warnings + failed, 1) * 100
    print(f"  Score: {score:.0f}%  ({'EXCELLENT' if score >= 90 else 'GOOD' if score >= 70 else 'NEEDS ATTENTION'})")
    print("=" * 70)

    conn.close()
    return 0 if failed == 0 else 1


if __name__ == '__main__':
    sys.exit(main())

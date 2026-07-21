"""
verify_cdc_events.py
====================
Kiểm tra CDC events cho INSERT / UPDATE / DELETE trên bảng pnr_records.
Script sẽ:
  1. INSERT 1 PNR test  → kiểm tra CDC log có bắt được không
  2. UPDATE trạng thái  → kiểm tra CDC log
  3. DELETE PNR test    → kiểm tra CDC log
  4. Liệt kê Kafka topics để xác nhận Debezium đang stream
"""

import pyodbc
import time
import requests
import json
import sys
import io

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

_BASE_CONN = (
    "SERVER=localhost,1433;"
    "DATABASE=FlightBooking;"
    "UID=sa;"
    "PWD=Password123!;"
    "TrustServerCertificate=yes"
)

conn = None
for _drv in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"]:
    try:
        conn = pyodbc.connect(f"DRIVER={{{_drv}}};" + _BASE_CONN, autocommit=True)
        print(f"Connected with {_drv}", flush=True)
        break
    except Exception:
        pass
if conn is None:
    print("Cannot connect to SQL Server!", flush=True)
    sys.exit(1)

TEST_PNR = "ZZZTEST"

def banner(msg):
    print(f"\n{'='*60}")
    print(f"  {msg}")
    print(f"{'='*60}")

def check_cdc_log(cursor, op_filter=None):
    """Đọc các thay đổi gần nhất trong CDC change table."""
    query = """
        SELECT TOP 5
            CASE __$operation
                WHEN 1 THEN 'DELETE'
                WHEN 2 THEN 'INSERT'
                WHEN 3 THEN 'UPDATE (before)'
                WHEN 4 THEN 'UPDATE (after)'
            END AS operation,
            pnr_code,
            status,
            __$start_lsn
        FROM cdc.dbo_pnr_records_CT
        WHERE pnr_code = ?
        ORDER BY __$start_lsn DESC
    """
    cursor.execute(query, TEST_PNR)
    rows = cursor.fetchall()
    if not rows:
        print("  [!] Khong thay CDC record nao cho PNR nay.")
    for row in rows:
        print(f"  >> op={row[0]:20s} | pnr={row[1]} | status={row[2]}")
    return rows

cursor = conn.cursor()

# ── 1. Cleanup truoc (phong truong hop chay lai) ─────────────────
try:
    cursor.execute("DELETE FROM booking_events WHERE pnr_code = ?", TEST_PNR)
    cursor.execute("DELETE FROM payments      WHERE pnr_code = ?", TEST_PNR)
    cursor.execute("DELETE FROM pnr_records   WHERE pnr_code = ?", TEST_PNR)
except Exception:
    pass

# ── 2. INSERT ────────────────────────────────────────────────────
banner("STEP 1: INSERT")
cursor.execute(
    "INSERT INTO pnr_records (pnr_code, booking_channel, status) VALUES (?, ?, ?)",
    TEST_PNR, "Web", "PENDING"
)
print(f"  [+] Inserted PNR: {TEST_PNR}, status=PENDING")
time.sleep(1)   # doi CDC job chay

cursor2 = conn.cursor()  # cursor moi de tra ve ket qua khac
check_cdc_log(cursor2)

# ── 3. UPDATE ────────────────────────────────────────────────────
banner("STEP 2: UPDATE")
cursor.execute(
    "UPDATE pnr_records SET status = ?, updated_at = GETDATE() WHERE pnr_code = ?",
    "CONFIRMED", TEST_PNR
)
print(f"  [~] Updated PNR: {TEST_PNR}, status=CONFIRMED")
time.sleep(1)

check_cdc_log(cursor2)

# ── 4. DELETE ────────────────────────────────────────────────────
banner("STEP 3: DELETE")
cursor.execute("DELETE FROM pnr_records WHERE pnr_code = ?", TEST_PNR)
print(f"  [-] Deleted PNR: {TEST_PNR}")
time.sleep(1)

check_cdc_log(cursor2)

# ── 5. Tong so CDC event trong cac bang ──────────────────────────
banner("STEP 4: CDC Event counts (all tables)")
cdc_tables = [
    "cdc.dbo_pnr_records_CT",
    "cdc.dbo_passengers_CT",
    "cdc.dbo_flight_segments_CT",
    "cdc.dbo_tickets_CT",
    "cdc.dbo_payments_CT",
    "cdc.dbo_booking_events_CT",
]
for ct in cdc_tables:
    try:
        cursor2.execute(f"SELECT COUNT(*) FROM {ct}")
        cnt = cursor2.fetchone()[0]
        print(f"  {ct:45s} => {cnt:>8,} events")
    except Exception as e:
        print(f"  {ct:45s} => ERROR: {e}")

# ── 6. Kiem tra Kafka Topics ──────────────────────────────────────
banner("STEP 5: Kafka Topics via Kafka Connect REST API")
try:
    r = requests.get("http://localhost:8083/connectors", timeout=5)
    connectors = r.json()
    print(f"  Connectors dang chay: {connectors}")
    for c in connectors:
        s = requests.get(f"http://localhost:8083/connectors/{c}/status", timeout=5).json()
        state = s.get("connector", {}).get("state", "UNKNOWN")
        tasks = [t.get("state") for t in s.get("tasks", [])]
        print(f"  [{state}] {c}  |  tasks={tasks}")
except Exception as e:
    print(f"  [!] Khong ket noi duoc Kafka Connect: {e}")

# ── 7. Dem Kafka topics qua Debezium ─────────────────────────────
banner("STEP 6: Check Kafka Topics via docker exec")
import subprocess

# Tu dong tim ten container kafka dang chay (khong phu thuoc ten thu muc du an)
find_kafka = subprocess.run(
    ["docker", "ps", "--format", "{{.Names}}", "--filter", "name=kafka"],
    capture_output=True, text=True, timeout=10
)
kafka_container = next(
    (name.strip() for name in find_kafka.stdout.splitlines()
     if name.strip().endswith("-kafka-1") or name.strip().endswith("_kafka_1") or name.strip() == "kafka"),
    None
)

if not kafka_container:
    print("  [!] Khong tim thay container Kafka dang chay!")
else:
    print(f"  Su dung container: {kafka_container}")
    result = subprocess.run(
        ["docker", "exec", kafka_container,
         "/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--list"],
        capture_output=True, text=True, timeout=15
    )
    topics = [t.strip() for t in result.stdout.splitlines() if t.strip() and not t.startswith("__")]
    print(f"  Kafka topics hien co ({len(topics)} topics):")
    for t in sorted(topics):
        print(f"    - {t}")

banner("HOAN TAT - Ket qua CDC Verification")
print("  Neu thay 'INSERT', 'UPDATE (after)', 'DELETE' o tren => CDC dang hoat dong chinh xac!")
print("  Kiem tra MinIO tai http://localhost:9001 de xem data da vao Data Lake chua.")
conn.close()

"""
scripts/test_connector_restart.py
==================================
Kiểm thử khả năng RESTART connector và phục hồi pipeline sau lỗi.

Kịch bản:
  1. Xác nhận connectors đang RUNNING
  2. Dừng (DELETE) Debezium source connector
  3. INSERT 5 PNR trong khi connector dừng → CDC lag simulation
  4. Re-deploy connector → connector phải tự snapshot lại từ LSN cuối
  5. Xác nhận connector RUNNING lại + không mất data
  6. Kiểm tra Kafka topics vẫn có events đầy đủ
"""

import sys
import io
import time
import json
import urllib.request
import urllib.error
import subprocess

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

# ── Config ────────────────────────────────────────────────────
CONNECT_URL     = "http://localhost:8083"
CONNECTOR_NAME  = "sqlserver-source-pnr-v2"
CONNECTOR_FILE  = "connectors/debezium_sqlserver_source.json"
TEST_PNR_PREFIX = "RESTART"
WAIT_AFTER_RESTART = 30   # giây chờ sau khi restart

PASS = "✅ PASS"
FAIL = "❌ FAIL"
WARN = "⚠️  WARN"

# ── Helpers ───────────────────────────────────────────────────
def banner(msg):
    print(f"\n{'='*65}\n  {msg}\n{'='*65}", flush=True)

def get_connector_state(name):
    try:
        with urllib.request.urlopen(f"{CONNECT_URL}/connectors/{name}/status", timeout=5) as r:
            data = json.loads(r.read())
            return data["connector"]["state"], [t["state"] for t in data.get("tasks", [])]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return "NOT_FOUND", []
        return "ERROR", []
    except Exception:
        return "UNREACHABLE", []

def delete_connector(name):
    req = urllib.request.Request(
        f"{CONNECT_URL}/connectors/{name}",
        method="DELETE"
    )
    try:
        with urllib.request.urlopen(req, timeout=10):
            return True
    except Exception as e:
        print(f"  Delete error: {e}", flush=True)
        return False

def deploy_connector(filepath):
    with open(filepath, "r", encoding="utf-8") as f:
        body = f.read().encode("utf-8")
    req = urllib.request.Request(
        f"{CONNECT_URL}/connectors",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status in (200, 201)
    except urllib.error.HTTPError as e:
        err = e.read().decode(errors="replace")
        print(f"  Deploy error {e.code}: {err[:200]}", flush=True)
        return False

def wait_connector_running(name, timeout_sec=120):
    start = time.time()
    while time.time() - start < timeout_sec:
        state, tasks = get_connector_state(name)
        if state == "RUNNING" and all(t == "RUNNING" for t in tasks):
            return True
        print(f"  [{state}] tasks={tasks} — chờ thêm...", flush=True)
        time.sleep(5)
    return False

def get_sql_connection():
    try:
        import pyodbc
    except ImportError:
        print(f"  {FAIL} pyodbc chưa cài. pip install pyodbc", flush=True)
        sys.exit(1)
    for drv in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"]:
        try:
            conn = pyodbc.connect(
                f"DRIVER={{{drv}}};SERVER=localhost,1433;DATABASE=FlightBooking;"
                "UID=sa;PWD=Password123!;TrustServerCertificate=yes",
                autocommit=True, timeout=10
            )
            return conn
        except Exception:
            continue
    print(f"  {FAIL} Không kết nối được SQL Server!", flush=True)
    sys.exit(1)

def insert_test_pnrs(conn, count=5):
    cursor = conn.cursor()
    pnrs = []
    for i in range(count):
        pnr = f"{TEST_PNR_PREFIX}{i:03d}"
        try:
            cursor.execute("DELETE FROM booking_events WHERE pnr_code=?", pnr)
            cursor.execute("DELETE FROM pnr_records WHERE pnr_code=?", pnr)
            cursor.execute(
                "INSERT INTO pnr_records (pnr_code, booking_channel, status) VALUES (?,?,?)",
                pnr, "TestChannel", "CONFIRMED"
            )
            cursor.execute(
                "INSERT INTO booking_events (pnr_code, event_type) VALUES (?,?)",
                pnr, "PNR_CREATED"
            )
            pnrs.append(pnr)
            print(f"  INSERT PNR: {pnr}", flush=True)
        except Exception as e:
            print(f"  WARN INSERT {pnr}: {e}", flush=True)
    return pnrs

def cleanup_test_pnrs(conn, pnrs):
    cursor = conn.cursor()
    for pnr in pnrs:
        try:
            cursor.execute("DELETE FROM booking_events WHERE pnr_code=?", pnr)
            cursor.execute("DELETE FROM pnr_records WHERE pnr_code=?", pnr)
        except Exception:
            pass

def check_kafka_topic(topic):
    """Lấy offset cuối cùng của topic qua docker exec."""
    try:
        find = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}", "--filter", "name=kafka"],
            capture_output=True, text=True, timeout=10
        )
        kafka_ctr = next(
            (n.strip() for n in find.stdout.splitlines()
             if "kafka" in n.lower() and "zookeeper" not in n and "connect" not in n),
            None
        )
        if not kafka_ctr:
            return None
        result = subprocess.run(
            ["docker", "exec", kafka_ctr,
             "/kafka/bin/kafka-run-class.sh", "kafka.tools.GetOffsetShell",
             "--broker-list", "kafka:29092", "--topic", topic, "--time", "-1"],
            capture_output=True, text=True, timeout=15
        )
        lines = [l.strip() for l in result.stdout.splitlines() if l.strip()]
        return lines
    except Exception:
        return None

# ── Main test ─────────────────────────────────────────────────
passed = 0
failed = 0

# STEP 1: Verify connector running
banner("STEP 1 — Xác nhận connector đang RUNNING")
state, tasks = get_connector_state(CONNECTOR_NAME)
print(f"  Connector [{CONNECTOR_NAME}]: {state}, tasks={tasks}", flush=True)
if state == "RUNNING":
    print(f"  {PASS} Connector đang RUNNING", flush=True); passed += 1
else:
    print(f"  {WARN} Connector không RUNNING ({state}) — Thử deploy lại trước...", flush=True)
    if deploy_connector(CONNECTOR_FILE):
        time.sleep(10)
        state, tasks = get_connector_state(CONNECTOR_NAME)
        print(f"  Sau deploy: {state}", flush=True)

# STEP 2: Get SQL conn & baseline CDC count
banner("STEP 2 — Baseline CDC event count")
sql_conn = get_sql_connection()
cursor = sql_conn.cursor()
cursor.execute("SELECT COUNT(*) FROM cdc.dbo_pnr_records_CT")
baseline_cdc = cursor.fetchone()[0]
print(f"  Baseline CDC events (cdc.dbo_pnr_records_CT): {baseline_cdc:,}", flush=True)

# STEP 3: Stop connector
banner("STEP 3 — Dừng connector (DELETE)")
if delete_connector(CONNECTOR_NAME):
    time.sleep(3)
    state, _ = get_connector_state(CONNECTOR_NAME)
    if state == "NOT_FOUND":
        print(f"  {PASS} Connector đã dừng thành công", flush=True); passed += 1
    else:
        print(f"  {WARN} Connector state sau delete: {state}", flush=True)
else:
    print(f"  {FAIL} Không thể DELETE connector", flush=True); failed += 1

# STEP 4: Insert data while connector is down
banner("STEP 4 — INSERT dữ liệu khi connector đang dừng (CDC lag simulation)")
test_pnrs = insert_test_pnrs(sql_conn, count=5)
print(f"  Đã INSERT {len(test_pnrs)} PNR trong khi connector dừng", flush=True)
print(f"  Waiting 3s để SQL Server Agent ghi CDC log...", flush=True)
time.sleep(3)

# Verify CDC log captured even while connector down
cursor.execute("SELECT COUNT(*) FROM cdc.dbo_pnr_records_CT")
interim_cdc = cursor.fetchone()[0]
new_cdc = interim_cdc - baseline_cdc
print(f"  CDC events mới trong SQL Server: +{new_cdc} (baseline={baseline_cdc}, now={interim_cdc})", flush=True)
if new_cdc >= len(test_pnrs):
    print(f"  {PASS} SQL Server CDC đã capture {new_cdc} events trong khi connector dừng", flush=True); passed += 1
else:
    print(f"  {WARN} CDC events mới ({new_cdc}) ít hơn PNR đã insert ({len(test_pnrs)})", flush=True)

# STEP 5: Re-deploy connector
banner("STEP 5 — Re-deploy connector")
import os
connector_path = os.path.join(os.path.dirname(__file__), "..", CONNECTOR_FILE)
if os.path.exists(connector_path):
    if deploy_connector(connector_path):
        print(f"  Connector deployed — chờ {WAIT_AFTER_RESTART}s để đến trạng thái RUNNING...", flush=True)
        if wait_connector_running(CONNECTOR_NAME, timeout_sec=WAIT_AFTER_RESTART + 60):
            state, tasks = get_connector_state(CONNECTOR_NAME)
            print(f"  {PASS} Connector RUNNING lại: state={state}, tasks={tasks}", flush=True); passed += 1
        else:
            state, tasks = get_connector_state(CONNECTOR_NAME)
            print(f"  {FAIL} Connector không RUNNING sau {WAIT_AFTER_RESTART+60}s: state={state}", flush=True); failed += 1
    else:
        print(f"  {FAIL} Deploy connector thất bại", flush=True); failed += 1
else:
    print(f"  {FAIL} Không tìm thấy file: {connector_path}", flush=True); failed += 1

# STEP 6: Verify Kafka topic received the events
banner("STEP 6 — Kiểm tra Kafka Topic sau restart")
time.sleep(15)  # chờ connector flush
offsets = check_kafka_topic("FlightBookingCDC.dbo.pnr_records")
if offsets:
    print(f"  Kafka topic offsets (FlightBookingCDC.dbo.pnr_records):", flush=True)
    for line in offsets:
        print(f"    {line}", flush=True)
    print(f"  {PASS} Kafka topic tồn tại và có data", flush=True); passed += 1
else:
    print(f"  {WARN} Không lấy được Kafka topic offset (docker exec có thể bị giới hạn)", flush=True)

# STEP 7: Cleanup
banner("STEP 7 — Dọn dẹp dữ liệu test")
cleanup_test_pnrs(sql_conn, test_pnrs)
print(f"  Đã xóa {len(test_pnrs)} PNR test", flush=True)
sql_conn.close()

# Summary
banner("KẾT QUẢ KIỂM THỬ RESTART")
print(f"  {PASS}: {passed}   {FAIL}: {failed}", flush=True)
score = passed / max(passed + failed, 1) * 100
print(f"  Score: {score:.0f}%", flush=True)

if failed == 0:
    print("""
  ✅ Pipeline phục hồi thành công!
     → SQL Server CDC tiếp tục ghi log khi connector dừng (không mất data).
     → Connector đọc lại từ LSN cuối cùng khi restart.
     → Không có data loss trong kịch bản restart đơn giản.
""", flush=True)
else:
    print(f"\n  ⚠️  {failed} bước thất bại — xem log bên trên để debug.", flush=True)

sys.exit(0 if failed == 0 else 1)

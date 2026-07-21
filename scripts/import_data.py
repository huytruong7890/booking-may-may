"""
import_data.py — Sinh dữ liệu mẫu, insert vào SQL Server, và deploy connectors.

Luồng:
  1. generate_data.py  → tạo 6 file CSV trong thư mục gốc
  2. Đọc CSV, insert từng bảng theo thứ tự khóa ngoại
  3. Deploy 3 connectors lên Kafka Connect REST API
"""
import subprocess
import sys
import io
import os
import time
import json
import urllib.request
import urllib.error

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

# ── Cấu hình ──────────────────────────────────────────────────────────────────
CONNECT_URL    = "http://localhost:8083"
ROOT_DIR       = os.path.join(os.path.dirname(__file__), "..")
CONNECTORS_DIR = os.path.join(ROOT_DIR, "connectors")

CONNECTOR_FILES = [
    "debezium_sqlserver_source.json",
    "minio_s3_sink.json",
    "minio_s3_sink_parquet.json",
]

CONN_STR = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=localhost,1433;"
    "DATABASE=FlightBooking;"
    "UID=sa;"
    "PWD=Password123!;"
    "TrustServerCertificate=yes"
)

# ── Helpers ────────────────────────────────────────────────────────────────────

def banner(msg):
    print(f"\n{'='*60}\n  {msg}\n{'='*60}", flush=True)


def wait_for_connect(max_wait_sec=180):
    print("Chờ Kafka Connect sẵn sàng...", flush=True)
    start = time.time()
    while time.time() - start < max_wait_sec:
        try:
            with urllib.request.urlopen(f"{CONNECT_URL}/connectors", timeout=5) as r:
                if r.status == 200:
                    print("  ✓ Kafka Connect sẵn sàng!", flush=True)
                    return True
        except Exception:
            pass
        print("  Đang chờ... (retry sau 5s)", flush=True)
        time.sleep(5)
    print("  ✗ Kafka Connect chưa sẵn sàng sau khi chờ.", flush=True)
    return False


def deploy_connector(filepath):
    with open(filepath, "r", encoding="utf-8") as f:
        body = f.read().encode("utf-8")
    config = json.loads(body)
    name = config.get("name", os.path.basename(filepath))

    # Kiểm tra đã tồn tại chưa
    try:
        with urllib.request.urlopen(f"{CONNECT_URL}/connectors/{name}", timeout=5) as r:
            if r.status == 200:
                print(f"  [{name}] Đã tồn tại — bỏ qua.", flush=True)
                return True
    except urllib.error.HTTPError as e:
        if e.code != 404:
            pass

    req = urllib.request.Request(
        f"{CONNECT_URL}/connectors",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            if r.status in (200, 201):
                print(f"  ✓ [{name}] Deployed.", flush=True)
                return True
    except urllib.error.HTTPError as e:
        err = e.read().decode(errors="replace")
        print(f"  ✗ [{name}] Lỗi {e.code}: {err}", flush=True)
    return False


# ── Step 1: Sinh dữ liệu ──────────────────────────────────────────────────────

def generate_csv():
    gen_script = os.path.join(os.path.dirname(__file__), "generate_data.py")
    if not os.path.exists(gen_script):
        print("  SKIP: Không tìm thấy generate_data.py", flush=True)
        return False
    print("Sinh dữ liệu CSV...", flush=True)
    result = subprocess.run(
        [sys.executable, gen_script],
        capture_output=False, text=True,
        cwd=ROOT_DIR,
    )
    return result.returncode == 0


# ── Step 2: Insert CSV vào SQL Server ─────────────────────────────────────────

def insert_data():
    try:
        import pyodbc
        import pandas as pd
    except ImportError as e:
        print(f"  ✗ Thiếu thư viện: {e}. Cài bằng: pip install pyodbc pandas", flush=True)
        return False

    print("Kết nối SQL Server...", flush=True)
    # Thử cả ODBC Driver 18 và 17
    for driver in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"]:
        try:
            conn_str_try = CONN_STR.replace("ODBC Driver 18 for SQL Server", driver)
            conn = pyodbc.connect(conn_str_try, timeout=10)
            print(f"  ✓ Kết nối OK ({driver})", flush=True)
            break
        except Exception as e:
            print(f"  Thử {driver}: {e}", flush=True)
            conn = None
    if conn is None:
        print("  ✗ Không kết nối được SQL Server.", flush=True)
        return False

    cursor = conn.cursor()

    # ── pnr_records ───────────────────────────────────────────────
    csv_path = os.path.join(ROOT_DIR, "pnr_records.csv")
    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        print(f"  Insert {len(df)} pnr_records...", flush=True)
        for _, row in df.iterrows():
            try:
                cursor.execute(
                    "INSERT INTO dbo.pnr_records (pnr_code, booking_channel, status, created_at, updated_at)"
                    " VALUES (?,?,?,?,?)",
                    row["pnr_id"], row["booking_channel"], row["status"],
                    pd.Timestamp(row["created_at"]).to_pydatetime(),
                    pd.Timestamp(row["updated_at"]).to_pydatetime(),
                )
            except Exception:
                pass  # bỏ qua duplicate
        conn.commit()

    # ── passengers ────────────────────────────────────────────────
    csv_path = os.path.join(ROOT_DIR, "passengers.csv")
    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        print(f"  Insert {len(df)} passengers...", flush=True)
        for _, row in df.iterrows():
            try:
                cursor.execute(
                    "INSERT INTO dbo.passengers (pnr_code, title, first_name, last_name, passenger_type, dob, passport_number)"
                    " VALUES (?,?,?,?,?,?,?)",
                    row["pnr_id"], row["title"], row["first_name"], row["last_name"],
                    row["passenger_type"],
                    None if pd.isna(row.get("dob")) else str(row["dob"]),
                    None if pd.isna(row.get("passport_number")) else row["passport_number"],
                )
            except Exception:
                pass
        conn.commit()

    # ── flight_segments ───────────────────────────────────────────
    csv_path = os.path.join(ROOT_DIR, "flight_segments.csv")
    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        print(f"  Insert {len(df)} flight_segments...", flush=True)
        for _, row in df.iterrows():
            try:
                cursor.execute(
                    "INSERT INTO dbo.flight_segments (pnr_code, origin_airport, terminal_origin,"
                    " dest_airport, terminal_dest, departure_time, arrival_time, airline_code, flight_number)"
                    " VALUES (?,?,?,?,?,?,?,?,?)",
                    row["pnr_id"], row["departure_airport"], row.get("terminal_origin"),
                    row["arrival_airport"], row.get("terminal_dest"),
                    pd.Timestamp(row["departure_time"]).to_pydatetime(),
                    pd.Timestamp(row["arrival_time"]).to_pydatetime(),
                    row["airline_code"], row["flight_number"],
                )
            except Exception:
                pass
        conn.commit()

    # ── tickets ───────────────────────────────────────────────────
    csv_path = os.path.join(ROOT_DIR, "tickets.csv")
    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        print(f"  Insert {len(df)} tickets...", flush=True)
        for _, row in df.iterrows():
            try:
                cursor.execute(
                    "INSERT INTO dbo.tickets (ticket_number, passenger_id, segment_id,"
                    " fare_class, fare_basis, baggage, special_services, issue_place, ticket_status)"
                    " VALUES (?,?,?,?,?,?,?,?,?)",
                    row["ticket_number"], int(row["passenger_id"]), int(row["segment_id"]),
                    row["fare_class"],
                    None if pd.isna(row.get("fare_basis")) else row["fare_basis"],
                    None if pd.isna(row.get("baggage")) else row["baggage"],
                    None if pd.isna(row.get("special_services")) else row["special_services"],
                    None if pd.isna(row.get("issue_place")) else row["issue_place"],
                    row["ticket_status"],
                )
            except Exception:
                pass
        conn.commit()

    # ── payments ──────────────────────────────────────────────────
    csv_path = os.path.join(ROOT_DIR, "payments.csv")
    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        print(f"  Insert {len(df)} payments...", flush=True)
        # Hỗ trợ cả key 'payment_status' và 'status' (phòng file cũ)
        status_col = "payment_status" if "payment_status" in df.columns else "status"
        for _, row in df.iterrows():
            try:
                cursor.execute(
                    "INSERT INTO dbo.payments (pnr_code, payment_method, amount, currency, payment_status)"
                    " VALUES (?,?,?,?,?)",
                    row["pnr_id"], row["payment_method"], float(row["amount"]),
                    row.get("currency", "VND"), row[status_col],
                )
            except Exception:
                pass
        conn.commit()

    # ── booking_events ────────────────────────────────────────────
    csv_path = os.path.join(ROOT_DIR, "booking_events.csv")
    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        print(f"  Insert {len(df)} booking_events...", flush=True)
        for _, row in df.iterrows():
            try:
                cursor.execute(
                    "INSERT INTO dbo.booking_events (pnr_code, event_type, event_timestamp)"
                    " VALUES (?,?,?)",
                    row["pnr_id"], row["event_type"],
                    pd.Timestamp(row["event_timestamp"]).to_pydatetime(),
                )
            except Exception:
                pass
        conn.commit()

    conn.close()
    print("  ✓ Insert dữ liệu hoàn tất.", flush=True)
    return True


# ── Main ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    banner("CDC Pipeline — Import Data & Deploy Connectors")

    # 1. Sinh dữ liệu CSV
    banner("Bước 1: Sinh dữ liệu CSV")
    if not generate_csv():
        print("  WARN: Sinh dữ liệu thất bại, thử dùng CSV có sẵn.", flush=True)

    # 2. Insert vào SQL Server
    banner("Bước 2: Insert dữ liệu vào SQL Server")
    insert_data()

    # 3. Chờ Kafka Connect
    banner("Bước 3: Deploy Kafka Connectors")
    if not wait_for_connect():
        sys.exit(1)

    for fname in CONNECTOR_FILES:
        fpath = os.path.join(CONNECTORS_DIR, fname)
        if os.path.exists(fpath):
            deploy_connector(fpath)
        else:
            print(f"  WARN: Không tìm thấy: {fpath}", flush=True)

    # 4. Tóm tắt trạng thái connectors
    banner("Bước 4: Trạng thái Connectors")
    try:
        with urllib.request.urlopen(f"{CONNECT_URL}/connectors", timeout=5) as r:
            connectors = json.loads(r.read())
        for c in connectors:
            with urllib.request.urlopen(f"{CONNECT_URL}/connectors/{c}/status", timeout=5) as r2:
                st = json.loads(r2.read())
            state = st.get("connector", {}).get("state", "UNKNOWN")
            icon = "✓" if state == "RUNNING" else "✗"
            print(f"  {icon} {c}: {state}", flush=True)
    except Exception as e:
        print(f"  Không lấy được trạng thái: {e}", flush=True)

    print("\n✓ Hoàn tất!", flush=True)
    print("  Kafka UI:      http://localhost:8080")
    print("  MinIO Console: http://localhost:9001")
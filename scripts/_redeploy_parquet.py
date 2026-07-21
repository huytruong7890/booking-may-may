import urllib.request, json, time

BASE = "http://localhost:8083"
NAME = "minio-s3-sink-parquet"

with open("connectors/minio_s3_sink_parquet.json", "r", encoding="utf-8") as f:
    data = json.load(f)

config = data["config"]

# PUT /connectors/{name}/config  — update in-place (no conflict)
body = json.dumps(config).encode("utf-8")
req = urllib.request.Request(
    f"{BASE}/connectors/{NAME}/config",
    data=body,
    headers={"Content-Type": "application/json"},
    method="PUT",
)
try:
    with urllib.request.urlopen(req, timeout=15) as r:
        resp = json.loads(r.read())
        print(f"PUT config OK: {resp.get('name', NAME)}")
except Exception as e:
    print(f"PUT error: {e}")

time.sleep(3)

# POST /connectors/{name}/tasks/0/restart — restart failed task
req2 = urllib.request.Request(
    f"{BASE}/connectors/{NAME}/tasks/0/restart",
    data=b"",
    method="POST",
)
try:
    with urllib.request.urlopen(req2, timeout=10) as r:
        print(f"Task restart: HTTP {r.status}")
except Exception as e:
    print(f"Task restart: {e}")

time.sleep(8)

# Check status
with urllib.request.urlopen(f"{BASE}/connectors/{NAME}/status", timeout=5) as r:
    st = json.loads(r.read())
state = st["connector"]["state"]
tasks = [t["state"] for t in st.get("tasks", [])]
trace = st["tasks"][0].get("trace", "")[:300] if st.get("tasks") else ""
print(f"Final status: {state}, tasks={tasks}")
if "FAILED" in tasks:
    print(f"Trace: {trace}")

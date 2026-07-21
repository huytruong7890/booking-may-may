"""
scripts/benchmark.py
=====================
Benchmark pipeline CDC: đo throughput, latency, MinIO write speed.

Kịch bản:
  A. Tạo hàng loạt PNR (multi-thread) — đo INSERT throughput vào SQL Server
  B. Cập nhật trạng thái hàng loạt — đo UPDATE throughput
  C. Hủy hàng loạt booking — đo DELETE throughput
  D. Đo CDC latency: thời gian từ INSERT SQL → xuất hiện trong Kafka
  E. Báo cáo throughput MinIO (số files theo thời gian)

Kết quả in ra console và ghi vào benchmark_results.json
"""

import sys
import io
import os
import time
import json
import random
import string
import threading
import concurrent.futures
from datetime import datetime

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

# ── Config ────────────────────────────────────────────────────
THREADS          = 4        # số luồng song song
PNRS_PER_THREAD  = 25       # PNR mỗi luồng (tổng = THREADS * PNRS_PER_THREAD)
UPDATE_BATCH     = 50       # số PNR update trong scenario B
CANCEL_BATCH     = 20       # số PNR cancel trong scenario C
CDC_LATENCY_WAIT = 60       # giây chờ CDC event xuất hiện trong Kafka
ROOT_DIR = os.path.join(os.path.dirname(__file__), "..")

_BASE_CONN = (
    "SERVER=localhost,1433;"
    "DATABASE=FlightBooking;"
    "UID=sa;PWD=Password123!;"
    "TrustServerCertificate=yes"
)

# ── Helpers ───────────────────────────────────────────────────
def banner(msg):
    print(f"\n{'='*65}\n  {msg}\n{'='*65}", flush=True)

def get_conn():
    import pyodbc
    for drv in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"]:
        try:
            return pyodbc.connect(f"DRIVER={{{drv}}};" + _BASE_CONN, autocommit=True)
        except Exception:
            continue
    raise RuntimeError("Không kết nối được SQL Server")

def rand_pnr(prefix="BNK"):
    return prefix + "".join(random.choices(string.ascii_uppercase + string.digits, k=5))

def cleanup_bench_pnrs(pnr_list):
    try:
        conn = get_conn()
        cursor = conn.cursor()
        for pnr in pnr_list:
            cursor.execute("DELETE FROM booking_events WHERE pnr_code=?", pnr)
            cursor.execute("DELETE FROM payments      WHERE pnr_code=?", pnr)
            cursor.execute("DELETE FROM tickets       WHERE ticket_number LIKE 'BENCH%'")
            cursor.execute("DELETE FROM flight_segments WHERE pnr_code=?", pnr)
            cursor.execute("DELETE FROM passengers    WHERE pnr_code=?", pnr)
            cursor.execute("DELETE FROM pnr_records   WHERE pnr_code=?", pnr)
        conn.close()
    except Exception as e:
        print(f"  Cleanup warn: {e}", flush=True)

# ── Scenario A: Bulk INSERT ───────────────────────────────────
def worker_insert(worker_id, count, results, errors):
    try:
        conn   = get_conn()
        cursor = conn.cursor()
        local_pnrs = []
        start = time.time()
        for i in range(count):
            pnr = rand_pnr("BNK")
            # Ensure unique
            while True:
                cursor.execute("SELECT 1 FROM pnr_records WHERE pnr_code=?", pnr)
                if not cursor.fetchone():
                    break
                pnr = rand_pnr("BNK")
            cursor.execute(
                "INSERT INTO pnr_records (pnr_code, booking_channel, status) VALUES (?,?,?)",
                pnr, random.choice(["Web","Mobile App","Agent"]), "CONFIRMED"
            )
            cursor.execute(
                "INSERT INTO booking_events (pnr_code, event_type) VALUES (?,?)",
                pnr, "PNR_CREATED"
            )
            local_pnrs.append(pnr)
        elapsed = time.time() - start
        results[worker_id] = {"pnrs": local_pnrs, "elapsed": elapsed, "count": count}
        conn.close()
    except Exception as e:
        errors.append(str(e))

def scenario_a():
    banner("SCENARIO A — Bulk INSERT (multi-thread PNR creation)")
    total = THREADS * PNRS_PER_THREAD
    print(f"  Tạo {total} PNR bằng {THREADS} threads (mỗi thread {PNRS_PER_THREAD} PNR)...", flush=True)

    results = {}
    errors  = []
    t_start = time.time()

    with concurrent.futures.ThreadPoolExecutor(max_workers=THREADS) as ex:
        futs = [ex.submit(worker_insert, i, PNRS_PER_THREAD, results, errors) for i in range(THREADS)]
        concurrent.futures.wait(futs)

    t_total = time.time() - t_start
    all_pnrs = []
    for r in results.values():
        all_pnrs.extend(r["pnrs"])

    throughput = len(all_pnrs) / t_total if t_total > 0 else 0
    print(f"  Tổng PNR đã INSERT : {len(all_pnrs)}", flush=True)
    print(f"  Tổng thời gian     : {t_total:.2f}s", flush=True)
    print(f"  Throughput         : {throughput:.1f} PNR/s", flush=True)
    if errors:
        print(f"  Lỗi               : {len(errors)} errors", flush=True)
        for e in errors[:3]:
            print(f"    {e}", flush=True)

    return all_pnrs, {
        "scenario": "A_bulk_insert",
        "total_pnrs": len(all_pnrs),
        "elapsed_sec": round(t_total, 2),
        "throughput_pnr_per_sec": round(throughput, 1),
        "errors": len(errors),
        "threads": THREADS,
    }

# ── Scenario B: Bulk UPDATE ───────────────────────────────────
def scenario_b(pnr_list):
    banner("SCENARIO B — Bulk UPDATE (trạng thái vé)")
    sample = pnr_list[:min(UPDATE_BATCH, len(pnr_list))]
    if not sample:
        print("  SKIP: không có PNR để update", flush=True)
        return [], {}

    conn   = get_conn()
    cursor = conn.cursor()
    statuses = ["CONFIRMED", "CANCELLED", "CONFIRMED"]
    t_start = time.time()
    updated = 0
    for pnr in sample:
        new_status = random.choice(statuses)
        cursor.execute("UPDATE pnr_records SET status=?, updated_at=GETDATE() WHERE pnr_code=?", new_status, pnr)
        cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?,?)", pnr, "STATUS_CHANGED")
        updated += 1
    t_elapsed = time.time() - t_start
    conn.close()

    throughput = updated / t_elapsed if t_elapsed > 0 else 0
    print(f"  UPDATEs            : {updated}", flush=True)
    print(f"  Thời gian          : {t_elapsed:.2f}s", flush=True)
    print(f"  Throughput         : {throughput:.1f} UPDATE/s", flush=True)

    return sample, {
        "scenario": "B_bulk_update",
        "total_updates": updated,
        "elapsed_sec": round(t_elapsed, 2),
        "throughput_per_sec": round(throughput, 1),
    }

# ── Scenario C: Bulk CANCEL ───────────────────────────────────
def scenario_c(pnr_list):
    banner("SCENARIO C — Bulk CANCEL (hủy hàng loạt)")
    # Lấy một subset chưa bị cancel
    conn   = get_conn()
    cursor = conn.cursor()

    placeholders = ",".join(["?"] * len(pnr_list[:CANCEL_BATCH]))
    cursor.execute(
        f"SELECT TOP {CANCEL_BATCH} pnr_code FROM pnr_records WHERE pnr_code IN ({placeholders}) AND status='CONFIRMED'",
        *pnr_list[:CANCEL_BATCH]
    )
    sample = [r[0] for r in cursor.fetchall()]

    if not sample:
        print("  SKIP: không có CONFIRMED PNR để cancel", flush=True)
        conn.close()
        return {}

    t_start = time.time()
    cancelled = 0
    for pnr in sample:
        cursor.execute("UPDATE pnr_records SET status='CANCELLED', updated_at=GETDATE() WHERE pnr_code=?", pnr)
        cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?,?)", pnr, "PNR_CANCELLED")
        cancelled += 1
    t_elapsed = time.time() - t_start
    conn.close()

    throughput = cancelled / t_elapsed if t_elapsed > 0 else 0
    print(f"  CANCELLED          : {cancelled}", flush=True)
    print(f"  Thời gian          : {t_elapsed:.2f}s", flush=True)
    print(f"  Throughput         : {throughput:.1f} cancel/s", flush=True)

    return {
        "scenario": "C_bulk_cancel",
        "total_cancelled": cancelled,
        "elapsed_sec": round(t_elapsed, 2),
        "throughput_per_sec": round(throughput, 1),
    }

# ── Scenario D: CDC Latency ───────────────────────────────────
def scenario_d():
    banner("SCENARIO D — CDC Latency (SQL INSERT → MinIO)")
    try:
        import boto3
        from botocore.client import Config
    except ImportError:
        print("  SKIP: boto3 chưa cài. pip install boto3", flush=True)
        return {}

    s3 = boto3.client(
        "s3", endpoint_url="http://localhost:9000",
        aws_access_key_id="minioadmin", aws_secret_access_key="minioadmin",
        config=Config(signature_version="s3v4"), region_name="us-east-1"
    )

    # Đo offset hiện tại trong MinIO
    def count_minio_objects(prefix="topics/FlightBookingCDC.dbo.pnr_records/"):
        try:
            paginator = s3.get_paginator("list_objects_v2")
            count = 0
            for page in paginator.paginate(Bucket="flight-booking-datalake", Prefix=prefix):
                count += sum(1 for _ in page.get("Contents", []))
            return count
        except Exception:
            return 0

    before_count = count_minio_objects()
    print(f"  MinIO files trước  : {before_count}", flush=True)

    # INSERT 1 PNR và ghi lại thời điểm
    pnr = rand_pnr("LAT")
    conn = get_conn()
    cursor = conn.cursor()
    t_insert = time.time()
    cursor.execute("INSERT INTO pnr_records (pnr_code, booking_channel, status) VALUES (?,?,?)", pnr, "Benchmark", "CONFIRMED")
    conn.close()
    print(f"  INSERT PNR={pnr} lúc {datetime.fromtimestamp(t_insert).strftime('%H:%M:%S.%f')[:-3]}", flush=True)
    print(f"  Chờ tối đa {CDC_LATENCY_WAIT}s để data xuất hiện trong MinIO...", flush=True)

    latency_sec = None
    for i in range(CDC_LATENCY_WAIT // 5):
        time.sleep(5)
        after_count = count_minio_objects()
        if after_count > before_count:
            latency_sec = time.time() - t_insert
            print(f"  ✅ Data đã xuất hiện trong MinIO sau {latency_sec:.1f}s", flush=True)
            print(f"     MinIO files: {before_count} → {after_count}", flush=True)
            break
        print(f"  [{(i+1)*5}s] MinIO files: {before_count} (chưa có thay đổi)...", flush=True)

    if latency_sec is None:
        print(f"  ⚠️  Chưa thấy data trong MinIO sau {CDC_LATENCY_WAIT}s", flush=True)
        print(f"     (flush.size=50, rotate.interval.ms=30000 → cần ≥50 events hoặc 30s)", flush=True)

    # Cleanup
    try:
        c = get_conn()
        cu = c.cursor()
        cu.execute("DELETE FROM pnr_records WHERE pnr_code=?", pnr)
        c.close()
    except Exception:
        pass

    return {
        "scenario": "D_cdc_latency",
        "pnr": pnr,
        "latency_sec": round(latency_sec, 2) if latency_sec else None,
        "minio_files_before": before_count,
        "note": f"flush.size=50, rotate.interval.ms=30000 (flush sau 50 events hoặc 30s)"
    }

# ── Scenario E: MinIO Write Throughput ───────────────────────
def scenario_e():
    banner("SCENARIO E — MinIO Write Throughput (từ CDC data)")
    try:
        import boto3
        from botocore.client import Config
        s3 = boto3.client(
            "s3", endpoint_url="http://localhost:9000",
            aws_access_key_id="minioadmin", aws_secret_access_key="minioadmin",
            config=Config(signature_version="s3v4"), region_name="us-east-1"
        )
        paginator = s3.get_paginator("list_objects_v2")
        total_files = 0
        total_bytes = 0
        table_stats = {}
        for table in ["pnr_records","passengers","flight_segments","tickets","payments","booking_events"]:
            prefix = f"topics/FlightBookingCDC.dbo.{table}/"
            fc, fb = 0, 0
            for page in paginator.paginate(Bucket="flight-booking-datalake", Prefix=prefix):
                for obj in page.get("Contents", []):
                    fc += 1
                    fb += obj.get("Size", 0)
            table_stats[table] = {"files": fc, "bytes": fb}
            total_files += fc
            total_bytes += fb

        print(f"\n  {'Table':<28} {'Files':>8} {'Size':>12}", flush=True)
        print(f"  {'-'*50}", flush=True)
        for t, s in table_stats.items():
            size_kb = s["bytes"] / 1024
            print(f"  {t:<28} {s['files']:>8,} {size_kb:>10.1f} KB", flush=True)
        print(f"  {'-'*50}", flush=True)
        print(f"  {'TOTAL':<28} {total_files:>8,} {total_bytes/1024:.1f} KB", flush=True)

        return {
            "scenario": "E_minio_throughput",
            "total_files": total_files,
            "total_bytes": total_bytes,
            "table_stats": table_stats,
        }
    except Exception as e:
        print(f"  SKIP: {e}", flush=True)
        return {}

# ── Main ──────────────────────────────────────────────────────
if __name__ == "__main__":
    banner("CDC PIPELINE BENCHMARK — FlightBooking PNR")
    print(f"  Thời gian bắt đầu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", flush=True)
    print(f"  Threads: {THREADS} | PNR/thread: {PNRS_PER_THREAD} | Total: {THREADS*PNRS_PER_THREAD}", flush=True)

    results = []

    # A: Bulk insert
    pnr_list, res_a = scenario_a()
    results.append(res_a)

    # B: Bulk update
    _, res_b = scenario_b(pnr_list)
    if res_b:
        results.append(res_b)

    # C: Bulk cancel
    res_c = scenario_c(pnr_list)
    if res_c:
        results.append(res_c)

    # D: CDC latency
    res_d = scenario_d()
    if res_d:
        results.append(res_d)

    # E: MinIO throughput
    res_e = scenario_e()
    if res_e:
        results.append(res_e)

    # Cleanup
    banner("CLEANUP — Xóa PNR benchmark")
    cleanup_bench_pnrs(pnr_list)
    print(f"  Đã xóa {len(pnr_list)} PNR test", flush=True)

    # Save results
    out_path = os.path.join(ROOT_DIR, "benchmark_results.json")
    report = {
        "timestamp": datetime.now().isoformat(),
        "config": {
            "threads": THREADS,
            "pnrs_per_thread": PNRS_PER_THREAD,
            "total_pnrs": THREADS * PNRS_PER_THREAD,
        },
        "results": results
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\n  📄 Kết quả lưu tại: {out_path}", flush=True)

    # Summary
    banner("TÓM TẮT BENCHMARK")
    for r in results:
        s = r.get("scenario", "?")
        if "throughput_pnr_per_sec" in r:
            print(f"  [{s}] {r['total_pnrs']} PNRs in {r['elapsed_sec']}s → {r['throughput_pnr_per_sec']} PNR/s", flush=True)
        elif "throughput_per_sec" in r:
            print(f"  [{s}] {r.get('total_updates') or r.get('total_cancelled')} ops in {r['elapsed_sec']}s → {r['throughput_per_sec']} ops/s", flush=True)
        elif "latency_sec" in r:
            lat = r['latency_sec']
            print(f"  [{s}] CDC Latency = {lat}s" if lat else f"  [{s}] CDC Latency = timeout", flush=True)
        elif "total_files" in r:
            print(f"  [{s}] {r['total_files']} files, {r['total_bytes']//1024} KB in MinIO", flush=True)

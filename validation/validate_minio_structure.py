"""
validate_minio_structure.py — Kiểm tra cấu trúc partition và sample records trên MinIO.

Liệt kê:
  - Tất cả prefixes (year/month/day/hour) cho từng bảng
  - Số files JSON và Parquet
  - 3 sample records đầu tiên từ mỗi bảng
"""

import sys
import json

try:
    import boto3
    from botocore.client import Config
    from botocore.exceptions import ClientError
except ImportError:
    print("[ERROR] pip install boto3")
    sys.exit(1)

# ── Config ──────────────────────────────────────────────────
MINIO_ENDPOINT  = "http://localhost:9000"
MINIO_ACCESS    = "minioadmin"
MINIO_SECRET    = "minioadmin"
BUCKET          = "flight-booking-datalake"
TABLES          = [
    'pnr_records', 'passengers', 'flight_segments',
    'tickets', 'payments', 'booking_events'
]

def get_s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def list_partitions(s3, prefix):
    """Trả về dict {partition_path: file_count}"""
    partitions = {}
    try:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                # Lấy phần partition path (bỏ prefix và filename)
                rel = key[len(prefix):]
                parts = rel.split("/")
                if len(parts) > 1:
                    part_key = "/".join(parts[:-1])
                else:
                    part_key = "(root)"
                partitions[part_key] = partitions.get(part_key, 0) + 1
    except ClientError:
        pass
    return partitions


def read_sample(s3, key, n=3):
    """Đọc n records đầu từ một file JSON."""
    records = []
    try:
        resp = s3.get_object(Bucket=BUCKET, Key=key)
        raw  = resp["Body"].read().decode("utf-8")
        for line in raw.strip().split("\n"):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                records.append(rec)
                if len(records) >= n:
                    break
            except Exception:
                pass
    except Exception:
        pass
    return records


def get_first_file(s3, prefix):
    try:
        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=5)
        for obj in resp.get("Contents", []):
            if obj["Key"].endswith(".json"):
                return obj["Key"]
    except Exception:
        pass
    return None


def main():
    print("=" * 70)
    print("  MinIO STRUCTURE VALIDATION")
    print(f"  Bucket: {BUCKET}")
    print("=" * 70)

    s3 = get_s3()

    # Kiểm tra bucket
    try:
        s3.head_bucket(Bucket=BUCKET)
        print(f"\n✅ Bucket '{BUCKET}' tồn tại và accessible\n")
    except ClientError as e:
        print(f"\n❌ Bucket '{BUCKET}' không tồn tại: {e}")
        sys.exit(1)

    # ── Kiểm tra cả 2 format directories ─────────────────────
    for fmt_dir, fmt_ext in [("topics", ".json"), ("topics-parquet", ".parquet")]:
        print(f"\n{'━'*70}")
        print(f"  📂 /{fmt_dir}/  ({fmt_ext.upper()} format)")
        print(f"{'━'*70}")

        total_files = 0
        for table in TABLES:
            prefix = f"{fmt_dir}/FlightBookingCDC.dbo.{table}/"
            partitions = list_partitions(s3, prefix)

            if not partitions:
                print(f"  ⚠️  {table:<28} — không có dữ liệu")
                continue

            file_count = sum(partitions.values())
            total_files += file_count
            print(f"\n  📋 {table}  ({file_count} files, {len(partitions)} partitions)")

            # Hiển thị partitions
            for part, cnt in sorted(partitions.items())[-5:]:  # 5 gần nhất
                print(f"       └─ {part:<40} {cnt} file(s)")

            # Sample records (chỉ JSON)
            if fmt_ext == ".json":
                first_file = get_first_file(s3, prefix)
                if first_file:
                    samples = read_sample(s3, first_file, n=2)
                    if samples:
                        print(f"       Sample records từ {first_file.split('/')[-1]}:")
                        for i, rec in enumerate(samples, 1):
                            # Hiển thị gọn
                            display = {k: v for k, v in rec.items()
                                       if k not in ('passport_number', 'special_services')}
                            print(f"         [{i}] {json.dumps(display, ensure_ascii=False)[:120]}...")

        print(f"\n  📊 Tổng cộng {total_files} files trong /{fmt_dir}/")

    # ── Summary ───────────────────────────────────────────────
    print("\n" + "=" * 70)
    print("  MinIO Structure Validation Complete")
    print("=" * 70)


if __name__ == "__main__":
    main()

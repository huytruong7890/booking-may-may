"""
clear_minio.py — Xóa toàn bộ objects trong MinIO bucket datalake.
Dùng khi cần reset pipeline hoàn toàn.
"""
import boto3
from botocore.client import Config

MINIO_ENDPOINT   = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET           = "flight-booking-datalake"          # bucket đúng tên

PREFIXES = ["topics/", "topics-parquet/"]              # xóa cả 2 format


def clear_minio_bucket():
    print(f"Connecting to MinIO at {MINIO_ENDPOINT} ...")
    s3 = boto3.resource(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    bucket = s3.Bucket(BUCKET)

    # Kiểm tra bucket tồn tại
    try:
        s3.meta.client.head_bucket(Bucket=BUCKET)
    except Exception:
        print(f"[WARN] Bucket '{BUCKET}' không tồn tại hoặc không kết nối được.")
        return

    total_deleted = 0
    for prefix in PREFIXES:
        objects = list(bucket.objects.filter(Prefix=prefix))
        if not objects:
            print(f"  [INFO] Prefix '{prefix}' rỗng, bỏ qua.")
            continue
        print(f"  Đang xóa {len(objects):,} objects trong '{prefix}' ...")
        delete_keys = [{"Key": obj.key} for obj in objects]
        # Batch delete (tối đa 1000/lần)
        for i in range(0, len(delete_keys), 1000):
            bucket.delete_objects(Delete={"Objects": delete_keys[i:i+1000]})
        total_deleted += len(objects)
        print(f"  ✓ Đã xóa {len(objects):,} objects trong '{prefix}'")

    print(f"\n✅ Hoàn tất! Đã xóa tổng cộng {total_deleted:,} objects trong bucket '{BUCKET}'.")


if __name__ == "__main__":
    confirm = input(f"⚠️  Bạn có chắc muốn xóa TOÀN BỘ dữ liệu trong bucket '{BUCKET}'? [yes/N]: ")
    if confirm.strip().lower() == "yes":
        clear_minio_bucket()
    else:
        print("Hủy bỏ.")

import os
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, window

import sys
import io

if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

def main():
    parser = argparse.ArgumentParser(description="PySpark Analytics for CDC Data Lake")
    parser.add_argument("--minio-endpoint", default="http://localhost:9000", help="MinIO Endpoint URL")
    parser.add_argument("--access-key", default="minioadmin", help="MinIO Access Key")
    parser.add_argument("--secret-key", default="minioadmin", help="MinIO Secret Key")
    parser.add_argument("--bucket", default="flight-booking-datalake", help="MinIO Bucket Name")
    args = parser.parse_args()

    print("Khởi tạo SparkSession với Hadoop AWS...")
    
    # Khởi tạo Spark Session với cấu hình AWS S3/MinIO
    spark = SparkSession.builder \
        .appName("FlightBooking_CDC_Analytics") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
        .config("spark.hadoop.fs.s3a.endpoint", args.minio_endpoint) \
        .config("spark.hadoop.fs.s3a.access.key", args.access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", args.secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("\n--- 1. Đọc dữ liệu PNR (Parquet) từ Data Lake ---")
    pnr_path = f"s3a://{args.bucket}/topics-parquet/FlightBookingCDC.dbo.pnr_records/"
    
    try:
        # Load parquet files, partition discovery is automatic based on year/month/day/hour folder structure
        df_pnr = spark.read.parquet(pnr_path)
        
        print("\nSchema PNR Records:")
        df_pnr.printSchema()
        
        print("\nTổng số lượng PNR đã ghi nhận (bao gồm cả update/delete):", df_pnr.count())
        
        # Phân tích theo loại thao tác CDC (__op)
        print("\nSố lượng sự kiện theo loại thao tác CDC:")
        df_pnr.groupBy("__op").count().show()
        
        # Đếm số lượng booking theo trạng thái cuối cùng (cần deduplicate bằng ID và timestamp)
        print("\nTrạng thái Booking mới nhất:")
        # Lấy bản ghi mới nhất cho mỗi PNR
        df_latest = df_pnr.sort(col("__ts_ms").desc()).dropDuplicates(["pnr_code"])
        df_latest.groupBy("status").count().show()

    except Exception as e:
        print(f"Lỗi khi đọc dữ liệu PNR: {e}")
        print("Vui lòng đảm bảo connector Parquet đã tạo dữ liệu trong bucket MinIO.")

    print("\n--- 2. Phân tích Dữ liệu Vé (Tickets) ---")
    tickets_path = f"s3a://{args.bucket}/topics-parquet/FlightBookingCDC.dbo.tickets/"
    try:
        df_tickets = spark.read.parquet(tickets_path)
        # Chỉ tính những vé được thêm mới (op = c hoặc r)
        df_new_tickets = df_tickets.filter(col("__op").isin("c", "r"))
        print("\nPhân bổ Hạng vé (Fare Class):")
        df_new_tickets.groupBy("fare_class").count().orderBy("count", ascending=False).show()
    except Exception as e:
        print(f"Lỗi khi đọc dữ liệu Tickets: {e}")

    print("\nHoàn tất truy vấn Spark!")
    spark.stop()

if __name__ == "__main__":
    main()

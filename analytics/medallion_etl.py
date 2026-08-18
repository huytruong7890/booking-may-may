import os
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, to_date

import sys
import io
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

def main():
    parser = argparse.ArgumentParser(description="Medallion ETL for CDC Data using Iceberg")
    parser.add_argument("--minio-endpoint", default="http://localhost:9000", help="MinIO Endpoint URL")
    parser.add_argument("--access-key", default="minioadmin", help="MinIO Access Key")
    parser.add_argument("--secret-key", default="minioadmin", help="MinIO Secret Key")
    parser.add_argument("--bucket", default="flight-booking-datalake", help="MinIO Bucket Name")
    args = parser.parse_args()

    print("Khởi tạo SparkSession với cấu hình Apache Iceberg và MinIO...")
    
    packages = [
        "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.3.1",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262"
    ]

    spark = SparkSession.builder \
        .appName("FlightBooking_Medallion_Iceberg_ETL") \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.hadoop.fs.s3a.endpoint", args.minio_endpoint) \
        .config("spark.hadoop.fs.s3a.access.key", args.access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", args.secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.my_catalog", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.my_catalog.type", "hadoop") \
        .config("spark.sql.catalog.my_catalog.warehouse", f"s3a://{args.bucket}/") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # Các bảng cần xử lý
    tables = ["pnr_records", "passengers", "flight_segments"]

    for table in tables:
        print(f"\n--- Đang xử lý bảng: {table} ---")
        raw_path = f"s3a://{args.bucket}/topics-parquet/FlightBookingCDC.dbo.{table}/"
        
        try:
            # 1. Đọc dữ liệu Raw từ Kafka Connect (Parquet)
            df_raw = spark.read.parquet(raw_path)
            
            # 2. Xây dựng lớp BRONZE (Raw Ingestion vào Iceberg)
            # Dữ liệu Raw đã được Debezium SMT (ExtractNewRecordState) unwrap.
            # Nghĩa là các cột dữ liệu (như pnr_code) đã nằm ở cấp root cùng với __op, __ts_ms, __deleted
            
            df_bronze = df_raw.withColumn("event_date", to_date(from_unixtime(col("__ts_ms") / 1000))) \
                              .withColumn("event_type", col("__op"))
            
            # Bỏ các cột metadata hệ thống không cần thiết nếu có, hoặc giữ nguyên tất cả
            # Vì không còn cấu trúc 'after', ta chọn toàn bộ cột bằng '*'
            df_bronze_clean = df_bronze.drop("__table", "__source_ts_ms")
            
            bronze_table = f"my_catalog.bronze.{table}"
            print(f"-> Ghi lớp Bronze: {bronze_table}")
            df_bronze_clean.write \
                .format("iceberg") \
                .mode("overwrite") \
                .partitionBy("event_date", "event_type") \
                .saveAsTable(bronze_table)
                
            # 3. Xây dựng lớp SILVER (Cleansed & Deduplicated)
            print(f"-> Ghi lớp Silver: my_catalog.silver.{table}_clean")
            
            # Xác định khóa chính (Primary Key)
            pk_col = "pnr_code"
            if table == "passengers":
                pk_col = "passenger_id"
            elif table == "flight_segments":
                pk_col = "segment_id"
                
            # Loại bỏ record xóa và dropDuplicates
            df_silver = df_bronze_clean.filter(col(pk_col).isNotNull()) \
                                       .orderBy(col(pk_col), col("__ts_ms").desc()) \
                                       .dropDuplicates([pk_col]) \
                                       .filter(col("event_type") != "d") \
                                       .drop("__ts_ms", "event_type")
            
            df_silver.write \
                .format("iceberg") \
                .mode("overwrite") \
                .saveAsTable(f"my_catalog.silver.{table}_clean")
                
        except Exception as e:
            print(f"Lỗi khi xử lý {table}: {e}")

    # 4. Xây dựng lớp GOLD (Aggregated for Dashboarding)
    print("\n--- Xây dựng lớp GOLD ---")
    try:
        df_pnr_silver = spark.table("my_catalog.silver.pnr_records_clean")
        
        df_gold = df_pnr_silver.groupBy("event_date", "status") \
                               .count() \
                               .withColumnRenamed("count", "total_bookings") \
                               .orderBy("event_date", ascending=False)
        
        gold_table = "my_catalog.gold.revenue_dashboard"
        print(f"-> Ghi lớp Gold: {gold_table}")
        df_gold.write \
            .format("iceberg") \
            .mode("overwrite") \
            .saveAsTable(gold_table)
            
    except Exception as e:
        print(f"Lỗi khi xử lý lớp Gold: {e}")

    print("\nQuá trình ETL Medallion hoàn tất!")
    spark.stop()

if __name__ == "__main__":
    main()

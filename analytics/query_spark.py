from pyspark.sql import SparkSession

def main():
    # Initialize Spark Session with Hadoop AWS/S3 dependencies
    spark = SparkSession.builder \
        .appName("CDC_FlightBooking_Analytics") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.sql.caseSensitive", "false") \
        .getOrCreate()
    
    try:
        # Read booking_events from MinIO
        print("\n--- Reading booking_events from MinIO S3 ---")
        events_df = spark.read.json("s3a://datalake/topics/pnrdb.FlightBooking.dbo.booking_events/*/*/*/*")
        
        # Display Schema
        print("\nSchema of booking_events:")
        events_df.printSchema()
        
        # Run a simple aggregation: Count by Event Type
        print("\nEvent Count by Type:")
        events_df.createOrReplaceTempView("events")
        # In Debezium output, actual data is in the "payload.after" object, wait, we are using S3 Sink which strips payload if schemas.enable=false
        # If schemas.enable=false, the json is just the flat message. 
        spark.sql("""
            SELECT event_type, COUNT(*) as total_events
            FROM events
            GROUP BY event_type
            ORDER BY total_events DESC
        """).show()
        
        # Read Payments from MinIO
        print("\n--- Reading payments from MinIO S3 ---")
        payments_df = spark.read.json("s3a://datalake/topics/pnrdb.FlightBooking.dbo.payments/*/*/*/*")
        payments_df.createOrReplaceTempView("payments")
        spark.sql("""
            SELECT payment_method, SUM(amount) as total_revenue
            FROM payments
            GROUP BY payment_method
            ORDER BY total_revenue DESC
        """).show()
    except Exception as e:
        print(f"Error querying data: {e}. Ensure that there is data in the S3 bucket.")
    finally:
        spark.stop()

if __name__ == '__main__':
    main()

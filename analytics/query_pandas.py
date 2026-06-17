import pandas as pd
from minio import Minio
import json
import io

def main():
    print("--- CDC FlightBooking Analytics (Pandas/MinIO) ---")
    
    # Initialize MinIO client
    client = Minio(
        "localhost:9000",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False
    )
    
    bucket_name = "datalake"
    
    def load_data(topic_name):
        prefix = f"topics/{topic_name}/"
        objects = client.list_objects(bucket_name, prefix=prefix, recursive=True)
        
        all_records = []
        for obj in objects:
            response = client.get_object(bucket_name, obj.object_name)
            # Kafka Connect S3 Sink saves data as line-delimited JSON
            for line in response.data.decode('utf-8').split('\n'):
                if line.strip():
                    all_records.append(json.loads(line))
            response.close()
            response.release_conn()
        return pd.DataFrame(all_records)

    try:
        # Read booking_events
        print("\n--- Reading booking_events from MinIO S3 ---")
        events_df = load_data("pnrdb.FlightBooking.dbo.booking_events")
        if not events_df.empty:
            print("\nEvent Count by Type:")
            print(events_df.groupby("event_type").size().reset_index(name='total_events').sort_values('total_events', ascending=False).to_string(index=False))
        else:
            print("No booking events found.")

        # Read payments
        print("\n--- Reading payments from MinIO S3 ---")
        payments_df = load_data("pnrdb.FlightBooking.dbo.payments")
        if not payments_df.empty:
            print("\nTotal Revenue by Payment Method:")
            print(payments_df.groupby("payment_method")["amount"].sum().reset_index(name='total_revenue').sort_values('total_revenue', ascending=False).to_string(index=False))
        else:
            print("No payments found.")
            
    except Exception as e:
        print(f"Error querying data: {e}")

if __name__ == '__main__':
    main()

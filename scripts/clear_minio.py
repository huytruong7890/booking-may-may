import boto3

def clear_minio_bucket():
    print("Connecting to MinIO...")
    s3 = boto3.resource('s3',
        endpoint_url='http://localhost:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin',
        region_name='us-east-1'
    )
    bucket = s3.Bucket('datalake')
    print("Deleting all objects in 'datalake' bucket...")
    bucket.objects.all().delete()
    print("Bucket is now empty!")

if __name__ == "__main__":
    clear_minio_bucket()

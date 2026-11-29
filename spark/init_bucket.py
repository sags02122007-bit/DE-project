"""Create the course bucket without requiring a separately distributed mc binary."""
import os
import time
import boto3
from botocore.exceptions import BotoCoreError, ClientError
client = boto3.client('s3', endpoint_url=os.getenv('S3_ENDPOINT','http://minio:9000'),
    aws_access_key_id=os.getenv('S3_ACCESS_KEY','minioadmin'),
    aws_secret_access_key=os.getenv('S3_SECRET_KEY','minioadmin'), region_name='us-east-1')
bucket = os.getenv('S3_BUCKET','de-course')
for attempt in range(60):
    try:
        client.create_bucket(Bucket=bucket)
        print(f'Bucket {bucket} ready', flush=True)
        break
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('BucketAlreadyOwnedByYou','BucketAlreadyExists'):
            client.head_bucket(Bucket=bucket)
            break
        raise
    except BotoCoreError:
        if attempt == 59:
            raise
        time.sleep(2)

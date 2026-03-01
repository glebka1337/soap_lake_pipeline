import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import io
import uuid
import logging
from datetime import datetime

logger = logging.getLogger('s3_uploader')

class S3Uploader:
    def __init__(self, endpoint_url, access_key, secret_key, bucket_name):
        self.s3 = boto3.client(
            's3',
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key
        )
        self.bucket_name = bucket_name

    def upload_parquet_batch(self, valid_events: list):
        if not valid_events:
            return
            
        now = datetime.utcnow()
        key = f"events/year={now.year}/month={now.month:02d}/day={now.day:02d}/hour={now.hour:02d}/batch_{uuid.uuid4()}.parquet"
        
        # Convert dictionary to PyArrow Table
        table = pa.Table.from_pylist(valid_events)
        
        # Save Parquet to in-memory buffer
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        buffer.seek(0)
        
        # Upload to MinIO (S3) Sync
        try:
            self.s3.put_object(
                Bucket=self.bucket_name,
                Key=key,
                Body=buffer.getvalue()
            )
            logger.info(f"Parquet batch ({len(valid_events)} events) safely uploaded to s3://{self.bucket_name}/{key}")
        except Exception as e:
            logger.error(f"Failed to upload Parquet to S3: {e}")
            raise # Let exception bubble up to avoid committing Kafka offset

    def upload_dlq(self, raw_message: bytes):
        now = datetime.utcnow()
        key = f"corrupted/year={now.year}/month={now.month:02d}/day={now.day:02d}/corrupted_{uuid.uuid4()}.txt"
        
        try:
            self.s3.put_object(
                Bucket=self.bucket_name,
                Key=key,
                Body=raw_message
            )
            logger.warning(f"Corrupted message persisted to DLQ at s3://{self.bucket_name}/{key}")
        except Exception as e:
            logger.error(f"Failed to upload DLQ message to S3: {e}")
            raise

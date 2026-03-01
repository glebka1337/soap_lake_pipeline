import os

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "raw_events")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "tyler_durden")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "project_mayhem_1999")
BUCKET_NAME = os.getenv("S3_BUCKET", "raw-events")

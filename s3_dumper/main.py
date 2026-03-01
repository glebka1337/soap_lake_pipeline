import time
import json
import signal
import logging
import sys
from confluent_kafka import Consumer, KafkaError, KafkaException
from config import KAFKA_BROKER, KAFKA_TOPIC, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, BUCKET_NAME
from s3_uploader import S3Uploader

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('s3_dumper_main')

running = True

def signal_handler(sig, frame):
    """Graceful shutdown flag setter."""
    global running
    logger.info("Termination signal received. Initiating graceful shutdown...")
    running = False

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

def main():
    logger.info("Initializing Soap Lake Pipeline S3 Dumper...")
    
    # Init S3 client
    uploader = S3Uploader(
        endpoint_url=MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        bucket_name=BUCKET_NAME
    )
    
    # Init Kafka Consumer
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'mayhem_s3_dumpers',
        'enable.auto.commit': False, # Manual commit is required!
        'auto.offset.reset': 'earliest'
    }
    
    try:
        consumer = Consumer(conf)
        consumer.subscribe([KAFKA_TOPIC])
        logger.info(f"Subscribed to topic '{KAFKA_TOPIC}' on {KAFKA_BROKER}. group.id=mayhem_s3_dumpers")
    except Exception as e:
        logger.error(f"Failed to initialize Kafka consumer: {e}")
        sys.exit(1)
        
    messages_buffer = []
    last_flush_time = time.time()
    
    def process_and_flush():
        nonlocal messages_buffer, last_flush_time
        if not messages_buffer:
            return
            
        logger.info(f"Attempting to flush batch of {len(messages_buffer)} valid messages...")
        uploader.upload_parquet_batch(messages_buffer)
        
        # SYNC COMMIT ONLY AFTER SUCCESSFUL S3 PUT
        consumer.commit(asynchronous=False)
        logger.info("Kafka offsets committed successfully.")
        
        messages_buffer.clear()
        last_flush_time = time.time()

    try:
        while running:
            # Poll with timeout so we evaluate conditions often
            msg = consumer.poll(timeout=1.0)
            
            # Flush conditions checked regularly
            current_time = time.time()
            if current_time - last_flush_time >= 60 and len(messages_buffer) > 0:
                logger.info("Time limit reached (60 seconds). Forcing flush.")
                process_and_flush()
                
            if msg is None:
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logger.error(f"Kafka error encountered: {msg.error()}")
                    raise KafkaException(msg.error())
                    
            raw_value = msg.value()
            try:
                # DLQ Trap
                event = json.loads(raw_value.decode('utf-8'))
                messages_buffer.append(event)
            except Exception as e:
                logger.warning(f"Failed to decode message, sending to DLQ. Error: {e}")
                uploader.upload_dlq(raw_value)
                # Note: We do not abort the loop on corrupted messages.
                
            # Batch size flush condition
            if len(messages_buffer) >= 500:
                logger.info("Batch size reached (500 events). Forcing flush.")
                process_and_flush()
                
    except Exception as e:
        logger.critical(f"Critical exception occurred inside the consumer loop: {e}")
    finally:
        logger.info("Pre-shutdown routine: flushing remaining messages from buffer.")
        try:
            process_and_flush()
        except Exception as e:
            logger.error(f"Failed to flush remaining messages gracefully: {e}")
            
        logger.info("Closing Kafka consumer connection...")
        consumer.close()
        logger.info("And now, his watch is ended.")

if __name__ == "__main__":
    main()

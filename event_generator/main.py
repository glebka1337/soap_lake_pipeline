import uuid
import random
import json
import os
import time
import logging
from datetime import timedelta
from faker import Faker
from confluent_kafka import Producer
from constants import ITEMS, PLATFORMS, TRAFFIC_SOURCES

def generate_session_events(fake: Faker):
    """
    Generates a sequence of events for a single session based on a sales funnel (State Machine).
    - 40% add_to_cart
    - Of those, 50% checkout
    - Of those, 80% purchase
    """
    events = []
    
    session_id = str(uuid.uuid4())

    # 20% sessions are anonymous
    is_anonymous = random.random() < 0.20
    user_id = None if is_anonymous else str(uuid.uuid4())
    
    # Base attributes of the session
    platform = random.choice(PLATFORMS)
    traffic_source = random.choice(TRAFFIC_SOURCES)
    
    # Item the user interacts with
    item_id = random.choice(list(ITEMS.keys()))
    item_price = ITEMS[item_id]["price"]
    
    # Session start time (random date within the last 30 days)
    current_time = fake.date_time_between(start_date="-30d", end_date="now")
    
    # Determine the quantity of soap to buy (1 to 5)
    quantity = random.choices([1, 2, 3, 4, 5], weights=[60, 20, 10, 5, 5])[0]
    
    def create_event(event_type: str) -> dict:
        event_quantity = quantity if event_type in ["add_to_cart", "remove_from_cart", "checkout", "checkout_abandoned", "purchase"] else None
        
        return {
            "event_id": str(uuid.uuid4()),
            "timestamp": current_time.isoformat() + "Z", # ISO 8601
            "session_id": session_id,
            "user_id": user_id,
            "event_type": event_type,
            "platform": platform,
            "traffic_source": traffic_source,
            "item_id": item_id,
            "quantity": event_quantity,
            "price": item_price,
            "total_value": round(item_price * event_quantity, 2) if event_quantity else None
        }

    # State 1: page_view (occurs always if the session started)
    events.append(create_event("page_view"))
    
    # State 2: add_to_cart (40% conversion from page_view)
    if random.random() <= 0.40:
        # Delay between view and add to cart: 10 seconds - 5 minutes
        current_time += timedelta(seconds=random.randint(10, 300))
        events.append(create_event("add_to_cart"))
        
        # Explicit drop-off logic: user changes their mind and removes item from cart
        if random.random() <= 0.10:
            current_time += timedelta(seconds=random.randint(10, 60))
            events.append(create_event("remove_from_cart"))
            return events # Funnel ends here (explicit abandon)
        
        # State 3: checkout (50% conversion from add_to_cart)
        if random.random() <= 0.50:
            # Delay to checkout: 5 - 120 seconds
            current_time += timedelta(seconds=random.randint(5, 120))
            events.append(create_event("checkout"))
            
            # Explicit drop-off logic during checkout (dropout before purchase)
            if random.random() > 0.80:
                current_time += timedelta(seconds=random.randint(15, 60))
                events.append(create_event("checkout_abandoned"))
                return events # Funnel ends here
            
            # State 4: purchase (if didn't abandon checkout)
            # Delay for entering card data (possibly stolen for Project Mayhem): 20 - 180 seconds
            current_time += timedelta(seconds=random.randint(20, 180))
            events.append(create_event("purchase"))
                
    return events


if __name__ == '__main__':
    logging.basicConfig(
        level=logging.INFO, 
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    logger = logging.getLogger(__name__)

    fake = Faker()
    
    broker = os.getenv("KAFKA_BROKER", "localhost:9092") # in case of local development
    topic = os.getenv("KAFKA_TOPIC", "raw_events")
    
    logger.info("=========================================================")
    logger.info("Welcome to Paper Street Soap Co. Clickstream Generator.")
    logger.info("First rule: you don't talk about Clickstream Generator.")
    logger.info("=========================================================")
    logger.info(f"Connecting to Kafka broker at {broker}, topic: {topic}")
    
    conf = {
        'bootstrap.servers': broker,
        'client.id': 'soap_lake_generator'
    }
    
    producer = Producer(conf)
    
    def delivery_report(err, msg):
        """Called once for each message produced to indicate delivery result."""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            # We use DEBUG here so it doesn't flood the console, but the requirement said DEBUG or INFO.
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}]")
            
    try:
        while True:
            # Generate events for a single session
            session_events = generate_session_events(fake)
            
            for event in session_events:
                # Serialize to JSON and encode to utf-8
                event_bytes = json.dumps(event).encode('utf-8')
                producer.produce(topic, event_bytes, callback=delivery_report)
                
            # Serve delivery callback queue to avoid BufferError
            producer.poll(0)
            
            # Sleep between 0.5 and 3 seconds to simulate realistic traffic flow
            sleep_time = random.uniform(0.5, 3.0)
            logger.info(f"Sent {len(session_events)} events for session {session_events[0]['session_id']}. Sleeping for {sleep_time:.2f}s")
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt caught. Stopping generator...")
    finally:
        logger.info("Flushing remaining messages to Kafka. Please wait...")
        producer.flush()
        logger.info("Shutdown complete. The first rule is upheld.")

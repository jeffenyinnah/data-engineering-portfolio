import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker
import uuid

fake = Faker()

class ClickStreamProducer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='clickstream'):

        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None)

        self.topic = topic

        # Some e-commerce data
        self.event_types = ['page_view', 'search', 'add_to_cart', 'remove_from_cart',
                            'product_click', 'category_view', 'checkout_start']

        self.pages = [
            '/home', '/products', '/products/electronics', '/products/clothing',
            '/products/books', '/cart', '/checkout', '/search', '/profile',
            '/products/electronics/laptops', '/products/electronics/phones',
            '/products/clothing/men', '/products/clothing/women'
        ]

        self.products = [
            'PROD-001', 'PROD-002', 'PROD-003', 'PROD-004', 'PROD-005',
            'PROD-006', 'PROD-007', 'PROD-008', 'PROD-009', 'PROD-010'
        ]

        # Simulate realistic user sessions
        self.active_sessions = {}

    def generate_event(self):
        """Generate a realistic clickstream event"""

        # 70% chance to use existing session, 30% new session
        if random.random() < 0.7 and self.active_sessions:
            session_id = random.choice(list(self.active_sessions.keys()))
            user_id = self.active_sessions[session_id]
        else:
            session_id = f"session_{uuid.uuid4().hex[:16]}"
            user_id = f"user_{random.randint(1000, 9999)}"
            self.active_sessions[session_id] = user_id

            # Keep only last 50 sessions in memory
            if len(self.active_sessions) > 50:
                self.active_sessions.pop(list(self.active_sessions.keys())[0])

        event = {
            'event_id': str(uuid.uuid4()),
            'user_id': user_id,
            'session_id': session_id,
            'event_type': random.choice(self.event_types),
            'page_url': random.choice(self.pages),
            'product_id': random.choice(self.products) if random.random() > 0.3 else None,
            'timestamp': datetime.utcnow().isoformat(),
            'user_agent': fake.user_agent(),
            'ip_address': fake.ipv4(),
            'referrer': random.choice([None, 'google.com', 'facebook.com', 'direct'])
        }

        return event

    def produce_events(self, num_events=None, delay=0.1):
        """Produce events continuously or for a specific count"""
        print(f"🚀 Starting Clickstream Producer... Target: {num_events if num_events else 'continuous'}")

        count = 0
        try:
            while True:
                event = self.generate_event()

                # Send to Kafka
                future = self.producer.send(
                    self.topic,
                    key=event['session_id'],
                    value=event
                )

                # Wait for confirmation
                record_metadata = future.get(timeout=10)

                count += 1
                if count % 10 == 0:
                    print(f"✅ Sent {count} clickstream events | Last: {event['event_type']} by {event['user_id']}")

                if num_events and count >= num_events:
                    break

                time.sleep(delay)

        except KeyboardInterrupt:
            print(f"\n🛑 Stopped. Total events sent: {count}")
        finally:
            self.producer.flush()
            self.producer.close()

if __name__ == '__main__':
    producer = ClickStreamProducer()
    producer.produce_events(delay=0.1)
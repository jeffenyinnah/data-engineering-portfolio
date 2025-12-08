import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker
import uuid

fake = Faker()


class TransactionProducer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='transactions'):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None
        )
        self.topic = topic

        self.products = [
            {'id': 'PROD-001', 'name': 'Laptop Pro 15"', 'price': 1299.99},
            {'id': 'PROD-002', 'name': 'Wireless Mouse', 'price': 29.99},
            {'id': 'PROD-003', 'name': 'Mechanical Keyboard', 'price': 149.99},
            {'id': 'PROD-004', 'name': 'USB-C Hub', 'price': 79.99},
            {'id': 'PROD-005', 'name': '4K Monitor', 'price': 599.99},
            {'id': 'PROD-006', 'name': 'Laptop Bag', 'price': 49.99},
            {'id': 'PROD-007', 'name': 'Webcam HD', 'price': 89.99},
            {'id': 'PROD-008', 'name': 'Headphones', 'price': 199.99},
            {'id': 'PROD-009', 'name': 'Phone Stand', 'price': 19.99},
            {'id': 'PROD-010', 'name': 'Desk Lamp', 'price': 39.99}
        ]

        self.payment_methods = ['credit_card', 'debit_card', 'paypal', 'apple_pay', 'google_pay']

    def generate_transaction(self):
        """Generate a realistic transaction"""
        product = random.choice(self.products)
        quantity = random.randint(1, 5)

        transaction = {
            'transaction_id': f"TXN-{uuid.uuid4().hex[:12].upper()}",
            'user_id': f"user_{random.randint(1000, 9999)}",
            'session_id': f"session_{uuid.uuid4().hex[:16]}",
            'product_id': product['id'],
            'product_name': product['name'],
            'quantity': quantity,
            'price': product['price'],
            'total_amount': round(product['price'] * quantity, 2),
            'payment_method': random.choice(self.payment_methods),
            'timestamp': datetime.utcnow().isoformat(),
            'currency': 'USD',
            'status': random.choices(['completed', 'pending', 'failed'], weights=[0.9, 0.05, 0.05])[0]
        }

        return transaction

    def produce_transactions(self, num_transactions=None, delay=1.0):
        """Produce transactions continuously or for a specific count"""
        print(f"💳 Starting Transaction Producer... Target: {num_transactions if num_transactions else 'continuous'}")

        count = 0
        total_revenue = 0

        try:
            while True:
                transaction = self.generate_transaction()

                # Send to Kafka
                future = self.producer.send(
                    self.topic,
                    key=transaction['transaction_id'],
                    value=transaction
                )

                record_metadata = future.get(timeout=10)

                count += 1
                if transaction['status'] == 'completed':
                    total_revenue += transaction['total_amount']

                if count % 5 == 0:
                    print(
                        f"✅ Sent {count} transactions | Total Revenue: ${total_revenue:,.2f} | Last: {transaction['product_name']}")

                if num_transactions and count >= num_transactions:
                    break

                time.sleep(delay)

        except KeyboardInterrupt:
            print(f"\n🛑 Stopped. Total transactions: {count} | Revenue: ${total_revenue:,.2f}")
        finally:
            self.producer.flush()
            self.producer.close()


if __name__ == "__main__":
    producer = TransactionProducer()
    # Produce transactions every 1 second
    producer.produce_transactions(delay=1.0)
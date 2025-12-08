import json
import time
from datetime import datetime
import random
from kafka import KafkaProducer
import uuid

class InventoryProducer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='inventory'):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None,
        )
        self.topic = topic

        self.products = {
            'PROD-001': {'name': 'Laptop Pro 15"', 'current_stock': 150},
            'PROD-002': {'name': 'Wireless Mouse', 'current_stock': 500},
            'PROD-003': {'name': 'Mechanical Keyboard', 'current_stock': 200},
            'PROD-004': {'name': 'USB-C Hub', 'current_stock': 300},
            'PROD-005': {'name': '4K Monitor', 'current_stock': 100},
            'PROD-006': {'name': 'Laptop Bag', 'current_stock': 250},
            'PROD-007': {'name': 'Webcam HD', 'current_stock': 175},
            'PROD-008': {'name': 'Headphones', 'current_stock': 400},
            'PROD-009': {'name': 'Phone Stand', 'current_stock': 600},
            'PROD-010': {'name': 'Desk Lamp', 'current_stock': 350}
        }

        self.warehouses = ['WH-US-EAST', 'WH-US-WEST', 'WH-EU', 'WH-ASIA']

    def generate_inventory_update(self):
        """Generate inventory update (restocking or sales)"""
        product_id = random.choice(list(self.products.keys()))
        product = self.products[product_id]

        # 60% sales (negative), 40% restocking (positive)
        if random.random() < 0.6:
            quantity_change = -random.randint(1, 10)  # Sale
        else:
            quantity_change = random.randint(10, 100)  # Restock

        # Update stock
        product['current_stock'] = max(0, product['current_stock'] + quantity_change)

        update = {
            'update_id': str(uuid.uuid4()),
            'product_id': product_id,
            'product_name': product['name'],
            'quantity_change': quantity_change,
            'current_stock': product['current_stock'],
            'warehouse_id': random.choice(self.warehouses),
            'timestamp': datetime.utcnow().isoformat(),
            'update_type': 'restock' if quantity_change > 0 else 'sale'
        }

        return update

    def produce_updates(self, num_updates=None, delay=2.0):
        """Produce inventory updates continuously or for a specific count"""
        print(f"📦 Starting Inventory Producer... Target: {num_updates if num_updates else 'continuous'}")

        count = 0
        try:
            while True:
                update = self.generate_inventory_update()

                #send to kafka
                future = self.producer.send(
                    self.topic,
                    key=update['update_id'],
                    value=update
                )

                record_metadata = future.get(timeout=10)
                count += 1

                if count % 5 == 0:
                    print(f"✅ Sent {count} inventory updates | Last: {update['update_type']} - {update['product_name']} ({update['quantity_change']:+d})")

                if num_updates and count >= num_updates:
                    break

                time.sleep(delay)

        except KeyboardInterrupt:
            print(f"\n🛑 Stopped. Total updates sent: {count}")
        finally:
            self.producer.flush()
            self.producer.close()

if __name__ == '__main__':
    producer = InventoryProducer()
    producer.produce_updates(delay=2.0)
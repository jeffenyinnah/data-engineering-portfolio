import json
from kafka import KafkaConsumer

def test_consume(topic='clickstream'):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        enable_auto_commit=True,
        group_id='test-consumer-group',
    )

    print(f"📡 Consuming from {topic}...")
    count = 0

    try:
        for message in consumer:
            count += 1
            print(f"\n--- Message {count} ---")
            print(json.dumps(message.value, indent=2))

            if count >= 5:
                break
    except KeyboardInterrupt:
        print("\n🛑 Stopped")
    finally:
        consumer.close()

if __name__ == '__main__':
    import sys
    topic = sys.argv[1] if len(sys.argv) > 1 else 'clickstream'
    test_consume(topic)

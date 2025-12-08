import os
from dotenv import load_dotenv

load_dotenv()


class KafkaConfig:
    BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    TOPIC_CLICKSTREAM = os.getenv('KAFKA_TOPIC_CLICKSTREAM', 'clickstream')
    TOPIC_TRANSACTIONS = os.getenv('KAFKA_TOPIC_TRANSACTIONS', 'transactions')
    TOPIC_INVENTORY = os.getenv('KAFKA_TOPIC_INVENTORY', 'inventory')

    # Producer configs
    PRODUCER_CONFIG = {
        'bootstrap_servers': BOOTSTRAP_SERVERS,
        'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
        'key_serializer': lambda v: v.encode('utf-8') if v else None,
        'acks': 'all',  # Wait for all replicas
        'retries': 3,
        'max_in_flight_requests_per_connection': 1
    }


import json
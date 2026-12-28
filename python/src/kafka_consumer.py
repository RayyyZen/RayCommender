import json
from kafka import KafkaConsumer


def create_consumer(bootstrap_servers):
    return KafkaConsumer(
        "predictions", "summaries", "alerts",
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest"
    )
import json
import time

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka import KafkaProducer


def create_topics(topic_names, bootstrap_servers, partitions=3, replication_factor=1):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)

    try:
        # All our topics, without the internal topics of Kafka (e.g. __consumer_offsets) that can not be deleted
        topics = [name for name in admin.list_topics() if not name.startswith("__")]

        if topics:
            admin.delete_topics(topics, timeout_ms=30000)

            # The deletion finishes in the background: waits until the topics have disappeared
            while any(name in admin.list_topics() for name in topics):
                time.sleep(1)

        # num_partitions: Splits the topic into independent partitions, allowing multiple consumers to process messages in parallel. Ordering is guaranteed only within a partition.
        # replication_factor: Number of copies of each partition across different brokers. Provides fault tolerance if a broker fails. Here we only have one broker (instance of Kafka) so we do not have replicas.
        new_topics = [NewTopic(name=name, num_partitions=partitions, replication_factor=replication_factor) for name in topic_names]
        admin.create_topics(new_topics, timeout_ms=30000)

    finally:
        admin.close()


def create_producer(bootstrap_servers):
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        # Waits for the leader broker and the replicas to confirm the write
        acks="all"
    )


def send_sessions(producer, topic_name, sessions):
    futures = []

    for session in sessions:
        future = producer.send(
            topic_name,
            key=str(session["session"]).encode("utf-8"),
            # Transforms the python dictionary into JSON format then encode it in bytes as Kafka expects
            value=json.dumps(session).encode("utf-8")
        )
        futures.append(future)

    # Waits for the sessions to be sent
    for future in futures:
        future.get(timeout=10)
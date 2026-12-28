import os
import json
import psycopg

from src.kafka_consumer import create_consumer
from src.database import create_tables, insert


def main():

    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    POSTGRES = {
        "host": os.environ["POSTGRES_HOST"],
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }

    consumer = create_consumer(bootstrap_servers)

    try:
        with psycopg.connect(**POSTGRES) as conn:
            create_tables(conn)
            # Blocks and waits for new messages
            for message in consumer:
                with conn.cursor() as cur:
                    # Decodes the bytes into text, then parses the JSON into a dictionary
                    insert(cur, message.topic, json.loads(message.value.decode("utf-8")))

                    if message.topic != "predictions":
                        print(f"inserted 1 message from {message.topic}")
                # The rows are saved in Postgres
                conn.commit()

    finally:
        consumer.close()

if __name__ == "__main__":
    main()
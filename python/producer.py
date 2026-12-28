import os
import json
import time
import random
import argparse

from src.data_processing import check_producer_arguments
from src.kafka_producer import create_producer, send_sessions


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--min-sessions", type=int, default=1)
    parser.add_argument("--max-sessions", type=int, default=5)
    parser.add_argument("--min-sleep", type=int, default=1)
    parser.add_argument("--max-sleep", type=int, default=60)

    args = parser.parse_args()

    check_producer_arguments(args)

    with open("data/stream/stream.jsonl") as file:
        stream_sessions = [json.loads(line) for line in file]

    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic_name  = "sessions"
    
    producer = create_producer(bootstrap_servers)

    try:
        while len(stream_sessions) > 0:
            number_of_sessions = min(random.randint(args.min_sessions, args.max_sessions), len(stream_sessions))

            sessions_to_send = stream_sessions[:number_of_sessions]
            send_sessions(producer, topic_name, sessions_to_send)

            stream_sessions  = stream_sessions[number_of_sessions:]

            print(f"sent {number_of_sessions} sessions, {len(stream_sessions)} left")

            # To avoid waiting when the stream_sessions is empty
            if stream_sessions:
                sleep_duration = random.randint(args.min_sleep, args.max_sleep)
                time.sleep(sleep_duration)
    
    finally:
        producer.close()

if __name__ == "__main__":
    main()
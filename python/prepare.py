import os
import argparse
from pathlib import Path

from src.data_processing import check_prepare_arguments, split_data, write_sessions
from src.kafka_producer import create_topics


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("input_file", type=Path)
    parser.add_argument("--stream-size", type=float, default=0.7)

    args = parser.parse_args()

    check_prepare_arguments(args)

    history_sessions, stream_sessions = split_data(args.input_file, args.stream_size)

    history_path = "data/history/history.jsonl"
    stream_path  = "data/stream/stream.jsonl"

    write_sessions(history_path, history_sessions)
    # The sessions to send are saved, producer.py reads them back
    write_sessions(stream_path, stream_sessions)

    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic_names = ["sessions", "recLog", "predictions", "summaries", "alerts"]

    create_topics(topic_names, bootstrap_servers)

    print(f"History sessions size : {len(history_sessions)}")
    print(f"Stream  sessions size : {len(stream_sessions)}")

if __name__ == "__main__":
    main()
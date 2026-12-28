import os
import json


def check_prepare_arguments(args):
    if not args.input_file.is_file():
        raise FileNotFoundError(f"File does not exist: {args.input_file}")
    
    if not 0 < args.stream_size < 1:
        raise ValueError("<stream_size> must be between 0 and 1")


def check_producer_arguments(args):
    if args.min_sessions < 1 or args.max_sessions < 1 or args.min_sessions > args.max_sessions:
        raise ValueError("<min_sessions> and <max_sessions> must be > 0 with <min_sessions> <= <max_sessions>")

    if args.min_sleep < 1 or args.max_sleep < 1 or args.min_sleep > args.max_sleep:
        raise ValueError("<min_sleep> and <max_sleep> must be > 0 with <min_sleep> <= <max_sleep>")


def split_data(path, stream_size):
    with open(path, "r") as file:

        try:
            # .json format
            sessions = json.load(file)
        except json.JSONDecodeError:
            # json.load has already read the whole file, so we go back to the beginning before reading it line by line
            file.seek(0)
            # .jsonl format
            sessions = [json.loads(line) for line in file if line.strip()]

        # To avoid the case where the file is in .jsonl format bu there is only one line which json.load(file) accepts and stores in a dictionary rather than a list
        if isinstance(sessions, dict):
            sessions = [sessions]
        
        sessions.sort(key=lambda session: session["session"])

        split_sessions = int(len(sessions) * (1 - stream_size))

        history_sessions = sessions[:split_sessions]
        stream_sessions  = sessions[split_sessions:]

        return history_sessions, stream_sessions


def write_sessions(path, sessions):
    # Creates the directory in case it does not exist
    os.makedirs(os.path.dirname(path), exist_ok=True)

    with open(path, "w") as file:
        for session in sessions:
            file.write(json.dumps(session) + "\n")
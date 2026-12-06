"""
Send one day of KitchenToDoor order events to Azure Event Hubs (the streaming path).

Reads a file made by order_event_generator.py and sends its events to the
`orders` event hub one at a time, in the order they are in the file (arrival
order), like an app publishing each event the moment it happens.

Every event is sent with its order_id as the PARTITION KEY. Event Hubs puts
all events with the same key into the same partition, so the steps of one
order stay in order.

Each line is sent exactly as it is in the file (untouched text). Cleaning
and checking happen later, in Databricks Silver.

The connection string is read from a .env file in the project root:
    EVENTHUB_SEND_CONNECTION_STRING=...
It is never written in code and never printed.

Usage (from the project root):
    python generator/send_to_event_hub.py --date 2026-12-06 --limit 20    # small test
    python generator/send_to_event_hub.py --date 2026-12-06               # the whole file
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

ENV_VAR = "EVENTHUB_SEND_CONNECTION_STRING"


def load_env(path: str = ".env") -> None:
    """Read KEY=value lines from a .env file into the environment (standard library only)."""
    env_file = Path(path)
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)          # split on the FIRST "=" only: the value contains more
        os.environ.setdefault(key.strip(), value.strip())


def partition_key_of(line: str) -> str:
    """The order_id of an event line; 'unknown' if the line is not readable JSON."""
    try:
        return str(json.loads(line)["order_id"])
    except (ValueError, KeyError, TypeError):
        return "unknown"


def main() -> None:
    parser = argparse.ArgumentParser(description="Send one day of order events to Azure Event Hubs.")
    parser.add_argument("--date", required=True, help="day to send, YYYY-MM-DD (the file must already exist)")
    parser.add_argument("--input-dir", default="generator/output", help="folder with the generated files")
    parser.add_argument("--limit", type=int, default=None, help="send only the first N events (for testing)")
    parser.add_argument("--pause", type=float, default=0.0, help="seconds to wait between events (default 0)")
    args = parser.parse_args()

    path = Path(args.input_dir) / f"order_events_{args.date}.jsonl"
    if not path.exists():
        sys.exit(f"File not found: {path}\nCreate it first with: python generator/order_event_generator.py --date {args.date} --seed 42")

    load_env()
    connection_string = os.environ.get(ENV_VAR)
    if not connection_string:
        sys.exit(f"{ENV_VAR} not found. Check the .env file in the project root: spelling, saved, no quotes.")

    # Imported here so the messages above work even before the package is installed
    try:
        from azure.eventhub import EventData, EventHubProducerClient
    except ImportError:
        sys.exit("Package missing. Install it with: python -m pip install -r requirements.txt")

    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if args.limit is not None:
        lines = lines[: args.limit]

    # The connection string ends with EntityPath=orders, so it already names the hub
    producer = EventHubProducerClient.from_connection_string(connection_string)
    sent = 0
    with producer:
        for line in lines:
            batch = producer.create_batch(partition_key=partition_key_of(line))   # same key = same partition
            batch.add(EventData(line))                                            # the raw line, unchanged
            producer.send_batch(batch)
            sent += 1
            if sent % 100 == 0:
                print(f"  sent {sent} of {len(lines)}")
            if args.pause:
                time.sleep(args.pause)

    print(f"Sent {sent} events from {path.name} to the event hub")


if __name__ == "__main__":
    main()

"""Publish JSON Lines files to a local topic, one message per line, keyed by one field."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from confluent_kafka import Producer

from . import paths


def producer(**overrides) -> Producer:
    config = {
        "bootstrap.servers": paths.BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
        "compression.type": "none",  # Event Hubs standard tier does not accept compressed batches
    }
    config.update(overrides)
    return Producer(config)


def publish_file(path: Path, topic: str, key_field: str) -> int:
    """Send every non-empty line as it is. Returns the number of acknowledged messages."""
    client = producer()
    acknowledged = 0
    failures: list[str] = []

    def delivered(error, _message):
        nonlocal acknowledged
        if error is None:
            acknowledged += 1
        else:
            failures.append(str(error))

    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        key = json.loads(line)[key_field]
        client.produce(topic, value=line.encode("utf-8"), key=str(key).encode("utf-8"), on_delivery=delivered)
    client.flush(30)
    if failures:
        raise RuntimeError(f"{len(failures)} messages were not delivered: {failures[0]}")
    return acknowledged


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--topic", default="orders-pilot")
    parser.add_argument("--key-field", default="order_id")
    args = parser.parse_args(argv)
    count = publish_file(args.file, args.topic, args.key_field)
    print(f"published {count} messages from {args.file} to {args.topic}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

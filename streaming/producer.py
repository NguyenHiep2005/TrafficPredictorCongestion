"""
producer.py

Publishes raw traffic snapshots to Kafka (topic `raw-traffic`).

    # replay snapshots already collected on disk (no API call needed)
    python -m streaming.producer --from-files data/raw

    # as part of the live collector
    python -m extract.here_client --kafka localhost:9092

Needs a broker: `docker compose up -d` (see docker-compose.yml).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from streaming.messages import encode, snapshot_to_messages

DEFAULT_TOPIC = "raw-traffic"
DEFAULT_BOOTSTRAP = "localhost:9092"


def make_producer(bootstrap: str = DEFAULT_BOOTSTRAP):
    from kafka import KafkaProducer  # imported lazily: not needed for unit tests
    from kafka.serializer import Serializer

    # kafka-python 3 wants Serializer objects (plain callables are deprecated).
    class KeySerializer(Serializer):
        def serialize(self, topic, headers, data):
            return data.encode("utf-8") if data else None

    class ValueSerializer(Serializer):
        def serialize(self, topic, headers, data):
            return encode(data)

    return KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=KeySerializer(),
        value_serializer=ValueSerializer(),
        acks="all",  # wait for the broker to confirm: no silent loss
        retries=5,
        linger_ms=50,  # small batching window, much faster for ~500 messages
    )


def publish_snapshot(producer: Any, snapshot: dict[str, Any], topic: str = DEFAULT_TOPIC) -> int:
    """Send every result of a snapshot as one message. Returns the message count."""
    messages = snapshot_to_messages(snapshot)
    for key, value in messages:
        producer.send(topic, key=key, value=value)
    producer.flush()  # block until all are acknowledged; raises on failure
    return len(messages)


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay stored snapshots into Kafka.")
    parser.add_argument("--from-files", type=Path, required=True, help="directory of snapshot JSON files")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    args = parser.parse_args()

    files = sorted(args.from_files.glob("*.json"))
    if not files:
        raise SystemExit(f"no *.json files in {args.from_files}")
    producer = make_producer(args.bootstrap)
    total = 0
    for f in files:
        total += publish_snapshot(producer, json.loads(f.read_text(encoding="utf-8")), args.topic)
    print(f"published {total} messages from {len(files)} files to topic {args.topic!r}")


if __name__ == "__main__":
    main()

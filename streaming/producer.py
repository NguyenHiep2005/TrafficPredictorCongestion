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
    futures = [producer.send(topic, key=key, value=value) for key, value in messages]
    producer.flush()
    # flush() alone does not raise when a message was rejected; the futures do.
    for future in futures:
        future.get(timeout=30)
    return len(messages)


def read_snapshots(directory: Path):
    """
    Yield (path, snapshot) for every readable *.json file, oldest name first.
    Empty/corrupt files are reported and skipped instead of aborting the replay.
    """
    for f in sorted(directory.glob("*.json")):
        try:
            yield f, json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            print(f"skipping unreadable file {f.name}: {type(e).__name__}", flush=True)


class FilePublisher:
    """
    Publishes every snapshot file in `raw_dir` to Kafka exactly once, oldest first.

    Files are the durable store; Kafka is fed from them. A small state file
    (`raw_dir/.published`) remembers which files were delivered, so after a Kafka
    outage the next call catches up on the whole backlog, and a restart never
    re-sends files already delivered. If Kafka is down, `publish_pending` raises;
    nothing is marked as published and the next call retries.
    """

    STATE_FILE = ".published"

    def __init__(self, raw_dir: str | Path, bootstrap: str = DEFAULT_BOOTSTRAP,
                 topic: str = DEFAULT_TOPIC, producer_factory=None) -> None:
        self.raw_dir = Path(raw_dir)
        self.topic = topic
        self._factory = producer_factory or (lambda: make_producer(bootstrap))
        self._producer = None

    def _delivered(self) -> set[str]:
        state = self.raw_dir / self.STATE_FILE
        return set(state.read_text().split()) if state.exists() else set()

    def publish_pending(self) -> int:
        """Send all not-yet-delivered snapshots. Returns the number of messages sent."""
        done = self._delivered()
        sent = 0
        for f in sorted(self.raw_dir.glob("hanoi_flow_*.json")):
            if f.name in done:
                continue
            try:
                snapshot = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, ValueError) as e:
                print(f"skipping unreadable file {f.name}: {type(e).__name__}", flush=True)
                continue
            try:
                if self._producer is None:
                    self._producer = self._factory()
                sent += publish_snapshot(self._producer, snapshot, self.topic)
            except Exception:
                # Drop the producer so the next call builds a fresh connection.
                producer, self._producer = self._producer, None
                try:
                    if producer is not None:
                        producer.close(timeout=1)
                except Exception:  # noqa: BLE001
                    pass
                raise
            with open(self.raw_dir / self.STATE_FILE, "a", encoding="utf-8") as state:
                state.write(f.name + "\n")
        return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay stored snapshots into Kafka.")
    parser.add_argument("--from-files", type=Path, required=True, help="directory of snapshot JSON files")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    args = parser.parse_args()

    producer = make_producer(args.bootstrap)
    total = files = 0
    for _, snapshot in read_snapshots(args.from_files):
        total += publish_snapshot(producer, snapshot, args.topic)
        files += 1
    if not files:
        raise SystemExit(f"no readable *.json files in {args.from_files}")
    print(f"published {total} messages from {files} files to topic {args.topic!r}")


if __name__ == "__main__":
    main()

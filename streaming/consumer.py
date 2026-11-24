"""
consumer.py

Reads `raw-traffic`, adapts + transforms each message, hands clean records to a
sink and bad messages to a dead-letter topic (`raw-traffic-dlq`).

    python -m streaming.consumer                  # run forever
    python -m streaming.consumer --max-idle 5     # stop after 5 empty polls

Delivery is at-least-once: offsets are committed only AFTER the sink and the
dead-letter writes succeeded. After a crash a batch may be processed twice, so
the real Load step must upsert on (segment_id, timestamp).
"""

from __future__ import annotations

import argparse
import json
from typing import Any, Callable

from streaming.messages import encode, message_to_raw_record
from streaming.producer import DEFAULT_BOOTSTRAP, DEFAULT_TOPIC
from streaming.sink import JsonlSink
from transform.transform import TrafficRecord, transform_batch

DLQ_TOPIC = "raw-traffic-dlq"
GROUP_ID = "traffic-transform"


def process_payloads(payloads: list[bytes]) -> tuple[list[TrafficRecord], list[dict[str, Any]]]:
    """
    Decode + adapt + transform raw message payloads.

    Returns (clean_records, failed). Undecodable or malformed messages and
    records rejected by Transform both end up in `failed`; nothing raises.

    dedupe=False: a poll can contain several snapshots of the same segment and
    all of them are history we want to keep (dedupe is for the serving store).
    """
    raws: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    for payload in payloads:
        try:
            raws.append(message_to_raw_record(json.loads(payload)))
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            text = payload.decode("utf-8", errors="replace") if isinstance(payload, bytes) else str(payload)
            failed.append({"raw": text, "error": f"malformed message: {e!r}"})
    clean, bad = transform_batch(raws, dedupe=False)
    return clean, failed + bad


def consume_loop(
    consumer: Any,
    sink: Callable[[list[TrafficRecord]], None],
    dead_letter: Callable[[dict[str, Any]], None],
    max_records: int = 500,
    max_idle_polls: int | None = None,
) -> dict[str, int]:
    """Poll -> process -> sink/DLQ -> commit. Returns counters (for tests/logging)."""
    stats = {"clean": 0, "failed": 0, "polls": 0}
    idle = 0
    while max_idle_polls is None or idle < max_idle_polls:
        polled = consumer.poll(timeout_ms=1000, max_records=max_records)
        payloads = [msg.value for msgs in polled.values() for msg in msgs]
        if not payloads:
            idle += 1
            continue
        idle = 0
        stats["polls"] += 1
        clean, failed = process_payloads(payloads)
        sink(clean)
        for f in failed:
            dead_letter(f)
        consumer.commit()  # only after sink + DLQ succeeded
        stats["clean"] += len(clean)
        stats["failed"] += len(failed)
        print(f"batch: {len(clean)} clean, {len(failed)} failed", flush=True)
    return stats


def main() -> None:
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.serializer import Serializer

    parser = argparse.ArgumentParser(description="Transform raw-traffic messages.")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--max-idle", type=int, default=None, help="stop after N consecutive empty polls")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    class ValueSerializer(Serializer):
        def serialize(self, topic, headers, data):
            return encode(data)

    dlq = KafkaProducer(bootstrap_servers=args.bootstrap, value_serializer=ValueSerializer(), acks="all")

    def dead_letter(item: dict[str, Any]) -> None:
        dlq.send(DLQ_TOPIC, value=item).get(timeout=30)  # .get(): surface send errors

    try:
        stats = consume_loop(consumer, JsonlSink(), dead_letter, max_idle_polls=args.max_idle)
        print(stats)
    finally:
        consumer.close()
        dlq.close()


if __name__ == "__main__":
    main()

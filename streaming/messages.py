"""
messages.py

Shape of the messages on the `raw-traffic` Kafka topic.

One message per road segment per snapshot:

    key   = segment id (hash of the geometry) -> all readings of a segment go to
            the same partition, so their order is preserved
    value = {"sourceUpdated": "...", "region": "...", "result": <raw API result>}

The raw API result is sent unchanged: Kafka keeps the raw data, and the
consumer adapts + transforms it. If the transform logic changes, the topic can
be replayed from the beginning.
"""

from __future__ import annotations

import json
from typing import Any

from transform.adapters import adapt_result, make_segment_id
from transform.transform import TransformError


def snapshot_to_messages(snapshot: dict[str, Any]) -> list[tuple[str | None, dict[str, Any]]]:
    """Split a snapshot into (key, value) messages, one per result."""
    timestamp = snapshot.get("sourceUpdated")
    results = snapshot.get("results")
    if timestamp is None or not isinstance(results, list):
        raise TransformError("snapshot must contain 'sourceUpdated' and a 'results' list")
    region = snapshot.get("region")
    return [
        (make_segment_id(r), {"sourceUpdated": timestamp, "region": region, "result": r})
        for r in results
    ]


def encode(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), default=str).encode("utf-8")


def message_to_raw_record(value: dict[str, Any]) -> dict[str, Any]:
    """Turn a decoded message value into the flat record transform.py expects."""
    return adapt_result(value["result"], value["sourceUpdated"], value.get("region"))

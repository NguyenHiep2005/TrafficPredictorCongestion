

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

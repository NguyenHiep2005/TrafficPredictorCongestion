"""
adapters.py

Adapter between the Extract step and the Transform step.

The raw snapshot returned by the HERE-like traffic API looks like:

    {
      "sourceUpdated": "2026-11-13T08:35:47Z",
      "results": [
        {
          "location": {"description": ..., "length": ..., "shape": {"links": [{"points": [{"lat":..,"lng":..}, ...]}, ...]}},
          "currentFlow": {"speed": 3.89, "freeFlow": 6.94, "jamFactor": 2.9, "confidence": 0.84, ...}
        },
        ...
      ]
    }

transform.py expects flat records with the keys
`segmentId`, `timestamp`, `speedKmh`, `freeFlowSpeedKmh` (+ optional `speedUnit`).
This module bridges the two shapes. Like transform.py it is pure (the only
I/O is the small `load_snapshot` helper) and never raises for a single bad
result: a result that cannot be adapted gets `None` in the affected field so
that `transform_batch` reports it in `failed` instead of killing the batch.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from transform.transform import TransformError

# HERE reports speeds in metres per second.
SOURCE_SPEED_UNIT = "ms"

# Coordinates are rounded so tiny float noise between API calls does not
# change the segment id. 5 decimals is roughly 1 m.
COORD_PRECISION = 5


def make_segment_id(result: dict[str, Any]) -> str | None:
    """
    Build a stable segment id from the geometry of a result.

    The API gives no id, but the road geometry of a segment never changes,
    so hashing its rounded coordinates gives the same id in every snapshot.

    Returns None if the geometry is missing/malformed (the record will then
    fail validation in Transform rather than crash here).
    """
    try:
        points = [
            (round(p["lat"], COORD_PRECISION), round(p["lng"], COORD_PRECISION))
            for link in result["location"]["shape"]["links"]
            for p in link["points"]
        ]
    except (KeyError, TypeError):
        return None
    if not points:
        return None
    return hashlib.sha1(json.dumps(points).encode()).hexdigest()[:12]


def is_closed(flow: dict[str, Any]) -> bool:
    """
    A segment is closed when the API reports a traversability other than "open"
    (e.g. "closed"). A missing traversability field is NOT treated as closed.
    """
    traversability = flow.get("traversability")
    return traversability is not None and traversability != "open"


def adapt_result(result: dict[str, Any], timestamp: str, region: str | None = None) -> dict[str, Any]:
    """Convert one API result into the flat raw-record shape Transform expects."""
    flow = result.get("currentFlow") or {}
    location = result.get("location") or {}
    closed = is_closed(flow)
    speed = flow.get("speed")
    if closed and speed is None:
        # Closed roads often come without a speed: nothing moves, so 0 m/s.
        # (Without this the record would be rejected and the most severe
        # congestion would silently vanish from the data.)
        speed = 0.0
    return {
        "segmentId": make_segment_id(result),
        "timestamp": timestamp,
        # Still in m/s: Transform converts using speedUnit.
        "speedKmh": speed,
        "freeFlowSpeedKmh": flow.get("freeFlow"),
        "speedUnit": SOURCE_SPEED_UNIT,
        "isClosed": closed,
        "region": region,
        # Extra context. Transform ignores these; Load/analytics can use them.
        "description": location.get("description"),
        "sourceJamFactor": flow.get("jamFactor"),
        "confidence": flow.get("confidence"),
    }


def adapt_snapshot(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    """
    Convert a whole API snapshot into a list of raw records for transform_batch.

    Raises:
        TransformError: if the snapshot itself is malformed (no `sourceUpdated`
            or no `results` list). Without these nothing can be adapted.
    """
    timestamp = snapshot.get("sourceUpdated")
    results = snapshot.get("results")
    if timestamp is None or not isinstance(results, list):
        raise TransformError("snapshot must contain 'sourceUpdated' and a 'results' list")
    region = snapshot.get("region")
    return [adapt_result(r, timestamp, region) for r in results]


def load_snapshot(path: str | Path) -> dict[str, Any]:
    """Read a snapshot JSON file from disk."""
    with open(path, encoding="utf-8") as f:
        return json.load(f)

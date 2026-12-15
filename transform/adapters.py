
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

    traversability = flow.get("traversability")
    return traversability is not None and traversability != "open"


def adapt_result(result: dict[str, Any], timestamp: str, region: str | None = None) -> dict[str, Any]:
    """Convert one API result into the flat raw-record shape Transform expects."""
    flow = result.get("currentFlow") or {}
    location = result.get("location") or {}
    closed = is_closed(flow)
    speed = flow.get("speed")
    if closed and speed is None:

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

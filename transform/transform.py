from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from datetime import datetime, timezone
from typing import Any


def round_half_up(value: float, ndigits: int) -> float:

    quantum = Decimal(1).scaleb(-ndigits)
    return float(Decimal(repr(float(value))).quantize(quantum, rounding=ROUND_HALF_UP))


class TransformError(Exception):
    pass


@dataclass(frozen=True)
class TrafficRecord:


    segment_id: str
    timestamp: datetime
    speed_kmh: float
    free_flow_speed_kmh: float
    congestion_ratio: float
    jam_factor: float

    source_jam_factor: float | None = None
    confidence: float | None = None

    is_closed: bool = False
    region: str | None = None


REQUIRED_FIELDS = ("segmentId", "timestamp", "speedKmh", "freeFlowSpeedKmh")


def parse_raw_record(raw: dict[str, Any]) -> dict[str, Any]:

    missing = [f for f in REQUIRED_FIELDS if raw.get(f) is None]
    if missing:
        raise TransformError(f"Missing required fields: {missing}")
    return raw


def compute_speed_kmh(raw_speed: float, unit: str = "kmh") -> float:

    if raw_speed is None:
        raise TransformError("speed value is None")
    if isinstance(raw_speed, bool) or not isinstance(raw_speed, (int, float)):
        raise TransformError(f"speed must be a number, got {raw_speed!r}")
    if raw_speed < 0:
        raise TransformError(f"negative speed is not valid: {raw_speed}")

    if unit == "ms":
        return round_half_up(raw_speed * 3.6, 2)
    if unit == "kmh":
        return round_half_up(raw_speed, 2)

    raise TransformError(f"unknown speed unit: {unit!r}")


def compute_congestion_ratio(speed_kmh: float, free_flow_speed_kmh: float) -> float:

    if free_flow_speed_kmh <= 0:
        raise TransformError("free_flow_speed_kmh must be > 0")

    ratio = speed_kmh / free_flow_speed_kmh
    return round_half_up(min(ratio, 1.0), 4)


def compute_jam_factor(congestion_ratio: float) -> float:

    return round_half_up((1 - congestion_ratio) * 10, 2)


def _parse_timestamp(ts: Any) -> datetime:

    if isinstance(ts, str):
        try:
            ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except ValueError as e:
            raise TransformError(f"invalid timestamp format: {ts!r}") from e
    if not isinstance(ts, datetime):
        raise TransformError(f"timestamp must be str or datetime, got {type(ts)}")
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts


def _optional_float(value: Any, name: str) -> float | None:

    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TransformError(f"{name} must be a number, got {value!r}")
    return float(value)


def _optional_bool(value: Any, name: str) -> bool:

    if value is None:
        return False
    if not isinstance(value, bool):
        raise TransformError(f"{name} must be a bool, got {value!r}")
    return value


def enrich_record(raw: dict[str, Any]) -> TrafficRecord:

    raw = parse_raw_record(raw)
    unit = raw.get("speedUnit", "kmh")

    speed_kmh = compute_speed_kmh(raw["speedKmh"], unit=unit)
    free_flow_kmh = compute_speed_kmh(raw["freeFlowSpeedKmh"], unit=unit)

    congestion_ratio = compute_congestion_ratio(speed_kmh, free_flow_kmh)
    jam_factor = compute_jam_factor(congestion_ratio)
    timestamp = _parse_timestamp(raw["timestamp"])

    return TrafficRecord(
        segment_id=str(raw["segmentId"]),
        timestamp=timestamp,
        speed_kmh=speed_kmh,
        free_flow_speed_kmh=free_flow_kmh,
        congestion_ratio=congestion_ratio,
        jam_factor=jam_factor,
        source_jam_factor=_optional_float(raw.get("sourceJamFactor"), "sourceJamFactor"),
        confidence=_optional_float(raw.get("confidence"), "confidence"),
        is_closed=_optional_bool(raw.get("isClosed"), "isClosed"),
        region=None if raw.get("region") is None else str(raw["region"]),
    )


def deduplicate_batch(records: list[TrafficRecord]) -> list[TrafficRecord]:

    latest: dict[str, TrafficRecord] = {}
    for record in records:
        existing = latest.get(record.segment_id)
        if existing is None or record.timestamp > existing.timestamp:
            latest[record.segment_id] = record
    return list(latest.values())


def transform_batch(
    raw_records: list[dict[str, Any]],
    dedupe: bool = True,
) -> tuple[list[TrafficRecord], list[dict[str, Any]]]:

    clean: list[TrafficRecord] = []
    failed: list[dict[str, Any]] = []

    for raw in raw_records:
        try:
            clean.append(enrich_record(raw))
        except TransformError as e:
            failed.append({"raw": raw, "error": str(e)})

    return (deduplicate_batch(clean) if dedupe else clean), failed

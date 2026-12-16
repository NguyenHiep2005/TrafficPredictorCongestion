from __future__ import annotations

import unicodedata
from datetime import datetime, timedelta, timezone
from typing import Any

from routing.graph import Segment

BUSY_FROM = 2.0
CONGESTED_FROM = 5.0
STALE_AFTER = timedelta(hours=2)
STATUSES = ("free", "busy", "congested", "closed", "stale", "unknown")


def level_of(jam_factor: float) -> str:
    return "congested" if jam_factor >= CONGESTED_FROM else "busy" if jam_factor >= BUSY_FROM else "free"


def jam_factor_of(speed_kmh: float, free_flow_kmh: float) -> float:
    return round((1 - min(speed_kmh / free_flow_kmh, 1.0)) * 10, 2)


def label_forecast(forecast: dict[str, Any]) -> dict[str, Any]:
    free = forecast.get("free_flow_kmh")
    if not free:
        return forecast
    out = dict(forecast)
    jam_now = jam_factor_of(forecast["speed_now_kmh"], free)
    out.update(jam_now=jam_now, status_now=level_of(jam_now))
    labelled = []
    for f in forecast["forecasts"]:
        f = dict(f)
        if f.get("predicted_speed_kmh") is not None:
            f["predicted_jam_factor"] = jam_factor_of(f["predicted_speed_kmh"], free)
            f["predicted_status"] = level_of(f["predicted_jam_factor"])
        labelled.append(f)
    out["forecasts"] = labelled
    return out


def status_of(row: dict[str, Any], now: datetime) -> str:
    if row.get("ts") is None:
        return "unknown"
    if now - row["ts"] > STALE_AFTER:
        return "stale"
    if row.get("is_closed"):
        return "closed"
    return level_of(float(row["jam_factor"]))


def _num(value) -> float | None:
    return None if value is None else float(value)


def flatten(geometry: list[list[list[float]]]) -> list[list[float]]:
    coords: list[list[float]] = []
    for line in geometry:
        for p in line:
            if not coords or coords[-1] != p:
                coords.append(p)
    return coords


def build_map(rows: list[dict[str, Any]], now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    features, stats = [], {}
    for r in rows:
        status = status_of(r, now)
        region = r.get("region") or "unknown"
        stats.setdefault(region, dict.fromkeys(STATUSES, 0))[status] += 1
        features.append({
            "segment_id": r["segment_id"], "name": r.get("name"), "name_inferred": bool(r.get("name_inferred")),
            "region": region, "status": status,
            "speed_kmh": _num(r.get("speed_kmh")), "free_flow_kmh": _num(r.get("free_flow_speed_kmh")),
            "jam_factor": _num(r.get("jam_factor")),
            "updated_at": r["ts"].isoformat() if r.get("ts") else None,
            "coords": flatten(r["geometry"]),
        })
    live = [f for f in features if f["status"] in ("free", "busy", "congested")]
    worst = sorted(live, key=lambda f: -f["jam_factor"])[:10]
    newest = max((r["ts"] for r in rows if r.get("ts")), default=None)
    return {
        "updated_at": newest.isoformat() if newest else None,
        "data_is_stale": newest is None or now - newest > STALE_AFTER,
        "stats": stats,
        "most_congested": [{k: f[k] for k in ("segment_id", "name", "region", "speed_kmh", "free_flow_kmh", "jam_factor")}
                           for f in worst],
        "segments": features,
    }


def fold(text: str) -> str:
    text = text.replace("đ", "d").replace("Đ", "D")
    return "".join(c for c in unicodedata.normalize("NFD", text) if unicodedata.category(c) != "Mn").lower().strip()


def search_places(rows: list[dict[str, Any]], query: str, limit: int = 10) -> list[dict[str, Any]]:
    q = fold(query)
    if len(q) < 2:
        return []
    found: dict[str, dict[str, Any]] = {}
    for r in rows:
        if r.get("name_inferred"):  # "Nối A -> B" is a description, not a road you can search for
            continue
        for name in (r.get("name") or "").split("/"):
            name = name.strip()
            if name and q in fold(name) and name not in found:
                coords = flatten(r["geometry"])
                mid = coords[len(coords) // 2]
                found[name] = {"name": name, "region": r.get("region"), "lat": mid[0], "lng": mid[1]}
    return sorted(found.values(), key=lambda p: (not fold(p["name"]).startswith(q), p["name"]))[:limit]


def graph_segments(rows: list[dict[str, Any]], now: datetime | None = None) -> list[Segment]:
    now = now or datetime.now(timezone.utc)
    segments = []
    for r in rows:
        status = status_of(r, now)
        live = status in ("free", "busy", "congested")
        segments.append(Segment(
            segment_id=r["segment_id"], name=r.get("name"),
            coords=[tuple(p) for p in flatten(r["geometry"])],
            speed_kmh=_num(r.get("speed_kmh")) if live else None,
            free_flow_kmh=_num(r.get("free_flow_speed_kmh")),
            status=status, is_closed=status == "closed",
        ))
    return segments

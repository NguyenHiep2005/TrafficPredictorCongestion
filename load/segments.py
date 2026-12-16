from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterator

import psycopg
from psycopg.types.json import Jsonb

from load.postgres_loader import apply_schema, connect
from transform.adapters import COORD_PRECISION, make_segment_id
from transform.geo import M_PER_DEG_LAT as _M_PER_DEG
from transform.geo import M_PER_DEG_LNG as _KX

JOIN_M = 40.0    # an end of an unnamed segment "touches" a named road within this distance
NEAR_M = 300.0   # fallback: the nearest named road around the segment's middle

_NAME = re.compile(r"hanoi_flow_(?P<region>.+)_\d{8}T\d{6}Z\.json$")


def newest_files(raw_dir: Path, per_region: int | None) -> list[Path]:
    groups: dict[str, list[Path]] = defaultdict(list)
    for f in raw_dir.glob("hanoi_flow_*.json"):
        m = _NAME.match(f.name)
        if m and f.stat().st_size > 0:
            groups[m["region"]].append(f)
    files = []
    for group in groups.values():
        group.sort()
        files.extend(group[-per_region:] if per_region else group)
    return files


def segment_rows(snapshot: dict[str, Any]) -> Iterator[tuple]:
    region = snapshot.get("region")
    for result in snapshot.get("results") or []:
        sid = make_segment_id(result)
        if sid is None:
            continue
        location = result.get("location") or {}
        polylines = [
            [[round(p["lat"], COORD_PRECISION), round(p["lng"], COORD_PRECISION)] for p in link["points"]]
            for link in location["shape"]["links"]
        ]
        points = [p for line in polylines for p in line]
        yield (
            sid, region, location.get("description"), location.get("length"), polylines,
            sum(p[0] for p in points) / len(points), sum(p[1] for p in points) / len(points),
        )


def collect(files: list[Path]) -> dict[str, tuple]:
    rows: dict[str, tuple] = {}
    for f in sorted(files):
        try:
            snapshot = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        for row in segment_rows(snapshot):
            rows[row[0]] = row
    return rows


_UPSERT = """
INSERT INTO segment_geometry (segment_id, region, name, length_m, geometry, center_lat, center_lng)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (segment_id) DO UPDATE SET
    region = EXCLUDED.region, name = EXCLUDED.name, length_m = EXCLUDED.length_m,
    geometry = EXCLUDED.geometry, center_lat = EXCLUDED.center_lat, center_lng = EXCLUDED.center_lng,
    updated_at = now()
WHERE (segment_geometry.region, segment_geometry.name, segment_geometry.length_m, segment_geometry.geometry)
      IS DISTINCT FROM (EXCLUDED.region, EXCLUDED.name, EXCLUDED.length_m, EXCLUDED.geometry)
"""


# ---------------------------------------------------------------- inferred names

def _xy(p) -> tuple[float, float]:
    return p[1] * _KX, p[0] * _M_PER_DEG


def _nearest_on(p, coords) -> tuple[float, float]:
    px, py = _xy(p)
    pts = [_xy(c) for c in coords]
    lengths = [((bx - ax) ** 2 + (by - ay) ** 2) ** 0.5 for (ax, ay), (bx, by) in zip(pts, pts[1:])]
    total = sum(lengths) or 1.0
    best, best_pos, walked = float("inf"), 0.0, 0.0
    for (ax, ay), (bx, by), seg_len in zip(pts, pts[1:], lengths):
        t = 0.0 if seg_len == 0 else max(0.0, min(1.0, ((px - ax) * (bx - ax) + (py - ay) * (by - ay)) / seg_len**2))
        d = ((ax + t * (bx - ax) - px) ** 2 + (ay + t * (by - ay) - py) ** 2) ** 0.5
        if d < best:
            best, best_pos = d, (walked + t * seg_len) / total
        walked += seg_len
    if len(pts) == 1:
        best = ((pts[0][0] - px) ** 2 + (pts[0][1] - py) ** 2) ** 0.5
    return best, best_pos


def _part(name: str, position: float) -> str:
    parts = [x.strip() for x in name.split("/") if x.strip()]
    return parts[min(int(position * len(parts)), len(parts) - 1)]


def infer_names(segments: list[tuple[str, str | None, list]]) -> dict[str, tuple[str, bool]]:
    named = []
    for sid, name, coords in segments:
        if name and coords:
            lats, lngs = [c[0] for c in coords], [c[1] for c in coords]
            named.append((name, coords, (min(lats), min(lngs), max(lats), max(lngs))))
    pad = NEAR_M / _M_PER_DEG * 1.5

    def nearest_name(p, limit: float) -> str | None:
        best = None
        for name, coords, (s, w, n, e) in named:
            if not (s - pad <= p[0] <= n + pad and w - pad * 1.1 <= p[1] <= e + pad * 1.1):
                continue
            d, pos = _nearest_on(p, coords)
            if d <= limit and (best is None or d < best[0]):
                best = (d, _part(name, pos))
        return best[1] if best else None

    out: dict[str, tuple[str, bool]] = {}
    for sid, name, coords in segments:
        if name:
            out[sid] = (name, False)
            continue
        a, b = nearest_name(coords[0], JOIN_M), nearest_name(coords[-1], JOIN_M)
        if a and b:
            label = f"Nhánh {a}" if a == b else f"Nối {a} → {b}"
        elif a or b:
            label = f"Từ {a}" if a else f"Vào {b}"
        else:
            near = nearest_name(coords[len(coords) // 2], NEAR_M)
            label = f"Gần {near}" if near else "Đoạn chưa có tên"
        out[sid] = (label, True)
    return out


def _flatten(polylines: list) -> list:
    coords: list = []
    for line in polylines:
        for p in line:
            if not coords or coords[-1] != p:
                coords.append(p)
    return coords


_SET_NAME = """
UPDATE segment_geometry SET display_name = %s, name_inferred = %s
WHERE segment_id = %s AND (display_name, name_inferred) IS DISTINCT FROM (%s, %s)
"""


def load_segments(conn: psycopg.Connection, rows: dict[str, tuple]) -> dict[str, int]:
    with conn.transaction():
        apply_schema(conn)
        with conn.cursor() as cur:
            changed = 0
            for sid, region, name, length, polylines, lat, lng in rows.values():
                cur.execute(_UPSERT, (sid, region, name, length, Jsonb(polylines), lat, lng))
                changed += cur.rowcount
            # display names over ALL known segments: a new neighbour can name an old ramp
            everything = cur.execute("SELECT segment_id, name, geometry FROM segment_geometry ORDER BY segment_id").fetchall()
            names = infer_names([(sid, name, _flatten(geom)) for sid, name, geom in everything])
            renamed = 0
            for sid, (label, inferred) in names.items():
                cur.execute(_SET_NAME, (label, inferred, sid, label, inferred))
                renamed += cur.rowcount
    conn.commit()
    inferred = sum(1 for _, flag in names.values() if flag)
    return {"segments_seen": len(rows), "changed": changed, "names_inferred": inferred, "names_updated": renamed}


def main() -> None:
    parser = argparse.ArgumentParser(description="Load segment names and shapes into PostgreSQL.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--per-region", type=int, default=30, help="newest snapshots to read per area")
    parser.add_argument("--all", action="store_true", help="read every snapshot")
    args = parser.parse_args()
    files = newest_files(args.raw_dir, None if args.all else args.per_region)
    if not files:
        raise SystemExit(f"no snapshot files in {args.raw_dir}")
    with connect() as conn:
        print(load_segments(conn, collect(files)))


if __name__ == "__main__":
    main()

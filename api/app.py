from __future__ import annotations

import argparse
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

import joblib
import pandas as pd
import psycopg
from flask import Flask, abort, jsonify, request, send_from_directory
from psycopg.rows import dict_row

from api.dashboard import build_map, graph_segments, label_forecast, search_places
from forecast.features import READING_COLUMNS
from forecast.predict import forecast_ahead
from forecast.train import DEFAULT_MODEL_PATH
from load.postgres_loader import dsn_from_env
from routing.graph import NoRoute, RoadGraph

LOCAL_TZ = "Asia/Ho_Chi_Minh"
STATIC_DIR = Path(__file__).resolve().parent / "static"


def _jsonable(row: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for key, value in row.items():
        if isinstance(value, Decimal):
            value = float(value)
        elif isinstance(value, (datetime, date)):
            value = value.isoformat()
        out[key] = value
    return out


class PostgresRepository:
    def __init__(self, dsn: str | None = None) -> None:
        self.dsn = dsn or dsn_from_env()

    def _fetch(self, query: str, params: tuple = ()) -> list[dict[str, Any]]:
        with psycopg.connect(self.dsn, row_factory=dict_row) as conn:
            return conn.execute(query, params).fetchall()

    def list_segments(self) -> list[dict[str, Any]]:
        return self._fetch(
            "SELECT segment_id, region, typical_free_flow_kmh, last_seen_at_utc "
            "FROM analytics_marts.dim_segments ORDER BY region, segment_id"
        )

    def latest(self, segment_id: str) -> dict[str, Any] | None:
        rows = self._fetch(
            "SELECT segment_id, region, ts, speed_kmh, free_flow_speed_kmh, congestion_ratio, "
            "jam_factor, source_jam_factor, confidence, is_closed "
            "FROM public.latest_readings WHERE segment_id = %s",
            (segment_id,),
        )
        return rows[0] if rows else None

    def map_rows(self) -> list[dict[str, Any]]:
        return self._fetch(
            "SELECT g.segment_id, coalesce(g.display_name, g.name) AS name, g.name_inferred, "
            "coalesce(l.region, g.region) AS region, g.geometry, "
            "l.speed_kmh, l.free_flow_speed_kmh, l.jam_factor, l.is_closed, l.ts "
            "FROM public.segment_geometry g LEFT JOIN public.latest_readings l USING (segment_id)"
        )

    def recent_readings(self, segment_id: str, minutes: int = 40) -> list[dict[str, Any]]:
        return self._fetch(
            f"SELECT {', '.join(READING_COLUMNS)} FROM public.traffic_readings "
            "WHERE segment_id = %s AND ts >= (SELECT max(ts) FROM public.traffic_readings WHERE segment_id = %s) "
            "- make_interval(mins => %s) ORDER BY ts",
            (segment_id, segment_id, minutes),
        )


def local_now() -> pd.Timestamp:
    return pd.Timestamp.now(tz=LOCAL_TZ).tz_localize(None)


class ModelFile:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._mtime: float | None = None
        self._bundle: dict | None = None

    def __call__(self) -> dict:
        mtime = self.path.stat().st_mtime
        if mtime != self._mtime:
            self._bundle = joblib.load(self.path)  # only load model files you created yourself (pickle)
            self._mtime = mtime
        return self._bundle


def create_app(repo, bundle: dict | Callable[[], dict], clock: Callable[[], pd.Timestamp] = local_now) -> Flask:
    app = Flask(__name__)
    current_bundle = bundle if callable(bundle) else (lambda: bundle)

    @app.get("/health")
    def health():
        bundle = current_bundle()
        return jsonify(status="ok", models={str(h): e["name"] for h, e in bundle["models"].items()},
                       trained_at=bundle["meta"]["trained_at"])

    @app.get("/model")
    def model_info():
        meta = current_bundle()["meta"]
        keys = ("trained_at", "data_from", "data_to", "n_readings", "test_from", "test_to", "horizons", "features")
        return jsonify({k: meta[k] for k in keys if k in meta})

    @app.get("/segments")
    def segments():
        rows = [_jsonable(r) for r in repo.list_segments()]
        return jsonify(count=len(rows), segments=rows)

    @app.get("/segments/<segment_id>")
    def current(segment_id: str):
        row = repo.latest(segment_id)
        if row is None:
            abort(404, description=f"unknown segment {segment_id}")
        return jsonify(_jsonable(row))

    @app.get("/segments/<segment_id>/forecast")
    def forecast(segment_id: str):
        rows = repo.recent_readings(segment_id)
        if not rows:
            abort(404, description=f"unknown segment {segment_id}")
        result = forecast_ahead(current_bundle(), pd.DataFrame(rows, columns=READING_COLUMNS), clock())
        return jsonify(label_forecast(result))

    # --- map page -------------------------------------------------------------
    @app.get("/")
    def index():
        return send_from_directory(STATIC_DIR, "index.html")

    @app.get("/api/map")
    def map_data():
        return jsonify(build_map(repo.map_rows()))

    @app.get("/api/places")
    def places():
        return jsonify(places=search_places(repo.map_rows(), request.args.get("q", "")))

    @app.get("/api/route")
    def route():
        try:
            start, end = (_latlng(request.args.get(k, "")) for k in ("from", "to"))
        except ValueError:
            return jsonify(error="from and to must be 'lat,lng'", reason="bad_input"), 400
        graph = RoadGraph(graph_segments(repo.map_rows()))
        try:
            r = graph.route(start, end)
        except NoRoute as e:
            return jsonify(error=str(e), reason=e.reason), 404
        counts: dict[str, int] = {}
        for piece in r.pieces:
            counts[piece["status"]] = counts.get(piece["status"], 0) + 1
        return jsonify(
            distance_m=round(r.distance_m), duration_s=round(r.duration_s),
            duration_free_flow_s=round(r.duration_free_flow_s), counts=counts,
            start_gap_m=round(r.start_gap_m), end_gap_m=round(r.end_gap_m), pieces=r.pieces,
        )

    @app.errorhandler(404)
    def not_found(err):
        return jsonify(error=err.description), 404

    return app


def _latlng(text: str) -> tuple[float, float]:
    lat, lng = (float(x) for x in text.split(","))
    if not (-90 <= lat <= 90 and -180 <= lng <= 180):
        raise ValueError(text)
    return lat, lng


def main() -> None:
    parser = argparse.ArgumentParser(description="Serve current speed and next-hour forecasts.")
    parser.add_argument("--model", type=Path, default=DEFAULT_MODEL_PATH)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    args = parser.parse_args()
    if not args.model.exists():
        raise SystemExit(f"{args.model} not found; run `python -m forecast.train` first")
    create_app(PostgresRepository(), ModelFile(args.model)).run(host=args.host, port=args.port)


if __name__ == "__main__":
    main()

from datetime import datetime, timezone
from decimal import Decimal

import joblib
import pandas as pd
import pytest

from api.app import create_app
from forecast.train import train_and_save
from tests.test_forecast import readings_data


class FakeRepository:
    def __init__(self, readings: pd.DataFrame):
        self.readings = readings

    def list_segments(self):
        return [{"segment_id": s, "region": "trung_tam", "typical_free_flow_kmh": 25.0,
                 "last_seen_at_utc": datetime(2026, 12, 8, 9, tzinfo=timezone.utc)}
                for s in sorted(self.readings["segment_id"].unique())]

    def latest(self, segment_id):
        if segment_id not in set(self.readings["segment_id"]):
            return None
        return {"segment_id": segment_id, "region": "trung_tam", "ts": datetime(2026, 12, 8, 9, 5, tzinfo=timezone.utc),
                "speed_kmh": Decimal("14.00"), "free_flow_speed_kmh": Decimal("25.00"),
                "congestion_ratio": Decimal("0.5600"), "jam_factor": Decimal("4.40"),
                "source_jam_factor": Decimal("2.90"), "confidence": Decimal("0.84"), "is_closed": False}

    def map_rows(self):
        now = datetime.now(timezone.utc)
        # two touching one-way segments: a -> b -> c along a street
        return [
            {"segment_id": "a", "name": "Pho Ba Trieu", "region": "trung_tam",
             "geometry": [[[21.000, 105.85], [21.002, 105.85]]], "speed_kmh": Decimal("10.00"),
             "free_flow_speed_kmh": Decimal("25.00"), "jam_factor": Decimal("6.00"), "is_closed": False, "ts": now},
            {"segment_id": "b", "name": "Pho Hue", "region": "trung_tam",
             "geometry": [[[21.002, 105.85], [21.004, 105.85]]], "speed_kmh": Decimal("24.00"),
             "free_flow_speed_kmh": Decimal("25.00"), "jam_factor": Decimal("0.40"), "is_closed": False, "ts": now},
        ]

    def recent_readings(self, segment_id, minutes=40):
        rows = self.readings[self.readings["segment_id"] == segment_id].sort_values("ts")
        if rows.empty:
            return []
        return rows[rows["ts"] >= rows["ts"].max() - pd.Timedelta(minutes=minutes)].to_dict("records")


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    data = readings_data(days=6, segments=("a", "b"))
    path = tmp_path_factory.mktemp("model") / "m.joblib"
    train_and_save(data, path, test_days=2)
    last = data["ts"].max()
    app = create_app(FakeRepository(data), joblib.load(path), clock=lambda: last + pd.Timedelta(minutes=3))
    return app.test_client()


def test_health(client):
    body = client.get("/health").get_json()
    assert body["status"] == "ok" and set(body["models"]) == {"5", "10", "30"}


def test_model_reports_baselines(client):
    body = client.get("/model").get_json()
    assert {"persistence", "profile", "linear", "xgboost"} <= set(body["horizons"]["5"]["results"])


def test_segments(client):
    body = client.get("/segments").get_json()
    assert body["count"] == 2 and body["segments"][0]["last_seen_at_utc"].startswith("2026-12-08T09:00")


def test_current_reading_is_plain_json(client):
    body = client.get("/segments/a").get_json()
    assert body["speed_kmh"] == 14.0 and body["ts"] == "2026-12-08T09:05:00+00:00"


def test_forecast(client):
    body = client.get("/segments/a/forecast").get_json()
    assert body["segment_id"] == "a" and body["basis"] == "model"
    assert body["updated_at_local"] == "2026-12-06T21:55"
    assert [f["at_local"] for f in body["forecasts"]] == ["2026-12-06T22:00", "2026-12-06T22:05", "2026-12-06T22:25"]
    assert all(f["predicted_speed_kmh"] >= 0 for f in body["forecasts"])
    assert body["status_now"] in ("free", "busy", "congested")
    assert all(f["predicted_status"] in ("free", "busy", "congested") for f in body["forecasts"])


@pytest.mark.parametrize("url", ["/segments/nope", "/segments/nope/forecast"])
def test_unknown_segment_is_404(client, url):
    resp = client.get(url)
    assert resp.status_code == 404 and "nope" in resp.get_json()["error"]


def test_dashboard_page_and_assets(client):
    page = client.get("/")
    assert page.status_code == 200 and b"Giao th" in page.data
    assert client.get("/static/app.js").status_code == 200


def test_map_endpoint(client):
    body = client.get("/api/map").get_json()
    assert {s["status"] for s in body["segments"]} == {"congested", "free"}
    assert body["stats"]["trung_tam"]["congested"] == 1


def test_places_endpoint(client):
    assert [p["name"] for p in client.get("/api/places?q=huế").get_json()["places"]] == ["Pho Hue"]


def test_route_endpoint(client):
    body = client.get("/api/route?from=21.000,105.85&to=21.004,105.85").get_json()
    assert [p["name"] for p in body["pieces"]] == ["Pho Ba Trieu", "Pho Hue"]
    assert body["counts"] == {"congested": 1, "free": 1} and body["distance_m"] > 400


@pytest.mark.parametrize("query, status, reason", [
    ("from=21.004,105.85&to=21.000,105.85", 404, "not_connected"),   # against the one-way direction
    ("from=21.5,105.85&to=21.004,105.85", 404, "start_outside"),
    ("from=abc&to=21.0,105.85", 400, "bad_input"),
])
def test_route_errors(client, query, status, reason):
    resp = client.get(f"/api/route?{query}")
    assert resp.status_code == status and resp.get_json()["reason"] == reason

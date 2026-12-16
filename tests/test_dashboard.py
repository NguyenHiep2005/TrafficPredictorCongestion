import json
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from psycopg import sql

from api.dashboard import build_map, flatten, fold, graph_segments, search_places, status_of
from load.postgres_loader import connect
from load.segments import collect, load_segments, newest_files, segment_rows
from transform.adapters import make_segment_id

NOW = datetime(2026, 12, 15, 9, 0, tzinfo=timezone.utc)
SAMPLES = sorted((Path(__file__).resolve().parent.parent / "data" / "samples").glob("*.json"))


def row(sid="s1", jam="1.00", ts=NOW - timedelta(minutes=10), closed=False, name="Pho Ba Trieu", region="trung_tam"):
    return {"segment_id": sid, "name": name, "region": region,
            "geometry": [[[21.0, 105.85], [21.001, 105.85]], [[21.001, 105.85], [21.002, 105.85]]],
            "speed_kmh": Decimal("20.00"), "free_flow_speed_kmh": Decimal("25.00"),
            "jam_factor": None if jam is None else Decimal(jam), "is_closed": closed, "ts": ts}


class TestStatus:
    @pytest.mark.parametrize("jam, expected", [("0.00", "free"), ("1.99", "free"), ("2.00", "busy"),
                                               ("4.99", "busy"), ("5.00", "congested"), ("10.00", "congested")])
    def test_thresholds(self, jam, expected):
        assert status_of(row(jam=jam), NOW) == expected

    def test_closed_stale_and_unknown(self):
        assert status_of(row(closed=True), NOW) == "closed"
        assert status_of(row(ts=NOW - timedelta(hours=3)), NOW) == "stale"
        assert status_of(row(ts=None, jam=None), NOW) == "unknown"


def test_flatten_drops_repeated_joints():
    assert flatten(row()["geometry"]) == [[21.0, 105.85], [21.001, 105.85], [21.002, 105.85]]


def test_build_map_counts_and_ranks():
    rows = [row("a", "1.00"), row("b", "6.00"), row("c", "3.00", region="nga_tu_so"),
            row("d", "9.00", ts=NOW - timedelta(hours=5))]
    m = build_map(rows, NOW)
    assert m["stats"]["trung_tam"]["free"] == 1 and m["stats"]["trung_tam"]["congested"] == 1
    assert m["stats"]["trung_tam"]["stale"] == 1 and m["stats"]["nga_tu_so"]["busy"] == 1
    assert [s["segment_id"] for s in m["most_congested"]] == ["b", "c", "a"]  # stale "d" excluded
    assert m["data_is_stale"] is False
    json.dumps(m)  # plain JSON, no Decimal or datetime left


def test_fold_removes_vietnamese_accents():
    assert fold("Phố Bà Triệu") == "pho ba trieu"
    assert fold("Đường Láng") == "duong lang"


def test_search_splits_multi_road_names_and_ignores_accents():
    rows = [row("a", name="Pho Tay Son/Duong Lang/Duong Truong Chinh"), row("b", name="Pho Ba Trieu")]
    assert [p["name"] for p in search_places(rows, "láng")] == ["Duong Lang"]
    assert [p["name"] for p in search_places(rows, "bà triệu")] == ["Pho Ba Trieu"]
    assert search_places(rows, "x") == []  # too short


def test_graph_segments_drop_stale_speeds_and_mark_closed():
    segs = {s.segment_id: s for s in graph_segments([row("live"), row("old", ts=NOW - timedelta(hours=3)),
                                                     row("shut", closed=True)], NOW)}
    assert segs["live"].speed_kmh == 20.0
    assert segs["old"].speed_kmh is None and segs["old"].free_flow_kmh == 25.0
    assert segs["shut"].is_closed


class TestSegmentLoader:
    def test_rows_from_a_real_sample(self):
        snapshot = json.loads(SAMPLES[0].read_text())
        rows = list(segment_rows({**snapshot, "region": "trung_tam"}))
        assert len(rows) == len(snapshot["results"])
        sid, region, name, length, polylines, lat, lng = rows[0]
        assert sid == make_segment_id(snapshot["results"][0])  # same id as the speed data
        assert region == "trung_tam" and polylines and 20.9 < lat < 21.1 and 105.7 < lng < 106.0

    def test_newest_files_per_area(self, tmp_path):
        for region in ("a", "b"):
            for minute in range(3):
                (tmp_path / f"hanoi_flow_{region}_20261215T09{minute:02d}00Z.json").write_text("{}")
        (tmp_path / "hanoi_flow_a_20261215T090500Z.json").write_text("")  # empty file ignored
        picked = sorted(f.name for f in newest_files(tmp_path, 2))
        assert picked == ["hanoi_flow_a_20261215T090100Z.json", "hanoi_flow_a_20261215T090200Z.json",
                          "hanoi_flow_b_20261215T090100Z.json", "hanoi_flow_b_20261215T090200Z.json"]

    def test_load_is_idempotent(self, tmp_path):
        try:
            conn = connect(schema=f"test_seg_{uuid.uuid4().hex[:8]}")
        except Exception as e:  # noqa: BLE001
            pytest.skip(f"PostgreSQL not reachable ({type(e).__name__})")
        schema = conn.execute("SHOW search_path").fetchone()[0].strip('"')
        try:
            snapshot = json.loads(SAMPLES[0].read_text())
            f = tmp_path / "hanoi_flow_trung_tam_20261113T083547Z.json"
            f.write_text(json.dumps({**snapshot, "region": "trung_tam"}))
            rows = collect([f])
            first = load_segments(conn, rows)
            again = load_segments(conn, rows)
            assert first["changed"] == len(rows) and again["changed"] == 0
            assert conn.execute("SELECT count(*) FROM segment_geometry").fetchone()[0] == len(rows)
        finally:
            conn.rollback()
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
            conn.commit()
            conn.close()


class TestInferNames:
    # a horizontal road "Pho A/Pho B" and a vertical road "Pho C"; unnamed pieces touch them
    A_B = ("ab", "Pho A/Pho B", [[21.0, 105.80], [21.0, 105.81], [21.0, 105.82]])
    C = ("c", "Pho C", [[21.0, 105.83], [21.01, 105.83]])

    def names(self, *unnamed):
        from load.segments import infer_names
        return infer_names([self.A_B, self.C, *unnamed])

    def test_named_segments_keep_their_name(self):
        assert self.names()["ab"] == ("Pho A/Pho B", False)

    def test_connector_between_two_roads(self):
        # starts at the east end of A/B (so "Pho B"), ends on Pho C
        out = self.names(("x", None, [[21.0, 105.8201], [21.002, 105.8299]]))
        assert out["x"] == ("Nối Pho B → Pho C", True)

    def test_part_of_a_multi_road_name_follows_the_position(self):
        out = self.names(("x", None, [[21.0001, 105.8001], [21.002, 105.80]]))  # near the west end: Pho A
        assert out["x"] == ("Từ Pho A", True)

    def test_both_ends_on_the_same_road(self):
        out = self.names(("x", None, [[21.002, 105.8301], [21.008, 105.8301]]))
        assert out["x"] == ("Nhánh Pho C", True)

    def test_nothing_nearby(self):
        out = self.names(("x", None, [[21.2, 105.9], [21.201, 105.9]]))
        assert out["x"] == ("Đoạn chưa có tên", True)

    def test_inferred_names_are_not_searchable_places(self):
        rows = [row("a", name="Nối Pho A → Pho B"), row("b", name="Pho A")]
        rows[0]["name_inferred"] = True
        assert [p["name"] for p in search_places(rows, "pho a")] == ["Pho A"]


class TestForecastLabels:
    def test_level_uses_the_map_thresholds(self):
        from api.dashboard import level_of
        assert [level_of(j) for j in (0.0, 1.99, 2.0, 4.99, 5.0)] == ["free", "free", "busy", "busy", "congested"]

    def test_jam_factor_matches_the_transform_formula(self):
        from api.dashboard import jam_factor_of
        assert jam_factor_of(14.0, 25.0) == 4.4      # the worked example in transform.py
        assert jam_factor_of(30.0, 25.0) == 0.0      # faster than free flow is capped

    def test_label_forecast(self):
        from api.dashboard import label_forecast
        out = label_forecast({"speed_now_kmh": 20.0, "free_flow_kmh": 25.0, "forecasts": [
            {"minutes_ahead": 5, "predicted_speed_kmh": 19.0},
            {"minutes_ahead": 30, "predicted_speed_kmh": 10.0},
            {"minutes_ahead": 10, "predicted_speed_kmh": None}]})
        assert out["jam_now"] == 2.0 and out["status_now"] == "busy"   # 20 of 25 km/h: exactly on the busy threshold
        assert [f.get("predicted_status") for f in out["forecasts"]] == ["busy", "congested", None]

    def test_no_free_flow_means_no_labels(self):
        from api.dashboard import label_forecast
        assert "status_now" not in label_forecast({"speed_now_kmh": 20.0, "free_flow_kmh": 0.0, "forecasts": []})

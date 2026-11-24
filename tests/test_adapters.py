"""
test_adapters.py

Tests for transform/adapters.py: first on small synthetic data, then on the
real snapshots stored in data/samples/.

    pytest tests/test_adapters.py -v
"""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from transform.adapters import (
    adapt_result,
    adapt_snapshot,
    load_snapshot,
    make_segment_id,
)
from transform.transform import TransformError, transform_batch

SAMPLE_DIR = Path(__file__).resolve().parent.parent / "data" / "samples"
SAMPLE_FILES = sorted(SAMPLE_DIR.glob("*.json"))
EXPECTED_SEGMENTS = 366


def _result(lat=21.03, lng=105.85, speed=5.0, free_flow=10.0):
    return {
        "location": {
            "description": "Pho Test",
            "shape": {"links": [{"points": [{"lat": lat, "lng": lng}, {"lat": lat + 0.001, "lng": lng}]}]},
        },
        "currentFlow": {"speed": speed, "freeFlow": free_flow, "jamFactor": 2.0, "confidence": 0.8},
    }


# ---------------------------------------------------------------------------
# make_segment_id
# ---------------------------------------------------------------------------


class TestMakeSegmentId:
    def test_same_geometry_gives_same_id(self):
        assert make_segment_id(_result()) == make_segment_id(_result(speed=99))

    def test_different_geometry_gives_different_id(self):
        assert make_segment_id(_result(lat=21.03)) != make_segment_id(_result(lat=21.05))

    def test_tiny_coordinate_noise_is_ignored(self):
        assert make_segment_id(_result(lat=21.030001)) == make_segment_id(_result(lat=21.03))

    def test_id_is_12_hex_chars(self):
        sid = make_segment_id(_result())
        assert len(sid) == 12 and int(sid, 16) >= 0

    @pytest.mark.parametrize("bad", [{}, {"location": {}}, {"location": {"shape": {"links": []}}}])
    def test_missing_geometry_returns_none(self, bad):
        assert make_segment_id(bad) is None


# ---------------------------------------------------------------------------
# adapt_result / adapt_snapshot
# ---------------------------------------------------------------------------


class TestAdaptResult:
    def test_maps_fields_and_marks_unit_as_ms(self):
        raw = adapt_result(_result(speed=5.0, free_flow=10.0), "2026-11-13T08:35:47Z")
        assert raw["timestamp"] == "2026-11-13T08:35:47Z"
        assert raw["speedKmh"] == 5.0
        assert raw["freeFlowSpeedKmh"] == 10.0
        assert raw["speedUnit"] == "ms"
        assert raw["segmentId"] is not None

    def test_missing_current_flow_gives_none_fields(self):
        raw = adapt_result({"location": _result()["location"]}, "2026-11-13T08:35:47Z")
        assert raw["speedKmh"] is None and raw["freeFlowSpeedKmh"] is None

    def test_adapted_record_goes_through_transform_with_unit_conversion(self):
        # 5 m/s = 18 km/h, 10 m/s = 36 km/h -> ratio 0.5, jam factor 5
        raw = adapt_result(_result(speed=5.0, free_flow=10.0), "2026-11-13T08:35:47Z")
        clean, failed = transform_batch([raw])
        assert failed == []
        assert clean[0].speed_kmh == 18.0
        assert clean[0].free_flow_speed_kmh == 36.0
        assert clean[0].congestion_ratio == 0.5
        assert clean[0].jam_factor == 5.0

    def test_result_without_free_flow_is_reported_as_failed_not_raised(self):
        good = _result(lat=21.03)
        bad = _result(lat=21.05, free_flow=None)
        raws = adapt_snapshot({"sourceUpdated": "2026-11-13T08:35:47Z", "results": [good, bad]})
        clean, failed = transform_batch(raws)
        assert len(clean) == 1
        assert len(failed) == 1
        assert "Missing required fields" in failed[0]["error"]


class TestClosedRoads:
    def _closed_result(self, **flow):
        r = _result()
        r["currentFlow"] = {"freeFlow": 10.0, "traversability": "closed", "jamFactor": 10.0, **flow}
        return r

    def test_closed_road_without_speed_becomes_zero_speed_record(self):
        raw = adapt_result(self._closed_result(), "2026-11-13T08:35:47Z")
        assert raw["isClosed"] is True and raw["speedKmh"] == 0.0

    def test_closed_road_survives_transform_as_max_congestion(self):
        raw = adapt_result(self._closed_result(), "2026-11-13T08:35:47Z")
        clean, failed = transform_batch([raw])
        assert failed == []
        assert clean[0].is_closed is True
        assert clean[0].congestion_ratio == 0.0
        assert clean[0].jam_factor == 10.0

    def test_reported_speed_of_closed_road_is_kept(self):
        raw = adapt_result(self._closed_result(speed=2.0), "2026-11-13T08:35:47Z")
        assert raw["speedKmh"] == 2.0

    def test_open_road_missing_speed_is_still_a_failure(self):
        r = _result()
        del r["currentFlow"]["speed"]
        raw = adapt_result(r, "2026-11-13T08:35:47Z")
        assert raw["isClosed"] is False
        clean, failed = transform_batch([raw])
        assert clean == [] and len(failed) == 1

    def test_missing_traversability_is_not_closed(self):
        assert adapt_result(_result(), "2026-11-13T08:35:47Z")["isClosed"] is False

    def test_closed_road_without_free_flow_still_fails(self):
        raw = adapt_result(self._closed_result(freeFlow=None), "2026-11-13T08:35:47Z")
        _, failed = transform_batch([raw])
        assert len(failed) == 1


class TestRegionPassThrough:
    def test_region_tag_reaches_the_record(self):
        snap = {"sourceUpdated": "2026-11-13T08:35:47Z", "region": "nga_tu_so", "results": [_result()]}
        clean, _ = transform_batch(adapt_snapshot(snap))
        assert clean[0].region == "nga_tu_so"

    def test_untagged_snapshot_gives_none_region(self):
        snap = {"sourceUpdated": "2026-11-13T08:35:47Z", "results": [_result()]}
        clean, _ = transform_batch(adapt_snapshot(snap))
        assert clean[0].region is None


class TestAdaptSnapshot:
    @pytest.mark.parametrize("bad", [{}, {"sourceUpdated": "2026-11-13T08:35:47Z"}, {"results": []}])
    def test_malformed_snapshot_raises(self, bad):
        with pytest.raises(TransformError, match="sourceUpdated"):
            adapt_snapshot(bad)

    def test_empty_results_gives_empty_list(self):
        assert adapt_snapshot({"sourceUpdated": "2026-11-13T08:35:47Z", "results": []}) == []


# ---------------------------------------------------------------------------
# Real sample files in data/samples/
# ---------------------------------------------------------------------------


def test_sample_files_exist():
    assert len(SAMPLE_FILES) >= 3, f"expected sample snapshots in {SAMPLE_DIR}"


@pytest.mark.parametrize("path", SAMPLE_FILES, ids=lambda p: p.name)
class TestRealSnapshots:
    @pytest.fixture
    def snapshot(self, path):
        return load_snapshot(path)

    @pytest.fixture
    def transformed(self, snapshot):
        return transform_batch(adapt_snapshot(snapshot))

    def test_produces_all_segments_without_errors(self, transformed):
        clean, failed = transformed
        assert failed == []
        assert len(clean) == EXPECTED_SEGMENTS

    def test_segment_ids_are_unique(self, transformed):
        clean, _ = transformed
        assert len({r.segment_id for r in clean}) == EXPECTED_SEGMENTS

    def test_timestamp_comes_from_source_updated(self, snapshot, transformed):
        clean, _ = transformed
        expected = datetime.fromisoformat(snapshot["sourceUpdated"].replace("Z", "+00:00"))
        assert all(r.timestamp == expected for r in clean)
        assert expected.tzinfo == timezone.utc

    def test_congestion_ratio_in_range(self, transformed):
        clean, _ = transformed
        assert all(0.0 <= r.congestion_ratio <= 1.0 for r in clean)

    def test_jam_factor_in_range(self, transformed):
        clean, _ = transformed
        assert all(0.0 <= r.jam_factor <= 10.0 for r in clean)

    def test_provider_jam_factor_and_confidence_survive_transform(self, transformed):
        clean, _ = transformed
        assert all(r.source_jam_factor is not None for r in clean)
        assert all(0.0 <= r.source_jam_factor <= 10.0 for r in clean)
        assert all(r.confidence is not None and 0.0 <= r.confidence <= 1.0 for r in clean)

    def test_no_sample_segment_is_closed(self, transformed):
        clean, _ = transformed
        assert not any(r.is_closed for r in clean)

    def test_speeds_are_plausible_kmh(self, transformed):
        # Sample data: freeFlow 1.39..12.78 m/s -> ~5..46 km/h. If the m/s
        # conversion were skipped, values would be 3.6x too small.
        clean, _ = transformed
        assert all(0.0 <= r.speed_kmh <= 130 for r in clean)
        assert max(r.free_flow_speed_kmh for r in clean) > 40
        assert all(r.free_flow_speed_kmh > 0 for r in clean)


def test_segment_ids_are_stable_across_snapshots():
    id_sets = [
        {r.segment_id for r in transform_batch(adapt_snapshot(load_snapshot(p)))[0]}
        for p in SAMPLE_FILES
    ]
    assert set.intersection(*id_sets) == id_sets[0]
    assert len(id_sets[0]) == EXPECTED_SEGMENTS

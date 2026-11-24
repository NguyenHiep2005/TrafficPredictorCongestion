"""
test_spark_job.py

The Spark job must give the same numbers as the Python reference
(transform.adapters + transform.transform). Needs pyspark and Java; skipped
if pyspark is not installed. The first test starts a local JVM (~15 s).
"""

import json
from datetime import timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from spark_jobs.transform_job import build_spark, read_snapshots, run, transform  # noqa: E402
from transform.adapters import adapt_snapshot, load_snapshot  # noqa: E402
from transform.transform import transform_batch  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
SAMPLES = sorted((ROOT / "data" / "samples").glob("*.json"))
FIELDS = ["speed_kmh", "free_flow_speed_kmh", "congestion_ratio", "jam_factor",
          "source_jam_factor", "confidence", "is_closed", "region"]


@pytest.fixture(scope="module")
def spark():
    session = build_spark("local[2]")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _result(lat=21.03, speed=5.0, free_flow=10.0, traversability="open", jam=2.0, conf=0.8):
    flow = {"freeFlow": free_flow, "jamFactor": jam, "confidence": conf, "traversability": traversability}
    if speed is not None:
        flow["speed"] = speed
    return {
        "location": {"description": "Pho Test",
                     "shape": {"links": [{"points": [{"lat": lat, "lng": 105.85}, {"lat": lat + 0.001, "lng": 105.85}]}]}},
        "currentFlow": flow,
    }


def _write(dirpath: Path, name: str, *results, ts="2026-11-13T08:35:47Z", region="test"):
    snap = {"sourceUpdated": ts, "results": list(results)}
    if region:
        snap["region"] = region
    (dirpath / name).write_text(json.dumps(snap))


def _python_reference(paths):
    ref = {}
    for p in paths:
        clean, failed = transform_batch(adapt_snapshot(load_snapshot(p)), dedupe=False)
        assert failed == []
        for r in clean:
            ref[(r.segment_id, r.timestamp)] = tuple(getattr(r, f) for f in FIELDS)
    return ref


def _spark_rows(df):
    out = {}
    for row in df.collect():
        # collect() returns naive datetimes in the session time zone, which build_spark pins to UTC
        ts = row["timestamp"].replace(tzinfo=timezone.utc)
        out[(row["segment_id"], ts)] = tuple(row[f] for f in FIELDS)
    return out


class TestParityWithPythonReference:
    def test_real_samples_match_exactly(self, spark):
        clean, rejected = transform(read_snapshots(spark, str(ROOT / "data" / "samples" / "*.json")))
        spark_rows = _spark_rows(clean)
        ref = _python_reference(SAMPLES)
        assert rejected.count() == 0
        assert len(spark_rows) == len(ref) == 366 * len(SAMPLES)
        # same keys -> same segment ids and timestamps
        assert set(spark_rows) == set(ref)

    def test_real_samples_values_match(self, spark):
        clean, _ = transform(read_snapshots(spark, str(ROOT / "data" / "samples" / "*.json")))
        spark_rows, ref = _spark_rows(clean), _python_reference(SAMPLES)
        mismatches = [k for k in ref if spark_rows[k] != ref[k]]
        assert mismatches == [], f"{len(mismatches)} rows differ, e.g. {ref[mismatches[0]]} vs {spark_rows[mismatches[0]]}"

    def test_collected_raw_data_matches_too(self, spark):
        raw = sorted((ROOT / "data" / "raw").glob("hanoi_flow_*.json"))
        raw = [p for p in raw if p.stat().st_size > 0][:12]  # a slice keeps the test fast
        if not raw:
            pytest.skip("no collected data in data/raw")
        clean, rejected = transform(read_snapshots(spark, [str(p) for p in raw]))
        assert rejected.count() == 0
        spark_rows, ref = _spark_rows(clean), _python_reference(raw)
        assert set(spark_rows) == set(ref)
        assert [k for k in ref if spark_rows[k] != ref[k]] == []


class TestBehaviour:
    def test_closed_road_without_speed_is_kept_as_max_congestion(self, spark, tmp_path):
        _write(tmp_path, "a.json", _result(speed=None, traversability="closed"))
        clean, rejected = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        row = clean.collect()[0]
        assert rejected.count() == 0
        assert row["is_closed"] is True and row["speed_kmh"] == 0.0
        assert row["congestion_ratio"] == 0.0 and row["jam_factor"] == 10.0

    def test_open_road_without_speed_is_rejected_with_reason(self, spark, tmp_path):
        _write(tmp_path, "a.json", _result(lat=21.03), _result(lat=21.05, speed=None))
        clean, rejected = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        assert clean.count() == 1
        assert [r["reject_reason"] for r in rejected.collect()] == ["Missing required fields: speedKmh"]

    def test_zero_free_flow_and_negative_speed_rejected(self, spark, tmp_path):
        _write(tmp_path, "a.json", _result(lat=21.01, free_flow=0.0), _result(lat=21.02, speed=-1.0))
        _, rejected = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        assert sorted(r["reject_reason"] for r in rejected.collect()) == [
            "free_flow_speed_kmh must be > 0", "negative speed is not valid"]

    def test_missing_geometry_is_rejected(self, spark, tmp_path):
        bad = {"currentFlow": {"speed": 5.0, "freeFlow": 10.0}}
        _write(tmp_path, "a.json", bad)
        clean, rejected = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        assert clean.count() == 0 and rejected.collect()[0]["reject_reason"].endswith("segmentId")

    def test_ratio_is_capped_at_one(self, spark, tmp_path):
        _write(tmp_path, "a.json", _result(speed=20.0, free_flow=10.0))
        clean, _ = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        row = clean.collect()[0]
        assert row["congestion_ratio"] == 1.0 and row["jam_factor"] == 0.0

    def test_history_is_kept_but_exact_duplicates_collapse(self, spark, tmp_path):
        _write(tmp_path, "a.json", _result(), ts="2026-11-13T08:35:47Z")
        _write(tmp_path, "b.json", _result(), ts="2026-11-13T08:40:47Z")
        _write(tmp_path, "c.json", _result(), ts="2026-11-13T08:40:47Z")  # same reading delivered twice
        clean, _ = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        assert clean.count() == 2

    def test_empty_and_corrupt_files_do_not_break_the_job(self, spark, tmp_path):
        _write(tmp_path, "good.json", _result())
        (tmp_path / "empty.json").write_bytes(b"")
        (tmp_path / "corrupt.json").write_text("{not json")
        clean, _ = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        assert clean.count() == 1

    def test_invalid_timestamp_is_rejected(self, spark, tmp_path):
        _write(tmp_path, "a.json", _result(), ts="not-a-date")
        clean, rejected = transform(read_snapshots(spark, str(tmp_path / "*.json")))
        assert clean.count() == 0 and rejected.collect()[0]["reject_reason"] == "invalid timestamp format"


class TestRun:
    def test_writes_partitioned_parquet_latest_and_is_idempotent(self, spark, tmp_path):
        raw, out = tmp_path / "raw", tmp_path / "out"
        raw.mkdir()
        _write(raw, "a.json", _result(lat=21.03), _result(lat=21.05, speed=None), ts="2026-11-13T08:35:47Z")
        _write(raw, "b.json", _result(lat=21.03, speed=8.0), ts="2026-11-14T00:05:00Z")
        counts = run(spark, str(raw / "*.json"), str(out))
        assert counts == {"clean": 2, "latest": 1, "rejected": 1}
        assert sorted(p.name for p in (out / "clean").glob("date=*")) == ["date=2026-11-13", "date=2026-11-14"]
        latest = spark.read.parquet(str(out / "latest")).collect()
        assert len(latest) == 1 and latest[0]["speed_kmh"] == 28.8  # 8 m/s, the newer reading
        assert run(spark, str(raw / "*.json"), str(out)) == counts  # rerun -> same result

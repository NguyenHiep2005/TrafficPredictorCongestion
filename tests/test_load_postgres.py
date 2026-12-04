"""
test_load_postgres.py

Unit tests for row conversion, plus integration tests against the PostgreSQL
service from docker-compose.yml (skipped when it is not reachable). Integration
tests work in their own throw-away schema, so real data is never touched.
"""

import uuid
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg import sql

from load.postgres_loader import HIVE_NULL, apply_schema, connect, load, read_rows, to_row

T1 = datetime(2026, 11, 13, 8, 35, 47, tzinfo=timezone.utc)
T2 = datetime(2026, 11, 13, 8, 40, 47, tzinfo=timezone.utc)


def _rec(segment="seg1", ts=T1, region="r1", speed=14.0, ff=25.0, ratio=0.56, jam=4.4, sjam=2.9, conf=0.84, closed=False):
    return {"segment_id": segment, "timestamp": ts, "region": region, "speed_kmh": speed,
            "free_flow_speed_kmh": ff, "congestion_ratio": ratio, "jam_factor": jam,
            "source_jam_factor": sjam, "confidence": conf, "is_closed": closed}


def _write_parquet(path, records):
    """Write records the way the Spark job lays them out: hive partitions date=/region=."""
    table = pa.Table.from_pylist([
        {**r, "date": r["timestamp"].date(), "timestamp": r["timestamp"].replace(tzinfo=None)} for r in records
    ])
    pq.write_to_dataset(table, root_path=str(path), partition_cols=["date", "region"])


class TestToRow:
    def test_naive_timestamp_is_utc(self):
        row = to_row(_rec(ts=datetime(2026, 11, 13, 8, 35, 47)))
        assert row[1] == T1 and row[1].tzinfo is not None

    def test_aware_timestamp_is_converted_to_utc(self):
        from datetime import timedelta
        local = datetime(2026, 11, 13, 15, 35, 47, tzinfo=timezone(timedelta(hours=7)))
        assert to_row(_rec(ts=local))[1] == T1

    def test_hive_null_region_becomes_none(self):
        assert to_row(_rec(region=HIVE_NULL))[2] is None
        assert to_row(_rec(region=None))[2] is None

    def test_order_matches_columns(self):
        row = to_row(_rec())
        assert row[0] == "seg1" and row[3] == 14.0 and row[9] is False


@pytest.fixture
def conn():
    try:
        c = connect(schema=f"test_load_{uuid.uuid4().hex[:8]}")
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"PostgreSQL not reachable ({type(e).__name__}); start it with `docker compose up -d postgres`")
    schema = c.execute("SHOW search_path").fetchone()[0].strip('"')
    yield c
    c.rollback()
    c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
    c.commit()
    c.close()


def _count(conn, table="traffic_readings"):
    return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


class TestLoad:
    def test_loads_history_and_latest(self, conn):
        rows = [to_row(_rec("a", T1)), to_row(_rec("a", T2, speed=20.0)), to_row(_rec("b", T1))]
        stats = load(conn, iter(rows))
        assert stats == {"staged": 3, "history_changed": 3, "latest_changed": 2}
        assert _count(conn) == 3 and _count(conn, "latest_readings") == 2
        latest = conn.execute("SELECT ts, speed_kmh FROM latest_readings WHERE segment_id='a'").fetchone()
        assert latest[0] == T2 and float(latest[1]) == 20.0

    def test_reload_is_idempotent_and_rewrites_nothing(self, conn):
        rows = [to_row(_rec("a", T1)), to_row(_rec("b", T1))]
        load(conn, iter(rows))
        again = load(conn, iter(rows))
        assert again["history_changed"] == 0 and again["latest_changed"] == 0
        assert _count(conn) == 2

    def test_changed_values_are_updated(self, conn):
        load(conn, iter([to_row(_rec("a", T1, speed=14.0))]))
        stats = load(conn, iter([to_row(_rec("a", T1, speed=15.0))]))
        assert stats["history_changed"] == 1 and _count(conn) == 1
        assert float(conn.execute("SELECT speed_kmh FROM traffic_readings").fetchone()[0]) == 15.0

    def test_latest_never_moves_backwards(self, conn):
        load(conn, iter([to_row(_rec("a", T2, speed=20.0))]))
        load(conn, iter([to_row(_rec("a", T1, speed=5.0))]))  # older data arrives late
        assert _count(conn) == 2
        assert float(conn.execute("SELECT speed_kmh FROM latest_readings").fetchone()[0]) == 20.0

    def test_same_reading_from_two_regions_keeps_one_row(self, conn):
        load(conn, iter([to_row(_rec("a", T1, region="trung_tam")), to_row(_rec("a", T1, region="nga_tu_so"))]))
        assert _count(conn) == 1
        assert conn.execute("SELECT region FROM traffic_readings").fetchone()[0] == "nga_tu_so"  # deterministic

    def test_failure_rolls_everything_back(self, conn):
        apply_schema(conn)
        conn.commit()
        bad = [to_row(_rec("a", T1)), to_row(_rec("b", T1, ratio=1.5))]  # violates CHECK (ratio <= 1)
        with pytest.raises(Exception):
            load(conn, iter(bad))
        conn.rollback()
        assert _count(conn) == 0 and _count(conn, "latest_readings") == 0

    def test_closed_road_roundtrip(self, conn):
        load(conn, iter([to_row(_rec("a", T1, speed=0.0, ratio=0.0, jam=10.0, closed=True))]))
        assert conn.execute("SELECT is_closed, jam_factor FROM traffic_readings").fetchone() == (True, 10)


class TestFromParquet:
    def test_reads_hive_partitioned_dataset(self, conn, tmp_path):
        _write_parquet(tmp_path, [_rec("a", T1, region="r1"), _rec("b", T2, region="r2")])
        stats = load(conn, read_rows(tmp_path))
        assert stats["staged"] == 2 and _count(conn) == 2
        assert {r[0] for r in conn.execute("SELECT region FROM traffic_readings")} == {"r1", "r2"}

    def test_since_filters_by_day(self, conn, tmp_path):
        next_day = datetime(2026, 11, 14, 1, 0, tzinfo=timezone.utc)
        _write_parquet(tmp_path, [_rec("a", T1), _rec("a", next_day)])
        assert load(conn, read_rows(tmp_path, since=date(2026, 11, 14)))["staged"] == 1

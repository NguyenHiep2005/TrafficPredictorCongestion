"""
test_quality.py

Freshness check against the PostgreSQL service (skipped when it is not
reachable). Each test works in its own throw-away schema.
"""

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from psycopg import sql

from load.postgres_loader import apply_schema, connect, load, to_row
from load.quality import QualityError, check_freshness

T1 = datetime(2026, 11, 13, 8, 35, 47, tzinfo=timezone.utc)


def _rec(segment, ts):
    return {"segment_id": segment, "timestamp": ts, "region": "r1", "speed_kmh": 14.0,
            "free_flow_speed_kmh": 25.0, "congestion_ratio": 0.56, "jam_factor": 4.4,
            "source_jam_factor": 2.9, "confidence": 0.84, "is_closed": False}


@pytest.fixture
def conn():
    try:
        c = connect(schema=f"test_quality_{uuid.uuid4().hex[:8]}")
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"PostgreSQL not reachable ({type(e).__name__}); start it with `docker compose up -d postgres`")
    schema = c.execute("SHOW search_path").fetchone()[0].strip('"')
    yield c
    c.rollback()
    c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
    c.commit()
    c.close()


def test_empty_table_fails(conn):
    apply_schema(conn)
    with pytest.raises(QualityError, match="empty"):
        check_freshness(conn, now=T1)


def test_fresh_data_passes(conn):
    load(conn, iter([to_row(_rec("a", T1)), to_row(_rec("b", T1 - timedelta(minutes=5)))]))
    summary = check_freshness(conn, timedelta(hours=2), now=T1 + timedelta(minutes=30))
    assert summary["rows"] == 2 and summary["segments"] == 2 and summary["age_minutes"] == 30


def test_stale_data_fails(conn):
    load(conn, iter([to_row(_rec("a", T1))]))
    with pytest.raises(QualityError, match="old"):
        check_freshness(conn, timedelta(hours=2), now=T1 + timedelta(hours=3))

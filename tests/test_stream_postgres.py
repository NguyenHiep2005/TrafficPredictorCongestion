import json
import uuid
from pathlib import Path

import pytest
from psycopg import sql

from load.postgres_loader import connect
from streaming.messages import message_to_raw_record, snapshot_to_messages
from streaming.sink import FanOut, PostgresSink
from transform.transform import transform_batch

SAMPLE = sorted((Path(__file__).resolve().parent.parent / "data" / "samples").glob("*.json"))[0]


def sample_records():
    snapshot = {**json.loads(SAMPLE.read_text()), "region": "trung_tam"}
    raws = [message_to_raw_record(value) for _, value in snapshot_to_messages(snapshot)]
    clean, failed = transform_batch(raws, dedupe=False)
    assert clean and not failed
    return clean


def test_fan_out_calls_every_sink_in_order():
    calls = []
    FanOut(lambda r: calls.append(("a", len(r))), lambda r: calls.append(("b", len(r))))([1, 2])
    assert calls == [("a", 2), ("b", 2)]


def test_fan_out_stops_on_failure_so_offsets_are_not_committed():
    calls = []

    def broken(records):
        raise RuntimeError("database down")

    with pytest.raises(RuntimeError):
        FanOut(broken, lambda r: calls.append(r))([1])
    assert calls == []


@pytest.fixture
def schema():
    name = f"test_stream_{uuid.uuid4().hex[:8]}"
    try:
        connect(schema=name).close()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"PostgreSQL not reachable ({type(e).__name__})")
    yield name
    with connect() as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


def test_postgres_sink_upserts_and_redelivery_changes_nothing(schema):
    records = sample_records()
    sink = PostgresSink(lambda: connect(schema=schema))
    sink(records)
    sink(records)  # at-least-once: the same batch delivered again
    with connect(schema=schema) as conn:
        rows, latest = conn.execute(
            "SELECT (SELECT count(*) FROM traffic_readings), (SELECT count(*) FROM latest_readings)").fetchone()
    assert rows == len({(r.segment_id, r.timestamp) for r in records})
    assert latest == len({r.segment_id for r in records})


def test_empty_batch_does_not_connect():
    def fail():
        raise AssertionError("should not connect")

    PostgresSink(fail)([])

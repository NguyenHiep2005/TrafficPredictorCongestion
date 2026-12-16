import json
from collections import namedtuple
from pathlib import Path

import pytest

from streaming.consumer import consume_loop, process_payloads
from streaming.messages import encode, message_to_raw_record, snapshot_to_messages
from streaming.producer import DEFAULT_TOPIC, FilePublisher, publish_snapshot, read_snapshots
from streaming.sink import JsonlSink
from transform.adapters import load_snapshot
from transform.transform import TransformError, transform_batch

SAMPLES = sorted((Path(__file__).resolve().parent.parent / "data" / "samples").glob("*.json"))
Msg = namedtuple("Msg", "value")


def _result(lat=21.03, speed=5.0, free_flow=10.0):
    return {
        "location": {"shape": {"links": [{"points": [{"lat": lat, "lng": 105.85}, {"lat": lat + 0.001, "lng": 105.85}]}]}},
        "currentFlow": {"speed": speed, "freeFlow": free_flow, "jamFactor": 2.0, "confidence": 0.8, "traversability": "open"},
    }


def _snapshot(*results, ts="2026-11-13T08:35:47Z"):
    return {"sourceUpdated": ts, "region": "test", "results": list(results)}


class _Future:
    def __init__(self, error=None):
        self.error = error

    def get(self, timeout=None):
        if self.error:
            raise self.error


class FakeProducer:
    def __init__(self, fail_get=False):
        self.sent, self.flushed, self.closed, self.fail_get = [], 0, False, fail_get

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        return _Future(OSError("rejected by broker") if self.fail_get else None)

    def close(self, timeout=None):
        self.closed = True

    def flush(self):
        self.flushed += 1


class FakeConsumer:
    def __init__(self, polls):
        self.polls, self.commits = list(polls), 0

    def poll(self, timeout_ms=0, max_records=None):
        return {"tp": [Msg(p) for p in self.polls.pop(0)]} if self.polls else {}

    def commit(self):
        self.commits += 1


class TestMessages:
    def test_one_message_per_result_keyed_by_segment(self):
        msgs = snapshot_to_messages(_snapshot(_result(21.03), _result(21.05)))
        assert len(msgs) == 2
        assert msgs[0][0] != msgs[1][0] and all(len(k) == 12 for k, _ in msgs)
        assert msgs[0][1]["sourceUpdated"] == "2026-11-13T08:35:47Z"
        assert msgs[0][1]["region"] == "test"

    def test_malformed_snapshot_raises(self):
        with pytest.raises(TransformError):
            snapshot_to_messages({"results": []})

    def test_message_roundtrip_into_transform(self):
        (_, value), = snapshot_to_messages(_snapshot(_result()))
        clean, failed = transform_batch([message_to_raw_record(json.loads(encode(value)))])
        assert failed == [] and clean[0].congestion_ratio == 0.5 and clean[0].region == "test"


class TestPublish:
    def test_publishes_all_messages_to_topic_and_flushes(self):
        p = FakeProducer()
        n = publish_snapshot(p, _snapshot(_result(21.03), _result(21.05)))
        assert n == 2 and p.flushed == 1
        assert {t for t, _, _ in p.sent} == {DEFAULT_TOPIC}

    def test_real_sample_publishes_all_segments(self):
        p = FakeProducer()
        n = publish_snapshot(p, load_snapshot(SAMPLES[0]))
        assert n == 366 and len({k for _, k, _ in p.sent}) == 366


class TestProcessPayloads:
    def test_good_and_bad_messages_are_separated(self):
        good = encode(snapshot_to_messages(_snapshot(_result()))[0][1])
        clean, failed = process_payloads([good, b"not json", encode({"unexpected": 1})])
        assert len(clean) == 1
        assert len(failed) == 2 and all("malformed message" in f["error"] for f in failed)

    def test_non_numeric_speed_goes_to_dead_letter_instead_of_stopping_the_consumer(self):
        good = encode(snapshot_to_messages(_snapshot(_result()))[0][1])
        bad = encode(snapshot_to_messages(_snapshot(_result(speed="abc")))[0][1])
        clean, failed = process_payloads([bad, good])
        assert len(clean) == 1 and "must be a number" in failed[0]["error"]

    def test_record_rejected_by_transform_goes_to_failed(self):
        bad = encode(snapshot_to_messages(_snapshot(_result(free_flow=None)))[0][1])
        clean, failed = process_payloads([bad])
        assert clean == [] and "Missing required fields" in failed[0]["error"]

    def test_history_is_not_deduplicated(self):
        # same segment, two snapshots in one poll: both readings must survive
        a = encode(snapshot_to_messages(_snapshot(_result(), ts="2026-11-13T08:35:47Z"))[0][1])
        b = encode(snapshot_to_messages(_snapshot(_result(), ts="2026-11-13T08:40:47Z"))[0][1])
        clean, _ = process_payloads([a, b])
        assert len(clean) == 2


class TestConsumeLoop:
    def test_processes_batches_commits_and_routes_failures(self):
        good = encode(snapshot_to_messages(_snapshot(_result()))[0][1])
        consumer = FakeConsumer([[good, b"garbage"], [good]])
        sunk, dead = [], []
        stats = consume_loop(consumer, sunk.extend, dead.append, max_idle_polls=2)
        assert stats == {"clean": 2, "failed": 1, "polls": 2}
        assert len(sunk) == 2 and len(dead) == 1
        assert consumer.commits == 2

    def test_does_not_commit_if_sink_fails(self):
        good = encode(snapshot_to_messages(_snapshot(_result()))[0][1])
        consumer = FakeConsumer([[good]])

        def broken_sink(_):
            raise OSError("disk full")

        with pytest.raises(OSError):
            consume_loop(consumer, broken_sink, lambda f: None, max_idle_polls=1)
        assert consumer.commits == 0  # message will be re-delivered

    def test_empty_polls_do_not_commit(self):
        consumer = FakeConsumer([])
        assert consume_loop(consumer, lambda r: None, lambda f: None, max_idle_polls=3)["polls"] == 0
        assert consumer.commits == 0

    def test_real_samples_end_to_end(self):
        p = FakeProducer()
        for f in SAMPLES:
            publish_snapshot(p, load_snapshot(f))
        payloads = [encode(v) for _, _, v in p.sent]
        consumer = FakeConsumer([payloads[i : i + 500] for i in range(0, len(payloads), 500)])
        sunk, dead = [], []
        stats = consume_loop(consumer, sunk.extend, dead.append, max_idle_polls=1)
        assert dead == []
        assert stats["clean"] == 366 * len(SAMPLES)  # full history kept


class TestJsonlSink:
    def test_writes_rows_per_day(self, tmp_path):
        clean, _ = process_payloads(
            [encode(snapshot_to_messages(_snapshot(_result(), ts="2026-11-13T23:59:00Z"))[0][1]),
             encode(snapshot_to_messages(_snapshot(_result(), ts="2026-11-14T00:01:00Z"))[0][1])]
        )
        JsonlSink(tmp_path)(clean)
        assert sorted(f.name for f in tmp_path.iterdir()) == ["clean_20261113.jsonl", "clean_20261114.jsonl"]
        row = json.loads((tmp_path / "clean_20261113.jsonl").read_text().splitlines()[0])
        assert row["region"] == "test" and row["timestamp"].startswith("2026-11-13T23:59")

    def test_empty_list_writes_nothing(self, tmp_path):
        JsonlSink(tmp_path / "out")([])
        assert not (tmp_path / "out").exists()


class TestReadSnapshots:
    def test_skips_empty_and_corrupt_files(self, tmp_path, capsys):
        (tmp_path / "a_good.json").write_text(json.dumps(_snapshot(_result())))
        (tmp_path / "b_empty.json").write_bytes(b"")
        (tmp_path / "c_corrupt.json").write_text("{not json")
        (tmp_path / "d_good.json").write_text(json.dumps(_snapshot(_result())))
        names = [p.name for p, _ in read_snapshots(tmp_path)]
        assert names == ["a_good.json", "d_good.json"]
        out = capsys.readouterr().out
        assert "b_empty.json" in out and "c_corrupt.json" in out


class TestPublishSnapshotDeliveryErrors:
    def test_rejected_message_raises_even_though_flush_succeeded(self):
        with pytest.raises(OSError, match="rejected"):
            publish_snapshot(FakeProducer(fail_get=True), _snapshot(_result()))


class TestFilePublisher:
    def _write(self, d, name, ts="2026-11-13T08:35:47Z"):
        (d / name).write_text(json.dumps(_snapshot(_result(), ts=ts)))

    def test_publishes_each_file_once_across_calls_and_restarts(self, tmp_path):
        self._write(tmp_path, "hanoi_flow_test_20261113T083547Z.json")
        producer = FakeProducer()
        pub = FilePublisher(tmp_path, producer_factory=lambda: producer)
        assert pub.publish_pending() == 1
        assert pub.publish_pending() == 0  # nothing new
        # a brand-new publisher (process restart) reads the state file
        assert FilePublisher(tmp_path, producer_factory=lambda: producer).publish_pending() == 0
        assert len(producer.sent) == 1

    def test_new_file_is_picked_up_later(self, tmp_path):
        self._write(tmp_path, "hanoi_flow_test_20261113T083547Z.json")
        pub = FilePublisher(tmp_path, producer_factory=FakeProducer)
        pub.publish_pending()
        self._write(tmp_path, "hanoi_flow_test_20261113T084047Z.json", ts="2026-11-13T08:40:47Z")
        assert pub.publish_pending() == 1

    def test_kafka_failure_marks_nothing_and_next_call_catches_up(self, tmp_path):
        self._write(tmp_path, "hanoi_flow_test_20261113T083547Z.json")
        self._write(tmp_path, "hanoi_flow_test_20261113T084047Z.json", ts="2026-11-13T08:40:47Z")
        bad, good = FakeProducer(fail_get=True), FakeProducer()
        producers = iter([bad, good])
        pub = FilePublisher(tmp_path, producer_factory=lambda: next(producers))
        with pytest.raises(OSError):
            pub.publish_pending()
        assert bad.closed  # broken producer is discarded
        assert not (tmp_path / ".published").exists()
        assert pub.publish_pending() == 2  # backlog delivered with a fresh producer
        assert len(good.sent) == 2

    def test_unreadable_files_are_skipped_not_marked(self, tmp_path, capsys):
        (tmp_path / "hanoi_flow_test_20261113T083547Z.json").write_bytes(b"")
        self._write(tmp_path, "hanoi_flow_test_20261113T084047Z.json", ts="2026-11-13T08:40:47Z")
        pub = FilePublisher(tmp_path, producer_factory=FakeProducer)
        assert pub.publish_pending() == 1
        assert "unreadable" in capsys.readouterr().out
        assert (tmp_path / ".published").read_text().split() == ["hanoi_flow_test_20261113T084047Z.json"]

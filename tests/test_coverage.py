from datetime import datetime, timedelta, timezone

from check_coverage import analyse, snapshot_times, verdict


def _times(start, n, step_min=5):
    return [start + timedelta(minutes=step_min * i) for i in range(n)]


START = datetime(2026, 11, 2, 0, 0, tzinfo=timezone.utc)  # a Monday


def test_snapshot_times_reads_names_and_skips_empty(tmp_path):
    (tmp_path / "hanoi_flow_trung_tam_20261124T074702Z.json").write_text("{}")
    (tmp_path / "hanoi_flow_trung_tam_20261124T075702Z.json").write_bytes(b"")  # crash leftover
    (tmp_path / "hanoi_flow_nga_tu_so_20261124T074702Z.json").write_text("{}")
    assert snapshot_times(tmp_path, "trung_tam") == [datetime(2026, 11, 24, 7, 47, 2, tzinfo=timezone.utc)]


def test_few_snapshots_is_not_enough():
    r = analyse(_times(START, 30))
    assert not all(ok for ok, _ in verdict(r))


def test_three_weeks_of_continuous_data_passes():
    r = analyse(_times(START, 21 * 24 * 12))
    assert r["span_days"] > 20 and r["weekend_days"] >= 4 and r["thin_buckets"] == []
    assert all(ok for ok, _ in verdict(r))


def test_gaps_lower_completeness_and_are_reported():
    times = _times(START, 100) + _times(START + timedelta(days=2), 100)
    r = analyse(times)
    assert r["completeness"] < 0.5 and r["big_gaps"]


def test_weekdays_only_fails_weekend_check():
    r = analyse(_times(START, 4 * 24 * 12))  # Mon-Thu only (Hanoi is UTC+7, so 5 days would touch Saturday)
    assert r["weekend_days"] == 0
    assert not dict((t.split(":")[0], ok) for ok, t in verdict(r))["weekend days covered"]

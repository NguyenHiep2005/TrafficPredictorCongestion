"""
check_coverage.py

Is the collected data big enough (and varied enough) to train a forecasting
model? Reads only the file NAMES in data/raw (fast, no JSON parsing).

    python check_coverage.py                    # reference region: trung_tam
    python check_coverage.py --region nga_tu_so --raw-dir data/raw

The thresholds below are rules of thumb, not hard laws; the definitive test is
a learning curve (does validation error stop improving when you add data?).
"""

from __future__ import annotations

import argparse
import re
import statistics
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

VN = timezone(timedelta(hours=7))  # Hanoi local time: traffic follows local hours
MIN_DAYS = 14
MIN_WEEKEND_DAYS = 4          # two full weekends
MIN_PER_BUCKET = 20           # snapshots per (hour of day x weekday/weekend) cell
MIN_COMPLETENESS = 0.85       # observed / expected snapshots
GAP_MIN = 30                  # minutes: a gap longer than this is reported

_NAME = re.compile(r"hanoi_flow_(?P<region>.+)_(?P<ts>\d{8}T\d{6}Z)\.json$")


def snapshot_times(raw_dir: str | Path, region: str) -> list[datetime]:
    """UTC times of all non-empty snapshot files of a region, sorted."""
    times = []
    for f in Path(raw_dir).glob("hanoi_flow_*.json"):
        m = _NAME.match(f.name)
        if m and m["region"] == region and f.stat().st_size > 0:
            times.append(datetime.strptime(m["ts"], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc))
    return sorted(set(times))


def analyse(times: list[datetime]) -> dict:
    if len(times) < 2:
        return {"n": len(times)}
    gaps = [(b - a) for a, b in zip(times, times[1:])]
    median_gap = statistics.median(gaps)
    span = times[-1] - times[0]
    local = [t.astimezone(VN) for t in times]
    days = {t.date() for t in local}
    buckets = Counter((t.hour, t.weekday() >= 5) for t in local)
    thin = [(h, we, buckets.get((h, we), 0)) for we in (False, True) for h in range(24)
            if buckets.get((h, we), 0) < MIN_PER_BUCKET]
    return {
        "n": len(times),
        "first": local[0], "last": local[-1],
        "span_days": span.total_seconds() / 86400,
        "median_gap_min": median_gap.total_seconds() / 60,
        "completeness": min(1.0, len(times) / max(1, span / median_gap + 1)),
        "big_gaps": sorted(((g, a) for g, a in zip(gaps, times) if g > timedelta(minutes=GAP_MIN)), reverse=True)[:3],
        "days": len(days),
        "weekend_days": sum(1 for d in days if d.weekday() >= 5),
        "thin_buckets": thin,
    }


def verdict(r: dict) -> list[tuple[bool, str]]:
    if r["n"] < 2:
        return [(False, "not enough snapshots yet")]
    return [
        (r["span_days"] >= MIN_DAYS, f"time span {r['span_days']:.1f} days (need >= {MIN_DAYS})"),
        (r["weekend_days"] >= MIN_WEEKEND_DAYS, f"weekend days covered: {r['weekend_days']} (need >= {MIN_WEEKEND_DAYS})"),
        (not r["thin_buckets"], f"hour-of-day cells with < {MIN_PER_BUCKET} snapshots: {len(r['thin_buckets'])} of 48 (need 0)"),
        (r["completeness"] >= MIN_COMPLETENESS, f"completeness {r['completeness']:.0%} (need >= {MIN_COMPLETENESS:.0%})"),
    ]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default="data/raw")
    ap.add_argument("--region", default="trung_tam")
    args = ap.parse_args()

    r = analyse(snapshot_times(args.raw_dir, args.region))
    print(f"region={args.region}  snapshots={r['n']}")
    if r["n"] >= 2:
        print(f"from {r['first']:%Y-%m-%d %H:%M} to {r['last']:%Y-%m-%d %H:%M} (Hanoi time), "
              f"{r['days']} calendar day(s), median interval {r['median_gap_min']:.1f} min")
        for g, a in r["big_gaps"]:
            print(f"  gap of {g.total_seconds() / 60:.0f} min after {a.astimezone(VN):%m-%d %H:%M}")
    print()
    checks = verdict(r)
    for ok, text in checks:
        print(("PASS  " if ok else "NOT YET  ") + text)
    print("\n=> " + ("data volume/variety looks sufficient to start modelling" if all(ok for ok, _ in checks)
                    else "keep collecting"))


if __name__ == "__main__":
    main()

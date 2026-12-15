"""
quality.py

Data-quality check run after each Load: is the newest reading in PostgreSQL
recent enough? A stale table means the collector, Spark or the Load stopped
somewhere upstream, so the check fails loudly instead of letting old data look
current.

    python -m load.quality                    # fail if newest reading is older than 2 h
    python -m load.quality --max-age-hours 6
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

import psycopg

from load.postgres_loader import connect

DEFAULT_MAX_AGE = timedelta(hours=2)


class QualityError(Exception):
    """Raised when the loaded data fails a quality check."""


def check_freshness(
    conn: psycopg.Connection, max_age: timedelta = DEFAULT_MAX_AGE, now: datetime | None = None
) -> dict[str, object]:
    """Return a summary of traffic_readings; raise QualityError if it is empty or stale."""
    now = now or datetime.now(timezone.utc)
    rows, newest = conn.execute("SELECT count(*), max(ts) FROM traffic_readings").fetchone()
    if not rows:
        raise QualityError("traffic_readings is empty")
    age = now - newest
    if age > max_age:
        raise QualityError(f"newest reading is {newest.isoformat()}, {age} old (limit {max_age})")
    segments = conn.execute("SELECT count(*) FROM latest_readings").fetchone()[0]
    return {"rows": rows, "newest": newest.isoformat(), "age_minutes": round(age.total_seconds() / 60), "segments": segments}


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail if PostgreSQL traffic data is empty or stale.")
    parser.add_argument("--max-age-hours", type=float, default=DEFAULT_MAX_AGE.total_seconds() / 3600)
    args = parser.parse_args()
    with connect() as conn:
        try:
            print(check_freshness(conn, timedelta(hours=args.max_age_hours)))
        except QualityError as e:
            raise SystemExit(f"QUALITY CHECK FAILED: {e}")


if __name__ == "__main__":
    main()

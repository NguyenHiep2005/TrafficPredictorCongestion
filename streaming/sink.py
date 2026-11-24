"""
sink.py

Temporary Load step: append clean records to JSON-lines files, one file per
day (data/clean/clean_YYYYMMDD.jsonl). It will be replaced by the real
DynamoDB/MongoDB + PostgreSQL load; the consumer only needs a callable that
accepts a list of TrafficRecord.
"""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

from transform.transform import TrafficRecord


class JsonlSink:
    def __init__(self, out_dir: str | Path = "data/clean") -> None:
        self.out_dir = Path(out_dir)

    def __call__(self, records: list[TrafficRecord]) -> None:
        if not records:
            return
        self.out_dir.mkdir(parents=True, exist_ok=True)
        by_day: dict[str, list[str]] = {}
        for r in records:
            row = asdict(r)
            row["timestamp"] = r.timestamp.isoformat()
            by_day.setdefault(r.timestamp.strftime("%Y%m%d"), []).append(json.dumps(row))
        for day, lines in by_day.items():
            with open(self.out_dir / f"clean_{day}.jsonl", "a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")

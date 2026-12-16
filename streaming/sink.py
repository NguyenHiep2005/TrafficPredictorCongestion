from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

from typing import Callable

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


class PostgresSink:
    def __init__(self, connect_fn: Callable | None = None) -> None:
        if connect_fn is None:
            from load.postgres_loader import connect as connect_fn
        self._connect = connect_fn

    def __call__(self, records: list[TrafficRecord]) -> None:
        if not records:
            return
        from load.postgres_loader import load, to_row

        with self._connect() as conn:  # a short connection per batch: survives PostgreSQL restarts
            load(conn, (to_row(asdict(r)) for r in records))


class FanOut:
    def __init__(self, *sinks: Callable[[list[TrafficRecord]], None]) -> None:
        self.sinks = sinks

    def __call__(self, records: list[TrafficRecord]) -> None:
        for sink in self.sinks:
            sink(records)

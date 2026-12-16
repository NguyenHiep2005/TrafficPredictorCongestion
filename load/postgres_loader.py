from __future__ import annotations

import argparse
import os
from datetime import date, timezone
from pathlib import Path
from typing import Any, Iterator

import psycopg
from psycopg import sql

SCHEMA_SQL = Path(__file__).with_name("schema.sql")
HIVE_NULL = "__HIVE_DEFAULT_PARTITION__"  # how Spark names the partition of a NULL region

COLUMNS = (
    "segment_id", "ts", "region", "speed_kmh", "free_flow_speed_kmh", "congestion_ratio",
    "jam_factor", "source_jam_factor", "confidence", "is_closed",
)
_VALUE_COLS = COLUMNS[2:]  # everything except the key


def dsn_from_env() -> str:
    env = os.environ.get
    return (
        f"host={env('POSTGRES_HOST', 'localhost')} port={env('POSTGRES_PORT', '5433')} "
        f"dbname={env('POSTGRES_DB', 'traffic')} user={env('POSTGRES_USER', 'traffic')} "
        f"password={env('POSTGRES_PASSWORD', 'traffic_dev')}"
    )


def connect(dsn: str | None = None, schema: str | None = None) -> psycopg.Connection:
    conn = psycopg.connect(dsn or dsn_from_env())
    if schema:
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        conn.commit()
    return conn


# True when every object of schema.sql exists (the newest ones are checked).
_SCHEMA_READY = """
SELECT to_regclass('traffic_readings_ts_idx') IS NOT NULL
   AND to_regclass('latest_readings') IS NOT NULL
   AND EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = current_schema() AND table_name = 'segment_geometry'
                 AND column_name = 'name_inferred')
"""


def apply_schema(conn: psycopg.Connection) -> None:
    if conn.execute(_SCHEMA_READY).fetchone()[0]:
        return
    conn.execute(SCHEMA_SQL.read_text(encoding="utf-8"))


def to_row(rec: dict[str, Any]) -> tuple:
    ts = rec["timestamp"]
    ts = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
    region = rec.get("region")
    region = None if region in (None, HIVE_NULL) else region
    return (
        rec["segment_id"], ts, region, rec["speed_kmh"], rec["free_flow_speed_kmh"],
        rec["congestion_ratio"], rec["jam_factor"], rec["source_jam_factor"], rec["confidence"],
        bool(rec["is_closed"]),
    )


def read_rows(clean_path: str | Path, since: date | None = None) -> Iterator[tuple]:
    import pyarrow.dataset as ds  # only this function needs pyarrow (the stream consumer does not)

    dataset = ds.dataset(str(clean_path), format="parquet", partitioning="hive")
    # Hive partition values are read back as strings; ISO dates compare correctly as text.
    flt = (ds.field("date") >= since.isoformat()) if since else None
    for batch in dataset.to_batches(filter=flt):
        for rec in batch.to_pylist():
            yield to_row(rec)


_STAGING = """
CREATE TEMP TABLE stg_readings (
    segment_id text, ts timestamptz, region text, speed_kmh numeric, free_flow_speed_kmh numeric,
    congestion_ratio numeric, jam_factor numeric, source_jam_factor numeric, confidence numeric,
    is_closed boolean
) ON COMMIT DROP
"""

_UPSERT_HISTORY = f"""
INSERT INTO traffic_readings ({", ".join(COLUMNS)})
SELECT DISTINCT ON (segment_id, ts) {", ".join(COLUMNS)}
FROM stg_readings
ORDER BY segment_id, ts, region NULLS LAST          -- same reading from two regions: keep one, deterministically
ON CONFLICT (segment_id, ts) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in _VALUE_COLS)}, loaded_at = now()
WHERE ({", ".join(f"traffic_readings.{c}" for c in _VALUE_COLS)})
      IS DISTINCT FROM ({", ".join(f"EXCLUDED.{c}" for c in _VALUE_COLS)})   -- unchanged rows are not rewritten
"""

_UPSERT_LATEST = f"""
INSERT INTO latest_readings ({", ".join(COLUMNS)})
SELECT DISTINCT ON (segment_id) {", ".join(COLUMNS)}
FROM stg_readings
ORDER BY segment_id, ts DESC, region NULLS LAST
ON CONFLICT (segment_id) DO UPDATE SET
    ts = EXCLUDED.ts, {", ".join(f"{c} = EXCLUDED.{c}" for c in _VALUE_COLS)}, loaded_at = now()
WHERE EXCLUDED.ts > latest_readings.ts                -- only ever moves forward
"""


def load(conn: psycopg.Connection, rows: Iterator[tuple]) -> dict[str, int]:
    with conn.transaction():
        apply_schema(conn)
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS pg_temp.stg_readings")  # leftover if the caller kept a transaction open
            cur.execute(_STAGING)
            with cur.copy(f"COPY stg_readings ({', '.join(COLUMNS)}) FROM STDIN") as copy:
                staged = 0
                for row in rows:
                    copy.write_row(row)
                    staged += 1
            cur.execute(_UPSERT_HISTORY)
            history = cur.rowcount
            cur.execute(_UPSERT_LATEST)
            latest = cur.rowcount
    conn.commit()  # no-op on an idle connection; makes it durable if the caller had a transaction open
    return {"staged": staged, "history_changed": history, "latest_changed": latest}


def main() -> None:
    parser = argparse.ArgumentParser(description="Load curated Parquet into PostgreSQL.")
    parser.add_argument("--input", default="data/curated/clean", help="Parquet dataset written by the Spark job")
    parser.add_argument("--since", type=date.fromisoformat, default=None, help="only partitions with date >= YYYY-MM-DD")
    args = parser.parse_args()

    if not Path(args.input).exists():
        raise SystemExit(f"{args.input} does not exist; run `python -m spark_jobs.transform_job` first")
    with connect() as conn:
        print(load(conn, read_rows(args.input, args.since)))


if __name__ == "__main__":
    main()

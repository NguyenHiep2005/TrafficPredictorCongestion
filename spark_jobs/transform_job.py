"""
transform_job.py

Spark version of the Transform step (batch). Reads the raw HERE snapshots in
data/raw, applies the SAME logic as transform/adapters.py + transform/transform.py
with DataFrame functions, and writes:

    <output>/clean/date=YYYY-MM-DD/region=<name>/*.parquet   full history
    <output>/latest/                                         newest reading per segment
    <output>/rejected/                                       rows that failed validation + reason

    python -m spark_jobs.transform_job                       # data/raw -> data/curated
    python -m spark_jobs.transform_job --input data/samples --output /tmp/curated

Why a second implementation? The Python version handles one batch in memory and
is the readable reference; this one scales to months of history on a cluster.
tests/test_spark_job.py checks both give identical numbers on real data.

The job is a FULL RECOMPUTE over its input: partitions (day/region) that appear
in the input are replaced, so run it on the complete raw directory, not on a
subset. Re-running on the same input gives the same output (idempotent).
Dates are UTC days.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

MS_TO_KMH = 3.6  # HERE reports m/s
COORD_PRECISION = 5

_POINT = StructType([StructField("lat", DoubleType()), StructField("lng", DoubleType())])
_LINK = StructType([StructField("points", ArrayType(_POINT))])
_RESULT = StructType(
    [
        StructField(
            "location",
            StructType(
                [
                    StructField("description", StringType()),
                    StructField("shape", StructType([StructField("links", ArrayType(_LINK))])),
                ]
            ),
        ),
        StructField(
            "currentFlow",
            StructType(
                [
                    StructField("speed", DoubleType()),
                    StructField("freeFlow", DoubleType()),
                    StructField("jamFactor", DoubleType()),
                    StructField("confidence", DoubleType()),
                    StructField("traversability", StringType()),
                ]
            ),
        ),
    ]
)
SNAPSHOT_SCHEMA = StructType(
    [
        StructField("sourceUpdated", StringType()),
        StructField("region", StringType()),
        StructField("results", ArrayType(_RESULT)),
    ]
)

CLEAN_COLUMNS = [
    "segment_id", "timestamp", "speed_kmh", "free_flow_speed_kmh", "congestion_ratio",
    "jam_factor", "source_jam_factor", "confidence", "is_closed", "region",
]


def build_spark(master: str = "local[2]") -> SparkSession:
    return (
        SparkSession.builder.master(master)
        .appName("traffic-transform")
        .config("spark.sql.session.timeZone", "UTC")  # timestamps are UTC everywhere
        .config("spark.sql.shuffle.partitions", "8")  # default 200 is absurd for this size
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def read_snapshots(spark: SparkSession, path: str) -> DataFrame:
    """Read snapshot JSON files. Empty/corrupt files yield no usable rows and are dropped later."""
    return spark.read.schema(SNAPSHOT_SCHEMA).option("multiLine", True).json(path)


def segment_id_col(links: Column) -> Column:
    """
    Same id as transform.adapters.make_segment_id: first 12 hex chars of the SHA-1
    of the JSON text of the rounded [[lat, lng], ...] list. NULL when the
    geometry is missing or any coordinate is null.
    """
    points = F.flatten(F.transform(links, lambda link: link["points"]))
    as_text = F.transform(
        points,
        lambda p: F.concat(
            F.lit("["),
            F.round(p["lat"], COORD_PRECISION).cast("string"),
            F.lit(", "),
            F.round(p["lng"], COORD_PRECISION).cast("string"),
            F.lit("]"),
        ),
    )
    geometry = F.concat(F.lit("["), F.concat_ws(", ", as_text), F.lit("]"))
    has_bad_point = F.exists(points, lambda p: p["lat"].isNull() | p["lng"].isNull())
    return F.when((F.size(points) > 0) & ~has_bad_point, F.substring(F.sha1(geometry), 1, 12))


def transform(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (clean, rejected). `clean` has CLEAN_COLUMNS + `date`; no row is silently lost."""
    rows = raw.where(F.col("sourceUpdated").isNotNull() & F.col("results").isNotNull()).select(
        "sourceUpdated", "region", F.explode("results").alias("r")
    )
    flow = F.col("r.currentFlow")
    is_closed = flow["traversability"].isNotNull() & (flow["traversability"] != "open")
    # Closed roads often come without a speed: nothing moves, so 0 m/s (as in the adapter).
    speed_ms = F.coalesce(flow["speed"], F.when(is_closed, F.lit(0.0)))

    prepared = rows.select(
        segment_id_col(F.col("r.location.shape.links")).alias("segment_id"),
        F.to_timestamp("sourceUpdated", "yyyy-MM-dd'T'HH:mm:ssX").alias("timestamp"),
        F.round(speed_ms * MS_TO_KMH, 2).alias("speed_kmh"),
        F.round(flow["freeFlow"] * MS_TO_KMH, 2).alias("free_flow_speed_kmh"),
        flow["jamFactor"].alias("source_jam_factor"),
        flow["confidence"].alias("confidence"),
        is_closed.alias("is_closed"),
        "region",
        F.to_json(F.col("r")).alias("raw_result"),
        "sourceUpdated",
    )

    reason = (
        F.when(F.col("segment_id").isNull(), "Missing required fields: segmentId")
        .when(F.col("timestamp").isNull(), "invalid timestamp format")
        .when(F.col("speed_kmh").isNull(), "Missing required fields: speedKmh")
        .when(F.col("free_flow_speed_kmh").isNull(), "Missing required fields: freeFlowSpeedKmh")
        .when(F.col("speed_kmh") < 0, "negative speed is not valid")
        .when(F.col("free_flow_speed_kmh") < 0, "negative speed is not valid")
        .when(F.col("free_flow_speed_kmh") == 0, "free_flow_speed_kmh must be > 0")
    )
    checked = prepared.withColumn("reject_reason", reason)

    rejected = checked.where(F.col("reject_reason").isNotNull()).select(
        "sourceUpdated", "region", "segment_id", "reject_reason", "raw_result"
    )

    ratio = F.round(F.least(F.col("speed_kmh") / F.col("free_flow_speed_kmh"), F.lit(1.0)), 4)
    clean = (
        checked.where(F.col("reject_reason").isNull())
        .withColumn("congestion_ratio", ratio)
        .withColumn("jam_factor", F.round((F.lit(1.0) - F.col("congestion_ratio")) * 10, 2))
        .select(*CLEAN_COLUMNS)
        # Idempotency: the same reading delivered twice (overlapping inputs) counts once.
        .dropDuplicates(["segment_id", "timestamp", "region"])
        .withColumn("date", F.to_date("timestamp"))
    )
    return clean, rejected


def latest_per_segment(clean: DataFrame) -> DataFrame:
    """Newest reading of each segment (what the serving store would hold)."""
    w = Window.partitionBy("segment_id").orderBy(F.col("timestamp").desc(), F.col("region").asc_nulls_last())
    return clean.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "date")


def run(spark: SparkSession, input_path: str, output_path: str) -> dict[str, int]:
    """Read -> transform -> write. Returns row counts."""
    clean, rejected = transform(read_snapshots(spark, input_path))
    clean = clean.cache()
    out = Path(output_path)

    clean.write.mode("overwrite").partitionBy("date", "region").parquet(str(out / "clean"))
    latest_per_segment(clean).write.mode("overwrite").parquet(str(out / "latest"))
    rejected.write.mode("overwrite").json(str(out / "rejected"))

    counts = {
        "clean": clean.count(),
        "latest": spark.read.parquet(str(out / "latest")).count(),
        "rejected": spark.read.json(str(out / "rejected")).count() if any((out / "rejected").glob("*.json")) else 0,
    }
    clean.unpersist()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark batch transform of raw traffic snapshots.")
    parser.add_argument("--input", default="data/raw", help="directory with snapshot JSON files")
    parser.add_argument("--output", default="data/curated")
    parser.add_argument("--master", default="local[2]")
    args = parser.parse_args()

    spark = build_spark(args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = run(spark, str(Path(args.input) / "*.json"), args.output)
    finally:
        spark.stop()
    print(counts)


if __name__ == "__main__":
    main()

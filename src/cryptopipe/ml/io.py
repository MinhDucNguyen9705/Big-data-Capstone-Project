# Owner: B | Task: B2
"""I/O for the ML jobs: Fear & Greed input, model versions under `models/`, metrics files, gold writes.

All paths go through Hadoop's FileSystem (via the SparkSession's JVM), so the same code works on `file://` in
tests and on `hdfs://` in the cluster.
"""

from __future__ import annotations

import json
import re
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from cryptopipe.common.lake import date_in, overwrite_dates, read_table
from cryptopipe.contracts import TOPIC_FEAR_GREED
from cryptopipe.ingest.fear_greed import parse_response
from cryptopipe.schemas import FearGreed

FG_SCHEMA = StructType([StructField("day", StringType(), False), StructField("fg_value", StringType(), False)])


# ---------------------------------------------------------------------------------------------------------
# Fear & Greed -> DataFrame(day yyyy-MM-dd, fg_value double)


def _day(ts_ms: int) -> str:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(ts_ms / 1000, tz=UTC).strftime("%Y-%m-%d")


def parse_fear_greed_text(text: str) -> list[tuple[str, float]]:
    """Raw API response (`{"data": [...]}`, as in tests/fixtures/fear_greed.json) or JSON lines of FearGreed values
    (the `ref.fear_greed` message values) -> sorted (day, value), one per day."""
    text = text.strip()
    if not text:
        return []
    items: list[FearGreed]
    if text.startswith("{") and '"data"' in text[:200]:
        items = parse_response(json.loads(text))
    else:
        items = [FearGreed.model_validate_json(line) for line in text.splitlines() if line.strip()]
    by_day = {_day(fg.ts): float(fg.value) for fg in items}
    return sorted(by_day.items())


def read_fear_greed_file(spark: SparkSession, path: str) -> DataFrame:
    text = "\n".join(r.value for r in spark.read.text(path, wholetext=True).collect())
    return _fg_frame(spark, parse_fear_greed_text(text))


def _fg_frame(spark: SparkSession, rows: list[tuple[str, float]]) -> DataFrame:
    df = spark.createDataFrame([(d, str(v)) for d, v in rows], FG_SCHEMA)
    return df.withColumn("fg_value", F.col("fg_value").cast("double"))


def read_fear_greed_kafka(spark: SparkSession) -> DataFrame:
    """Batch read of the compacted topic `ref.fear_greed` (whole history): newest message per day key."""
    from pyspark.sql import Window

    from cryptopipe.config import settings

    raw = (
        spark.read.format("kafka")
        .options(**settings.spark_kafka_options())
        .option("subscribe", TOPIC_FEAR_GREED.name)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    if settings.kafka_value_format == "avro":
        from cryptopipe.avro.spark import decode_kafka_values

        raw = decode_kafka_values(raw, TOPIC_FEAR_GREED.name, settings)
    value = F.from_json(F.col("value").cast("string"), "value INT, ts LONG")
    latest = Window.partitionBy("day").orderBy(F.col("partition").desc(), F.col("offset").desc())
    return (
        raw.select(F.col("key").cast("string").alias("day"), value.alias("v"), "partition", "offset")
        .filter(F.col("v.value").isNotNull())
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select("day", F.col("v.value").cast("double").alias("fg_value"))
    )


# ---------------------------------------------------------------------------------------------------------
# Hadoop FileSystem helpers


def _fs(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def list_dirs(spark: SparkSession, path: str) -> list[str]:
    fs, hpath = _fs(spark, path)
    if not fs.exists(hpath):
        return []
    return sorted(s.getPath().getName() for s in fs.listStatus(hpath) if s.isDirectory())


def write_text(spark: SparkSession, path: str, text: str) -> None:
    fs, hpath = _fs(spark, path)
    out = fs.create(hpath, True)
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def read_text(spark: SparkSession, path: str) -> str:
    return "\n".join(r.value for r in spark.read.text(path, wholetext=True).collect())


def write_json(spark: SparkSession, path: str, payload: dict[str, Any]) -> None:
    write_text(spark, path, json.dumps(payload, indent=2, sort_keys=True, default=str))


# ---------------------------------------------------------------------------------------------------------
# Model versions: models/<model name>/<prefix>-<yyyymmdd>-<n>/ (n = run number of that day, from 1)

_VERSION = re.compile(r"^(?P<prefix>[a-z]+)-(?P<day>\d{8})-(?P<n>\d+)$")


def _version_key(name: str) -> tuple[str, int]:
    m = _VERSION.match(name)
    return (m["day"], int(m["n"])) if m else ("", -1)


def next_version(spark: SparkSession, model_dir: str, prefix: str, run_date: str) -> str:
    day = run_date.replace("-", "")
    taken = [_version_key(n)[1] for n in list_dirs(spark, model_dir) if n.startswith(f"{prefix}-{day}-")]
    return f"{prefix}-{day}-{max(taken, default=0) + 1}"


def latest_version(spark: SparkSession, model_dir: str, prefix: str) -> str | None:
    names = [n for n in list_dirs(spark, model_dir) if n.startswith(f"{prefix}-") and _VERSION.match(n)]
    return max(names, key=_version_key) if names else None


# ---------------------------------------------------------------------------------------------------------
# Gold writes


def write_gold_partitions(df: DataFrame, root: str, rel: str, schema: StructType, keep_other: str | None = None) -> int:
    """Write `df` (projected to the contract `schema`) with dynamic partition overwrite on `date`.

    `keep_other`: a column (e.g. model_version) whose *other* values already stored in the rewritten date
    partitions are kept, so rows of a different model version survive a rerun of this one.
    """
    spark = df.sparkSession
    out = df.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields])
    if keep_other:
        dates = [r.date for r in out.select("date").distinct().collect()]
        values = [r[0] for r in out.select(keep_other).distinct().collect()]
        existing = read_table(spark, root, rel)
        if existing is not None and dates:
            others = existing.filter(date_in(dates) & ~F.col(keep_other).isin(*values))
            others = others.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields])
            # Cut the lineage: Spark refuses to overwrite a path that the same query reads.
            out = out.unionByName(others).localCheckpoint(eager=True)
    rows = out.count()
    if rows:
        overwrite_dates(out, root, rel)
    return rows

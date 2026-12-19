# Owner: E | Task: E3
"""Publish bounded JSON snapshots for the UI. Write immutable generation files, publish manifest last."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.jobs._batch import lake_path, read_parquet_if_exists
from cryptopipe.ml.io import write_json


def publish_manifest(spark, path: str, manifest: dict) -> None:
    """Same-filesystem overwrite rename: HDFS readers see either the old or the new complete manifest."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    destination = jvm.org.apache.hadoop.fs.Path(path)
    temporary = jvm.org.apache.hadoop.fs.Path(f"{path}.{uuid4().hex}.tmp")
    fs = destination.getFileSystem(conf)
    write_json(spark, temporary.toString(), manifest)
    context = jvm.org.apache.hadoop.fs.FileContext.getFileContext(fs.getUri(), conf)
    options = spark.sparkContext._gateway.new_array(jvm.org.apache.hadoop.fs.Options.Rename, 1)
    options[0] = jvm.org.apache.hadoop.fs.Options.Rename.OVERWRITE
    context.rename(temporary, destination, options)


def export_snapshots(spark, root: str, limit: int = 10000) -> dict:
    if limit < 1:
        raise ValueError("snapshot limit must be positive")
    generation = uuid4().hex
    prefix = f"{contracts.LAKE_PROFILE}/serving"
    manifest = {"generation": generation, "built_at": datetime.now(UTC).isoformat(), "tables": {}}
    paths = {name: table.path for name, table in contracts.GOLD_TABLES.items()}
    paths.update(
        {
            name: f"{contracts.LAKE_PROFILE}/statistics/{name}"
            for name in (
                "daily_stats",
                "return_distribution",
                "autocorrelation",
                "rolling_beta",
            )
        }
    )
    for name, path in paths.items():
        frame = read_parquet_if_exists(spark, lake_path(root, path))
        if frame is None:
            manifest["tables"][name] = {"available": False}
            continue
        # Limit at the source; never collect a full lake table into the UI or driver.
        sort = [F.col(c).desc() for c in ("date", "ts", "minute", "target_ts") if c in frame.columns]
        bounded = (frame.orderBy(*sort) if sort else frame).limit(limit + 1)
        rows = [json.loads(row) for row in bounded.toJSON().collect()]
        rel = f"{generation}/{name}.json"
        write_json(spark, lake_path(root, prefix, rel), {"rows": rows[:limit]})
        manifest["tables"][name] = {
            "available": True,
            "file": rel,
            "rows": min(len(rows), limit),
            "truncated": len(rows) > limit,
            "latest_date": str(rows[0].get("date")) if rows else None,
        }
    publish_manifest(spark, lake_path(root, prefix, "manifest.json"), manifest)
    return manifest

# Owner: A (Platform) | Task: A4 | Status: implemented
"""Input checks for scheduled batch jobs (A4): the chain silver -> gold -> stats -> ML runs on staggered
ScheduledSparkApplication schedules (deploy/spark/examples/batch-template.yaml) instead of Airflow, so each job checks
that its upstream output exists before it starts, and *skips* (exit 0, one `batch_skip` log line) when it does
not. A missing upstream is then a logged skip that the next run picks up, not a failed application.

    from cryptopipe.common.orchestration import check_tables

    def main(argv=None) -> int:
        ...
        if not check_tables(spark, "batch_gold", root, {"silver_klines": contracts.LAKE_SILVER_KLINES}, target_date):
            return 0                      # logged as batch_skip; the next scheduled run tries again
        ...

`check_tables` works on both storage formats (common/lake.py); `check_inputs` is its path-based half, the same on
`hdfs://` and `file://` paths (Hadoop FileSystem through the SparkSession's JVM).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession

from cryptopipe.common.lake import date_in, describe, is_iceberg, lake_path, read_table
from cryptopipe.common.logging import get_logger

LOG = get_logger(__name__)

SUCCESS_MARKER = "_SUCCESS"  # written by Spark's file committer when a write job finishes


@dataclass(frozen=True)
class InputCheck:
    path: str
    ready: bool
    reason: str  # "ready", "missing", "no data files", "no _SUCCESS marker"


def partition_path(table: str, **partition: object) -> str:
    """`partition_path("hdfs://.../silver/klines", date="2025-09-01")` -> `.../silver/klines/date=2025-09-01`.

    Keys are joined in the order given, matching `partitionBy(...)` order (e.g. date, then hour).
    """
    parts = [f"{key}={value}" for key, value in partition.items()]
    return "/".join([table.rstrip("/"), *parts])


def _is_data_file(name: str) -> bool:
    # Spark/Hadoop bookkeeping files and folders start with `_` or `.` (_SUCCESS, _temporary, .crc, ...).
    return not name.startswith(("_", "."))


def input_ready(spark: SparkSession, path: str, *, require_success: bool = False) -> InputCheck:
    """Is there finished data under `path`?

    * missing path -> not ready
    * only bookkeeping (e.g. `_temporary` of a write still running, or an empty folder) -> not ready
    * `require_success=True`: also needs `<path>/_SUCCESS`. Use it on a table root written in one job; a
      `partitionBy` write puts `_SUCCESS` only at the table root, not in each partition folder.
    """
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(hpath):
        return InputCheck(path, False, "missing")
    if require_success and not fs.exists(jvm.org.apache.hadoop.fs.Path(hpath, SUCCESS_MARKER)):
        return InputCheck(path, False, f"no {SUCCESS_MARKER} marker")
    files = fs.listFiles(hpath, True)  # recursive iterator: stops at the first data file
    while files.hasNext():
        status = files.next()
        rel = str(status.getPath().toUri().getPath())[len(str(hpath.toUri().getPath())) :]
        if all(_is_data_file(part) for part in rel.split("/") if part):
            return InputCheck(path, True, "ready")
    return InputCheck(path, False, "no data files")


def check_inputs(spark: SparkSession, job: str, inputs: dict[str, str], *, require_success: bool = False) -> bool:
    """Check every named input; log `batch_input_ready` / `batch_skip` lines; True when all are ready.

    The caller returns 0 when this is False, so the application ends COMPLETED (a skip), not FAILED.
    """
    ready = True
    for name, path in inputs.items():
        check = input_ready(spark, path, require_success=require_success)
        if check.ready:
            LOG.info("batch_input_ready", extra={"job": job, "input": name, "path": path})
        else:
            ready = False
            LOG.warning("batch_skip", extra={"job": job, "input": name, "path": path, "reason": check.reason})
            print(f"{job}: input {name} not ready ({check.reason}): {path} -> skipping this run")
    return ready


def check_tables(spark: SparkSession, job: str, root: str, tables: dict[str, str], day: str | None = None) -> bool:
    """`check_inputs` for lake tables named by contract path: ready when the table (or its `day`) holds rows."""
    ready = True
    for name, rel in tables.items():
        if not is_iceberg(root, rel):
            path = lake_path(root, rel)
            ready &= check_inputs(spark, job, {name: partition_path(path, date=day) if day else path})
            continue
        # Only whole snapshots are visible, so there is no half-written state to detect.
        df = read_table(spark, root, rel)
        rows = None if df is None else (df.filter(date_in([day])) if day else df).limit(1).count()
        where = describe(root, rel) + (f" date={day}" if day else "")
        if rows:
            LOG.info("batch_input_ready", extra={"job": job, "input": name, "path": where})
            continue
        ready = False
        reason = "missing" if df is None else "no rows"
        LOG.warning("batch_skip", extra={"job": job, "input": name, "path": where, "reason": reason})
        print(f"{job}: input {name} not ready ({reason}): {where} -> skipping this run")
    return ready

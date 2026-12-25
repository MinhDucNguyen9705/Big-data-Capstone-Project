# Owner: D | Task: D4 / T2
"""Measurement helpers for the D4 Spark performance experiments (batch_analytics --stage perf).

Each helper leaves the session as it found it: confs are restored by `conf_override`, caches are released by
`measure_cache`, so the order of experiments cannot change their results.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession

STORAGE_LEVELS = {
    "none": None,
    "MEMORY_ONLY": StorageLevel.MEMORY_ONLY,
    "MEMORY_AND_DISK": StorageLevel.MEMORY_AND_DISK,
    "DISK_ONLY": StorageLevel.DISK_ONLY,
}


@dataclass
class Result:
    experiment: str
    variant: str
    seconds: float
    rows: int
    warmup_seconds: float | None = None
    details: dict = field(default_factory=dict)

    def row(self) -> tuple:
        return (self.experiment, self.variant, self.warmup_seconds, self.seconds, self.rows, json.dumps(self.details))


RESULT_SCHEMA = "experiment string, variant string, warmup_seconds double, seconds double, rows long, details string"


@contextmanager
def conf_override(spark: SparkSession, settings: dict[str, str]) -> Iterator[None]:
    """Set session confs for one experiment and restore the previous values (or unset them) afterwards."""
    # Only explicitly set values (not defaults): a key that was unset before is unset again afterwards.
    explicit = spark._jsparkSession.sessionState().conf().getAllConfs()
    previous = {key: explicit.apply(key) if explicit.contains(key) else None for key in settings}
    try:
        for key, value in settings.items():
            spark.conf.set(key, value)
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, value)


def timed(action: Callable[[], int]) -> tuple[float, int]:
    start = time.perf_counter()
    rows = action()
    return time.perf_counter() - start, rows


def task_spread(df: DataFrame, keys: list[str], tasks: int) -> dict[str, float]:
    """Rows per hash partition of `keys` into `tasks` (Spark's bucket / shuffle id pmod(hash(keys), tasks)):
    how many partitions get rows and the largest one's share of all rows."""
    from pyspark.sql import functions as F

    counts = [
        r["n"]
        for r in df.groupBy(F.pmod(F.hash(*keys), F.lit(tasks)).alias("p")).agg(F.count("*").alias("n")).collect()
    ]
    total = sum(counts) or 1
    return {
        "tasks": tasks,
        "non_empty_tasks": len(counts),
        "largest_task_share": round(max(counts, default=0) / total, 3),
    }


def explain_string(df: DataFrame, mode: str = "formatted") -> str:
    """The text `df.explain(mode)` prints (after an action, the adaptive plan shows its final form)."""
    jvm = df.sparkSession.sparkContext._jvm
    return jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)


SHUFFLE = re.compile(r"\bExchange (hashpartitioning|rangepartitioning|SinglePartition|RoundRobinPartitioning)")


def shuffle_exchanges(plan: str) -> int:
    """Shuffle Exchange operators in a `simple`-mode physical plan (BroadcastExchange is not a shuffle)."""
    return sum(1 for line in plan.splitlines() if SHUFFLE.search(line))


def storage_info(spark: SparkSession) -> dict[str, int]:
    """Cached bytes in memory / on disk and cached-partition counts over all persisted RDDs (the Storage tab)."""
    infos = spark.sparkContext._jsc.sc().getRDDStorageInfo()
    total = {"mem_bytes": 0, "disk_bytes": 0, "cached_partitions": 0, "partitions": 0}
    for info in infos:
        total["mem_bytes"] += info.memSize()
        total["disk_bytes"] += info.diskSize()
        total["cached_partitions"] += info.numCachedPartitions()
        total["partitions"] += info.numPartitions()
    return total


def measure_cache(name: str, df: DataFrame, action: Callable[[DataFrame], int]) -> list[Result]:
    """For each storage level: persist, one warm-up action that fills the cache, then time a second action."""
    results = []
    for level_name, level in STORAGE_LEVELS.items():
        # Sizes are the change over what was cached before (other DataFrames of the session may be cached).
        before = storage_info(df.sparkSession)
        frame = df.persist(level) if level is not None else df
        try:
            warm_s, _ = timed(lambda f=frame: action(f))
            seconds, rows = timed(lambda f=frame: action(f))
            after = storage_info(df.sparkSession)
            details = (
                {k: after[k] - before[k] for k in after} if level is not None else {"mem_bytes": 0, "disk_bytes": 0}
            )
        finally:
            if level is not None:
                frame.unpersist(blocking=True)
        results.append(Result(name, level_name, seconds, rows, warm_s, details))
    return results


def _children(node) -> list:
    kids = node.children()
    return [kids.apply(i) for i in range(kids.size())]


def scan_metrics(df: DataFrame) -> dict[str, int]:
    """Driver-side file scan metrics of an executed DataFrame: files and partitions read (summed over scans).

    Call after an action on the *same* DataFrame object (its queryExecution holds the metrics). Assumes a
    non-adaptive plan (run with spark.sql.adaptive.enabled=false), where the scan nodes are in executedPlan.
    """
    totals: dict[str, int] = {}
    stack = [df._jdf.queryExecution().executedPlan()]
    while stack:
        node = stack.pop()
        if node.nodeName().startswith("Scan"):
            metrics = node.metrics()
            for key in ("numFiles", "numPartitions", "filesSize"):
                if metrics.contains(key):
                    totals[key] = totals.get(key, 0) + int(metrics.apply(key).value())
        elif node.nodeName().startswith("BatchScan"):  # Iceberg: data files left after partition/statistics pruning
            metrics = node.metrics()
            for key, metric in (("numFiles", "resultDataFiles"), ("filesSize", "totalDataFileSize")):
                if metrics.contains(metric):
                    totals[key] = totals.get(key, 0) + int(metrics.apply(metric).value())
        stack.extend(_children(node))
    return totals


def partition_filters(plan: str) -> list[str]:
    return [line.strip() for line in plan.splitlines() if line.strip().startswith("PartitionFilters")]


def final_stage_tasks(spark: SparkSession, group: str) -> int | None:
    """Task count of the last stage run under job group `group`: the reduce-side partitions after AQE."""
    tracker = spark.sparkContext.statusTracker()
    stages = []
    for job_id in tracker.getJobIdsForGroup(group):
        job = tracker.getJobInfo(job_id)
        if job:
            stages.extend(job.stageIds)
    infos = [tracker.getStageInfo(s) for s in sorted(stages)]
    infos = [i for i in infos if i is not None]
    return infos[-1].numTasks if infos else None


def run_in_group(spark: SparkSession, group: str, action: Callable[[], int]) -> tuple[float, int]:
    spark.sparkContext.setJobGroup(group, group)
    try:
        return timed(action)
    finally:
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)

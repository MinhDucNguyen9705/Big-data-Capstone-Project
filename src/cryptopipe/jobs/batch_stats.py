# Owner: E | Task: E1/E3
"""Silver minute bars + gold hourly returns -> statistics, Cassandra daily view and bounded UI snapshots."""

from __future__ import annotations

import argparse
import json
import time
from datetime import UTC, date, datetime, timedelta

from pyspark import StorageLevel
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.jobs._batch import base_parser, lake_path, lake_root, read_parquet_if_exists, session, split_csv_arg
from cryptopipe.serving import statistics as stats


def build_parser() -> argparse.ArgumentParser:
    p = base_parser("batch_stats", __doc__)
    dates = p.add_mutually_exclusive_group()
    dates.add_argument("--dates", help="UTC days yyyy-MM-dd, comma separated")
    dates.add_argument("--yesterday", action="store_true", help="Process yesterday UTC (scheduled runs)")
    p.add_argument("--recent-days", type=int, default=2, help="Newest input days when --dates is absent")
    p.add_argument("--write-cassandra", action="store_true")
    p.add_argument("--export-serving", action="store_true")
    p.add_argument("--snapshot-limit", type=int, default=10000)
    return p


def run(spark, root: str, args: argparse.Namespace) -> dict:
    silver = read_parquet_if_exists(spark, lake_path(root, contracts.LAKE_SILVER_KLINES))
    if silver is None:
        return {"skipped": "silver/klines unavailable"}
    dates = split_csv_arg(args.dates)
    if args.yesterday:
        dates = [(datetime.now(UTC).date() - timedelta(days=1)).isoformat()]
    if not dates:
        dates = [
            str(r.date)
            for r in silver.select("date").distinct().orderBy(F.desc("date")).limit(args.recent_days).collect()
        ]
    if not dates:
        return {"skipped": "no input days"}
    first = (date.fromisoformat(min(dates)) - timedelta(days=contracts.CORRELATION_WINDOW_DAYS + 1)).isoformat()
    # Filter partition columns before reading data; retain enough pre-history for returns and lag 24.
    silver = silver.filter(F.col("date").cast("string").between(first, max(dates)))
    bars = stats.minute_bars(silver).persist(StorageLevel.DISK_ONLY)
    hourly = None
    pairs = None
    try:
        stats.validate_keys(bars, 60)
        available = {r[0] for r in bars.select(F.date_format("ts", "yyyy-MM-dd")).distinct().collect()}
        missing = set(dates) - available
        if missing:
            raise ValueError(f"silver Binance 1m data missing for requested dates: {sorted(missing)}")
        hourly = read_parquet_if_exists(spark, lake_path(root, contracts.LAKE_GOLD_INDICATORS_1H))
        if hourly is None:
            hourly = stats.hourly_returns(bars)
            hourly_source = "silver/klines (hourly fallback)"
        else:
            hourly_source = contracts.LAKE_GOLD_INDICATORS_1H
            hourly = hourly.filter(F.col("date").cast("string").between(first, max(dates)))
            actual = {r[0] for r in hourly.select(F.date_format("ts", "yyyy-MM-dd")).distinct().collect()}
            if set(dates) - actual:
                raise ValueError("gold/indicators_1h is stale or lacks requested days; run D's indicators job")
            stats.validate_keys(hourly, 3600)
            expected = stats.complete_hourly_closes(bars).select("symbol", "ts", F.col("close").alias("silver_close"))
            expected_days = expected.filter(F.date_format("ts", "yyyy-MM-dd").isin(dates))
            if expected_days.join(hourly, ["symbol", "ts"], "left_anti").limit(1).count():
                raise ValueError("gold/indicators_1h lacks complete silver hours; rebuild D's indicators")
            # Exclude partial hours and reject stale values even if their calendar date is present.
            hourly = hourly.join(expected, ["symbol", "ts"])
            if hourly.filter(F.col("close") != F.col("silver_close")).limit(1).count():
                raise ValueError("gold hourly closes disagree with silver; rebuild D's indicators")
            hourly = stats.gap_aware_returns(hourly)
        hourly = hourly.persist(StorageLevel.DISK_ONLY)
        pairs = stats.paired_returns(hourly).persist(StorageLevel.DISK_ONLY)
        outputs = {"daily_stats": stats.daily_stats(bars, dates)}
        for name, fn, frame in (
            ("correlations", stats.correlations, pairs),
            ("return_distribution", stats.return_distribution, hourly),
            ("autocorrelation", stats.autocorrelation, hourly),
            ("rolling_beta", stats.rolling_beta, hourly),
        ):
            results = [fn(frame, day) for day in sorted(dates)]
            out = results[0]
            for result in results[1:]:
                out = out.unionByName(result)
            outputs[name] = out
        counts = {}
        for name, frame in outputs.items():
            path = (
                contracts.LAKE_GOLD_CORRELATIONS
                if name == "correlations"
                else f"{contracts.LAKE_PROFILE}/statistics/{name}"
            )
            # Persist across count and write; dynamic overwrite preserves unrelated dates.
            frame = frame.persist(StorageLevel.DISK_ONLY)
            try:
                counts[name] = frame.count()
                # Replace each requested day even when the new result is empty (e.g. constant returns).
                # Dynamic overwrite alone would leave stale correlation rows in an empty output day.
                for day in sorted(dates):
                    frame.filter(F.col("date") == day).drop("date").write.mode("overwrite").parquet(
                        lake_path(root, path, f"date={day}")
                    )
                if name == "daily_stats" and args.write_cassandra:
                    from cryptopipe.config import Settings
                    from cryptopipe.serving.cassandra_io import _write

                    _write(
                        frame.withColumn("day", F.to_date("date"))
                        .drop("date", "n_bars")
                        .withColumn("updated_at", F.current_timestamp()),
                        contracts.CASSANDRA_DAILY_STATS,
                        Settings(),
                    )
            finally:
                frame.unpersist()
        if args.export_serving:
            from cryptopipe.serving.export import export_snapshots

            export_snapshots(spark, root, args.snapshot_limit)
        return {"dates": sorted(dates), "hourly_source": hourly_source, "rows": counts}
    finally:
        bars.unpersist()
        if hourly is not None:
            hourly.unpersist()
        if pairs is not None:
            pairs.unpersist()


def main(argv: list[str] | None = None) -> int:
    p = build_parser()
    args = p.parse_args(argv)
    if args.recent_days < 1 or args.snapshot_limit < 1:
        p.error("--recent-days and --snapshot-limit must be positive")
    for day in split_csv_arg(args.dates):
        date.fromisoformat(day)
    spark = session("batch_stats", args.local)
    start = time.monotonic()
    success = False
    try:
        result = run(spark, lake_root(args), args)
        success = "skipped" not in result
        print(json.dumps({"job": "batch_stats", **result}, default=str))
        return 0
    finally:
        from cryptopipe.serving.telemetry import push_batch_metrics

        push_batch_metrics("batch_stats", time.monotonic() - start, success=success)
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())

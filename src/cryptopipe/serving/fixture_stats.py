# Owner: E | Task: E3. Reproduce supplemental synthetic statistics with the same estimator definitions as E1.
"""python -m cryptopipe.serving.fixture_stats (local Spark, small committed fixtures only)."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.spark import get_spark, to_spark_path
from cryptopipe.serving import statistics as stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixtures", type=Path, default=Path("tests/fixtures/gold"))
    parser.add_argument("--output", type=Path, default=Path(__file__).parent / "fixtures")
    args = parser.parse_args()
    spark = get_spark("serving-fixture-statistics", local=True)
    try:
        hourly = spark.read.schema(contracts.INDICATORS_SCHEMA).json(
            to_spark_path(args.fixtures / "indicators_1h.jsonl")
        )
        hourly = stats.gap_aware_returns(hourly).withColumn("date", F.date_format("ts", "yyyy-MM-dd"))
        minute = spark.read.schema(contracts.INDICATORS_SCHEMA).json(
            to_spark_path(args.fixtures / "indicators_1m.jsonl")
        )
        target = hourly.agg(F.max("date")).first()[0]
        days = [r.date for r in minute.select("date").distinct().collect()]
        results = {
            "daily_stats": stats.daily_stats(minute, days),
            "return_distribution": stats.return_distribution(hourly, target),
            "autocorrelation": stats.autocorrelation(hourly, target),
            "rolling_beta": stats.rolling_beta(hourly, target),
            "correlations": stats.correlations(stats.paired_returns(hourly), target),
        }
        args.output.mkdir(parents=True, exist_ok=True)
        for name, frame in results.items():
            order = [c for c in ("date", "symbol", "lag_hours") if c in frame.columns]
            rows = frame.orderBy(*order).toJSON().collect()
            (args.output / f"{name}.jsonl").write_text("\n".join(rows) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

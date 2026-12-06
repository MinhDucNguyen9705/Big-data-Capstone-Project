"""Batch orchestration check (owner A, A4): one chain step that waits for its upstream partition.

  batch-chain-check.py --date <a date in silver/klines>  -> "ready", counts the rows, exit 0
  batch-chain-check.py --date 2099-01-01                 -> no such partition: logged batch_skip, exit 0 (COMPLETED)

Run through `make batch-run JOB=platform-batch-chain-check ARGS="--date ..." WAIT=1` (deploy/spark/batch-run.sh),
which also tests creating a one-off SparkApplication from a ScheduledSparkApplication template.
"""

from __future__ import annotations

import argparse
import sys

from cryptopipe import contracts
from cryptopipe.common.logging import setup_logging
from cryptopipe.common.orchestration import check_inputs, partition_path
from cryptopipe.common.spark import get_spark
from cryptopipe.config import settings


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="batch-chain-check")
    parser.add_argument("--date", required=True, help="target date (YYYY-MM-DD)")
    args = parser.parse_args(argv)
    setup_logging()
    spark = get_spark("platform-batch-chain-check")
    table = f"{settings.lake_root}/{contracts.LAKE_SILVER_KLINES}"
    upstream = partition_path(table, date=args.date)
    if not check_inputs(spark, "platform-batch-chain-check", {"silver_klines": upstream}):
        print(f"PLATFORM CHECK  skipped: {upstream} not ready (exit 0)")
        return 0
    rows = spark.read.parquet(upstream).count()
    print(f"PLATFORM CHECK  ran: {rows} rows in {upstream}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

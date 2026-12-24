# Owner: C | C10
"""Preview minute VWAP differences, without modifying the shared batch spread table."""

import argparse
import re

from pyspark.sql import SparkSession

from cryptopipe import contracts
from cryptopipe.common.logging import setup_logging
from cryptopipe.common.spark import get_spark
from cryptopipe.config import Settings
from cryptopipe.jobs.stream_metrics import metrics
from cryptopipe.jobs.streaming import parquet_writer, start_query, stop_queries, wait_queries
from cryptopipe.transforms.stream_spread import stream_spread


def preview_root(settings: Settings, run_id: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", run_id):
        raise ValueError("run-id must be a single alphanumeric, hyphen or underscore name")
    return settings.lake_path(contracts.LAKE_DEV, "c", run_id)


def run(spark: SparkSession, settings: Settings, args: argparse.Namespace):
    root = preview_root(settings, args.run_id)
    isolated = settings.model_copy(update={"checkpoint_root": f"{root}/checkpoints"})
    source = settings.lake_path(contracts.LAKE_GOLD_OHLCV_1M)

    def bars():
        return spark.readStream.schema(contracts.OHLCV_1M_SCHEMA).parquet(source)

    data = stream_spread(bars(), bars(), args.watermark)
    writer = parquet_writer(data, f"{root}/spread_preview")
    query = start_query(writer, isolated, "stream_spread", "join", args)
    try:
        wait_queries([query])
        return query.recentProgress
    finally:
        stop_queries([query])


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", required=True)
    cli.add_argument("--local", action="store_true")
    cli.add_argument("--once", action="store_true")
    cli.add_argument("--metrics", action="store_true")
    cli.add_argument("--watermark", default="2 minutes")
    cli.add_argument("--trigger", default="1 minute")
    args = cli.parse_args(argv)
    setup_logging()
    settings = Settings()
    preview_root(settings, args.run_id)
    spark = get_spark("crypto-stream-spread", local=args.local)
    try:
        with metrics.serve(settings, args.metrics):
            run(spark, settings, args)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

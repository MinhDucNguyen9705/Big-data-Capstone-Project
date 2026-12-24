# Owner: C | C2
"""Consume stream_ohlcv's deduped Parquet handoff. Kafka consumers deduplicate retries by alert_id."""

import time
from argparse import ArgumentParser, Namespace
from functools import partial

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.logging import setup_logging
from cryptopipe.common.spark import get_spark
from cryptopipe.config import Settings
from cryptopipe.jobs.stream_metrics import metrics
from cryptopipe.jobs.streaming import checkpoint, parquet_writer, start_query, stop_queries, wait_queries
from cryptopipe.schemas import Alert, to_spark_schema
from cryptopipe.transforms.alerts import Rules, detect_alerts
from cryptopipe.transforms.normalize import TRADE_SCHEMA, add_time_columns


def cassandra_rows(alerts: DataFrame) -> DataFrame:
    return (
        alerts.drop("schema_version")
        .withColumn("event_ts", F.timestamp_millis("event_ts"))
        .withColumn("day", F.to_date("event_ts"))
    )


def kafka_rows(alerts: DataFrame) -> DataFrame:
    fields = to_spark_schema(Alert).fieldNames()
    return alerts.select(F.col("symbol").alias("key"), F.to_json(F.struct(*fields)).alias("value"))


def write_cassandra(alerts: DataFrame, settings: Settings) -> None:
    cassandra_rows(alerts).write.format("org.apache.spark.sql.cassandra").mode("append").options(
        table=contracts.CASSANDRA_ALERTS, keyspace=settings.cassandra_keyspace, **settings.spark_cassandra_conf()
    ).save()


def write_kafka(alerts: DataFrame, settings: Settings) -> None:
    kafka_rows(alerts).write.format("kafka").options(
        topic=contracts.TOPIC_ALERTS.name, **settings.spark_kafka_options(source=False)
    ).save()


def write_both(alerts: DataFrame, settings: Settings, level: StorageLevel | None) -> dict[str, float]:
    """The first action includes cache materialization. Only finite benchmarks may pass None."""
    start = time.monotonic()
    if level is not None:
        alerts.persist(level)
    try:
        write_cassandra(alerts, settings)
        middle = time.monotonic()
        write_kafka(alerts, settings)
        end = time.monotonic()
        return {"cassandra_s": middle - start, "kafka_s": end - middle, "total_s": end - start}
    finally:
        if level is not None:
            alerts.unpersist()


def publish(
    alerts: DataFrame,
    batch_id: int,
    *,
    settings: Settings,
    level: StorageLevel = StorageLevel.MEMORY_AND_DISK_DESER,
    timings: list | None = None,
) -> None:
    """Consume the stateful batch once. A retry upserts Cassandra and can redeliver Kafka."""
    if level is None:
        raise ValueError("Stateful alert delivery requires persistence")
    result = write_both(alerts, settings, level)
    if timings is not None:
        timings.append({"batch": batch_id, **result})


def run(
    spark: SparkSession,
    settings: Settings,
    args: Namespace,
    *,
    level: StorageLevel = StorageLevel.MEMORY_AND_DISK_DESER,
    timings: list | None = None,
) -> None:
    source = checkpoint(settings, "stream_ohlcv", "trades")
    trades = add_time_columns(spark.readStream.schema(TRADE_SCHEMA).parquet(source))
    alerts = detect_alerts(trades, args.watermark, Rules(args.whale_usd, args.volume_ratio, args.move_pct))
    if args.sink == "parquet":
        writer = parquet_writer(alerts, settings.lake_path("_preview", contracts.CASSANDRA_ALERTS))
    else:
        writer = alerts.writeStream.foreachBatch(partial(publish, settings=settings, level=level, timings=timings))
    query = start_query(writer, settings, "stream_alerts", args.sink, args)
    try:
        wait_queries([query])
    finally:
        stop_queries([query])


def main(argv: list[str] | None = None) -> int:
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--local", action="store_true")
    cli.add_argument("--once", action="store_true")
    cli.add_argument("--trigger", default="10 seconds")
    cli.add_argument("--watermark", default="30 seconds")
    cli.add_argument("--whale-usd", type=float, default=Rules.whale_usd)
    cli.add_argument("--volume-ratio", type=float, default=Rules.volume_ratio)
    cli.add_argument("--move-pct", type=float, default=Rules.move_pct)
    cli.add_argument(
        "--sink", choices=["live", "parquet"], default="live", help="Kafka and Cassandra, or local preview"
    )
    cli.add_argument("--metrics", action="store_true", help="Serve Prometheus metrics on CRYPTO_METRICS_PORT")
    args = cli.parse_args(argv)
    if not all(0 < value < float("inf") for value in (args.whale_usd, args.volume_ratio, args.move_pct)):
        cli.error("alert thresholds must be positive finite numbers")
    setup_logging()
    spark = get_spark("crypto-stream-alerts", local=args.local)
    try:
        settings = Settings()
        with metrics.serve(settings, args.metrics):
            run(spark, settings, args)
    finally:
        spark.stop()
    return 0

# Owner: C | C4
"""Replay into a newly created, isolated Kafka topic and measure the actual bronze sink."""

import argparse
import json
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.spark import get_spark
from cryptopipe.config import Settings
from cryptopipe.ingest.replay import replay
from cryptopipe.jobs.stream_metrics import offset_lag
from cryptopipe.jobs.streaming import bronze_records, parquet_writer, read_source, start_query


@contextmanager
def temporary_topic(settings, partitions):
    """Only delete a unique topic whose creation was acknowledged by our broker."""
    client = AdminClient(settings.kafka_client_config())
    name = f"{contracts.TOPIC_RAW_TRADES.name}.c4.{uuid4().hex}"
    spec = NewTopic(name, num_partitions=partitions, replication_factor=1, config={"retention.ms": "3600000"})
    client.create_topics([spec])[name].result(timeout=30)
    try:
        yield name
    finally:
        client.delete_topics([name])[name].result(timeout=30)


class IsolatedProducer:
    """Redirect the replayer's output, retaining its original key and pacing."""

    def __init__(self, settings, topic):
        self.client = Producer({**settings.kafka_client_config(), "enable.idempotence": True})
        self.topic = topic
        self.errors = []
        self.partitions = set()

    def _delivered(self, err, msg):
        if err:
            self.errors.append(str(err))
        else:
            self.partitions.add(msg.partition())

    def produce(self, topic, *, key, value):
        if topic != contracts.TOPIC_RAW_TRADES.name:
            raise ValueError("Benchmark needs valid archive rows. Refusing DLQ traffic.")
        self.client.produce(self.topic, key=key, value=value, on_delivery=self._delivered)

    def poll(self, timeout):
        self.client.poll(timeout)

    def flush(self):
        if self.client.flush(60) or self.errors:
            raise RuntimeError(f"Kafka delivery failed: {self.errors[:1]}")


def measure(
    spark: SparkSession,
    settings: Settings,
    csv: Path,
    speed: int,
    partitions: int,
    max_offsets: int,
    prefill: bool = False,
):
    """Replay `csv` and drain it through the bronze query. `prefill=True` publishes everything before the query
    starts and times only the drain, so the result is Spark's read/write rate rather than the replayer's."""
    with temporary_topic(settings, partitions) as topic:
        root = settings.lake_path(contracts.LAKE_DEV, "c", topic)
        # The CSV replayer emits JSON on a temporary topic without a registry subject.
        isolated = settings.model_copy(update={"checkpoint_root": f"{root}/checkpoints", "kafka_value_format": "json"})
        args = argparse.Namespace(
            source=None,
            once=False,
            starting_offsets="earliest",
            trigger="1 second",
            max_offsets_per_trigger=max_offsets,
        )
        producer = IsolatedProducer(settings, topic)
        output = f"{root}/bronze"
        records = bronze_records(read_source(spark, isolated, topic, args))
        writer = parquet_writer(records, output, (contracts.PARTITION_DATE, contracts.PARTITION_HOUR))
        if prefill:
            start = time.monotonic()
            sent = replay(csv, producer, speed=speed)
            publish_s = time.monotonic() - start
        query = start_query(writer, isolated, "stream_load", "trades", args)
        try:
            if prefill:
                start = time.monotonic()  # the backlog is complete: time the drain alone
            else:
                query.processAllAvailable()
                start = time.monotonic()
                sent = replay(csv, producer, speed=speed)
                publish_s = time.monotonic() - start
            query.processAllAvailable()
            elapsed = time.monotonic() - start
            progress = [p for p in query.recentProgress if p["numInputRows"]]
        finally:
            if query.isActive:
                query.stop()
        totals = (
            spark.read.parquet(output)
            .agg(F.count("*").alias("n"), F.countDistinct("partition", "offset").alias("unique_offsets"))
            .first()
        )
        if not sent or totals.n != sent or totals.unique_offsets != sent:
            raise RuntimeError(f"Expected {sent} rows, found {totals}")
        lags = [sum(lag.values()) for p in progress if (lag := offset_lag(p))]
        context = spark.sparkContext
        return {
            "speed": speed,
            "mode": "prefill" if prefill else "concurrent",
            "kafka_partitions": partitions,
            "active_partitions": len(producer.partitions),
            "master": context.master,
            "executors": context._jsc.sc().getExecutorMemoryStatus().size() - 1,
            "max_offsets_per_trigger": max_offsets,
            "sent": sent,
            "bronze": totals.n,
            "publish_seconds": publish_s,
            "drain_included_seconds": elapsed,
            "end_to_end_rows_s": sent / elapsed,
            "peak_offset_lag": max(lags, default=None),
            # Spark's own rate per micro-batch (rows / trigger processing time), max and mean over batches
            "max_processed_rows_s": max((p.get("processedRowsPerSecond") or 0 for p in progress), default=None),
            "mean_batch_ms": (
                sum(p["durationMs"]["triggerExecution"] for p in progress) / len(progress) if progress else None
            ),
            "progress_batches": len(progress),
            "progress_complete": sum(p["numInputRows"] for p in progress) == sent,
            "output": output,
        }


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--csv", type=Path, required=True, help="Archive CSV or directory on the driver")
    cli.add_argument("--partitions", type=int, nargs="+", default=[1, 3])
    cli.add_argument("--max-offsets-per-trigger", type=int, default=100000)
    cli.add_argument(
        "--speeds", type=float, nargs="+", default=[10, 50, 100], help="Replay speeds (x real time; 0 = max rate)"
    )
    cli.add_argument("--prefill", action="store_true", help="Publish all input first, then time only the drain")
    cli.add_argument("--local", action="store_true")
    args = cli.parse_args(argv)
    if min(*args.partitions, args.max_offsets_per_trigger) <= 0 or min(args.speeds) < 0 or not args.csv.exists():
        cli.error("Provide existing input and positive partition and offset limits")
    settings = Settings()
    spark = get_spark("crypto-stream-load", local=args.local)
    try:
        for partitions in args.partitions:
            for speed in args.speeds:
                result = measure(
                    spark, settings, args.csv, speed, partitions, args.max_offsets_per_trigger, args.prefill
                )
                print(json.dumps(result), flush=True)
    finally:
        spark.stop()
    return 0

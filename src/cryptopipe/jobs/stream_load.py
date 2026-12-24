# Owner: C | C4, C6-C8
"""Replay isolated Kafka input and measure Bronze throughput or sampled OHLCV visibility in Cassandra."""

import argparse
import json
import math
import re
import time
from collections import Counter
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
from cryptopipe.jobs.stream_latency import Reference, monitor
from cryptopipe.jobs.stream_metrics import metrics, offset_lag
from cryptopipe.jobs.stream_ohlcv import running_queries
from cryptopipe.jobs.streaming import bronze_records, parquet_writer, positive_int, read_source, start_query
from cryptopipe.serving.cassandra_io import get_session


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
        self.counts = Counter()
        self.ends = {}
        self.sent = 0
        self.markers = {}

    def distribution(self, partitions):
        counts = [self.counts[i] for i in range(partitions)]
        return dict(
            kafka_partitions=partitions,
            active_partitions=sum(n > 0 for n in counts),
            partition_rows=counts,
            hottest_share=max(counts) / sum(counts) if sum(counts) else None,
        )

    def _delivered(self, err, msg):
        if err:
            self.errors.append(str(err))
        else:
            self.counts[msg.partition()] += 1
            self.ends[(self.topic, str(msg.partition()))] = msg.offset() + 1

    def produce(self, topic, *, key, value):
        if topic != contracts.TOPIC_RAW_TRADES.name:
            raise ValueError("Benchmark needs valid archive rows. Refusing DLQ traffic.")
        sample = self.markers.get(self.sent + 1)
        if sample:
            started = time.monotonic()
        self.client.produce(self.topic, key=key, value=value, on_delivery=self._delivered)
        self.sent += 1
        if sample:
            sample.sent_at = started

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
        lags = [sum(lag.values()) for p in progress if len(lag := offset_lag(p)) == partitions]
        context = spark.sparkContext
        return {
            "speed": speed,
            "mode": "prefill" if prefill else "concurrent",
            **producer.distribution(partitions),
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


def measure_candles(
    spark, settings, phases, partitions, max_offsets, *, trigger_s=10, timeout=120, poll=0.25, limit=32
):
    """Use a fresh test keyspace for every run. Never write measurements to the live tables."""
    if not re.fullmatch(r"speed_test_[a-z0-9_]+", settings.cassandra_keyspace):
        raise ValueError("Set CRYPTO_CASSANDRA_KEYSPACE to a fresh speed_test_* keyspace")
    if not phases or min(trigger_s, timeout, poll, limit, partitions, max_offsets) <= 0:
        raise ValueError("Provide phases and positive measurement limits")
    reference = Reference(limit)
    for path, _ in phases:
        if not replay(path, reference, speed=0):
            raise ValueError("Empty input phase")
    samples = reference.samples()
    args = argparse.Namespace(
        source=None,
        once=False,
        starting_offsets="earliest",
        trigger=f"{trigger_s} seconds",
        max_offsets_per_trigger=max_offsets,
        dedupe_watermark="2 minutes",
        candle_watermark="30 seconds",
        sink="cassandra",
    )
    session = get_session(settings)
    try:
        for table in (contracts.CASSANDRA_OHLCV_1M, contracts.CASSANDRA_LATEST_PRICE):
            if session.execute(f"SELECT symbol FROM {table} LIMIT 1").one() is not None:
                raise ValueError("Benchmark requires empty Cassandra tables")
        statement = session.prepare(
            f"SELECT * FROM {contracts.CASSANDRA_OHLCV_1M} WHERE symbol=? AND day=? AND window_start=? AND exchange=?"
        )

        def lookup(sample):
            return session.execute(statement, sample.key(), timeout=5).one()

        with temporary_topic(settings, partitions) as topic:
            root = settings.lake_path(contracts.LAKE_DEV, "c", topic)
            isolated = settings.model_copy(
                update=dict(lake_root=root, checkpoint_root=f"{root}/checkpoints", kafka_value_format="json")
            )
            producer = IsolatedProducer(isolated, topic)
            with running_queries(spark, isolated, args, topic=topic) as queries:
                result = monitor(queries, producer, phases, samples, lookup, partitions, trigger_s, timeout, poll)
            if reference.count != producer.sent:
                raise RuntimeError("Input changed during replay")
            return dict(
                result,
                **producer.distribution(partitions),
                mode="ohlcv",
                output=root,
                trigger_s=trigger_s,
                max_offsets_per_trigger=max_offsets,
                sent=producer.sent,
                master=spark.sparkContext.master,
                executors=spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1,
            )
    finally:
        session.shutdown()
        session.cluster.shutdown()


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--csv", type=Path, required=True, help="Archive CSV or directory on the driver")
    cli.add_argument("--partitions", type=int, nargs="+", default=[1, 3])
    cli.add_argument("--max-offsets-per-trigger", type=int, default=100000)
    cli.add_argument(
        "--speeds", type=float, nargs="+", default=[10, 50, 100], help="Replay speeds (x real time; 0 = max rate)"
    )
    cli.add_argument("--prefill", action="store_true", help="Publish all input first, then time only the drain")
    cli.add_argument("--ohlcv", action="store_true", help="Measure Cassandra visibility on one isolated run")
    cli.add_argument(
        "--burst",
        nargs=2,
        type=Path,
        metavar=("PEAK", "RECOVERY"),
        help="Two additional ordered inputs for 10x/100x/10x",
    )
    cli.add_argument("--trigger-seconds", type=positive_int, default=10)
    cli.add_argument("--timeout-seconds", type=positive_int, default=120)
    cli.add_argument("--sample-limit", type=positive_int, default=32)
    cli.add_argument("--poll-ms", type=positive_int, default=250)
    cli.add_argument("--metrics", action="store_true")
    cli.add_argument("--local", action="store_true")
    args = cli.parse_args(argv)
    if (
        min(*args.partitions, args.max_offsets_per_trigger) <= 0
        or any(x < 0 or not math.isfinite(x) for x in args.speeds)
        or not args.csv.exists()
    ):
        cli.error("Provide existing input and positive partition and offset limits")
    if args.burst and (not args.ohlcv or not all(p.exists() for p in args.burst)):
        cli.error("--burst requires --ohlcv and two existing inputs")
    if args.ohlcv and (args.prefill or len(args.partitions) != 1 or (not args.burst and len(args.speeds) != 1)):
        cli.error("--ohlcv requires one --partitions value, one --speeds value or --burst, and no --prefill")
    settings = Settings()
    spark = get_spark("crypto-stream-load", local=args.local)
    try:
        if args.ohlcv:
            phases = [(args.csv, args.speeds[0])]
            if args.burst:
                phases = [(args.csv, 10), (args.burst[0], 100), (args.burst[1], 10)]
            with metrics.serve(settings, args.metrics):
                result = measure_candles(
                    spark,
                    settings,
                    phases,
                    args.partitions[0],
                    args.max_offsets_per_trigger,
                    trigger_s=args.trigger_seconds,
                    timeout=args.timeout_seconds,
                    poll=args.poll_ms / 1000,
                    limit=args.sample_limit,
                )
                print(json.dumps(result), flush=True)
                return int(bool(result["timeouts"]) or result["offset_drain_s"] is None)
        for partitions in args.partitions:
            for speed in args.speeds:
                result = measure(
                    spark, settings, args.csv, speed, partitions, args.max_offsets_per_trigger, args.prefill
                )
                print(json.dumps(result), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""C3. Disposable Kafka/HDFS/Cassandra only. Kill our own child driver during foreachBatch.

Run with the Spark connector jars in PYSPARK_SUBMIT_ARGS and CRYPTO_SPEED_TEST_LAKE_ROOT
set to a disposable HDFS test prefix. No other producers or applications may use these topics.
"""

import json
import os
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.config import Settings
from cryptopipe.jobs import stream_bronze, stream_ohlcv
from cryptopipe.jobs.streaming import checkpoint
from cryptopipe.schemas import Trade
from cryptopipe.serving.cassandra_io import get_session, write_ohlcv

pytestmark = pytest.mark.integration


def _driver():
    """Fail after a real external upsert but before Spark can commit that batch."""
    marker = Path(sys.argv[1])
    args = ["--local", "--once", "--starting-offsets", sys.argv[2]]
    stream_bronze.main([*args, "--topic", contracts.TOPIC_RAW_TRADES.name])

    def interrupt(df, batch_id, *, settings):
        write_ohlcv(df, batch_id, settings=settings)
        marker.write_text(str(batch_id))
        os.kill(os.getpid(), signal.SIGKILL)

    if not marker.exists():
        stream_ohlcv.write_ohlcv = interrupt
    stream_ohlcv.main(args)


@pytest.mark.skipif(os.name != "posix", reason="driver failure drill requires POSIX signals")
def test_driver_loss_after_cassandra_write(tmp_path, request):
    from confluent_kafka import Consumer, Producer, TopicPartition

    root = os.environ.get("CRYPTO_SPEED_TEST_LAKE_ROOT", "")
    assert root.startswith("hdfs://"), "Set a disposable CRYPTO_SPEED_TEST_LAKE_ROOT"
    run = uuid4().hex
    settings = Settings(lake_root=f"{root}/drill-{run}", checkpoint_root="")
    topic = contracts.TOPIC_RAW_TRADES.name
    consumer = Consumer({**settings.kafka_client_config(), "group.id": run, "enable.auto.commit": False})
    producer = Producer(settings.kafka_client_config())
    session = get_session(settings)
    symbol = "ETH-USDT"
    t = int(time.time() * 1000) // 60000 * 60000 - 180000
    when = datetime.fromtimestamp(t / 1000, tz=UTC)
    marker = tmp_path / "interrupted"
    expected = []

    def offsets():
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in partitions}

    def delivered(error, msg):
        assert error is None
        expected.append((msg.partition(), msg.offset()))

    def send(i, ts, price):
        tick = Trade(
            symbol=symbol,
            exchange="binance",
            trade_id=f"{run}-{i}",
            event_ts=ts,
            ingest_ts=ts + 10,
            price=price,
            qty=1.0,
            side="buy",
        )
        producer.produce(topic, key=symbol, value=tick.to_json(), on_delivery=delivered)

    def candle():
        return session.execute(
            f"SELECT trades,open,close,volume FROM {contracts.CASSANDRA_OHLCV_1M} "
            "WHERE symbol=%s AND day=%s AND window_start=%s AND exchange=%s",
            (symbol, when.date(), when, "binance"),
        ).one()

    def driver(start):
        env = {**os.environ, "CRYPTO_LAKE_ROOT": settings.lake_root, "CRYPTO_CHECKPOINT_ROOT": settings.checkpoint_root}
        # Never reuse a gateway belonging to pytest's own Spark session.
        for k in ("PYSPARK_GATEWAY_PORT", "PYSPARK_GATEWAY_SECRET"):
            env.pop(k, None)
        return subprocess.run(
            [sys.executable, __file__, str(marker), start], env=env, timeout=240, check=False
        ).returncode

    try:
        start = offsets()
        for i in [1, 0, 1, 2]:
            send(i, t + i * 1000, 100.0 + i)
        assert producer.flush(30) == 0
        assert driver(json.dumps({topic: start})) == -signal.SIGKILL
        assert marker.read_text() == "0"
        assert tuple(candle()) == (3, 100.0, 102.0, 3.0)
        # One more tick for the SAME candle tests restoration of aggregation state.
        send(3, t + 3000, 103.0)
        send(4, t + 125000, 120.0)
        assert producer.flush(30) == 0
        end = offsets()
        assert sum(end[p] - start[p] for p in start) == len(expected) == 6
        before = time.monotonic()
        assert driver("latest") == 0  # checkpoint offsets take precedence
        elapsed = time.monotonic() - before
        assert tuple(candle()) == (4, 100.0, 103.0, 4.0)

        spark = request.getfixturevalue("spark")
        bronze = spark.read.parquet(settings.lake_path(contracts.LAKE_BRONZE_TRADES))
        assert sorted((r.partition, r.offset) for r in bronze.select("partition", "offset").collect()) == sorted(
            expected
        )
        finalized = spark.read.parquet(settings.lake_path(contracts.LAKE_GOLD_OHLCV_1M))
        rows = (
            finalized.filter(F.unix_millis("window_start") == t).select("trades", "open", "close", "volume").collect()
        )
        assert [tuple(r) for r in rows] == [(4, 100.0, 103.0, 4.0)]
        for job, query in [("stream_bronze", topic), ("stream_ohlcv", "dedupe")]:
            folder = checkpoint(settings, job, query)
            ids = [
                int(r.value.rsplit("/", 1)[-1])
                for r in spark.read.format("binaryFile")
                .load(folder + "/commits/*")
                .selectExpr("path as value")
                .collect()
            ]
            lines = spark.read.text(f"{folder}/offsets/{max(ids)}").collect()
            assert json.loads(lines[-1].value)[topic] == {str(p): n for p, n in end.items()}
        print(
            json.dumps(
                dict(
                    drill=run,
                    restart_and_drain_s=elapsed,
                    start=start,
                    end=end,
                    bronze=len(expected),
                    candle_trades=4,
                    gold_rows=len(rows),
                )
            )
        )
    finally:
        consumer.close()
        session.shutdown()
        session.cluster.shutdown()


if __name__ == "__main__":
    _driver()

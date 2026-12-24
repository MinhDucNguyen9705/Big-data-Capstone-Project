"""C1/C2 real connectors. Run only on a disposable cluster with an initialized test keyspace."""

import json
import os
import time
from argparse import Namespace
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from cryptopipe import contracts
from cryptopipe.config import Settings
from cryptopipe.jobs import stream_alerts, stream_market
from cryptopipe.jobs.streaming import checkpoint
from cryptopipe.schemas import Alert, Trade
from cryptopipe.serving.cassandra_io import get_session
from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.ohlcv import ohlcv_1m

pytestmark = pytest.mark.integration


def test_market_and_alert_delivery(spark):
    from confluent_kafka import Consumer, TopicPartition

    root = os.environ.get("CRYPTO_SPEED_TEST_LAKE_ROOT", "")
    assert root.startswith("hdfs://"), "Set CRYPTO_SPEED_TEST_LAKE_ROOT on a disposable cluster"
    settings = Settings(lake_root=f"{root}/views-{uuid4().hex}", checkpoint_root="")
    session = get_session(settings)
    consumer = Consumer(
        {**settings.kafka_client_config(), "group.id": f"test-{uuid4().hex}", "enable.auto.commit": False}
    )
    topic = contracts.TOPIC_ALERTS.name
    start = int(time.time() * 1000) // 60000 * 60000
    symbol = "BTC-USDT"

    def trade(i, coin=symbol):
        return Trade(
            exchange="binance",
            symbol=coin,
            trade_id=str(i),
            price=100.0,
            qty=11000.0 if i == 0 else 1.0,
            side="buy",
            event_ts=start + i * 60000,
            ingest_ts=start + i * 60000,
        ).to_json()

    try:
        offsets = []
        for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions:
            _, end = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            offsets.append(TopicPartition(topic, p, end))
        consumer.assign(offsets)
        gold = settings.lake_path(contracts.LAKE_GOLD_OHLCV_1M)
        base = Namespace(once=True, view="movers", sink="cassandra", exchange="binance")

        def write(rows):
            trades = parse_trades(spark.createDataFrame([(r,) for r in rows], "value string"))
            trades.write.mode("append").parquet(checkpoint(settings, "stream_ohlcv", "trades"))
            ohlcv_1m(trades).write.mode("append").partitionBy("date").parquet(gold)
            stream_market.run(spark, settings, base)

        write([trade(0), trade(1, "SOL-USDT")])
        query = f"SELECT rank,symbol FROM {contracts.CASSANDRA_TOP_MOVERS} WHERE board=%s"
        assert [r.rank for r in session.execute(query, ("5m",))] == [1, 2]
        write([trade(8)])
        assert [r.symbol for r in session.execute(query, ("5m",))] == [symbol]
        assert len(list(session.execute(query, ("1h",)))) == 2
        args = Namespace(
            once=True, sink="live", watermark="30 seconds", whale_usd=1_000_000, volume_ratio=3.0, move_pct=5.0
        )
        stream_alerts.run(spark, settings, args)
        msg = consumer.poll(20)
        assert msg and not msg.error() and msg.key().decode() == symbol
        alert = Alert.model_validate_json(msg.value())
        assert alert.event_ts == start and alert.value == 1_100_000
        day = datetime.fromtimestamp(start / 1000, tz=UTC)
        row = session.execute(
            f"SELECT alert_id,value FROM {contracts.CASSANDRA_ALERTS} WHERE symbol=%s AND day=%s AND event_ts=%s",
            (symbol, day.date(), day),
        ).one()
        assert row.alert_id == alert.alert_id and row.value == alert.value
    finally:
        consumer.close()
        session.shutdown()
        session.cluster.shutdown()


@pytest.mark.parametrize("extra_whales", [0, 200])
@pytest.mark.parametrize("disk", [False, True])
def test_cache_and_redelivery(spark, disk, extra_whales, monkeypatch):
    from confluent_kafka import Consumer, TopicPartition
    from pyspark import StorageLevel

    root = os.environ.get("CRYPTO_SPEED_TEST_LAKE_ROOT", "")
    assert root.startswith("hdfs://")
    settings = Settings(lake_root=f"{root}/cache-{uuid4().hex}", checkpoint_root="")
    topic = contracts.TOPIC_ALERTS.name
    consumer = Consumer({**settings.kafka_client_config(), "group.id": uuid4().hex, "enable.auto.commit": False})
    session = get_session(settings)
    # Keep the full input in a single UTC day and identical for both storage levels.
    start = int(time.time() // 86400) * 86400000 - 12 * 3600000
    count = 3 + extra_whales
    symbol = "ETH-USDT"
    rows = [
        Trade(
            exchange="binance",
            symbol=symbol,
            trade_id=str(i),
            price=100.0 if i < 5 else 115.0,
            qty=12000.0 if i < 0 or i == 5 else 1.0,
            side="buy",
            event_ts=start + i * 60000,
            ingest_ts=start + i * 60000,
        ).to_json()
        for i in (*range(-extra_whales, 6), 8)
    ]
    level = StorageLevel.DISK_ONLY if disk else StorageLevel.MEMORY_AND_DISK_DESER
    try:
        offsets = []
        for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions:
            _, end = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            offsets.append(TopicPartition(topic, p, end))
        consumer.assign(offsets)
        handoff = checkpoint(settings, "stream_ohlcv", "trades")
        parse_trades(spark.createDataFrame([(r,) for r in rows], "value string")).write.parquet(handoff)
        options = Namespace(
            once=True, sink="live", watermark="30 seconds", whale_usd=1000000, volume_ratio=3.0, move_pct=5.0
        )
        timings = []
        # Observe delivered records without running an extra Spark action on the stateful batch.
        publish = stream_alerts.publish
        last_end = sum(p.offset for p in offsets)

        def track_batch(*args, **kwargs):
            nonlocal last_end
            publish(*args, **kwargs)
            end = sum(consumer.get_watermark_offsets(p, timeout=10)[1] for p in offsets)
            timings[-1]["alerts"] = end - last_end
            last_end = end

        with monkeypatch.context() as patch:
            patch.setattr(stream_alerts, "publish", track_batch)
            stream_alerts.run(spark, settings, options, level=level, timings=timings)
        assert sum(t["alerts"] for t in timings) == count
        assert any(t["alerts"] == 0 for t in timings)

        def receive(n):
            result = []
            for _ in range(n):
                msg = consumer.poll(15)
                assert msg and not msg.error()
                result.append(Alert.model_validate_json(msg.value()))
            return result

        alerts = receive(count)
        assert {a.type for a in alerts} == {"whale_trade", "pump_dump", "volume_spike"}
        frame = spark.createDataFrame([(a.to_json(),) for a in alerts], "value string")
        from pyspark.sql import functions as F

        from cryptopipe.schemas import to_spark_schema

        finite = frame.select(F.from_json("value", to_spark_schema(Alert)).alias("a")).select("a.*")
        with monkeypatch.context() as patch:

            def fail(df, settings):
                raise RuntimeError("simulate broker outage after upsert")

            patch.setattr(stream_alerts, "write_kafka", fail)
            with pytest.raises(RuntimeError, match="broker outage"):
                stream_alerts.publish(finite, 1, settings=settings, level=level)
            assert not finite.is_cached
        expected = {a.alert_id: a.value for a in alerts}
        assert len(expected) == count
        for method in (None, StorageLevel.MEMORY_AND_DISK_DESER, StorageLevel.DISK_ONLY):
            timing = stream_alerts.write_both(finite, settings, method)
            assert not finite.is_cached
            assert {a.alert_id: a.value for a in receive(count)} == expected
            print(json.dumps(dict(finite=str(method), alert_count=len(expected), **timing)))
        first = datetime.fromtimestamp((start - extra_whales * 60000) / 1000, tz=UTC)
        last = datetime.fromtimestamp((start + 5 * 60000) / 1000, tz=UTC)
        stored = session.execute(
            f"SELECT alert_id,value FROM {contracts.CASSANDRA_ALERTS} "
            "WHERE symbol=%s AND day=%s AND event_ts >= %s AND event_ts <= %s",
            (symbol, first.date(), first, last),
        )
        assert {r.alert_id: r.value for r in stored} == expected
        print(json.dumps(dict(stateful=str(level), timings=timings, unique=len(expected), redelivered=3 * count)))
    finally:
        consumer.close()
        session.shutdown()
        session.cluster.shutdown()

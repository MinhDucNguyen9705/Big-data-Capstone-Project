"""C1/C2 real connectors. Run only on a disposable cluster with an initialized test keyspace."""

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

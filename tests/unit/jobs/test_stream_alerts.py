import json

from cryptopipe.schemas import Alert
from cryptopipe.transforms.alerts import MINUTE, detect_alerts
from cryptopipe.transforms.normalize import parse_trades
from tests.unit.jobs.test_streaming import put
from tests.unit.transforms.test_pipeline_transforms import T, trade


def test_stateful_alerts_recover_timeout_and_drop_late_rows(spark, tmp_path):
    source = tmp_path / "events"
    out = str(tmp_path / "alerts")

    def drain():
        trades = parse_trades(spark.readStream.option("maxFilesPerTrigger", 1).text(str(source)))
        query = (
            detect_alerts(trades)
            .writeStream.format("parquet")
            .option("path", out)
            .option("checkpointLocation", str(tmp_path / "state"))
            .trigger(availableNow=True)
            .start()
        )
        try:
            assert query.awaitTermination(120)
            return [s for p in query.recentProgress for s in p["stateOperators"]]
        finally:
            if query.isActive:
                query.stop()

    put(source, 0, [trade(trade_id=str(i), event_ts=T + i * MINUTE + 100) for i in range(5)])
    progress = drain()
    assert any(s["numRowsTotal"] == 1 for s in progress)
    put(
        source,
        1,
        [
            trade(trade_id="big", qty=20000.0, price=110.0, event_ts=T + 5 * MINUTE),
            trade(trade_id="late", qty=15000.0, event_ts=T + 1),
        ],
    )
    put(source, 2, [trade(symbol="SOL-USDT", event_ts=T + 14 * MINUTE)])
    progress = drain()
    assert any(s["numRowsDroppedByWatermark"] > 0 for s in progress)
    assert progress[-1]["numRowsTotal"] == 1  # BTC timed out, SOL remains
    drain()
    rows = spark.read.parquet(out).toJSON().collect()
    alerts = [Alert.model_validate(json.loads(r)) for r in rows]
    assert len(alerts) == 3
    assert {a.type for a in alerts} == {"whale_trade", "volume_spike", "pump_dump"}
    assert {a.event_ts for a in alerts} == {T + 5 * MINUTE}


def test_alert_job_outputs_follow_contract_and_recover(spark, tmp_path):
    from argparse import Namespace

    from pyspark.sql import functions as F

    from cryptopipe.config import Settings
    from cryptopipe.jobs import stream_alerts
    from cryptopipe.jobs.streaming import checkpoint
    from tests.unit.transforms.test_pipeline_transforms import kafka_df

    settings = Settings(lake_root=tmp_path.as_uri())
    args = Namespace(once=True, watermark="30 seconds", sink="parquet", whale_usd=1_000_000, volume_ratio=3, move_pct=5)
    handoff = checkpoint(settings, "stream_ohlcv", "trades")
    trades = [trade(trade_id="1", qty=10000.0), trade(trade_id="2", event_ts=T + 180000)]
    parse_trades(kafka_df(spark, trades)).write.parquet(handoff)
    for _ in range(2):
        stream_alerts.run(spark, settings, args)
    alerts = spark.read.parquet(settings.lake_path("_preview", "alerts"))
    assert alerts.count() == 1
    message = stream_alerts.kafka_rows(alerts).first()
    parsed = Alert.model_validate_json(message.value)
    assert message.key == parsed.symbol == "BTC-USDT"
    assert parsed.type == "whale_trade" and parsed.value == 1_000_000
    rows = stream_alerts.cassandra_rows(alerts)
    assert "schema_version" not in rows.columns
    record = rows.withColumn("ms", F.unix_millis("event_ts")).first()
    assert str(record.day) == "2025-10-09" and record.ms == T and record.alert_id == parsed.alert_id


def test_cache_cleanup_and_retry_on_kafka_failure(spark, monkeypatch):
    import pytest
    from pyspark import StorageLevel

    from cryptopipe.config import Settings
    from cryptopipe.jobs import stream_alerts

    empty = spark.range(0)
    calls = []

    def first(df, settings):
        assert df.storageLevel == StorageLevel.DISK_ONLY
        calls.append("upsert")

    def second(df, settings):
        calls.append("send")
        if len(calls) == 2:
            raise RuntimeError("broker unavailable")

    monkeypatch.setattr(stream_alerts, "write_cassandra", first)
    monkeypatch.setattr(stream_alerts, "write_kafka", second)
    with pytest.raises(RuntimeError, match="broker unavailable"):
        stream_alerts.publish(empty, 0, settings=Settings(), level=StorageLevel.DISK_ONLY)
    assert not empty.is_cached
    stream_alerts.publish(empty, 0, settings=Settings(), level=StorageLevel.DISK_ONLY)
    assert not empty.is_cached
    assert calls == ["upsert", "send"] * 2

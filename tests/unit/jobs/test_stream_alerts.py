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

"""C3. Repeatable, isolated candle-watermark experiment on local Spark.

Run on the measurement VM with pytest -s -m integration tests/integration/test_watermarks.py.
The same three files arrive in order for every delay. All trades are unique, already validated,
and the dedupe stage is deliberately held out of the comparison.
"""

import json
import os
from statistics import median

import pytest

from cryptopipe.common.spark import to_spark_path
from cryptopipe.schemas import Trade
from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.ohlcv import ohlcv_1m

pytestmark = pytest.mark.integration


def arrivals(path, repeats):
    path.mkdir()
    origin = 1_760_054_100_000
    # Give Spark a trigger to apply the first batch's watermark before late arrivals.
    for batch, minutes in enumerate((range(5), [4], range(4))):
        file = path / f"batch-{batch}.jsonl"
        with file.open("w") as out:
            for minute in minutes:
                for i in range(repeats):
                    ts = origin + minute * 60000 + 20000
                    trade = Trade(
                        exchange="binance",
                        symbol="BTC-USDT",
                        trade_id=f"{batch}-{minute}-{i}",
                        event_ts=ts,
                        ingest_ts=ts if batch == 0 else origin + 261000,
                        price=100.0,
                        qty=1.0,
                        side="buy",
                    )
                    out.write(trade.to_json() + "\n")
        os.utime(file, (origin // 1000 + batch,) * 2)


def measure(spark, source, checkpoint, delay):
    trades = parse_trades(spark.readStream.option("maxFilesPerTrigger", 1).text(to_spark_path(source)))
    bars = ohlcv_1m(trades.withWatermark("event_time", f"{delay} seconds"))
    latest = {}

    def capture(frame, _batch_id):
        for row in frame.select("window_start", "trades").collect():
            latest[row.window_start] = row.trades

    query = (
        bars.writeStream.foreachBatch(capture)
        .outputMode("update")
        .option("checkpointLocation", to_spark_path(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    try:
        assert query.awaitTermination(180)
        batches = query.recentProgress
    finally:
        if query.isActive:
            query.stop()
    states = [s for b in batches for s in b["stateOperators"]]
    return dict(
        delay_s=delay,
        input_rows=sum(b["numInputRows"] for b in batches),
        # Spark can count partially aggregated keys. Reconcile actual input trades independently.
        dropped=sum(b["numInputRows"] for b in batches) - sum(latest.values()),
        operator_drops=sum(s["numRowsDroppedByWatermark"] for s in states),
        peak_rows=max(s["numRowsTotal"] for s in states),
        retained_rows=states[-1]["numRowsTotal"],
        peak_bytes=max(s["memoryUsedBytes"] for s in states),
        batch_ms=[b["durationMs"]["triggerExecution"] for b in batches if b["numInputRows"]],
    )


def test_late_arrivals_vs_candle_state(spark, tmp_path):
    repeats = int(os.environ.get("CRYPTO_WATERMARK_TRADES_PER_MINUTE", "100"))
    assert repeats > 0
    source = tmp_path / "source"
    arrivals(source, repeats)
    # Warm the JVM before comparing the same three delays.
    measure(spark, source, tmp_path / "warm", 30)
    for delay, late in [(10, 4), (30, 3), (120, 2)]:
        report = measure(spark, source, tmp_path / str(delay), delay)
        print(json.dumps({**report, "median_trigger_ms": median(report["batch_ms"])}))
        assert report["input_rows"] == 10 * repeats
        # Cutoff at 4m10s, 3m50s or 2m20s. Compare to candle END, not trade timestamp.
        assert report["dropped"] == late * repeats
        assert report["retained_rows"] == 5 - late
        assert report["peak_bytes"] > 0

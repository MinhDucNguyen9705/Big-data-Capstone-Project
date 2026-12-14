import pytest
from pyspark.sql import functions as F

from cryptopipe.transforms.market import recent_minutes, top_movers
from tests.unit.transforms.test_pipeline_transforms import T


def bars(spark, rows):
    return spark.createDataFrame(
        rows, "exchange string, symbol string, minute int, open double, close double, volume double"
    ).selectExpr(
        "*",
        f"timestamp_millis({T}L + minute * 60000L) AS window_start",
        f"timestamp_millis({T}L + (minute+1) * 60000L) AS window_end",
    )


def test_complete_mode_ring_is_bounded_and_ranked(spark):
    rows = [("binance", "BTC-USDT", i, 100.0, 110.0, 2.0) for i in range(1, 121)]
    rows.extend(
        [
            ("binance", "BTC-USDT", 60, 1.0, 1.0, 987.0),  # old slot arriving late
            ("coinbase", "BTC-USDT", 121, 1.0, 5.0, 999.0),
            ("binance", "SOL-USDT", 120, 100.0, 90.0, 1.0),
            ("binance", "ETH-USDT", 116, 100.0, 110.0, 1.0),
            ("binance", "BNB-USDT", 115, 100.0, 200.0, 3.0),  # outside the 5m board
            ("binance", "XRP-USDT", 60, 10.0, 900.0, 2.0),  # stale for both
        ]
    )
    snapshot = recent_minutes(bars(spark, rows), "binance")
    assert snapshot.filter("symbol='BTC-USDT'").count() == 60
    ranked = top_movers(snapshot).withColumn("start", F.unix_millis("window_start")).orderBy("board", "rank").collect()
    assert [r.symbol for r in ranked if r.board == "1h"] == ["BNB-USDT", "BTC-USDT", "ETH-USDT", "SOL-USDT"]
    short = [r for r in ranked if r.board == "5m"]
    assert [r.symbol for r in short] == ["BTC-USDT", "ETH-USDT", "SOL-USDT"]
    assert [r.rank for r in short] == [1, 2, 3]
    assert [r.change_pct for r in short] == pytest.approx([10, 10, -10])
    assert short[0].volume == 10 and short[0].start == T + 116 * 60000
    assert ranked[1].volume == 120


def test_sliding_volatility_only_for_five_consecutive_bars(spark):
    from math import log
    from statistics import stdev

    from cryptopipe.transforms.market import volatility_5m

    values = [100.0, 110.0, 105.0, 90.0, 120.0, 101.0]
    rows = [("binance", "BTC-USDT", i, 100.0, close, 1.0) for i, close in enumerate(values)]
    rows += [("coinbase", "BTC-USDT", i, 100.0, 105.0, 1.0) for i in (0, 1, 3, 4, 5)]
    out = volatility_5m(bars(spark, rows)).orderBy("window_start").collect()
    assert len(out) == 2
    assert [r.volatility for r in out] == pytest.approx(
        [stdev(log(c / 100) for c in values[i : i + 5]) for i in (0, 1)]
    )
    assert (out[1].window_start - out[0].window_start).total_seconds() == 60
    assert (out[0].window_end - out[0].window_start).total_seconds() == 300

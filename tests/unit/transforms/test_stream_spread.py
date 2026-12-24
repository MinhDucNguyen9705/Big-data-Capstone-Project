import pytest
from pyspark.sql import functions as F

from cryptopipe.transforms.stream_spread import stream_spread


def test_spread_alignment_sign_missing_and_invalid_prices(spark):
    rows = [
        (venue, str(i), 0, price)
        for i, px in enumerate([100.25, 99.75, 0.0, float("inf"), float("nan")])
        for venue, price in [("binance", 100.0), ("coinbase", px)]
    ]
    rows += [
        ("binance", "other", 0, 100.0),
        ("coinbase", "other", 60000, 100.0),
        ("coinbase", "0", 1, 100.0),
        ("binance", "missing", 0, 100.0),
        ("coinbase", "different", 0, 100.0),
    ]
    bars = spark.createDataFrame(rows, "exchange string, symbol string, t long, vwap double").withColumn(
        "window_start", F.timestamp_millis("t")
    )
    result = stream_spread(bars, bars).collect()
    assert len(result) == 2
    assert {r.symbol: r.spread_bps for r in result} == pytest.approx({"0": 25, "1": -25})

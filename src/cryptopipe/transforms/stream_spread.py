# Owner: C | C10
"""Join finalized, unique minute candles from the two venues."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _venue(bars: DataFrame, exchange: str, watermark: str) -> DataFrame:
    minute = f"{exchange}_minute"
    price = F.col("vwap")
    rows = bars.filter(
        (F.col("exchange") == exchange)
        & (price > 0)
        & (price < float("inf"))
        & (F.date_trunc("minute", "window_start") == F.col("window_start"))
    ).select("symbol", F.col("window_start").alias(minute), price.alias(f"{exchange}_vwap"))
    if rows.isStreaming:
        rows = rows.observe(exchange, F.max(F.unix_millis(minute)).alias("last_minute_ms"))
    return rows.withWatermark(minute, watermark)


def stream_spread(left: DataFrame, right: DataFrame, watermark: str = "2 minutes") -> DataFrame:
    b = _venue(left, "binance", watermark)
    c = _venue(right, "coinbase", watermark)
    # A half-open interval on aligned starts gives one minute and bounds state on both inputs.
    pairs = b.join(
        c,
        (b.symbol == c.symbol)
        & (c.coinbase_minute >= b.binance_minute)
        & (c.coinbase_minute < b.binance_minute + F.expr("INTERVAL 1 MINUTE")),
    )
    return pairs.select(
        b.symbol,
        b.binance_minute.alias("minute_utc"),
        b.binance_vwap,
        c.coinbase_vwap,
        ((c.coinbase_vwap - b.binance_vwap) * 10000 / b.binance_vwap).alias("spread_bps"),
    )

# Owner: C (Speed layer) | C1
"""Market views over finalized OHLCV bars. Board timestamps always follow event time."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cryptopipe.contracts import TOP_MOVERS_BOARDS


def recent_minutes(bars: DataFrame, exchange: str) -> DataFrame:
    """Bound complete-mode aggregation to 60 slots per symbol, even after years of input.

    For any consecutive hour each minute occupies a distinct slot. Keep only its newest
    occurrence, so a late file can never replace a newer minute. A board has no exchange
    dimension, so use one venue and never compare a USD close with a USDT open.
    """
    slot = F.minute("window_start").alias("slot")
    bar = F.struct("window_start", "window_end", "open", "close", "volume")
    return (
        bars.filter(F.col("exchange") == exchange)
        .groupBy("symbol", slot)
        .agg(F.max_by(bar, "window_start").alias("bar"))
        .select("symbol", "bar.*")
    )


def top_movers(snapshot: DataFrame) -> DataFrame:
    """Rank the signed open-to-close change on the latest 5m and 1h of a complete batch.

    For sparse symbols use only observed bars within the interval. A symbol without any
    trades in that interval drops out. Resolve ties by symbol for repeatable retries.
    """
    horizons = {"5m": 5, "1h": 60}
    # The complete batch contains at most 60 rows per tracked symbol. A window
    # reads it once, avoiding a self-join on Spark's state store in foreachBatch.
    clock = Window.partitionBy(F.lit(1))
    spans = F.array(*(F.struct(F.lit(k).alias("board"), F.lit(horizons[k]).alias("mins")) for k in TOP_MOVERS_BOARDS))
    moves = (
        snapshot.withColumn("as_of", F.max("window_end").over(clock))
        .select("*", F.explode(spans).alias("span"))
        .withColumn("board", F.col("span.board"))
        .withColumn("since", F.col("as_of") - F.make_interval(mins=F.col("span.mins")))
        .filter(F.col("window_start") >= F.col("since"))
        .groupBy("board", "symbol", "since", "as_of")
        .agg(
            F.min_by("open", "window_start").alias("first"),
            F.max_by("close", "window_start").alias("close"),
            F.sum("volume").alias("volume"),
        )
        .withColumn("change_pct", (F.col("close") / F.col("first") - 1) * 100)
    )
    order = Window.partitionBy("board").orderBy(F.desc("change_pct"), "symbol")
    return moves.select(
        "board",
        F.row_number().over(order).alias("rank"),
        "symbol",
        "change_pct",
        "close",
        "volume",
        F.col("since").alias("window_start"),
        F.col("as_of").alias("window_end"),
    )


def volatility_5m(bars: DataFrame) -> DataFrame:
    """Sample deviation of the five 1m intrabar log returns, sliding every minute.

    Require all five bars for a comparable result. Missing minutes are not zero returns.
    A streaming caller sets a watermark on the finalized bars' window_start.
    """
    w = F.window("window_start", "5 minutes", "1 minute")
    return (
        bars.groupBy("exchange", "symbol", w.alias("w"))
        .agg(
            F.count("*").alias("bars"),
            F.stddev_samp(F.log(F.col("close") / F.col("open"))).alias("volatility"),
        )
        .filter("bars = 5")
        .select(
            "exchange",
            "symbol",
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "volatility",
        )
    )

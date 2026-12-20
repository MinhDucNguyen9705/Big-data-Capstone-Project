# Owner: E | Task: E1
"""Distributed statistics. All date windows are UTC, inclusive, and exclude future observations.

The serving schema has no exchange key: batch views use Binance only. Correlations use the existing gold
hourly-return contract; daily statistics use silver minute bars. Undefined correlations/betas remain absent/null.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cryptopipe import contracts


def minute_bars(klines: DataFrame) -> DataFrame:
    return klines.filter((F.col("exchange") == "binance") & (F.col("interval") == "1m")).select(
        "symbol",
        F.timestamp_millis("open_ts").alias("ts"),
        "open",
        "high",
        "low",
        "close",
        "volume",
        "quote_volume",
        "trades",
    )


def complete_hourly_closes(bars: DataFrame) -> DataFrame:
    """Call after validate_keys: 60 unique aligned minute bars prove coverage of a whole UTC hour."""
    return (
        bars.groupBy("symbol", F.date_trunc("hour", "ts").alias("ts_hour"))
        .agg(F.max_by("close", "ts").alias("close"), F.count("*").alias("n_minutes"))
        .filter(F.col("n_minutes") == 60)
        .withColumnRenamed("ts_hour", "ts")
    )


def hourly_returns(bars: DataFrame) -> DataFrame:
    """Only complete hours (60 validated unique minutes); gaps break rather than bridge a return."""
    return gap_aware_returns(complete_hourly_closes(bars))


def validate_keys(frame: DataFrame, seconds: int) -> None:
    """Fail on broken input contracts rather than multiply observations in pairwise joins."""
    invalid = frame.filter(
        F.col("symbol").isNull()
        | F.col("ts").isNull()
        | F.col("close").isNull()
        | F.isnan("close")
        | (F.abs("close") == float("inf"))
        | (F.col("close") <= 0)
        | (F.pmod(F.unix_millis("ts"), F.lit(seconds * 1000)) != 0)
    )
    if invalid.limit(1).count():
        raise ValueError("bars have invalid keys, timestamps or closing prices")
    if frame.groupBy("symbol", "ts").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("duplicate (symbol, ts) violates the bar contract")


def gap_aware_returns(hourly: DataFrame) -> DataFrame:
    """Recompute from closes so an upstream lag over a gap cannot masquerade as a one-hour return."""
    w = Window.partitionBy("symbol").orderBy("ts")
    return (
        hourly.withColumn("previous", F.lag("close").over(w))
        .withColumn("previous_ts", F.lag("ts").over(w))
        .select(
            "symbol",
            "ts",
            F.when(
                (F.col("previous") > 0)
                & (F.col("close") > 0)
                & (F.col("ts").cast("long") - F.col("previous_ts").cast("long") == 3600),
                F.log(F.col("close") / F.col("previous")),
            ).alias("log_return"),
        )
    )


def daily_stats(bars: DataFrame, dates: list[str]) -> DataFrame:
    w = Window.partitionBy("symbol").orderBy("ts")
    returns = (
        bars.withColumn("prev_close", F.lag("close").over(w))
        .withColumn("prev_ts", F.lag("ts").over(w))
        .withColumn(
            "r",
            F.when(
                (F.col("prev_close") > 0)
                & (F.col("close") > 0)
                & (F.col("ts").cast("long") - F.col("prev_ts").cast("long") == 60),
                F.log(F.col("close") / F.col("prev_close")),
            ),
        )
        .withColumn("date", F.date_format("ts", "yyyy-MM-dd"))
    )
    out = (
        returns.filter(F.col("date").isin(dates))
        .groupBy("symbol", "date")
        .agg(
            F.min_by("open", "ts").alias("open"),
            F.max("high").alias("high"),
            F.min("low").alias("low"),
            F.max_by("close", "ts").alias("close"),
            F.sum("volume").alias("volume"),
            F.sum("quote_volume").alias("quote_volume"),
            F.sum("trades").cast("long").alias("trades"),
            F.count("*").alias("n_bars"),
            F.stddev_samp("r").alias("volatility_1m"),
        )
    )
    return out.withColumn("vwap", F.when(F.col("volume") > 0, F.col("quote_volume") / F.col("volume"))).withColumn(
        "log_return", F.when((F.col("open") > 0) & (F.col("close") > 0), F.log(F.col("close") / F.col("open")))
    )


def clean_returns(hourly: DataFrame) -> DataFrame:
    return hourly.select("symbol", "ts", "log_return").filter(
        F.col("log_return").isNotNull() & ~F.isnan("log_return") & (F.abs("log_return") < float("inf"))
    )


def paired_returns(hourly: DataFrame) -> DataFrame:
    a = clean_returns(hourly).alias("a")
    b = clean_returns(hourly).alias("b")
    return a.join(b, (F.col("a.ts") == F.col("b.ts")) & (F.col("a.symbol") < F.col("b.symbol"))).select(
        F.col("a.ts").alias("ts"),
        F.col("a.symbol").alias("symbol_a"),
        F.col("b.symbol").alias("symbol_b"),
        F.col("a.log_return").alias("ra"),
        F.col("b.log_return").alias("rb"),
    )


def day_window(frame: DataFrame, target: str, days: int = contracts.CORRELATION_WINDOW_DAYS) -> DataFrame:
    end = date.fromisoformat(target) + timedelta(days=1)
    start = end - timedelta(days=days)
    return frame.filter(
        (F.col("ts") >= F.to_timestamp(F.lit(start.isoformat())))
        & (F.col("ts") < F.to_timestamp(F.lit(end.isoformat())))
    )


def correlations(pairs: DataFrame, target: str) -> DataFrame:
    out = (
        day_window(pairs, target)
        .groupBy("symbol_a", "symbol_b")
        .agg(
            F.corr("ra", "rb").alias("corr"),
            F.count("*").alias("n_obs"),
            F.stddev_samp("ra").alias("sa"),
            F.stddev_samp("rb").alias("sb"),
        )
        .filter(
            (F.col("n_obs") >= 2) & (F.col("sa") > 0) & (F.col("sb") > 0) & F.col("corr").isNotNull() & ~F.isnan("corr")
        )
    )
    return out.withColumn("date", F.lit(target)).select(*contracts.CORRELATIONS_SCHEMA.fieldNames())


def return_distribution(hourly: DataFrame, target: str) -> DataFrame:
    return (
        clean_returns(hourly)
        .filter(F.date_format("ts", "yyyy-MM-dd") == target)
        .groupBy("symbol")
        .agg(
            F.count("*").alias("n_obs"),
            F.avg("log_return").alias("mean"),
            F.stddev_samp("log_return").alias("stddev"),
            F.skewness("log_return").alias("skewness"),
            F.kurtosis("log_return").alias("excess_kurtosis"),
            F.percentile_approx("log_return", [0.01, 0.05, 0.5, 0.95, 0.99], 10000).alias("quantiles"),
        )
        .withColumn("date", F.lit(target))
    )


def autocorrelation(hourly: DataFrame, target: str, lags: tuple[int, ...] = (1, 6, 24)) -> DataFrame:
    """Exact timestamp joins, so gaps do not turn a two-hour lag into a one-hour lag."""
    current = day_window(clean_returns(hourly), target)
    outputs = []
    for lag in lags:
        previous = clean_returns(hourly).select(
            "symbol",
            (F.col("ts") + F.expr(f"INTERVAL {lag} HOURS")).alias("ts"),
            F.col("log_return").alias("lagged_return"),
        )
        outputs.append(
            current.join(previous, ["symbol", "ts"])
            .groupBy("symbol")
            .agg(
                F.corr("log_return", "lagged_return").alias("autocorr"),
                F.count("*").alias("n_obs"),
            )
            .withColumn("lag_hours", F.lit(lag))
            .withColumn("date", F.lit(target))
        )
    out = outputs[0]
    for frame in outputs[1:]:
        out = out.unionByName(frame)
    return out


def rolling_beta(hourly: DataFrame, target: str) -> DataFrame:
    data = day_window(clean_returns(hourly), target)
    btc = data.filter(F.col("symbol") == "BTC-USDT").select("ts", F.col("log_return").alias("btc_return"))
    return (
        data.join(btc, "ts")
        .groupBy("symbol")
        .agg(
            F.covar_samp("log_return", "btc_return").alias("covariance"),
            F.var_samp("btc_return").alias("market_variance"),
            F.count("*").alias("n_obs"),
        )
        .withColumn(
            "beta",
            F.when(
                (F.col("n_obs") >= 2) & (F.col("market_variance") > 0), F.col("covariance") / F.col("market_variance")
            ),
        )
        .withColumn("date", F.lit(target))
    )

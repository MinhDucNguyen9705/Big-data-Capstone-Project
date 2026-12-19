# Owner: B | Task: B2
"""Features, labels, the time-based split and the blocked CV folds for the next-hour direction model.

Input: `gold/indicators_1h` (contracts.INDICATORS_SCHEMA). Every feature of the row for hour `ts` uses only bars
with open time <= ts, i.e. what is known when the bar of hour `ts` closes, plus the Fear & Greed value of the
previous UTC day (published before the day starts, so it can never leak the future). Prices are never used
as raw features: BTC and DOGE live on different scales, so only ratios and returns go into the model.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MARKET_SYMBOL = "BTC-USDT"  # the market factor: every coin gets BTC's return of the same hour
RETURN_LAGS = (1, 2, 3, 6, 12, 24)
FG_NEUTRAL = 50.0  # used before the first known Fear & Greed value (flagged by fg_missing = 1)

# Numeric features, in the order the VectorAssembler gets them (the symbol one-hot vector is appended last).
FEATURE_COLS: list[str] = [
    "log_return",
    *[f"ret_lag_{k}" for k in RETURN_LAGS],
    "ret_sum_6",
    "ret_sum_24",
    "close_sma20_gap",
    "close_sma50_gap",
    "ema_gap",
    "rsi",
    "bb_pct_b",
    "bb_width",
    "volatility_20",
    "volume_ratio",
    "log_trades",
    "vwap_gap",
    "hour_sin",
    "hour_cos",
    "dow_sin",
    "dow_cos",
    "btc_return",
    "fg_value",
    "fg_change_1d",
    "fg_missing",
]

# Rows whose indicator windows are not full yet (warm-up) are dropped: these must all be non-null.
_REQUIRED = ["log_return", "sma_20", "sma_50", "ema_12", "ema_26", "rsi_14", "bb_upper_20", "bb_lower_20",
             "volatility_20", f"ret_lag_{max(RETURN_LAGS)}"]  # fmt: skip

HOUR_SQL = "INTERVAL 1 HOUR"


def _ratio_gap(num: str, den: str) -> F.Column:
    return F.when(F.col(den) > 0, F.col(num) / F.col(den) - 1)


def build_features(indicators: DataFrame, fear_greed: DataFrame | None = None) -> DataFrame:
    """indicators_1h rows -> one row per (symbol, ts) with FEATURE_COLS (no nulls), after the warm-up.

    `fear_greed`: columns `day` (yyyy-MM-dd) and `fg_value` (0..100), see `cryptopipe.ml.io`. None = unknown.
    Keeps symbol, ts, date, close (for the label) next to the features.
    """
    w = Window.partitionBy("symbol").orderBy("ts")
    df = indicators.withColumn("date", F.date_format("ts", "yyyy-MM-dd"))
    for k in RETURN_LAGS:
        df = df.withColumn(f"ret_lag_{k}", F.lag("log_return", k).over(w))
    prev_volume = F.avg("volume").over(w.rowsBetween(-24, -1))
    df = (
        df.withColumn("ret_sum_6", F.sum("log_return").over(w.rowsBetween(-5, 0)))
        .withColumn("ret_sum_24", F.sum("log_return").over(w.rowsBetween(-23, 0)))
        .withColumn("close_sma20_gap", _ratio_gap("close", "sma_20"))
        .withColumn("close_sma50_gap", _ratio_gap("close", "sma_50"))
        .withColumn("ema_gap", _ratio_gap("ema_12", "ema_26"))
        .withColumn("rsi", F.col("rsi_14") / 100)
        .withColumn("bb_range", F.col("bb_upper_20") - F.col("bb_lower_20"))
        .withColumn(
            "bb_pct_b",
            F.when(F.col("bb_range") > 0, (F.col("close") - F.col("bb_lower_20")) / F.col("bb_range")).otherwise(0.5),
        )
        .withColumn("bb_width", F.when(F.col("bb_middle_20") > 0, F.col("bb_range") / F.col("bb_middle_20")))
        .withColumn(
            "volume_ratio",
            F.when((F.col("volume") > 0) & (prev_volume > 0), F.log(F.col("volume") / prev_volume)).otherwise(0.0),
        )
        .withColumn("log_trades", F.log1p(F.col("trades").cast("double")))
        .withColumn("vwap_gap", F.coalesce(_ratio_gap("close", "vwap"), F.lit(0.0)))
    )
    hour = F.hour("ts").cast("double")
    dow = (F.dayofweek("ts") - 1).cast("double")
    df = (
        df.withColumn("hour_sin", F.sin(hour * (2 * math.pi / 24)))
        .withColumn("hour_cos", F.cos(hour * (2 * math.pi / 24)))
        .withColumn("dow_sin", F.sin(dow * (2 * math.pi / 7)))
        .withColumn("dow_cos", F.cos(dow * (2 * math.pi / 7)))
    )

    btc = indicators.filter(F.col("symbol") == MARKET_SYMBOL).select("ts", F.col("log_return").alias("btc_return"))
    df = df.join(F.broadcast(btc), "ts", "left").withColumn("btc_return", F.coalesce("btc_return", F.lit(0.0)))

    df = _with_fear_greed(df, fear_greed)
    df = df.dropna(subset=_REQUIRED).fillna(0.0, subset=FEATURE_COLS)
    return df.select("symbol", "ts", "date", "close", *FEATURE_COLS)


def _with_fear_greed(df: DataFrame, fear_greed: DataFrame | None) -> DataFrame:
    """Previous UTC day's index (forward-filled over missing days) and its change vs the day before."""
    if fear_greed is None:
        return (
            df.withColumn("fg_value", F.lit(FG_NEUTRAL / 100))
            .withColumn("fg_change_1d", F.lit(0.0))
            .withColumn("fg_missing", F.lit(1.0))
        )
    daily = fear_greed.select(F.col("day").cast("string").alias("fg_day"), F.col("fg_value").cast("double").alias("v"))
    daily = daily.withColumn("dv", F.col("v") - F.lag("v").over(Window.orderBy("fg_day")))
    known_day = F.date_format(F.date_sub(F.to_date("ts"), 1), "yyyy-MM-dd")
    w_ff = Window.partitionBy("symbol").orderBy("ts").rowsBetween(Window.unboundedPreceding, 0)
    out = (
        df.withColumn("fg_day", known_day)
        .join(F.broadcast(daily), "fg_day", "left")
        .withColumn("fg_ff", F.last("v", ignorenulls=True).over(w_ff))
    )
    return (
        out.withColumn("fg_missing", F.col("fg_ff").isNull().cast("double"))
        .withColumn("fg_value", F.coalesce("fg_ff", F.lit(FG_NEUTRAL)) / 100)
        .withColumn("fg_change_1d", F.coalesce(F.col("dv") / 100, F.lit(0.0)))
        .drop("fg_day", "v", "dv", "fg_ff")
    )


def add_label(features: DataFrame) -> DataFrame:
    """target_ts = ts + 1h; label = 1 if close(target) > close(ts), else 0. Null when the next bar is not exactly
    one hour later (a gap) or not known yet (the newest hour: those rows are the live predictions)."""
    w = Window.partitionBy("symbol").orderBy("ts")
    next_ts, next_close = F.lead("ts").over(w), F.lead("close").over(w)
    return (
        features.withColumn("target_ts", F.col("ts") + F.expr(HOUR_SQL))
        .withColumn("_next_ts", next_ts)
        .withColumn("_next_close", next_close)
        .withColumn(
            "label",
            F.when(F.col("_next_ts") == F.col("target_ts"), (F.col("_next_close") > F.col("close")).cast("int")),
        )
        .drop("_next_ts", "_next_close")
    )


@dataclass(frozen=True)
class Split:
    train: DataFrame  # labelled rows with ts < test_start - embargo
    test: DataFrame  # every row with ts >= test_start (labelled ones are evaluated, unlabelled ones are live)
    test_start: object  # datetime
    train_end: object  # datetime: last allowed training hour (exclusive bound)


def time_split(labelled: DataFrame, test_days: float, embargo_hours: float) -> Split:
    """Chronological split: the last `test_days` days are the test set, with an `embargo_hours` gap before it so
    lags and rolling windows of test rows never overlap training targets."""
    from datetime import timedelta

    max_ts = labelled.agg(F.max("ts")).first()[0]
    if max_ts is None:
        raise ValueError("no feature rows: gold/indicators_1h is empty or every row is still in the warm-up")
    test_start = max_ts - timedelta(days=test_days)
    train_end = test_start - timedelta(hours=embargo_hours)
    train = labelled.filter((F.col("ts") < F.lit(train_end)) & F.col("label").isNotNull())
    test = labelled.filter(F.col("ts") >= F.lit(test_start))
    return Split(train, test, test_start, train_end)


def assign_folds(train: DataFrame, folds: int, purge_hours: float) -> DataFrame:
    """Blocked k-fold for CrossValidator(foldCol="fold"): `folds` contiguous time blocks (int 0..folds-1), and rows
    closer than `purge_hours` to a block boundary are dropped so no training window overlaps a validation one."""
    if folds < 2:
        raise ValueError("folds must be >= 2")
    lo, hi = train.agg(F.min("ts").cast("long"), F.max("ts").cast("long")).first()
    if lo is None:
        raise ValueError(
            "training set too small: no labelled rows before the test period; "
            "lower --test-days / --embargo-hours or add history"
        )
    width = max((hi - lo + 1) / folds, 1.0)
    secs = F.col("ts").cast("long")
    fold = F.least(F.floor((secs - F.lit(lo)) / F.lit(width)), F.lit(folds - 1)).cast("int")
    near_boundary = F.lit(False)
    for i in range(1, folds):
        near_boundary = near_boundary | (F.abs(secs - F.lit(lo + i * width)) < F.lit(purge_hours * 3600))
    return train.withColumn("fold", fold).filter(~near_boundary)

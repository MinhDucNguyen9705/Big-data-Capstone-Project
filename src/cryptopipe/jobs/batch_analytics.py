# Owner: D | Task: D2/D3/D4
"""Batch gold indicators, cross-source joins, and reproducible Spark performance experiments."""

from __future__ import annotations

import argparse
import time
from datetime import date

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType

from cryptopipe import contracts
from cryptopipe.jobs._batch import base_parser, lake_path, lake_root, read_parquet_if_exists, session
from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.quality import validate_trades


def _with_indicators(bars: DataFrame) -> DataFrame:
    """Apply contract-v2 indicator definitions by symbol in event-time order."""
    w = Window.partitionBy("symbol").orderBy("ts")
    out = bars.withColumn("prev_close", F.lag("close").over(w))
    out = out.withColumn("log_return", F.when(F.col("prev_close") > 0, F.log(F.col("close") / F.col("prev_close"))))
    for period in (20, 50):
        frame = w.rowsBetween(1 - period, 0)
        out = out.withColumn(
            f"sma_{period}", F.when(F.count("close").over(frame) == period, F.avg("close").over(frame))
        )
    for period in (12, 26):
        out = out.withColumn(
            f"ema_seed_{period}",
            F.when(
                F.count("close").over(w.rowsBetween(1 - period, 0)) == period,
                F.avg("close").over(w.rowsBetween(1 - period, 0)),
            ),
        )
        out = out.withColumn(f"ema_{period}", F.lit(None).cast("double"))
    bb = w.rowsBetween(-19, 0)
    out = (
        out.withColumn("bb_middle_20", F.when(F.count("close").over(bb) == 20, F.avg("close").over(bb)))
        .withColumn("bb_std_20", F.when(F.count("close").over(bb) == 20, F.stddev_samp("close").over(bb)))
        .withColumn("bb_upper_20", F.col("bb_middle_20") + 2 * F.col("bb_std_20"))
        .withColumn("bb_lower_20", F.col("bb_middle_20") - 2 * F.col("bb_std_20"))
        .withColumn("volatility_20", F.when(F.count("log_return").over(bb) == 20, F.stddev_samp("log_return").over(bb)))
        .withColumn("vwap", F.when(F.col("volume") != 0, F.col("quote_volume") / F.col("volume")))
        .withColumn("rsi_14", F.lit(None).cast("double"))
    )
    # Wilder RSI is expressed with a per-symbol grouped Pandas transform to keep its recursive state exact.
    return out


def _pandas_indicators(bars: DataFrame) -> DataFrame:
    """Calculate recursive EMA and Wilder RSI per symbol; all rolling indicators remain Spark window expressions."""
    base = _with_indicators(bars).drop("prev_close")
    schema = base.schema

    def recursive(pdf: pd.DataFrame) -> pd.DataFrame:
        pdf = pdf.sort_values("ts").copy()
        closes = pdf["close"].astype(float)
        for period in (12, 26):
            alpha = 2.0 / (period + 1)
            vals: list[float | None] = [None] * len(closes)
            for i in range(period - 1, len(closes)):
                vals[i] = (
                    float(closes.iloc[i - period + 1 : i + 1].mean())
                    if i == period - 1
                    else (alpha * closes.iloc[i] + (1 - alpha) * vals[i - 1])
                )
            pdf[f"ema_{period}"] = vals
        delta = closes.diff()
        gains, losses = delta.clip(lower=0), -delta.clip(upper=0)
        rsi: list[float | None] = [None] * len(closes)
        if len(closes) > 14:
            avg_gain, avg_loss = gains.iloc[1:15].mean(), losses.iloc[1:15].mean()
            for i in range(14, len(closes)):
                if i > 14:
                    avg_gain = (avg_gain * 13 + gains.iloc[i]) / 14
                    avg_loss = (avg_loss * 13 + losses.iloc[i]) / 14
                rsi[i] = 100.0 if avg_loss == 0 else 100 - 100 / (1 + avg_gain / avg_loss)
        pdf["rsi_14"] = rsi
        return pdf

    result = base.groupBy("symbol").applyInPandas(recursive, schema=schema)
    return result.drop("ema_seed_12", "ema_seed_26", "bb_std_20")


def _write_gold(df: DataFrame, path: str, dates: list[str]) -> int:
    if dates:
        df = df.filter(F.col("date").isin(*dates))
    rows = df.count()
    if rows:
        df.write.mode("overwrite").partitionBy("date").parquet(path)
    return rows


@pandas_udf(returnType=DoubleType())
def _realized_volatility(returns: pd.Series) -> float:
    """Grouped-aggregate pandas UDF: sqrt(sum(r²)) for one symbol-day group."""
    import numpy as np

    values = returns.dropna().to_numpy(dtype=float)
    return float(np.sqrt(np.square(values).sum())) if len(values) else None


def build_indicators(spark: SparkSession, root: str, dates: list[str], write_cassandra: bool = False) -> dict[str, int]:
    """Build 1m and 1h indicators from silver klines, retaining history needed by rolling windows."""
    source = read_parquet_if_exists(spark, lake_path(root, contracts.LAKE_SILVER_KLINES))
    if source is None:
        print("batch_analytics indicators: no silver/klines; nothing to do")
        return {}
    bars = source.select(
        "symbol",
        F.timestamp_millis("open_ts").alias("ts"),
        "open",
        "high",
        "low",
        "close",
        "volume",
        "quote_volume",
        "trades",
        F.date_format(F.timestamp_millis("open_ts"), "yyyy-MM-dd").alias("date"),
    )
    hourly = (
        bars.withColumn("hour", F.date_trunc("hour", "ts"))
        .groupBy("symbol", "hour", "date")
        .agg(
            F.min_by("open", "ts").alias("open"),
            F.max("high").alias("high"),
            F.min("low").alias("low"),
            F.max_by("close", "ts").alias("close"),
            F.sum("volume").alias("volume"),
            F.sum("quote_volume").alias("quote_volume"),
            F.sum("trades").cast("long").alias("trades"),
        )
        .withColumnRenamed("hour", "ts")
    )
    results = {}
    for name, frame in (("indicators_1m", bars), ("indicators_1h", hourly)):
        indicators = _pandas_indicators(frame).persist(StorageLevel.DISK_ONLY)
        daily_rv = indicators.groupBy("symbol", "date").agg(
            _realized_volatility("log_return").alias("realized_volatility")
        )
        diagnostic_path = lake_path(root, contracts.LAKE_PROFILE, f"{name}_realized_volatility")
        daily_rv.write.mode("overwrite").option("header", True).csv(diagnostic_path)
        percentiles = indicators.groupBy("symbol", "date").agg(
            F.percentile_approx("close", F.array(F.lit(0.1), F.lit(0.5), F.lit(0.9)), 10_000).alias("close_p10_p50_p90")
        )
        percentiles.write.mode("overwrite").option("header", True).json(
            lake_path(root, contracts.LAKE_PROFILE, f"{name}_close_percentiles")
        )
        symbols = [row.symbol for row in indicators.select("symbol").distinct().orderBy("symbol").collect()]
        if symbols:
            wide = indicators.groupBy("ts").pivot("symbol", symbols).agg(F.first("close"))
            stack_items = ", ".join(f"'{symbol}', `{symbol}`" for symbol in symbols)
            long = wide.selectExpr("ts", f"stack({len(symbols)}, {stack_items}) as (symbol, close)")
            long.write.mode("overwrite").parquet(lake_path(root, contracts.LAKE_PROFILE, f"{name}_pivot_unpivot"))
        # Align exact contract field names and order; output schema is frozen in contracts v2.
        indicators = indicators.select(*contracts.INDICATORS_SCHEMA.fieldNames())
        count = _write_gold(indicators, lake_path(root, contracts.GOLD_TABLES[name].path), dates)
        results[name] = count
        print(f"{name}: {count:,} rows -> {lake_path(root, contracts.GOLD_TABLES[name].path)}")
        if name == "indicators_1h" and write_cassandra and count:
            from cryptopipe.config import settings

            for key, value in settings.spark_cassandra_conf().items():
                spark.conf.set(key, value)
            cassandra_rows = indicators.filter(F.col("date").isin(*dates)) if dates else indicators
            (
                cassandra_rows.drop("date")
                .withColumn("updated_at", F.current_timestamp())
                .write.format("org.apache.spark.sql.cassandra")
                .options(keyspace=settings.cassandra_keyspace, table=contracts.CASSANDRA_INDICATORS_1H)
                .mode("append")
                .save()
            )
        indicators.unpersist()
    return results


def _json_value(spark: SparkSession, path: str, schema) -> DataFrame:
    return spark.read.schema(schema).json(path)


def build_joins(
    spark: SparkSession, root: str, dates: list[str], metadata_path: str | None, fear_greed_path: str | None
) -> dict[str, int]:
    """Run broadcast, sort-merge, multi-way joins and write the exchange spread contract."""
    source = read_parquet_if_exists(spark, lake_path(root, contracts.LAKE_BRONZE_TRADES))
    if source is None:
        print("batch_analytics joins: no bronze/trades; nothing to do")
        return {}
    raw = source
    if dates:
        raw = raw.filter(F.col("date").cast("string").isin(*dates))
    raw = raw.select("value", "topic")
    parsed = parse_trades(raw)
    trades, _bad = validate_trades(parsed)
    # Broadcast join example: optional compacted CoinGecko metadata is small enough for every executor.
    if metadata_path:
        from cryptopipe.schemas import AssetMeta, to_spark_schema

        meta = _json_value(spark, metadata_path, to_spark_schema(AssetMeta)).select("symbol", "name", "market_cap")
        enriched = trades.join(F.broadcast(meta), "symbol", "left")
        print("broadcast trades × CoinGecko metadata plan:")
        enriched.explain("formatted")
        enriched.count()
        # Compare Spark's skew handling for BTC/ETH with explicit key salting. The metadata side is replicated
        # once for each salt; the broadcast example above remains separate and deliberately avoids this shuffle.
        skewed = trades.filter(F.col("symbol").isin("BTC-USDT", "ETH-USDT"))
        salt_count = 8
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        aqe_join = skewed.hint("merge").join(meta.hint("merge"), "symbol", "left")
        print("AQE skew join (BTC/ETH) plan:")
        aqe_join.explain("formatted")
        aqe_join.count()
        salted_trades = skewed.withColumn("_salt", F.pmod(F.hash("trade_id"), F.lit(salt_count)))
        salted_meta = meta.withColumn("_salt", F.explode(F.sequence(F.lit(0), F.lit(salt_count - 1))))
        salted_join = salted_trades.hint("merge").join(salted_meta.hint("merge"), ["symbol", "_salt"], "left")
        print("Salted BTC/ETH join plan:")
        salted_join.explain("formatted")
        salted_join.count()
    # Minute VWAPs from both exchanges; explicit repartition and sort-merge strategy for explainability.
    minute = F.date_trunc("minute", F.timestamp_millis("event_ts"))
    per_exchange = (
        trades.withColumn("minute", minute)
        .groupBy("symbol", "minute", "exchange")
        .agg(
            (F.sum(F.col("price") * F.col("qty")) / F.sum("qty")).alias("price"),
            F.count("*").cast("long").alias("trades"),
        )
    )
    binance = per_exchange.filter("exchange = 'binance'").select(
        "symbol", "minute", F.col("price").alias("binance_price"), F.col("trades").alias("binance_trades")
    )
    coinbase = per_exchange.filter("exchange = 'coinbase'").select(
        "symbol", "minute", F.col("price").alias("coinbase_price"), F.col("trades").alias("coinbase_trades")
    )
    left = binance.repartition("symbol", "minute").sortWithinPartitions("symbol", "minute").hint("merge")
    right = coinbase.repartition("symbol", "minute").sortWithinPartitions("symbol", "minute").hint("merge")
    spread = (
        left.join(right, ["symbol", "minute"], "inner")
        .withColumn("spread_bps", (F.col("coinbase_price") - F.col("binance_price")) / F.col("binance_price") * 10000)
        .withColumn("date", F.date_format("minute", "yyyy-MM-dd"))
    )
    print("sort-merge Binance × Coinbase minute plan:")
    spread.explain("formatted")
    # Multi-join example against the daily Fear & Greed reference, used as an enrichment for diagnostics.
    if fear_greed_path:
        from cryptopipe.schemas import FearGreed, to_spark_schema

        fg = (
            _json_value(spark, fear_greed_path, to_spark_schema(FearGreed))
            .withColumn("date", F.date_format(F.timestamp_millis("ts"), "yyyy-MM-dd"))
            .select("date", "value", "classification")
        )
        enriched = spread.alias("s").join(fg.alias("f"), "date", "left")
        print("multi-join Binance × Coinbase × Fear & Greed plan:")
        enriched.explain("formatted")
        enriched.count()
    target = lake_path(root, contracts.GOLD_TABLES["spread_1m"].path)
    return {"spread_1m": _write_gold(spread.select(*contracts.SPREAD_1M_SCHEMA.fieldNames()), target, dates)}


def run_performance(spark: SparkSession, root: str, dates: list[str], sample_rows: int | None) -> None:
    """Run the D4 explain/timing matrix and emit machine-readable CSV results under _profile/performance."""
    silver = read_parquet_if_exists(spark, lake_path(root, contracts.LAKE_SILVER_TRADES))
    if silver is None:
        print("batch_analytics perf: no silver/trades; run batch_silver first")
        return
    if dates:
        silver = silver.filter(F.col("date").isin(*dates))
    if sample_rows:
        silver = silver.orderBy("symbol", "event_ts", "trade_id").limit(sample_rows)
    results: list[tuple[str, str, float, int]] = []

    def measure(label: str, frame: DataFrame, explain: bool = False) -> None:
        if explain:
            print(f"\n--- {label}: explain(formatted) ---")
            frame.explain("formatted")
        start = time.perf_counter()
        count = frame.count()
        results.append((label, "default", time.perf_counter() - start, count))

    prune_date = dates[0] if dates else silver.select("date").where(F.col("date").isNotNull()).first()[0]
    measure("partition_pruning", silver.filter(F.col("date") == prune_date).select("symbol", "event_ts"), True)
    from pyspark import StorageLevel

    cached = silver.persist(StorageLevel.MEMORY_ONLY)
    measure("cache_memory", cached.select("symbol", "event_ts"))
    cached.unpersist()
    disk = silver.persist(StorageLevel.DISK_ONLY)
    measure("cache_disk", disk.select("symbol", "event_ts"))
    disk.unpersist()
    # Compare standard join with the existing bucketed catalog table when present.
    if spark.catalog.tableExists("silver.trades_bucketed"):
        bucketed = spark.table("silver.trades_bucketed")
        try:
            spark.sql("ANALYZE TABLE silver.trades_bucketed COMPUTE STATISTICS FOR ALL COLUMNS")
        except Exception as exc:
            print(f"CBO table statistics unavailable (Hive Metastore may not be enabled): {exc}")
        unbucketed = (
            silver.alias("a").join(silver.alias("b"), ["symbol", "trade_id"], "inner").select("symbol", "trade_id")
        )
        measure("unbucketed_join", unbucketed, True)
        join = silver.alias("a").join(bucketed.alias("b"), ["symbol", "trade_id"], "inner").select("symbol", "trade_id")
        measure("bucketed_join", join, True)
    # AQE and CBO are session options; capture each plan and duration for the same projection.
    query = silver.groupBy("symbol").agg(F.count("*").alias("n"))
    for key, value in (
        ("spark.sql.adaptive.enabled", "false"),
        ("spark.sql.adaptive.enabled", "true"),
        ("spark.sql.cbo.enabled", "false"),
        ("spark.sql.cbo.enabled", "true"),
        ("spark.sql.shuffle.partitions", "8"),
        ("spark.sql.shuffle.partitions", "200"),
    ):
        try:
            spark.conf.set(key, value)
            measure(f"config_{key.rsplit('.', 1)[-1]}_{value}", query, True)
        except Exception as exc:
            print(f"Skipping {key}={value}: {exc}")
    output = lake_path(root, contracts.LAKE_PROFILE, "performance")
    spark.createDataFrame(results, "experiment string, config string, seconds double, rows long").write.mode(
        "overwrite"
    ).option("header", True).csv(output)
    print(f"Performance results: {output}")


def build_parser() -> argparse.ArgumentParser:
    parser = base_parser("batch_analytics", "Build D gold indicators/joins or run D4 Spark experiments")
    parser.add_argument("--stage", choices=("indicators", "joins", "perf", "all"), default="all")
    parser.add_argument("--dates", help="Comma-separated UTC event dates to write after computing window history")
    parser.add_argument("--metadata", help="JSONL AssetMeta values for the broadcast join")
    parser.add_argument("--fear-greed", help="JSONL FearGreed values for the multi-join")
    parser.add_argument("--sample-rows", type=int, help="Limit perf experiments to a repeatable small sample")
    parser.add_argument("--write-cassandra", action="store_true", help="Write 1h indicators to Cassandra (cluster)")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    dates = [value.strip() for value in args.dates.split(",") if value.strip()] if args.dates else []
    for value in dates:
        date.fromisoformat(value)
    if args.sample_rows is not None and args.sample_rows < 1:
        parser.error("--sample-rows must be positive")
    root = lake_root(args)
    spark = session("batch_analytics", args.local)
    if args.stage in ("indicators", "all"):
        build_indicators(spark, root, dates, args.write_cassandra)
    if args.stage in ("joins", "all"):
        build_joins(spark, root, dates, args.metadata, args.fear_greed)
    if args.stage == "perf":
        run_performance(spark, root, dates, args.sample_rows)
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))

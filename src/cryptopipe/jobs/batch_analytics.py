# Owner: D | Task: D2/D3/D4
"""Batch gold indicators, cross-source joins, and reproducible Spark performance experiments."""

from __future__ import annotations

import argparse
import time
from datetime import UTC, date, datetime, timedelta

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


def close_matrix(indicators: DataFrame) -> DataFrame:
    """Pivot close by symbol: one row per hour, one column per tracked symbol (contracts.CLOSE_MATRIX_1H_SCHEMA).

    The pivot values are listed explicitly (all tracked symbols), so Spark skips the distinct-values job and the
    schema does not depend on which symbols happen to have data."""
    symbols = [f.name for f in contracts.CLOSE_MATRIX_1H_SCHEMA.fields if f.name not in ("ts", "date")]
    by_column = indicators.withColumn("_col", F.lower(F.regexp_replace("symbol", "-", "_")))
    wide = by_column.groupBy("ts").pivot("_col", symbols).agg(F.first("close"))
    return wide.withColumn("date", F.date_format("ts", "yyyy-MM-dd")).select(
        *contracts.CLOSE_MATRIX_1H_SCHEMA.fieldNames()
    )


def unpivot_close_matrix(wide: DataFrame) -> DataFrame:
    """The inverse of close_matrix: (ts, symbol, close) for every non-null cell (stack())."""
    columns = [f.name for f in contracts.CLOSE_MATRIX_1H_SCHEMA.fields if f.name not in ("ts", "date")]
    items = ", ".join(f"'{c.upper().replace('_', '-')}', `{c}`" for c in columns)
    long = wide.selectExpr("ts", f"stack({len(columns)}, {items}) as (symbol, close)")
    return long.filter(F.col("close").isNotNull())


def _write_close_matrix(indicators: DataFrame, root: str, dates: list[str]) -> int:
    wide = close_matrix(indicators).persist(StorageLevel.DISK_ONLY)
    try:
        # The unpivot must give back exactly the closes that went in.
        cells = unpivot_close_matrix(wide).count()
        expected = indicators.filter(F.col("close").isNotNull()).select("symbol", "ts").distinct().count()
        if cells != expected:
            raise ValueError(f"close matrix round trip lost data: {cells} cells vs {expected} closes")
        path = lake_path(root, contracts.LAKE_GOLD_CLOSE_MATRIX_1H)
        count = _write_gold(wide, path, dates)
        print(f"close_matrix_1h: {count:,} hours x {len(wide.columns) - 2} symbols -> {path} (round trip {cells:,})")
        return count
    finally:
        wide.unpersist()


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
        if name == "indicators_1h":
            results["close_matrix_1h"] = _write_close_matrix(indicators, root, dates)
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


def latest_per_key(records: DataFrame) -> DataFrame:
    """The current value of every key of a compacted topic: the record with the greatest (timestamp, partition,
    offset) per key; keys whose latest record is a tombstone (null value) are dropped."""
    order = F.struct("timestamp", "partition", "offset")
    latest = records.groupBy("key").agg(F.max_by("value", order).alias("value"))
    return latest.filter(F.col("value").isNotNull())


def parse_reference(values: DataFrame, schema) -> DataFrame:
    return values.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*")


def read_reference(spark: SparkSession, topic: str, schema) -> DataFrame:
    """Batch read of a compacted reference topic (ref.asset_meta / ref.fear_greed) straight from Kafka, so the
    scheduled job needs no exported files. JSON or Avro, as configured (CRYPTO_KAFKA_VALUE_FORMAT)."""
    from cryptopipe.config import settings

    raw = (
        spark.read.format("kafka")
        .options(**settings.spark_kafka_options())
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("groupIdPrefix", "batch")  # SECURE=1: KafkaUser batch may only use groups batch*
        .load()
    )
    if settings.kafka_value_format == "avro":
        from cryptopipe.avro.spark import decode_kafka_values

        raw = decode_kafka_values(raw, topic, settings)
    records = raw.select(F.col("key").cast("string"), F.col("value").cast("string"), "timestamp", "partition", "offset")
    return parse_reference(latest_per_key(records), schema)


def reference_tables(
    spark: SparkSession, metadata_path: str | None, fear_greed_path: str | None, from_kafka: bool
) -> tuple[DataFrame | None, DataFrame | None]:
    """(metadata, fear_greed) from the given JSONL files, else from the compacted topics when `from_kafka`."""
    from cryptopipe.schemas import AssetMeta, FearGreed, to_spark_schema

    meta_schema, fg_schema = to_spark_schema(AssetMeta), to_spark_schema(FearGreed)
    meta = _json_value(spark, metadata_path, meta_schema) if metadata_path else None
    fear = _json_value(spark, fear_greed_path, fg_schema) if fear_greed_path else None
    if from_kafka:
        meta = meta if meta is not None else read_reference(spark, contracts.TOPIC_ASSET_META.name, meta_schema)
        fear = fear if fear is not None else read_reference(spark, contracts.TOPIC_FEAR_GREED.name, fg_schema)
    return meta, fear


def build_joins(
    spark: SparkSession,
    root: str,
    dates: list[str],
    metadata_path: str | None,
    fear_greed_path: str | None,
    from_kafka: bool = False,
) -> dict[str, int]:
    """Run broadcast, sort-merge, multi-way joins and write the exchange spread contract."""
    reference_meta, reference_fg = reference_tables(spark, metadata_path, fear_greed_path, from_kafka)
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
    # Parsed once and kept: the five join plans below each read `trades`; without the cache every one re-parses the
    # bronze JSON (~6 min per pass for two live days on one executor: the joins took 57 min, measured 2026-12-22).
    trades = trades.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        return _joins(spark, root, dates, trades, reference_meta, reference_fg)
    finally:
        trades.unpersist()


def _joins(spark, root, dates, trades, reference_meta, reference_fg) -> dict[str, int]:
    # Broadcast join example: optional compacted CoinGecko metadata is small enough for every executor.
    meta = None
    if reference_meta is not None:
        meta = reference_meta.select("symbol", "name", "market_cap")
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
    # Multi-join: spread x daily Fear & Greed x asset metadata, an enrichment for diagnostics (both references are
    # small, so Spark broadcasts them; the skew case is the BTC/ETH join above).
    if reference_fg is not None:
        fg = reference_fg.withColumn("date", F.date_format(F.timestamp_millis("ts"), "yyyy-MM-dd")).select(
            "date", "value", "classification"
        )
        enriched = spread.alias("s").join(fg.alias("f"), "date", "left")
        if meta is not None:
            enriched = enriched.join(meta, "symbol", "left")
        print(f"multi-join Binance × Coinbase × Fear & Greed{' × metadata' if meta is not None else ''} plan:")
        enriched.explain("formatted")
        print(f"multi-join rows: {enriched.count():,}")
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
    parser.add_argument(
        "--reference-from-kafka",
        action="store_true",
        help="Read metadata and Fear & Greed from the compacted ref.* topics when no --metadata/--fear-greed file",
    )
    parser.add_argument(
        "--join-recent-days", type=int, help="Joins only: the last N UTC days, today included (schedules)"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    dates = [value.strip() for value in args.dates.split(",") if value.strip()] if args.dates else []
    for value in dates:
        date.fromisoformat(value)
    if args.sample_rows is not None and args.sample_rows < 1:
        parser.error("--sample-rows must be positive")
    if args.join_recent_days is not None and args.join_recent_days < 1:
        parser.error("--join-recent-days must be positive")
    root = lake_root(args)
    spark = session("batch_analytics", args.local)
    if args.stage in ("indicators", "all"):
        build_indicators(spark, root, dates, args.write_cassandra)
    if args.stage in ("joins", "all"):
        join_dates = dates
        if args.join_recent_days and not dates:
            today = datetime.now(UTC).date()
            join_dates = [(today - timedelta(days=i)).isoformat() for i in range(args.join_recent_days)][::-1]
        build_joins(spark, root, join_dates, args.metadata, args.fear_greed, args.reference_from_kafka)
    if args.stage == "perf":
        run_performance(spark, root, dates, args.sample_rows)
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))

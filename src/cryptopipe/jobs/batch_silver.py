# Owner: D (Batch and data) | Task: A6 | Status: implemented
"""Bronze (stream + archive) -> silver trades: typed, validated, deduped.

Union bronze stream and archive, parse_trades -> validate_trades (bad -> quarantine) -> dedupe_trades,
sort within partitions by symbol, event_ts, write `LAKE_SILVER_TRADES` partitioned by date (dynamic overwrite)
and a bucketed catalog table `silver.trades_bucketed` (16 buckets by symbol).

Invalid archive trades go to `LAKE_QUARANTINE_ARCHIVE_TRADES`. Invalid trades from stream bronze are only
counted: `stream_ohlcv` (C) already quarantined them in `LAKE_QUARANTINE_TRADES`, its streaming file sink, which
a batch job must never write into. Kline rejects go to `LAKE_QUARANTINE_KLINES`.

Klines go the same way (`transforms.klines`): bronze/klines + bronze/archive_klines -> `LAKE_SILVER_KLINES`.
`--dates` limits a run to some event dates; `--recent-days N` to the last N UTC days (the hourly schedule);
without either every bronze row is rebuilt.
`--input` replaces the bronze sources with a JSONL file of `Trade` values (tests, laptop runs).

Run: `crypto job run batch_silver [--local] [job args...]`, e.g.
`crypto job run batch_silver --local --input tests/fixtures/trades_normalized.jsonl`.
"""

from __future__ import annotations

import argparse
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

from cryptopipe import contracts
from cryptopipe.common.lake import date_in, describe, is_iceberg, overwrite_dates, read_table
from cryptopipe.common.spark import to_spark_path
from cryptopipe.jobs._batch import (
    base_parser,
    lake_path,
    lake_root,
    path_exists,
    session,
    split_csv_arg,
)
from cryptopipe.transforms.archive import ARCHIVE_TOPIC
from cryptopipe.transforms.dedupe import dedupe_trades
from cryptopipe.transforms.klines import KLINE_COLUMNS, dedupe_klines, parse_klines, validate_klines
from cryptopipe.transforms.normalize import RAW_COLUMN, TRADE_COLUMNS, TRADE_SCHEMA, add_time_columns
from cryptopipe.transforms.quality import validate_trades

BUCKETED_TABLE = "silver.trades_bucketed"
BUCKETS = 16
SILVER_TRADE_COLUMNS = [*TRADE_COLUMNS, "event_time", contracts.PARTITION_DATE]
SILVER_KLINE_COLUMNS = [*KLINE_COLUMNS, "event_time", contracts.PARTITION_DATE]


@dataclass
class SilverResult:
    kind: str
    rows_in: int
    invalid: int
    duplicates_removed: int
    rows_out: int
    dates: list[str]
    path: str
    invalid_stream: int = 0  # part of `invalid` already quarantined by stream_ohlcv


def bronze_dates(dates: list[str]) -> list[str]:
    """Bronze partitions to read for silver `dates`: stream bronze is partitioned by Kafka time, which is at or
    after event time, so a trade of day D can sit in bronze day D+1 (late arrival around midnight)."""
    days = set(dates) | {(date.fromisoformat(d) + timedelta(days=1)).isoformat() for d in dates}
    return sorted(days)


def recent_days(n: int, today: date | None = None) -> list[str]:
    """The last `n` UTC dates, today included (oldest first)."""
    today = today or datetime.now(UTC).date()
    return [(today - timedelta(days=i)).isoformat() for i in reversed(range(n))]


def read_bronze(spark: SparkSession, root: str, rel_paths: list[str], dates: list[str]) -> DataFrame | None:
    """Union of `value` and `topic` of every existing bronze table in `rel_paths` (None if none exists).

    `topic` tells stream rows (`raw.trades`) from archive rows (`archive`); `parse_trades` keeps it.
    """
    frames = []
    for rel in rel_paths:
        df = read_table(spark, root, rel)
        if df is None:
            continue
        if dates:
            df = df.filter(date_in(bronze_dates(dates)))
        frames.append(df.select("value", "topic"))
    return reduce(DataFrame.unionByName, frames) if frames else None


def write_partitioned(df: DataFrame, root: str, rel: str) -> None:
    """Dynamic overwrite of the date partitions in `df`. Refuses a streaming sink directory (`_spark_metadata`):
    its readers only see files in the sink's log, and an overwrite would delete files the log points to."""
    path = lake_path(root, rel)
    if not is_iceberg(root, rel) and path_exists(df.sparkSession, f"{path}/_spark_metadata"):
        raise RuntimeError(f"{path} is a streaming file sink; batch jobs must not write into it")
    overwrite_dates(df, root, rel)


def write_bucketed(spark: SparkSession, df: DataFrame, table: str = BUCKETED_TABLE, buckets: int = BUCKETS) -> None:
    """Insert `df` into a Parquet table bucketed by symbol (sorted by symbol, event_ts), partitioned by date.

    The table lives at `<spark.sql.warehouse.dir>/<db>.db/<name>`. Without a Hive Metastore (B2) the catalog is
    per session, so the table is re-registered over the existing files and their partitions recovered.
    Dynamic partition overwrite replaces only the dates in `df`.
    """
    db, name = table.split(".")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    if not spark.catalog.tableExists(table):
        location = f"{spark.conf.get('spark.sql.warehouse.dir').rstrip('/')}/{db}.db/{name}"
        columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields)
        spark.sql(
            f"CREATE TABLE {table} ({columns}) USING parquet PARTITIONED BY ({contracts.PARTITION_DATE}) "
            f"CLUSTERED BY (symbol) SORTED BY (symbol, event_ts) INTO {buckets} BUCKETS LOCATION '{location}'"
        )
        if path_exists(spark, location):
            spark.sql(f"ALTER TABLE {table} RECOVER PARTITIONS")
    df.write.insertInto(table, overwrite=True)


def canonical_symbols(trades: DataFrame) -> DataFrame:
    """Repair exchange spellings (BTCUSDT, btc/usdt, XBT-USD, ...) with B1's normalize_symbol rule, in its native
    implementation (the fastest correct one in udf_benchmark). Rows whose symbol is already canonical bypass it
    (null input, so no regex runs); spellings that do not resolve keep their value and are quarantined as
    unknown_symbol by validate_trades, as before."""
    from cryptopipe.udfs.business import SymbolTables, normalize_symbol_native

    tables = SymbolTables.from_map()
    tracked = sorted(tables.tracked)
    spelled = trades.withColumn("_sym_raw", F.when(~F.col("symbol").isin(*tracked), F.col("symbol")))
    normalized = normalize_symbol_native(spelled, "exchange", "_sym_raw", "_sym_norm", tables)
    return normalized.withColumn("symbol", F.coalesce("_sym_norm", "symbol")).drop("_sym_raw", "_sym_norm")


def silver_trades(raw: DataFrame, dates: list[str]) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Bronze `value`s -> (all parsed, quarantine, silver), limited to event `dates` if given."""
    # Parse each archive/live JSON value once as a map. Casting the known flat Trade fields and deriving unknown
    # keys from that same parsed map avoids a second JSON parse in the quality rule.
    value = F.col("value").cast("string")
    metadata = [c for c in ("topic", "partition", "offset", "timestamp", "kafka_ts") if c in raw.columns]
    parsed = raw.select(
        value.alias(RAW_COLUMN), F.from_json(value, MapType(StringType(), StringType())).alias("_trade"), *metadata
    )
    unknown = F.size(F.array_except(F.map_keys("_trade"), F.array(*(F.lit(c) for c in TRADE_COLUMNS)))) > 0
    trades = parsed.select(
        *(F.col("_trade").getItem(field.name).cast(field.dataType).alias(field.name) for field in TRADE_SCHEMA.fields),
        RAW_COLUMN,
        unknown.alias("_unknown_fields"),
        *metadata,
    )
    trades = add_time_columns(canonical_symbols(trades))
    if dates:
        trades = trades.filter(F.col(contracts.PARTITION_DATE).isin(*dates) | F.col(contracts.PARTITION_DATE).isNull())
    good, bad = validate_trades(trades)
    silver = dedupe_trades(good, streaming=False).select(*SILVER_TRADE_COLUMNS)
    return trades, bad, silver


def silver_klines(raw: DataFrame, dates: list[str]) -> tuple[DataFrame, DataFrame, DataFrame]:
    klines = parse_klines(raw)
    if dates:
        klines = klines.filter(F.col(contracts.PARTITION_DATE).isin(*dates) | F.col(contracts.PARTITION_DATE).isNull())
    good, bad = validate_klines(klines)
    silver = dedupe_klines(good).select(*SILVER_KLINE_COLUMNS)
    return klines, bad, silver


KINDS = {
    # kind -> (bronze values -> (parsed, bad, silver), bronze tables, silver path, quarantine path, sort columns)
    "trades": (
        silver_trades, [contracts.LAKE_BRONZE_TRADES, contracts.LAKE_BRONZE_ARCHIVE_TRADES],
        contracts.LAKE_SILVER_TRADES, contracts.LAKE_QUARANTINE_ARCHIVE_TRADES, ["symbol", "event_ts", "trade_id"],
    ),
    "klines": (
        silver_klines, [contracts.LAKE_BRONZE_KLINES, contracts.LAKE_BRONZE_ARCHIVE_KLINES],
        contracts.LAKE_SILVER_KLINES, contracts.LAKE_QUARANTINE_KLINES, ["symbol", "open_ts"],
    ),
}  # fmt: skip


def run_kind(
    spark: SparkSession,
    kind: str,
    raw: DataFrame,
    root: str,
    dates: list[str],
    bucketed: bool,
    write_partitions: int = 0,
) -> SilverResult:
    to_silver, _bronze, silver_rel, quarantine_rel, sort_cols = KINDS[kind]
    parsed, bad, silver = to_silver(raw, dates)
    # Only silver is cached (it is written twice). `parsed` still carries the raw JSON: caching it would hold
    # the whole input in memory just to count it.
    silver = silver.persist()
    rows_in, invalid, rows_out = parsed.count(), bad.count(), silver.count()
    # Stream rejects are already in quarantine/trades (stream_ohlcv); only archive / --input rows are written.
    from_stream = F.coalesce(F.col("topic") != ARCHIVE_TOPIC, F.lit(False)) if "topic" in bad.columns else F.lit(False)
    invalid_stream = bad.filter(from_stream).count() if invalid else 0
    to_quarantine = bad.filter(~from_stream)
    out_dates = sorted(str(r[0]) for r in silver.select(contracts.PARTITION_DATE).distinct().collect())

    # One task per date, sorted inside: good min/max stats per row group for symbol and time pruning. The sort
    # starts with `date`: partitionBy(date) requires that ordering, and if it is not a prefix Spark (3.4+) adds
    # its own sort by date, which is not stable and scrambles the symbol/time order.
    # That caps a write task at one whole day, and hash partitioning can put several days in one task (7 dates in
    # 8 partitions land 3/2/1/1: one task sorts ~45M trades). `write_partitions` N > 0 range-partitions on
    # (date, *sort columns) instead: N balanced tasks, each a contiguous sorted slice, so a date spans several
    # files but every file keeps tight min/max stats. Used for multi-day rebuilds (T1 data scaling).
    if write_partitions > 0:
        by = [contracts.PARTITION_DATE, *sort_cols]
        ordered = silver.repartitionByRange(write_partitions, *by).sortWithinPartitions(*by)
    else:
        ordered = silver.repartition(contracts.PARTITION_DATE).sortWithinPartitions(
            contracts.PARTITION_DATE, *sort_cols
        )
    write_partitioned(ordered, root, silver_rel)
    if invalid > invalid_stream:
        write_partitioned(to_quarantine, root, quarantine_rel)
    if kind == "trades" and bucketed:
        write_bucketed(spark, silver)

    silver.unpersist()
    return SilverResult(
        kind,
        rows_in,
        invalid,
        rows_in - invalid - rows_out,
        rows_out,
        out_dates,
        describe(root, silver_rel),
        invalid_stream,
    )


def print_result(r: SilverResult) -> None:
    print(f"batch_silver ({r.kind}) -> {r.path}")
    print(f"  rows in             {r.rows_in:>12,}")
    print(f"  invalid (quarantine){r.invalid:>12,}")
    if r.invalid_stream:
        print(f"    of which stream   {r.invalid_stream:>12,}  (already in quarantine/trades by stream_ohlcv)")
    print(f"  duplicates removed  {r.duplicates_removed:>12,}")
    print(f"  rows out            {r.rows_out:>12,}")
    if r.dates:
        print(f"  date partitions     {len(r.dates)} ({r.dates[0]} .. {r.dates[-1]})")


def build_parser() -> argparse.ArgumentParser:
    parser = base_parser("batch_silver", "Bronze (stream + archive) -> silver trades and klines")
    parser.add_argument("--input", help="JSONL of Trade values instead of the bronze tables (trades only)")
    parser.add_argument("--kind", choices=["trades", "klines", "all"], default="all")
    window = parser.add_mutually_exclusive_group()
    window.add_argument("--dates", help="Comma-separated event dates yyyy-MM-dd to rebuild (default: all)")
    window.add_argument("--recent-days", type=int, help="Rebuild the last N UTC days, today included (schedules)")
    parser.add_argument("--no-bucketed", action="store_true", help=f"Skip the {BUCKETED_TABLE} catalog table")
    parser.add_argument(
        "--write-partitions",
        type=int,
        default=0,
        help="Range-partition the silver write into N balanced sorted tasks (default 0: one task per date)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point. `argv` are the job arguments (without the job name); returns a process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)

    start = time.perf_counter()
    root = lake_root(args)
    if args.recent_days is not None and args.recent_days < 1:
        parser.error("--recent-days must be >= 1")
    if args.write_partitions < 0:
        parser.error("--write-partitions must be >= 0")
    dates = recent_days(args.recent_days) if args.recent_days else split_csv_arg(args.dates)
    for d in dates:
        date.fromisoformat(d)  # fail fast on a typo
    spark = session("batch_silver", args.local)

    if args.input:
        if args.kind == "klines":
            print("batch_silver: --input carries trades; use the bronze tables for klines")
            return 1
        try:
            sources = {"trades": spark.read.text(to_spark_path(args.input))}
        except Exception as exc:  # AnalysisException: path does not exist
            print(f"batch_silver: cannot read {args.input}: {exc}")
            return 1
    else:
        wanted = list(KINDS) if args.kind == "all" else [args.kind]
        sources = {kind: read_bronze(spark, root, KINDS[kind][1], dates) for kind in wanted}

    for kind, raw in sources.items():
        if raw is None:  # the hourly schedule may run before any bronze exists: not an error
            print(f"batch_silver ({kind}): no bronze input under {root}, nothing to do")
            continue
        result = run_kind(
            spark, kind, raw, root, dates, bucketed=not args.no_bucketed, write_partitions=args.write_partitions
        )
        print_result(result)
    print(f"  time                {time.perf_counter() - start:>10.1f} s")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))

"""Frozen interfaces between layers: Kafka topics, lake layout, gold tables, Cassandra tables.

Import these constants instead of writing topic names, paths or table names as strings.
CONTRACT: changes need a PR that updates this module, its tests and docs/architecture.md (section 6), approved
by the owners of every affected layer.

Version 2 (final milestone): gold tables with their Spark schemas (`GOLD_TABLES`), Cassandra `indicators_1h`,
`top_movers` and `predictions`, the alert types (`ALERT_TYPES`), the Avro / Schema Registry settings, and the
`_dev`, `models` and `warehouse` lake folders. Until a producer's real output exists, consumers build against the
fixture files in `tests/fixtures/gold/` (`GoldTable.fixture`), which match these schemas.

Version 3: `ICEBERG_TABLES`, the tables stored in Iceberg on the cluster. Paths, columns and keys are unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from cryptopipe.schemas import Alert, AssetMeta, DlqRecord, FearGreed, Kline, Trade
from cryptopipe.schemas.alert import ALERT_TYPES  # noqa: F401  (re-exported: the alert type values, C -> E)

CONTRACT_VERSION = 3

# ---------------------------------------------------------------------------------------------------------
# Kafka topics

DAY_MS = 24 * 3600 * 1000


@dataclass(frozen=True)
class Topic:
    name: str
    partitions: int
    key: str  # what the Kafka message key is
    value_model: type
    compacted: bool = False
    retention_ms: int | None = 7 * DAY_MS  # None = infinite (compacted topics)
    producer: str = ""  # owning member
    consumers: str = ""


TOPIC_RAW_TRADES = Topic(
    "raw.trades", 12, "canonical symbol", Trade, producer="B", consumers="C (stream_bronze, stream_ohlcv)"
)
TOPIC_RAW_KLINES = Topic("raw.klines", 6, "canonical symbol", Kline, producer="B", consumers="C (stream_bronze)")
TOPIC_ASSET_META = Topic(
    "ref.asset_meta", 1, "canonical symbol", AssetMeta, compacted=True, retention_ms=None,
    producer="B", consumers="C, D (joins)",
)  # fmt: skip
TOPIC_FEAR_GREED = Topic(
    "ref.fear_greed", 1, "UTC day yyyy-MM-dd", FearGreed, compacted=True, retention_ms=None,
    producer="B", consumers="D (joins)",
)  # fmt: skip
TOPIC_ALERTS = Topic("alerts", 3, "canonical symbol", Alert, producer="C", consumers="E")
TOPIC_DLQ = Topic("dlq.ingest", 3, "source", DlqRecord, producer="B, D", consumers="E (monitoring)")

TOPICS: list[Topic] = [
    TOPIC_RAW_TRADES,
    TOPIC_RAW_KLINES,
    TOPIC_ASSET_META,
    TOPIC_FEAR_GREED,
    TOPIC_ALERTS,
    TOPIC_DLQ,
]

# ---------------------------------------------------------------------------------------------------------
# Lake layout, relative to settings.lake_root (use settings.lake_path(...)).

PARTITION_DATE = "date"  # string yyyy-MM-dd (UTC, from event time)
PARTITION_HOUR = "hour"  # int 0..23 (UTC)

LAKE_BRONZE_TRADES = "bronze/trades"  # stream_bronze sink for raw.trades; partitioned by date, hour
LAKE_BRONZE_KLINES = "bronze/klines"  # stream_bronze sink for raw.klines; partitioned by date, hour
LAKE_BRONZE_ARCHIVE_TRADES = "bronze/archive_trades"  # batch_load_archive; partitioned by date
LAKE_BRONZE_ARCHIVE_KLINES = "bronze/archive_klines"  # batch_load_archive; partitioned by date
LAKE_SILVER_TRADES = "silver/trades"  # batch_silver; typed, validated, deduped; partitioned by date
LAKE_SILVER_KLINES = "silver/klines"  # batch_silver; partitioned by date
LAKE_GOLD = "gold"  # gold/<table>; every table and its schema is in GOLD_TABLES below
LAKE_GOLD_OHLCV_1M = "gold/ohlcv_1m"  # 1m candles (demo, stream_ohlcv append sink); partitioned by date
LAKE_GOLD_INDICATORS_1M = "gold/indicators_1m"  # D (D2); see GOLD_TABLES
LAKE_GOLD_INDICATORS_1H = "gold/indicators_1h"  # D (D2)
LAKE_GOLD_SPREAD_1M = "gold/spread_1m"  # D (D3)
LAKE_GOLD_CLOSE_MATRIX_1H = "gold/close_matrix_1h"  # D (T3): pivoted hourly closes, one column per symbol
LAKE_GOLD_CORRELATIONS = "gold/correlations"  # E (E1)
LAKE_GOLD_ML_PREDICTIONS = "gold/ml_predictions"  # B (B2)
LAKE_GOLD_COIN_CLUSTERS = "gold/coin_clusters"  # B (B2)
LAKE_GOLD_GRAPH_PAGERANK = "gold/graph_pagerank"  # B (B3)
LAKE_GOLD_GRAPH_COMPONENTS = "gold/graph_components"  # B (B3)
LAKE_GOLD_ARBITRAGE_CYCLES = "gold/arbitrage_cycles"  # B (B3)
LAKE_QUARANTINE_TRADES = "quarantine/trades"  # stream_ohlcv (C) rejects, streaming file sink; partitioned by date
LAKE_QUARANTINE_ARCHIVE_TRADES = "quarantine/archive_trades"  # batch_silver (D) rejects of archive trades; by date
LAKE_QUARANTINE_KLINES = "quarantine/klines"  # batch_silver (D) kline rejects; partitioned by date
LAKE_RAW_ARCHIVE = "raw/archive"  # landing zone: downloaded archive CSVs, <kind>/<SYMBOL>/*.csv (D)
LAKE_CHECKPOINTS = "_checkpoints"  # <job>/<query>; settings.checkpoint_root overrides
LAKE_PROFILE = "_profile"  # data profile reports (D, task A8)
LAKE_DEV = "_dev"  # _dev/<member a..e>/...: experiment output on the shared cluster; no job reads it
LAKE_MODELS = "models"  # models/<model name>/<model_version>/: saved MLlib pipelines (B)
LAKE_WAREHOUSE = "warehouse"  # Hive Metastore managed tables (A3), e.g. silver.trades_bucketed (D)

LAKE_PATHS: dict[str, str] = {
    "bronze_trades": LAKE_BRONZE_TRADES,
    "bronze_klines": LAKE_BRONZE_KLINES,
    "bronze_archive_trades": LAKE_BRONZE_ARCHIVE_TRADES,
    "bronze_archive_klines": LAKE_BRONZE_ARCHIVE_KLINES,
    "silver_trades": LAKE_SILVER_TRADES,
    "silver_klines": LAKE_SILVER_KLINES,
    "gold": LAKE_GOLD,
    "gold_ohlcv_1m": LAKE_GOLD_OHLCV_1M,
    "gold_indicators_1m": LAKE_GOLD_INDICATORS_1M,
    "gold_indicators_1h": LAKE_GOLD_INDICATORS_1H,
    "gold_spread_1m": LAKE_GOLD_SPREAD_1M,
    "gold_close_matrix_1h": LAKE_GOLD_CLOSE_MATRIX_1H,
    "gold_correlations": LAKE_GOLD_CORRELATIONS,
    "gold_ml_predictions": LAKE_GOLD_ML_PREDICTIONS,
    "gold_coin_clusters": LAKE_GOLD_COIN_CLUSTERS,
    "gold_graph_pagerank": LAKE_GOLD_GRAPH_PAGERANK,
    "gold_graph_components": LAKE_GOLD_GRAPH_COMPONENTS,
    "gold_arbitrage_cycles": LAKE_GOLD_ARBITRAGE_CYCLES,
    "quarantine_trades": LAKE_QUARANTINE_TRADES,
    "quarantine_archive_trades": LAKE_QUARANTINE_ARCHIVE_TRADES,
    "quarantine_klines": LAKE_QUARANTINE_KLINES,
    "raw_archive": LAKE_RAW_ARCHIVE,
    "checkpoints": LAKE_CHECKPOINTS,
    "profile": LAKE_PROFILE,
    "dev": LAKE_DEV,
    "models": LAKE_MODELS,
    "warehouse": LAKE_WAREHOUSE,
}

# Columns of every bronze table (stream and archive): the raw record plus lineage.
# For archive rows: topic = "archive", partition = -1, offset = row number in the file.
BRONZE_COLUMNS = ["key", "value", "topic", "partition", "offset", "kafka_ts", "source", "date", "hour"]

# Extra column on quarantine rows: why the row was rejected.
QUARANTINE_REASON = "reason"

# Dedupe business key for trades.
TRADE_KEY = ["exchange", "symbol", "trade_id"]

# Output of transforms.ohlcv.ohlcv_1m and the gold/ohlcv_1m table (also feeds Cassandra ohlcv_1m).
OHLCV_1M_SCHEMA = StructType(
    [
        StructField("exchange", StringType(), False),
        StructField("symbol", StringType(), False),
        StructField("window_start", TimestampType(), False),
        StructField("window_end", TimestampType(), False),
        StructField("open", DoubleType(), False),
        StructField("high", DoubleType(), False),
        StructField("low", DoubleType(), False),
        StructField("close", DoubleType(), False),
        StructField("volume", DoubleType(), False),
        StructField("quote_volume", DoubleType(), False),
        StructField("trades", LongType(), False),
        StructField("vwap", DoubleType(), False),
        StructField("date", StringType(), False),
    ]
)

# ---------------------------------------------------------------------------------------------------------
# Gold tables (contract v2). Parquet under lake_path(GoldTable.path), partitioned by `partition_by`, one row
# per `key`. Rewrite whole partitions (dynamic partition overwrite), so a rerun replaces, never duplicates.
# Timestamps are UTC; `date` is the UTC day yyyy-MM-dd of the row's time column (or the run date, see `time`).


def _f(name: str, dtype, nullable: bool = False) -> StructField:
    return StructField(name, dtype, nullable)


def _doubles(*names: str, nullable: bool = True) -> list[StructField]:
    return [StructField(n, DoubleType(), nullable) for n in names]


# Indicator periods are counted in bars of the table's interval (1m or 1h). An indicator is null until its
# window is full: N bars for sma/ema/bb, N+1 bars for rsi_14 and volatility_20 (they use N price changes).
# Definitions D implements and B/E rely on (tests/fixtures/make_gold_fixtures.py is a reference implementation):
#   vwap          = quote_volume / volume of the bar (null when volume = 0)
#   log_return    = ln(close / previous close)
#   sma_N         = mean of the last N closes          ema_N = EMA of close, alpha 2/(N+1), seeded with sma_N
#   rsi_14        = Wilder RSI over 14 bars (0..100)
#   bb_*_20       = middle sma_20, upper/lower sma_20 +/- 2 * stddev_samp of the last 20 closes
#   volatility_20 = stddev_samp of the last 20 log returns (per bar, not annualised)
INDICATOR_PERIODS = {"sma": (20, 50), "ema": (12, 26), "rsi": 14, "bollinger": 20, "volatility": 20}
INDICATORS_SCHEMA = StructType(
    [
        _f("symbol", StringType()),
        _f("ts", TimestampType()),  # bar open time
        *_doubles("open", "high", "low", "close", "volume", "quote_volume", nullable=False),
        _f("trades", LongType()),
        *_doubles(
            "vwap",
            "log_return",
            "sma_20",
            "sma_50",
            "ema_12",
            "ema_26",
            "rsi_14",
            "bb_middle_20",
            "bb_upper_20",
            "bb_lower_20",
            "volatility_20",
        ),  # fmt: skip
        _f("date", StringType()),
    ]
)

# Binance x Coinbase per symbol and minute (inner join: only minutes with trades on both exchanges).
# price = VWAP of that exchange's trades in the minute; spread_bps = (coinbase - binance) / binance * 10_000.
# Coinbase quotes USD and Binance USDT (symbols.yaml maps both to X-USDT), so the spread includes the USDT/USD basis.
SPREAD_1M_SCHEMA = StructType(
    [
        _f("symbol", StringType()),
        _f("minute", TimestampType()),
        *_doubles("binance_price", "coinbase_price", "spread_bps", nullable=False),
        _f("binance_trades", LongType()),
        _f("coinbase_trades", LongType()),
        _f("date", StringType()),
    ]
)

# Pearson correlation of 1h log returns (gold/indicators_1h) over the CORRELATION_WINDOW_DAYS days ending on
# `date` (inclusive). One row per pair with symbol_a < symbol_b (45 rows per date for 10 symbols).
CORRELATION_WINDOW_DAYS = 30
CORRELATION_EDGE_MIN = 0.8  # B3: edge of the correlation graph when corr > this
CORRELATIONS_SCHEMA = StructType(
    [
        _f("date", StringType()),
        _f("symbol_a", StringType()),
        _f("symbol_b", StringType()),
        _f("corr", DoubleType()),
        _f("n_obs", LongType()),  # hours where both symbols have a return
    ]
)

# Next-hour direction. Features are known at the close of hour `ts`; the model predicts hour target_ts = ts + 1h.
# prediction 1 = close(target) > close(ts), else 0; label is the same rule on actual data (null until known).
ML_PREDICTIONS_SCHEMA = StructType(
    [
        _f("symbol", StringType()),
        _f("ts", TimestampType()),
        _f("target_ts", TimestampType()),
        _f("prob_up", DoubleType()),
        _f("prediction", IntegerType()),
        _f("label", IntegerType(), True),
        _f("model_version", StringType()),  # also the folder under models/<model name>/
        _f("date", StringType()),  # day of ts
    ]
)

# KMeans clusters of coins, one row per symbol per run date. The two feature columns are what Streamlit plots.
COIN_CLUSTERS_SCHEMA = StructType(
    [
        _f("date", StringType()),
        _f("symbol", StringType()),
        _f("cluster_id", IntegerType()),
        _f("mean_log_return", DoubleType()),  # mean 1h log return over the training window
        _f("volatility", DoubleType()),  # stddev of the 1h log returns over the same window
        _f("distance", DoubleType(), True),  # to the cluster centre, in the scaled feature space
        _f("model_version", StringType()),
    ]
)

# Market graph: assets (BTC, ETH, USDT, USD, ...) as vertices, trading pairs as edges with rates per exchange.
GRAPH_PAGERANK_SCHEMA = StructType(
    [
        _f("date", StringType()),
        _f("asset", StringType()),
        _f("pagerank", DoubleType()),
        _f("in_degree", IntegerType()),
        _f("out_degree", IntegerType()),
    ]
)

# Connected components of the correlation graph (symbols as vertices, edge when corr > CORRELATION_EDGE_MIN).
GRAPH_COMPONENTS_SCHEMA = StructType(
    [
        _f("date", StringType()),
        _f("symbol", StringType()),
        _f("component_id", LongType()),
        _f("component_size", IntegerType()),
    ]
)

# Triangular cycles found by motif finding, per minute. path = assets joined by ">" starting and ending at the
# same asset (e.g. "USDT>BTC>ETH>USDT"); exchange = "binance", "coinbase" or "cross" (legs on both).
# gross_return_bps = (product of the 3 rates - 1) * 10_000; net_return_bps subtracts a taker fee on each leg.
ARBITRAGE_CYCLES_SCHEMA = StructType(
    [
        _f("ts", TimestampType()),
        _f("exchange", StringType()),
        _f("path", StringType()),
        *_doubles("gross_return_bps", "net_return_bps", nullable=False),
        _f("date", StringType()),
    ]
)


@dataclass(frozen=True)
class GoldTable:
    path: str  # relative to lake_root
    schema: StructType
    key: tuple[str, ...]  # one row per key
    partition_by: tuple[str, ...]
    producer: str
    consumers: str
    built_from: str

    @property
    def name(self) -> str:
        return self.path.rsplit("/", 1)[-1]

    @property
    def fixture(self) -> str:
        """Fixture file relative to tests/fixtures (JSON lines; read with spark.read.schema(t.schema).json)."""
        return f"gold/{self.name}.jsonl"


def close_matrix_column(symbol: str) -> str:
    """Column of `symbol` in gold/close_matrix_1h: BTC-USDT -> btc_usdt (pivot output, unpivot input)."""
    return symbol.lower().replace("-", "_")


def _close_matrix_schema() -> StructType:
    from cryptopipe.symbols import load_symbols

    columns = [
        _f(close_matrix_column(s), DoubleType(), True) for s in sorted(load_symbols().canonicals)
    ]  # null: no bar
    return StructType([_f("ts", TimestampType()), *columns, _f("date", StringType())])


# T3: the pivot of indicators_1h close by symbol (wide, one row per hour, nulls where a symbol has no bar).
# Columns follow conf/symbols.yaml, so adding a tracked symbol adds a column.
CLOSE_MATRIX_1H_SCHEMA = _close_matrix_schema()

GOLD_TABLES: dict[str, GoldTable] = {
    t.name: t
    for t in [
        GoldTable(LAKE_GOLD_INDICATORS_1M, INDICATORS_SCHEMA, ("symbol", "ts"), ("date",),
                  "D (D2)", "B (ML), E (stats, Streamlit)", "silver/klines"),
        GoldTable(LAKE_GOLD_INDICATORS_1H, INDICATORS_SCHEMA, ("symbol", "ts"), ("date",),
                  "D (D2)", "B (ML), E (stats, Streamlit), Cassandra indicators_1h", "silver/klines (1h bars)"),
        GoldTable(LAKE_GOLD_SPREAD_1M, SPREAD_1M_SCHEMA, ("symbol", "minute"), ("date",),
                  "D (D3)", "B (graph), E (Streamlit)", "bronze/trades (live, both exchanges)"),
        GoldTable(LAKE_GOLD_CLOSE_MATRIX_1H, CLOSE_MATRIX_1H_SCHEMA, ("ts",), ("date",),
                  "D (T3)", "E (Streamlit market overview)", "gold/indicators_1h (pivot of close by symbol)"),
        GoldTable(LAKE_GOLD_CORRELATIONS, CORRELATIONS_SCHEMA, ("date", "symbol_a", "symbol_b"), ("date",),
                  "E (E1)", "B (correlation graph), E (Streamlit)", "gold/indicators_1h"),
        GoldTable(LAKE_GOLD_ML_PREDICTIONS, ML_PREDICTIONS_SCHEMA, ("symbol", "ts", "model_version"), ("date",),
                  "B (B2)", "E (Streamlit), Cassandra predictions", "gold/indicators_1h + ref.fear_greed"),
        GoldTable(LAKE_GOLD_COIN_CLUSTERS, COIN_CLUSTERS_SCHEMA, ("date", "symbol"), ("date",),
                  "B (B2)", "E (Streamlit)", "gold/indicators_1h"),
        GoldTable(LAKE_GOLD_GRAPH_PAGERANK, GRAPH_PAGERANK_SCHEMA, ("date", "asset"), ("date",),
                  "B (B3)", "E (Streamlit)", "silver/trades or gold/spread_1m (pair rates)"),
        GoldTable(LAKE_GOLD_GRAPH_COMPONENTS, GRAPH_COMPONENTS_SCHEMA, ("date", "symbol"), ("date",),
                  "B (B3)", "E (Streamlit)", "gold/correlations"),
        GoldTable(LAKE_GOLD_ARBITRAGE_CYCLES, ARBITRAGE_CYCLES_SCHEMA, ("ts", "exchange", "path"), ("date",),
                  "B (B3)", "E (Streamlit)", "pair rates per exchange and minute"),
    ]
}  # fmt: skip

# ---------------------------------------------------------------------------------------------------------
# Iceberg tables (contract v3, CRYPTO_LAKE_FORMAT=iceberg): lake path -> <namespace>.<table> in the `lake` catalog.
# All are partitioned by `date` (DATE). Not here, still plain files: raw/archive (CSV), quarantine/*, checkpoints,
# models, and gold/ohlcv_1m + the stream_ohlcv handoff, which other streaming queries read as a file source.


@dataclass(frozen=True)
class IcebergTable:
    name: str
    sort_by: tuple[str, ...] = ()  # order inside a file: min/max statistics then skip row groups and files
    job_distributes: bool = False  # the job partitions and sorts its rows itself (batch_silver)


LAKE_STATISTICS = f"{LAKE_PROFILE}/statistics"  # batch_stats (E)
STATISTICS_TABLES = ("daily_stats", "return_distribution", "autocorrelation", "rolling_beta")

ICEBERG_TABLES: dict[str, IcebergTable] = {
    LAKE_BRONZE_TRADES: IcebergTable("bronze.trades"),
    LAKE_BRONZE_KLINES: IcebergTable("bronze.klines"),
    LAKE_BRONZE_ARCHIVE_TRADES: IcebergTable("bronze.archive_trades"),
    LAKE_BRONZE_ARCHIVE_KLINES: IcebergTable("bronze.archive_klines"),
    LAKE_SILVER_TRADES: IcebergTable("silver.trades", ("symbol", "event_ts", "trade_id"), job_distributes=True),
    LAKE_SILVER_KLINES: IcebergTable("silver.klines", ("symbol", "open_ts"), job_distributes=True),
    **{t.path: IcebergTable(f"gold.{t.name}", tuple(c for c in t.key if c != "date")) for t in GOLD_TABLES.values()},
    **{f"{LAKE_STATISTICS}/{name}": IcebergTable(f"gold.{name}", ("symbol",)) for name in STATISTICS_TABLES},
}

# ---------------------------------------------------------------------------------------------------------
# Cassandra (keyspace = settings.cassandra_keyspace, schema in cql/schema.cql)

CASSANDRA_OHLCV_1M = "ohlcv_1m"  # PK ((symbol, day), window_start, exchange); speed layer (C)
CASSANDRA_LATEST_PRICE = "latest_price"  # PK (symbol, exchange); speed layer (C)
CASSANDRA_ALERTS = "alerts"  # PK ((symbol, day), event_ts, alert_id); speed layer (C2), type in ALERT_TYPES
CASSANDRA_DAILY_STATS = "daily_stats"  # PK (symbol, day); batch view (D, E1)
CASSANDRA_INDICATORS_1H = "indicators_1h"  # PK ((symbol), ts); batch view of gold/indicators_1h (D2)
CASSANDRA_TOP_MOVERS = "top_movers"  # PK ((board), rank); complete-mode leaderboard (C1)
CASSANDRA_PREDICTIONS = "predictions"  # PK ((symbol), target_ts); latest model's next-hour predictions (B2)

CASSANDRA_TABLES: dict[str, str] = {
    CASSANDRA_OHLCV_1M: "((symbol, day), window_start DESC, exchange)",
    CASSANDRA_LATEST_PRICE: "((symbol), exchange)",
    CASSANDRA_ALERTS: "((symbol, day), event_ts DESC, alert_id)",
    CASSANDRA_DAILY_STATS: "((symbol), day DESC)",
    CASSANDRA_INDICATORS_1H: "((symbol), ts DESC)",
    CASSANDRA_TOP_MOVERS: "((board), rank)",
    CASSANDRA_PREDICTIONS: "((symbol), target_ts DESC)",
}

# top_movers.board values: the look-back of the price change. Rank 1 = largest change_pct (signed, so falling
# coins are at the bottom). Each trigger rewrites every rank of a board.
TOP_MOVERS_BOARDS = ("5m", "1h")

# ---------------------------------------------------------------------------------------------------------
# Avro + Schema Registry (B4). Until B4 is merged every topic is JSON (`CRYPTO_KAFKA_VALUE_FORMAT=json`).
# With `avro`: values use the Confluent wire format (magic byte + schema id), subjects follow TopicNameStrategy,
# compatibility BACKWARD, and the registry is Apicurio's Confluent-compatible API at CRYPTO_SCHEMA_REGISTRY_URL
# (in-cluster: http://schema-registry.kafka:8080/apis/ccompat/v7).

AVRO_SCHEMA_DIR = "schemas/avro"  # inside the cryptopipe package: one <topic name>.avsc per topic, e.g. raw.trades.avsc
AVRO_COMPATIBILITY = "BACKWARD"


def avro_subject(topic: Topic) -> str:
    """Schema Registry subject of a topic's values (TopicNameStrategy)."""
    return f"{topic.name}-value"

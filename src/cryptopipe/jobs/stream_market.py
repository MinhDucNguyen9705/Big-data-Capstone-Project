# Owner: C | C1
"""Consume finalized gold/ohlcv_1m from stream_ohlcv. Run one view at a time with --view."""

from argparse import Namespace
from contextlib import ExitStack

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.logging import setup_logging
from cryptopipe.common.spark import get_spark
from cryptopipe.config import Settings
from cryptopipe.jobs.stream_metrics import metrics
from cryptopipe.jobs.streaming import parquet_writer, preview_sink, start_query, stop_queries, wait_queries
from cryptopipe.schemas.common import EXCHANGES
from cryptopipe.serving.cassandra_io import get_session
from cryptopipe.transforms.market import recent_minutes, top_movers, volatility_5m


def board_writer(session):
    """One atomic Cassandra batch per board, at most one row per tracked symbol.

    Include the tail deletion so ranks left behind by inactive symbols never survive
    a shorter snapshot. Bind epoch milliseconds, independent of the driver timezone.
    """
    from cassandra.query import BatchStatement

    table = contracts.CASSANDRA_TOP_MOVERS
    insert = session.prepare(
        f"INSERT INTO {table} (board,rank,symbol,change_pct,close,volume,window_start,window_end,updated_at)"
        " VALUES (?,?,?,?,?,?,?,?,?)"
    )
    trim = session.prepare(f"DELETE FROM {table} WHERE board=? AND rank>?")

    def write(df: DataFrame, batch_id: int) -> None:
        rows = df.select(
            "board",
            "rank",
            "symbol",
            "change_pct",
            "close",
            "volume",
            F.unix_millis("window_start"),
            F.unix_millis("window_end"),
            F.unix_millis(F.current_timestamp()),
        ).collect()
        for board in contracts.TOP_MOVERS_BOARDS:
            group = [row for row in rows if row.board == board]
            batch = BatchStatement()
            for row in group:
                batch.add(insert, tuple(row))
            batch.add(trim, (board, len(group)))
            session.execute(batch)

    return write


def run(spark: SparkSession, settings: Settings, args: Namespace) -> None:
    source = settings.lake_path(contracts.LAKE_GOLD_OHLCV_1M)
    bars = spark.readStream.schema(contracts.OHLCV_1M_SCHEMA).parquet(source)
    queries = []
    with ExitStack() as resources:
        if args.view in ("all", "movers"):
            if args.sink == "cassandra":
                session = get_session(settings)
                resources.callback(session.cluster.shutdown)
                resources.callback(session.shutdown)
                sink = board_writer(session)
            else:
                sink = preview_sink(settings.lake_path("_preview", contracts.CASSANDRA_TOP_MOVERS))

            def publish(snapshot: DataFrame, batch_id: int) -> None:
                sink(top_movers(snapshot), batch_id)

            resources.callback(stop_queries, queries)
            writer = recent_minutes(bars, args.exchange).writeStream.foreachBatch(publish)
            queries.append(start_query(writer, settings, "stream_market", f"movers_{args.exchange}", args, "complete"))
        if args.view in ("all", "volatility"):
            if not queries:
                resources.callback(stop_queries, queries)
            output = args.volatility_path or settings.lake_path("_preview", "volatility_5m")
            vol = volatility_5m(bars.withWatermark("window_start", "1 minute"))
            queries.append(start_query(parquet_writer(vol, output), settings, "stream_market", "volatility", args))
        wait_queries(queries)


def main(argv: list[str] | None = None) -> int:
    import argparse

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--local", action="store_true")
    cli.add_argument("--once", action="store_true")
    cli.add_argument("--trigger", default="1 minute")
    cli.add_argument("--view", choices=["all", "movers", "volatility"], default="all")
    cli.add_argument("--exchange", choices=EXCHANGES, default="binance", help="Single exchange for both boards")
    cli.add_argument("--sink", choices=["cassandra", "parquet"], default="cassandra", help="Leaderboard destination")
    cli.add_argument("--volatility-path", help="Parquet output, defaults to <lake>/_preview/volatility_5m")
    cli.add_argument("--metrics", action="store_true", help="Serve Prometheus metrics on CRYPTO_METRICS_PORT")
    args = cli.parse_args(argv)
    setup_logging()
    spark = get_spark("crypto-stream-market", local=args.local)
    try:
        settings = Settings()
        with metrics.serve(settings, args.metrics):
            run(spark, settings, args)
    finally:
        spark.stop()
    return 0

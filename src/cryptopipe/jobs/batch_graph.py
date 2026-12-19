# Owner: B | Task: B3
"""GraphFrames batch job: market-graph PageRank and triangular arbitrage (from gold/spread_1m), and connected
components of the correlation graph (from gold/correlations).

Stages (`--stage`, each checks its own input and is skipped alone when that input is missing):
  pagerank    -> gold/graph_pagerank     one row per asset per day
  arbitrage   -> gold/arbitrage_cycles   every triangular cycle per minute (gross and net of fees)
  components  -> gold/graph_components   one row per symbol per day
  all         all three (the daily schedule, deploy/spark/batch-graph.yaml)

Dates: `--dates` (comma-separated), else the newest `--recent-days` dates present in each input. Examples:
  python -m cryptopipe.jobs.batch_graph --local --lake-root ./data/lake --stage arbitrage --recent-days 1
  make batch-run JOB=batch-graph ARGS="--stage all --recent-days 7" WAIT=1
"""

from __future__ import annotations

import argparse
import json
from datetime import date
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.logging import get_logger
from cryptopipe.common.orchestration import check_inputs
from cryptopipe.graph import GRAPHFRAMES_PACKAGE, graphframes_on_classpath
from cryptopipe.graph import market as mk
from cryptopipe.graph.correlation import correlation_components
from cryptopipe.jobs._batch import base_parser, lake_path, lake_root, split_csv_arg
from cryptopipe.ml.io import write_gold_partitions

LOG = get_logger(__name__)
JOB = "batch_graph"


def build_parser() -> argparse.ArgumentParser:
    p = base_parser(JOB, "B3: GraphFrames PageRank, triangular arbitrage and correlation components")
    p.add_argument("--stage", choices=("pagerank", "arbitrage", "components", "all"), default="all")
    p.add_argument("--dates", help="Comma-separated UTC dates yyyy-MM-dd (default: newest --recent-days)")
    p.add_argument("--recent-days", type=int, default=2, help="Newest N dates present in the input")
    p.add_argument("--usd-usdt-rate", type=float, default=1.0, help="Rate of the USD->USDT peg edge")
    p.add_argument("--fee-bps-binance", type=float, default=mk.Fees.binance_bps)
    p.add_argument("--fee-bps-coinbase", type=float, default=mk.Fees.coinbase_bps)
    p.add_argument("--fee-bps-peg", type=float, default=mk.Fees.peg_bps)
    p.add_argument("--min-gross-bps", type=float, help="Only keep cycles with at least this gross return")
    p.add_argument("--pagerank-iter", type=int, default=20)
    return p


def graph_session(local: bool) -> SparkSession:
    from cryptopipe.common.spark import get_spark

    # Cluster: the jar is in /opt/spark/jars. Local: fetch the same version (cached in ~/.ivy2 after the first run).
    spark = get_spark(JOB, local=local, conf={"spark.jars.packages": GRAPHFRAMES_PACKAGE} if local else None)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return spark


def _table(root: str, name: str) -> str:
    return lake_path(root, contracts.GOLD_TABLES[name].path)


def _read(spark: SparkSession, root: str, name: str, args: argparse.Namespace) -> tuple[DataFrame, list[str]]:
    """Gold table `name` cast to its contract schema and limited to the requested dates."""
    schema = contracts.GOLD_TABLES[name].schema
    raw = spark.read.parquet(_table(root, name))
    df = raw.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields])
    dates = split_csv_arg(args.dates)
    if not dates:
        rows = df.select("date").distinct().orderBy(F.col("date").desc()).limit(args.recent_days).collect()
        dates = sorted(r.date for r in rows)
    return df.filter(F.col("date").isin(*dates)), dates


def _write(df: DataFrame, root: str, name: str) -> int:
    return write_gold_partitions(df, _table(root, name), contracts.GOLD_TABLES[name].schema)


def run(spark: SparkSession, root: str, args: argparse.Namespace) -> dict[str, Any]:
    if not graphframes_on_classpath(spark):
        raise RuntimeError(f"GraphFrames jar not on the classpath (cluster: cryptopipe-spark image; local: "
                           f"spark.jars.packages={GRAPHFRAMES_PACKAGE})")  # fmt: skip
    fees = mk.Fees(args.fee_bps_binance, args.fee_bps_coinbase, args.fee_bps_peg)
    stages = ("pagerank", "arbitrage", "components") if args.stage == "all" else (args.stage,)
    summary: dict[str, Any] = {}
    needs_spread = [s for s in stages if s in ("pagerank", "arbitrage")]
    if needs_spread:
        if check_inputs(spark, JOB, {"spread_1m": _table(root, "spread_1m")}):
            spread, dates = _read(spark, root, "spread_1m", args)
            spread = spread.cache()
            if "pagerank" in stages:
                ranks = mk.pagerank(mk.daily_edges(spread, fees, args.usd_usdt_rate), max_iter=args.pagerank_iter)
                summary["pagerank"] = {"dates": dates, "rows": _write(ranks, root, "graph_pagerank")}
            if "arbitrage" in stages:
                cycles = mk.arbitrage_cycles(mk.minute_edges(spread, fees, args.usd_usdt_rate), args.min_gross_bps)
                cycles = cycles.cache()
                stats = cycles.agg(
                    F.sum((F.col("gross_return_bps") > 0).cast("int")).alias("gross_positive"),
                    F.sum((F.col("net_return_bps") > 0).cast("int")).alias("net_positive"),
                    F.max("gross_return_bps").alias("max_gross_bps"),
                    F.max("net_return_bps").alias("max_net_bps"),
                ).first()
                summary["arbitrage"] = {"dates": dates, "rows": _write(cycles, root, "arbitrage_cycles"),
                                        **stats.asDict()}  # fmt: skip
                cycles.unpersist()
            spread.unpersist()
        else:
            summary.update({s: {"skipped": "gold/spread_1m not ready"} for s in needs_spread})
    if "components" in stages:
        if check_inputs(spark, JOB, {"correlations": _table(root, "correlations")}):
            corr, dates = _read(spark, root, "correlations", args)
            comps = correlation_components(corr)
            summary["components"] = {"dates": dates, "rows": _write(comps, root, "graph_components")}
        else:
            summary["components"] = {"skipped": "gold/correlations not ready"}
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    for d in split_csv_arg(args.dates):
        date.fromisoformat(d)
    if args.recent_days < 1 or args.usd_usdt_rate <= 0:
        parser.error("--recent-days must be >= 1 and --usd-usdt-rate > 0")
    spark = graph_session(args.local)
    summary = run(spark, lake_root(args), args)
    print(json.dumps({"job": JOB, **summary}, default=str))
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))

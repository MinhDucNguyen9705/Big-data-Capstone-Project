# Owner: B | Task: B1
"""Benchmark of the B1 business rules (cryptopipe.udfs.business) in four implementations: Python UDF, Arrow
Python UDF, pandas_udf and native Spark expressions.

For every (rule, implementation): one warm-up run, then `--repeats` timed runs. Each run evaluates the rule over
every input row and writes the result to the `noop` sink (full computation, no I/O cost). The input is cached and
materialised first, so only the rule is measured. Every implementation is also checked against `native`: the
number of rows whose value differs must be 0.

Sources:
  silver     silver/trades (D1), limited to --dates or the newest --recent-days; the exchange's own spelling of
             each symbol is rebuilt from conf/symbols.yaml, with a share of lower-case and "/" variants
  synthetic  --rows generated trades (spark.range), long-tailed notional; for laptops and before D1 is done

Output: a Markdown table on stdout and JSON in <lake>/_dev/b/udf_benchmark/<run id>.json. Examples:
  python -m cryptopipe.jobs.udf_benchmark --local --source synthetic --rows 2000000
  make batch-run JOB=udf-benchmark ARGS="--source silver --recent-days 3 --repeats 3" WAIT=1
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import UTC, datetime
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.lake import require_table
from cryptopipe.common.logging import get_logger
from cryptopipe.common.orchestration import check_tables
from cryptopipe.jobs._batch import base_parser, lake_path, lake_root, markdown_table, session, split_csv_arg
from cryptopipe.ml.io import write_json
from cryptopipe.symbols import load_symbols
from cryptopipe.udfs.business import RULES

LOG = get_logger(__name__)
JOB = "udf_benchmark"
PLAN_NODES = ("BatchEvalPython", "ArrowEvalPython")
ALL_IMPLS = tuple(dict.fromkeys(i for r in RULES.values() for i in r.impls))


def build_parser() -> argparse.ArgumentParser:
    p = base_parser(JOB, "B1: benchmark business rules as Python UDF / Arrow UDF / pandas_udf / native")
    p.add_argument("--source", choices=("silver", "synthetic"), default="silver")
    p.add_argument("--dates", help="silver: comma-separated UTC dates")
    p.add_argument("--recent-days", type=int, default=3, help="silver: newest N dates when --dates is not given")
    p.add_argument("--limit", type=int, help="Use at most N input rows")
    p.add_argument("--rows", type=int, default=1_000_000, help="synthetic: number of trades")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--rules", default=",".join(RULES), help=f"Comma-separated, from {list(RULES)}")
    p.add_argument("--impls", default=",".join(ALL_IMPLS), help=f"Comma-separated, from {ALL_IMPLS}")
    p.add_argument("--no-write", action="store_true", help="Do not write the JSON result to the lake")
    return p


# ---------------------------------------------------------------------------------------------------------
# Inputs: columns exchange, symbol, raw_symbol, price, qty


def _raw_symbol(exchange: F.Column, symbol: F.Column, variant: F.Column) -> F.Column:
    """The exchange's own spelling of a canonical symbol, plus variants (lower case, "/" separator) by `variant`."""
    smap = load_symbols()
    pairs = [(f"{ex}|{e.canonical}", getattr(e, ex)) for e in smap.entries for ex in ("binance", "coinbase")]
    native_names = F.create_map(*[F.lit(x) for kv in pairs if kv[1] for x in kv])
    name = F.coalesce(F.element_at(native_names, F.concat_ws("|", exchange, symbol)), symbol)
    return F.when(variant == 1, F.lower(name)).when(variant == 2, F.regexp_replace(symbol, "-", "/")).otherwise(name)


def synthetic_trades(spark: SparkSession, rows: int, seed: int = 7) -> DataFrame:
    symbols = load_symbols().canonicals
    sym = F.element_at(F.array(*[F.lit(s) for s in symbols]), (F.col("id") % len(symbols) + 1).cast("int"))
    block = F.floor(F.col("id") / len(symbols))  # independent of the symbol (id % len(symbols))
    exchange = F.when((block % 3 == 0) & (sym != "BNB-USDT"), "coinbase").otherwise("binance")
    price = F.pow(F.lit(10.0), (F.col("id") % len(symbols)).cast("double") / 2 - 1) * F.exp(F.randn(seed) * 0.01)
    notional = F.exp(F.randn(seed + 1) * 2.5 + 6)  # median ~400 USD, long right tail into whales
    df = spark.range(rows).select(
        exchange.alias("exchange"),
        sym.alias("symbol"),
        price.alias("price"),
        (block % 7).alias("variant"),
        notional.alias("notional"),
    )
    return df.select(
        "exchange",
        "symbol",
        _raw_symbol(F.col("exchange"), F.col("symbol"), F.col("variant")).alias("raw_symbol"),
        "price",
        (F.col("notional") / F.col("price")).alias("qty"),
    )


def silver_trades(spark: SparkSession, root: str, args: argparse.Namespace) -> tuple[DataFrame, list[str]]:
    df = require_table(spark, root, contracts.LAKE_SILVER_TRADES)
    df = df.withColumn("date", F.col("date").cast("string"))
    dates = split_csv_arg(args.dates)
    if not dates:
        newest = df.select("date").distinct().orderBy(F.col("date").desc()).limit(args.recent_days).collect()
        dates = sorted(r.date for r in newest)
    variant = F.abs(F.hash("trade_id")) % 10
    out = df.filter(F.col("date").isin(*dates)).select(
        "exchange",
        "symbol",
        _raw_symbol(F.col("exchange"), F.col("symbol"), variant).alias("raw_symbol"),
        "price",
        "qty",
    )
    return out, dates


# ---------------------------------------------------------------------------------------------------------
# Measurement


def plan_node(df: DataFrame) -> str:
    plan = df._jdf.queryExecution().executedPlan().toString()
    return next((n for n in PLAN_NODES if n in plan), "Project")


def _time_once(df: DataFrame) -> float:
    started = time.perf_counter()
    df.write.format("noop").mode("overwrite").save()
    return time.perf_counter() - started


def benchmark(data: DataFrame, rules: list[str], impls: list[str], repeats: int) -> list[dict[str, Any]]:
    """`impls` filters each rule's own implementations (normalize_symbol also has `native_inline`)."""
    rows = data.count()
    results = []
    for rule_name in rules:
        rule = RULES[rule_name]
        for impl in [i for i in rule.impls if i in impls]:
            out = rule.apply(data, impl, "out")
            _time_once(out)  # warm-up: Python workers, JIT, broadcast of the closure
            times = [_time_once(out) for _ in range(repeats)]
            secs = statistics.median(times)
            mismatches = 0 if impl == "native" else _mismatches(data, rule, impl)
            results.append(
                {
                    "rule": rule_name,
                    "impl": impl,
                    "plan_node": plan_node(out),
                    "rows": rows,
                    "seconds_median": round(secs, 3),
                    "seconds_all": [round(t, 3) for t in times],
                    "rows_per_s": round(rows / secs) if secs > 0 else None,
                    "mismatches_vs_native": mismatches,
                }
            )
            LOG.info("udf_benchmark_result", extra=results[-1])
    for r in results:  # time relative to native of the same rule (> 1 = slower)
        native = next((x for x in results if x["rule"] == r["rule"] and x["impl"] == "native"), None)
        r["x_slower_than_native"] = (
            round(r["seconds_median"] / native["seconds_median"], 2) if native and native["seconds_median"] else None
        )
    return results


def _mismatches(data: DataFrame, rule, impl: str) -> int:
    """Rows where `impl` and the native implementation disagree (null-safe), both computed on the same row."""
    both = rule.apply(rule.apply(data, impl, "_a"), "native", "_b")
    return both.filter(~F.col("_a").eqNullSafe(F.col("_b"))).count()


def to_markdown(results: list[dict[str, Any]]) -> str:
    headers = ["rule", "impl", "plan node", "rows", "median s", "rows/s", "x native", "mismatches"]
    rows = [
        [
            r["rule"],
            r["impl"],
            r["plan_node"],
            f"{r['rows']:,}",
            r["seconds_median"],
            f"{r['rows_per_s']:,}",
            r["x_slower_than_native"],
            r["mismatches_vs_native"],
        ]  # fmt: skip
        for r in results
    ]
    return markdown_table(headers, rows)


def run(spark: SparkSession, root: str, args: argparse.Namespace) -> dict[str, Any]:
    rules, impls = split_csv_arg(args.rules), split_csv_arg(args.impls)
    unknown = [r for r in rules if r not in RULES] + [i for i in impls if i not in ALL_IMPLS]
    if unknown:
        raise ValueError(f"unknown rules/implementations: {unknown}")
    if args.source == "silver":
        if not check_tables(spark, JOB, root, {"silver_trades": contracts.LAKE_SILVER_TRADES}):
            return {"skipped": "silver/trades not ready"}
        data, dates = silver_trades(spark, root, args)
    else:
        data, dates = synthetic_trades(spark, args.rows), []
    if args.limit:
        data = data.limit(args.limit)
    data = data.persist(StorageLevel.MEMORY_AND_DISK)
    results = benchmark(data, rules, impls, args.repeats)
    data.unpersist()
    run_id = datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%SZ")
    conf = spark.sparkContext.getConf()
    summary: dict[str, Any] = {
        "run_id": run_id,
        "source": args.source,
        "dates": dates,
        "repeats": args.repeats,
        "spark": {
            "version": spark.version,
            "master": spark.sparkContext.master,
            "default_parallelism": spark.sparkContext.defaultParallelism,
            "executor_instances": conf.get("spark.executor.instances", None),
            "executor_cores": conf.get("spark.executor.cores", None),
            "executor_memory": conf.get("spark.executor.memory", None),
            "arrow_batch_size": spark.conf.get("spark.sql.execution.arrow.maxRecordsPerBatch"),
        },
        "results": results,
    }
    if not args.no_write:
        path = lake_path(root, contracts.LAKE_DEV, "b", "udf_benchmark", f"{run_id}.json")
        write_json(spark, path, summary)
        summary["written_to"] = path
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.repeats < 1 or args.rows < 1 or (args.limit is not None and args.limit < 1):
        parser.error("--repeats, --rows and --limit must be >= 1")
    spark = session(JOB, args.local)
    summary = run(spark, lake_root(args), args)
    if "results" in summary:
        print(to_markdown(summary["results"]))
    print(json.dumps({"job": JOB, **{k: v for k, v in summary.items() if k != "results"}}, default=str))
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))

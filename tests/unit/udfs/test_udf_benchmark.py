# Owner: B | Task: B1
import importlib
import json
from pathlib import Path

import pytest
import yaml

from cryptopipe import contracts
from cryptopipe.jobs import JOBS, udf_benchmark

ROOT = Path(__file__).resolve().parents[3]


def _run(spark, root, *args):
    parsed = udf_benchmark.build_parser().parse_args(["--local", "--lake-root", str(root), *args])
    return udf_benchmark.run(spark, f"file://{root}", parsed)


def test_synthetic_benchmark_all_rules_and_impls(spark, tmp_path):
    s = _run(spark, tmp_path, "--source", "synthetic", "--rows", "3000", "--repeats", "1")
    res = s["results"]
    assert {(r["rule"], r["impl"]) for r in res} == {
        (name, impl) for name, rule in udf_benchmark.RULES.items() for impl in rule.impls
    }
    assert ("normalize_symbol", "native_inline") in {(r["rule"], r["impl"]) for r in res}
    assert all(r["rows"] == 3000 and r["mismatches_vs_native"] == 0 for r in res)
    nodes = {r["impl"]: r["plan_node"] for r in res if r["rule"] == "whale_tier"}
    assert nodes == {
        "python_udf": "BatchEvalPython",
        "arrow_udf": "ArrowEvalPython",
        "pandas_udf": "ArrowEvalPython",
        "native": "Project",
    }
    assert all(r["x_slower_than_native"] is not None for r in res)
    written = json.loads(Path(s["written_to"].removeprefix("file://")).read_text())
    assert written["results"] == res and written["source"] == "synthetic"
    md = udf_benchmark.to_markdown(res)
    assert md.count("\n") == len(res) + 1


def test_synthetic_data_covers_tiers_and_spellings(spark):

    from cryptopipe.udfs.business import with_whale_tier

    df = udf_benchmark.synthetic_trades(spark, 20_000)
    tiers = {r.t for r in with_whale_tier(df, out="t").select("t").distinct().collect()}
    assert {"shrimp", "fish", "dolphin", "whale"} <= tiers
    raw = {r.raw_symbol for r in df.select("raw_symbol").distinct().collect()}
    assert {"BTCUSDT", "btcusdt", "BTC/USDT", "BTC-USD"} <= raw


def test_silver_source(spark, fixtures_dir, tmp_path):
    from pyspark.sql import functions as F

    trades = spark.read.json(str(fixtures_dir / "trades_normalized.jsonl")).withColumn(
        "date", F.date_format(F.timestamp_millis("event_ts"), "yyyy-MM-dd")
    )
    trades.write.partitionBy("date").parquet(str(tmp_path / contracts.LAKE_SILVER_TRADES))
    s = _run(spark, tmp_path, "--repeats", "1", "--rules", "normalize_symbol", "--impls", "pandas_udf,native")
    assert s["source"] == "silver" and s["dates"]
    assert [r["impl"] for r in s["results"]] == ["pandas_udf", "native"]
    assert all(r["rows"] == 500 and r["mismatches_vs_native"] == 0 for r in s["results"])


def test_silver_missing_is_a_skip(spark, tmp_path):
    assert _run(spark, tmp_path) == {"skipped": "silver/trades not ready"}


def test_unknown_rule(spark, tmp_path):
    with pytest.raises(ValueError, match="unknown"):
        _run(spark, tmp_path, "--source", "synthetic", "--rules", "nope")


def test_manifest_runs_the_job_on_demand_only():
    doc = yaml.safe_load((ROOT / "deploy/spark/udf-benchmark.yaml").read_text())
    assert doc["kind"] == "ScheduledSparkApplication" and doc["spec"]["suspend"] is True
    spec = doc["spec"]["template"]
    job = spec["mainApplicationFile"].removeprefix("local:///opt/cryptopipe/jobs/").removesuffix(".py")
    module, owner, task = JOBS[job]
    assert (owner, task) == ("B", "B1")
    args = importlib.import_module(module).build_parser().parse_args(spec["arguments"])
    assert not args.local and not args.lake_root and args.source == "silver"
    assert {"configMapRef": {"name": "cryptopipe-env"}} in spec["executor"]["envFrom"]

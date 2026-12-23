# Owner: D | Task: D4 / T2. The performance-experiment helpers and the matrix itself, in local Spark.
import json
import shutil

import pytest
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.spark import to_spark_path
from cryptopipe.jobs import _perf as perf
from cryptopipe.jobs import batch_analytics, batch_silver

DATES = ["2025-09-01", "2025-09-02", "2025-09-03"]


def _trades(spark, rows_per_day=400):
    data = [
        (f"{s}-USDT", d, n * 1000 + i, 100.0 + i, 0.5, 1_756_684_800_000 + n * 86_400_000 + i, "binance", "buy")
        for n, d in enumerate(DATES)
        for s in ("BTC", "ETH", "SOL", "XRP")
        for i in range(rows_per_day // 4)
    ]
    return spark.createDataFrame(
        data, "symbol string, date string, trade_id long, price double, qty double, event_ts long, exchange string, "
        "side string"
    ).withColumn("date", F.to_date("date"))  # fmt: skip


@pytest.fixture
def lake(tmp_path, spark):
    root = tmp_path / "lake"
    trades = _trades(spark)
    trades.write.partitionBy("date").parquet(to_spark_path(root / contracts.LAKE_SILVER_TRADES))
    return root


@pytest.fixture
def bucketed(spark, lake):
    def drop():
        for table in (batch_silver.BUCKETED_TABLE, "perf.asset_meta", "perf.fear_greed"):
            if spark.catalog.tableExists(table):
                location = (
                    spark.sql(f"DESCRIBE TABLE EXTENDED {table}").filter("col_name = 'Location'").first().data_type
                )
                spark.sql(f"DROP TABLE {table}")
                shutil.rmtree(location.removeprefix("file:"), ignore_errors=True)

    drop()
    silver = spark.read.parquet(to_spark_path(lake / contracts.LAKE_SILVER_TRADES))
    batch_silver.write_bucketed(spark, silver.select(*silver.columns[:-1], "date"))
    yield batch_silver.BUCKETED_TABLE
    drop()


def test_conf_override_restores_set_and_unset_values(spark):
    spark.conf.set("spark.sql.shuffle.partitions", "7")
    spark.conf.unset("spark.cryptopipe.test")
    with perf.conf_override(spark, {"spark.sql.shuffle.partitions": "3", "spark.cryptopipe.test": "x"}):
        assert spark.conf.get("spark.sql.shuffle.partitions") == "3"
        assert spark.conf.get("spark.cryptopipe.test") == "x"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "7"
    assert spark.conf.get("spark.cryptopipe.test", None) is None
    with pytest.raises(RuntimeError), perf.conf_override(spark, {"spark.sql.shuffle.partitions": "9"}):
        raise RuntimeError("experiment failed")
    assert spark.conf.get("spark.sql.shuffle.partitions") == "7"  # restored on failure too


def test_cache_levels_report_size_and_release_the_cache(spark):
    other = spark.range(500).withColumn("y", F.col("id")).persist()  # another cached DataFrame of the session
    other.count()
    before = perf.storage_info(spark)
    df = spark.range(20_000).withColumn("x", F.col("id") * 2)
    results = {r.variant: r for r in perf.measure_cache("cache", df, lambda f: f.count())}
    assert set(results) == {"none", "MEMORY_ONLY", "MEMORY_AND_DISK", "DISK_ONLY"}
    assert all(r.rows == 20_000 and r.warmup_seconds is not None for r in results.values())
    assert results["none"].details["mem_bytes"] == 0
    assert results["MEMORY_ONLY"].details["mem_bytes"] > 0
    assert results["DISK_ONLY"].details["disk_bytes"] > 0 and results["DISK_ONLY"].details["mem_bytes"] == 0
    assert perf.storage_info(spark) == before  # nothing left behind for the next experiment
    other.unpersist(blocking=True)


def test_bucketed_self_join_has_no_exchange_on_either_side(spark, lake, bucketed):
    settings = {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.sources.bucketing.enabled": "true",
        "spark.sql.requireAllClusterKeysForCoPartition": "false",
        "spark.sql.adaptive.enabled": "false",
    }
    with perf.conf_override(spark, settings):
        table = spark.table(bucketed)
        joined = table.select("symbol", "trade_id", "price").join(table.select("symbol", "trade_id", "qty"),
                                                                  ["symbol", "trade_id"])  # fmt: skip
        plan = perf.explain_string(joined, "simple")
        assert "SortMergeJoin" in plan
        assert perf.shuffle_exchanges(plan) == 0, plan
        silver = spark.read.parquet(to_spark_path(lake / contracts.LAKE_SILVER_TRADES))
        plain = silver.select("symbol", "trade_id", "price").join(silver.select("symbol", "trade_id", "qty"),
                                                                  ["symbol", "trade_id"])  # fmt: skip
        assert perf.shuffle_exchanges(perf.explain_string(plain, "simple")) == 2  # one per side
        assert joined.count() == plain.count()


def test_scan_metrics_show_partition_pruning(spark, lake):
    silver = spark.read.parquet(to_spark_path(lake / contracts.LAKE_SILVER_TRADES))
    with perf.conf_override(spark, {"spark.sql.adaptive.enabled": "false"}):
        pruned = silver.filter(F.col("date") == DATES[0]).groupBy().count()
        full = silver.groupBy().count()
        assert pruned.collect()[0][0] * 3 == full.collect()[0][0]
        assert perf.scan_metrics(pruned)["numPartitions"] == 1
        assert perf.scan_metrics(full)["numPartitions"] == 3
        assert perf.scan_metrics(pruned)["numFiles"] < perf.scan_metrics(full)["numFiles"]
        assert perf.partition_filters(perf.explain_string(pruned))
        assert not any("date" in f for f in perf.partition_filters(perf.explain_string(full)))


@pytest.mark.parametrize(("aqe", "partitions", "expected"), [("false", "8", 8), ("false", "64", 64)])
def test_final_stage_tasks_follow_shuffle_partitions(spark, aqe, partitions, expected):
    df = spark.range(0, 10_000, 1, 4).groupBy((F.col("id") % 17).alias("k")).count()  # 1 input partition = no shuffle
    with perf.conf_override(spark, {"spark.sql.adaptive.enabled": aqe, "spark.sql.shuffle.partitions": partitions}):
        perf.run_in_group(spark, f"t-{aqe}-{partitions}", lambda: len(df.collect()))
        assert perf.final_stage_tasks(spark, f"t-{aqe}-{partitions}") == expected


def test_aqe_coalesces_shuffle_partitions(spark):
    df = spark.range(0, 10_000, 1, 4).groupBy((F.col("id") % 17).alias("k")).count()  # 1 input partition = no shuffle
    settings = {"spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "200"}
    with perf.conf_override(spark, settings):
        perf.run_in_group(spark, "t-aqe", lambda: len(df.collect()))
        assert perf.final_stage_tasks(spark, "t-aqe") < 200


def test_performance_matrix_end_to_end(spark, lake, bucketed, tmp_path):
    meta = tmp_path / "meta.jsonl"
    meta.write_text(
        "\n".join(
            json.dumps(
                {
                    "coingecko_id": s.lower(),
                    "symbol": f"{s}-USDT",
                    "name": s,
                    "market_cap": 1.0,
                    "snapshot_ts": 1_756_684_800_000,
                }
            )
            for s in ("BTC", "ETH", "SOL", "XRP")
        )  # fmt: skip
    )
    fear = tmp_path / "fg.jsonl"
    fear.write_text(
        "\n".join(
            json.dumps({"value": 40 + n, "classification": "Fear", "ts": 1_756_684_800_000 + n * 86_400_000})
            for n in range(3)
        )
    )
    shuffle = spark.conf.get("spark.sql.shuffle.partitions")
    results = batch_analytics.run_performance(spark, str(lake), DATES[:2], None, str(meta), str(fear))
    by_key = {(r.experiment, r.variant): r for r in results}
    assert spark.conf.get("spark.sql.shuffle.partitions") == shuffle  # experiments leave the session unchanged
    assert by_key[("partition_pruning", "date_filter")].details["numPartitions"] == 1
    assert by_key[("partition_pruning", "no_filter")].details["numPartitions"] == 3
    assert {v for e, v in by_key if e == "cache"} == {"none", "MEMORY_ONLY", "MEMORY_AND_DISK", "DISK_ONLY"}
    assert by_key[("bucketing_join", "bucketed")].details["shuffle_exchanges"] == 0
    assert by_key[("bucketing_join", "unbucketed")].details["shuffle_exchanges"] == 2
    assert by_key[("bucketing_join", "bucketed")].rows == by_key[("bucketing_join", "unbucketed")].rows == 800
    assert by_key[("bucketing_join", "bucketed")].details["tasks"] == 16
    assert 0 < by_key[("bucketing_join", "bucketed")].details["largest_task_share"] <= 1
    assert by_key[("cbo_multi_join", "cbo_true")].rows == by_key[("cbo_multi_join", "cbo_false")].rows
    assert by_key[("shuffle_partitions", "8_aqe_false")].details["final_stage_tasks"] == 8
    # each setting gets its own plan (a reused DataFrame would keep the first one's 8 partitions)
    assert by_key[("shuffle_partitions", "64_aqe_false")].details["final_stage_tasks"] == 64
    assert by_key[("shuffle_partitions", "200_aqe_false")].details["final_stage_tasks"] == 200
    assert by_key[("shuffle_partitions", "200_aqe_true")].details["final_stage_tasks"] < 200
    out = lake / contracts.LAKE_PROFILE / "performance"
    assert list((out / "results").glob("*.csv")) and list((out / "plans").glob("*.json"))
    plans = [json.loads(line) for f in (out / "plans").glob("*.json") for line in f.read_text().splitlines()]
    assert {(p["experiment"], p["mode"]) for p in plans} >= {("cbo_true", "cost"), ("cbo_false", "cost")}

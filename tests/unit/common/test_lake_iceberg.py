"""common/lake.py with CRYPTO_LAKE_FORMAT=iceberg: the real jobs against a Hadoop catalog in a temp folder.

The cluster uses a Hive catalog; deploy/trino/check.sh covers that part. Needs Java 11+ (Iceberg's minimum).
"""

from __future__ import annotations

import shutil
from datetime import UTC, date, datetime
from uuid import uuid4

import pytest
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common import lake
from cryptopipe.common.orchestration import check_tables
from cryptopipe.common.spark import to_spark_path
from cryptopipe.config import Settings
from cryptopipe.demo.local import as_bronze
from cryptopipe.jobs import batch_load_archive, batch_silver, iceberg_maintenance, profile, stream_bronze
from cryptopipe.jobs._perf import conf_override, scan_metrics
from cryptopipe.ml.io import write_gold_partitions
from tests.unit.jobs.test_streaming import args as stream_args
from tests.unit.jobs.test_streaming import put
from tests.unit.transforms.test_pipeline_transforms import trade


@pytest.fixture
def iceberg(spark, tmp_path, monkeypatch):
    """Lake root of an empty Iceberg lake; every test gets its own catalog."""
    if "iceberg" not in (spark.conf.get("spark.sql.extensions", None) or ""):
        pytest.skip("Iceberg needs Java 11+ and its jar")
    catalog = f"t{uuid4().hex[:12]}"
    root = to_spark_path(tmp_path / "lake")
    spark.conf.set(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{catalog}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{catalog}.warehouse", f"{root}/warehouse")
    monkeypatch.setenv("CRYPTO_LAKE_FORMAT", "iceberg")
    monkeypatch.setenv("CRYPTO_ICEBERG_CATALOG", catalog)
    monkeypatch.setenv("CRYPTO_LAKE_ROOT", root)
    return root


def corr(day: str, symbol_b: str = "ETH-USDT", value: float = 0.5):
    return (day, "BTC-USDT", symbol_b, value, 24)


def correlations(spark, *rows):
    return spark.createDataFrame(list(rows), contracts.CORRELATIONS_SCHEMA)


def test_batch_layer_gives_the_same_silver_as_parquet(spark, iceberg, tmp_path, fixtures_dir, capsys):
    raw = tmp_path / "raw" / "BTCUSDT"
    raw.mkdir(parents=True)
    shutil.copy(fixtures_dir / "archive_trades_sample.csv", raw / "BTCUSDT-trades-2025-09-01.csv")
    parquet_root = to_spark_path(tmp_path / "parquet")
    live = as_bronze(spark.read.text(str(fixtures_dir / "trades_normalized.jsonl")))

    for root in (iceberg, parquet_root):
        lake.overwrite_dates(live, root, contracts.LAKE_BRONZE_TRADES)
        for _ in range(2):  # a rerun replaces, never appends
            assert batch_load_archive.main(["--local", "--lake-root", root, "--input", str(raw)]) == 0
            assert batch_silver.main(["--local", "--lake-root", root, "--kind", "trades", "--no-bucketed"]) == 0

    # ingest_ts of archive rows is the time they were loaded, so it differs between any two loads.
    columns = [c for c in batch_silver.SILVER_TRADE_COLUMNS if c != "ingest_ts"]
    ours = spark.table(lake.table_id(contracts.LAKE_SILVER_TRADES)).select(*columns)
    theirs = spark.read.parquet(f"{parquet_root}/{contracts.LAKE_SILVER_TRADES}").select(*columns)
    assert ours.schema["date"].dataType == theirs.schema["date"].dataType
    assert ours.count() == theirs.count() == 1492
    assert ours.exceptAll(theirs).count() == theirs.exceptAll(ours).count() == 0
    assert "-> " + lake.table_id(contracts.LAKE_SILVER_TRADES) in capsys.readouterr().out
    # An explicit other root is an experiment: it must stay out of the shared tables.
    assert not (tmp_path / "lake" / "silver" / "trades").exists()

    assert profile.main(["--local", "--lake-root", iceberg]) == 0
    assert "silver_trades" in capsys.readouterr().out


def test_date_filters_skip_the_files_of_other_days(spark, iceberg):
    rel = contracts.LAKE_GOLD_CORRELATIONS
    days = [f"2025-09-{d:02}" for d in range(1, 6)]
    lake.overwrite_dates(correlations(spark, *(corr(d) for d in days)), iceberg, rel)
    table = lake.require_table(spark, iceberg, rel)
    assert lake.table_size(spark, iceberg, rel)[1] == 5

    def files_read(df) -> int:
        with conf_override(spark, {"spark.sql.adaptive.enabled": "false"}):
            df = df.select("corr")
            df.collect()
            return scan_metrics(df)["numFiles"]

    assert files_read(table) == 5
    assert files_read(table.filter(lake.date_in(days[:1]))) == 1
    assert files_read(table.filter(lake.date_between(days[1], days[2]))) == 2


def test_overwrite_dates_replaces_requested_days_even_when_empty(spark, iceberg):
    rel = contracts.LAKE_GOLD_CORRELATIONS
    first = correlations(spark, corr("2025-09-01"), corr("2025-09-02"), corr("2025-09-03"))
    lake.overwrite_dates(first, iceberg, rel)
    update = correlations(spark, corr("2025-09-02", value=0.9))
    lake.overwrite_dates(update, iceberg, rel, ["2025-09-01", "2025-09-02"])
    rows = lake.require_table(spark, iceberg, rel).orderBy("date").collect()
    assert [(r.date, r["corr"]) for r in rows] == [(date(2025, 9, 2), 0.9), (date(2025, 9, 3), 0.5)]


def test_a_new_symbol_adds_a_column(spark, iceberg):
    rel = contracts.LAKE_GOLD_CLOSE_MATRIX_1H
    ts = datetime(2025, 9, 1, tzinfo=UTC)
    schema = "ts timestamp, btc_usdt double, date string"
    lake.overwrite_dates(spark.createDataFrame([(ts, 1.0, "2025-09-01")], schema), iceberg, rel)
    wider = spark.createDataFrame([(ts, 2.0, 3.0, "2025-09-02")], schema.replace("date", "eth_usdt double, date"))
    lake.overwrite_dates(wider, iceberg, rel)
    rows = lake.require_table(spark, iceberg, rel).orderBy("date").collect()
    assert [(r.btc_usdt, r.eth_usdt) for r in rows] == [(1.0, None), (2.0, 3.0)]


def test_gold_write_keeps_other_model_versions(spark, iceberg):
    ts = datetime(2025, 9, 1, tzinfo=UTC)
    schema = contracts.ML_PREDICTIONS_SCHEMA
    for version, prob in (("v1", 0.1), ("v2", 0.2), ("v2", 0.3)):
        df = spark.createDataFrame([("BTC-USDT", ts, ts, prob, 1, None, version, "2025-09-01")], schema)
        write_gold_partitions(df, iceberg, contracts.LAKE_GOLD_ML_PREDICTIONS, schema, keep_other="model_version")
    rows = lake.require_table(spark, iceberg, contracts.LAKE_GOLD_ML_PREDICTIONS).collect()
    assert sorted((r.model_version, r.prob_up) for r in rows) == [("v1", 0.1), ("v2", 0.3)]


def test_check_tables_reports_missing_tables_and_days(spark, iceberg):
    tables = {"correlations": contracts.LAKE_GOLD_CORRELATIONS}
    assert not check_tables(spark, "job", iceberg, tables)
    lake.overwrite_dates(correlations(spark, corr("2025-09-01")), iceberg, contracts.LAKE_GOLD_CORRELATIONS)
    assert check_tables(spark, "job", iceberg, tables)
    assert check_tables(spark, "job", iceberg, tables, "2025-09-01")
    assert not check_tables(spark, "job", iceberg, tables, "2025-09-02")


def test_bronze_stream_appends_exactly_once_and_batch_reads_it(spark, iceberg, tmp_path):
    source = tmp_path / "input"
    put(source, 0, [trade(), "{malformed"])
    settings, config = Settings(), stream_args(source)
    stream_bronze.run(spark, settings, config)
    stream_bronze.run(spark, settings, config)  # restart with nothing new
    put(source, 1, [trade(trade_id="2")])
    stream_bronze.run(spark, settings, config)

    name = lake.table_id(contracts.LAKE_BRONZE_TRADES)
    rows = spark.table(name).collect()
    assert len(rows) == 3 and "{malformed" in {r.value for r in rows}
    assert spark.table(name).columns == contracts.BRONZE_COLUMNS
    assert [f.name for f in spark.table(f"{name}.partitions").select("partition.*").schema] == ["date"]
    # Its own checkpoint: the Parquet sink's offsets must not decide what the table has seen.
    assert (tmp_path / "lake" / "_checkpoints" / "stream_bronze_iceberg" / "raw.trades").exists()

    assert batch_silver.main(["--local", "--lake-root", iceberg, "--kind", "trades", "--no-bucketed"]) == 0
    silver = spark.table(lake.table_id(contracts.LAKE_SILVER_TRADES))
    assert silver.filter(F.col("trade_id") == "2").count() == 1


def test_table_layout_settings_are_applied_and_repaired(spark, iceberg):
    def properties(rel):
        return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {lake.table_id(rel)}").collect()}

    trades, corrs = contracts.LAKE_SILVER_TRADES, contracts.LAKE_GOLD_CORRELATIONS
    silver_schema = spark.createDataFrame([], "symbol string, event_ts bigint, trade_id string, date string").schema
    lake.ensure_table(spark, trades, silver_schema)
    lake.ensure_table(spark, corrs, contracts.CORRELATIONS_SCHEMA)
    # batch_silver partitions and sorts by itself: Iceberg's default for a sorted table is one more range shuffle.
    assert properties(trades)["write.distribution-mode"] == "none"
    assert properties(corrs)["write.distribution-mode"] == "hash"
    assert "trade_id" in properties(trades)["sort-order"]

    name = lake.table_id(corrs)
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('read.split.target-size'='1')")
    lake.ensure_table(spark, corrs, contracts.CORRELATIONS_SCHEMA)
    assert properties(corrs)["read.split.target-size"] == lake.TABLE_PROPERTIES["read.split.target-size"]


def test_hive_tables_are_pinned_under_the_catalog_warehouse(spark):
    spark.conf.set("spark.sql.catalog.pinned.type", "hive")
    spark.conf.set("spark.sql.catalog.pinned.warehouse", "hdfs://nn/lake/warehouse/")
    assert (
        lake._location_clause(spark, "pinned.silver.trades") == " LOCATION 'hdfs://nn/lake/warehouse/silver.db/trades'"
    )
    assert lake._location_clause(spark, "elsewhere.silver.trades") == ""


def test_maintenance_merges_small_files_and_expires_snapshots(spark, iceberg, capsys):
    rel = contracts.LAKE_GOLD_CORRELATIONS
    name = lake.ensure_table(spark, rel, contracts.CORRELATIONS_SCHEMA)
    for n in range(8):
        row = correlations(spark, corr("2025-09-01", value=n / 10))
        row.withColumn("date", F.to_date("date")).writeTo(name).append()
    assert lake.table_size(spark, iceberg, rel)[1] == 8

    args = ["--local", "--lake-root", iceberg, "--keep-days", "0", "--orphans", "yes"]
    assert iceberg_maintenance.main([*args, "--tables", rel]) == 0
    assert lake.table_size(spark, iceberg, rel)[1] == 1
    assert sorted(r["corr"] for r in spark.table(name).collect()) == [n / 10 for n in range(8)]
    assert spark.table(f"{name}.snapshots").count() == iceberg_maintenance.KEEP_SNAPSHOTS[False]
    assert iceberg_maintenance.main(args) == 0  # tables that do not exist yet are skipped
    assert "failed: none" in capsys.readouterr().out


def test_load_archive_reads_only_the_requested_periods(spark, iceberg, tmp_path, fixtures_dir):
    raw = tmp_path / "raw" / "BTCUSDT"
    raw.mkdir(parents=True)
    shutil.copy(fixtures_dir / "archive_trades_sample.csv", raw / "BTCUSDT-trades-2025-09-01.csv")
    (raw / "BTCUSDT-trades-2025-09-02.csv").write_text("not,a,trade\n")
    args = ["--local", "--lake-root", iceberg, "--input", str(raw), "--periods"]
    assert batch_load_archive.main([*args, "2025-08-31"]) == 1
    assert batch_load_archive.main([*args, "2025-08-31,2025-09-01"]) == 0
    assert lake.require_table(spark, iceberg, contracts.LAKE_BRONZE_ARCHIVE_TRADES).count() > 0
    with pytest.raises(SystemExit):
        batch_load_archive.main([*args, "2025-09-*"])

"""cryptopipe.common.orchestration (A4): input checks that turn a missing upstream into a logged skip."""

from __future__ import annotations

import logging

from cryptopipe.common.orchestration import check_inputs, input_ready, partition_path
from cryptopipe.common.spark import to_spark_path


def test_partition_path_keeps_key_order():
    assert partition_path("hdfs://nn:8020/lake/silver/klines/", date="2025-09-01") == (
        "hdfs://nn:8020/lake/silver/klines/date=2025-09-01"
    )
    assert partition_path("/t", date="2025-09-01", hour=7) == "/t/date=2025-09-01/hour=7"


def test_missing_and_empty_inputs_are_not_ready(spark, tmp_path):
    assert input_ready(spark, to_spark_path(tmp_path / "nope")).reason == "missing"

    empty = tmp_path / "empty"
    empty.mkdir()
    assert input_ready(spark, to_spark_path(empty)).reason == "no data files"

    # A write still in progress: only the committer's _temporary folder exists.
    running = tmp_path / "running" / "_temporary" / "0"
    running.mkdir(parents=True)
    (running / "part-00000.parquet").write_bytes(b"x")
    assert input_ready(spark, to_spark_path(tmp_path / "running")).reason == "no data files"


def test_partitioned_table_is_ready_and_success_marker_is_optional(spark, tmp_path):
    table = to_spark_path(tmp_path / "gold")
    spark.createDataFrame([("BTC-USDT", "2025-09-01", 1.0)], ["symbol", "date", "close"]).write.partitionBy(
        "date"
    ).parquet(table)

    assert input_ready(spark, partition_path(table, date="2025-09-01")).ready
    assert input_ready(spark, table, require_success=True).ready  # Spark wrote <table>/_SUCCESS
    assert input_ready(spark, partition_path(table, date="2025-09-02")).reason == "missing"

    (tmp_path / "gold" / "_SUCCESS").unlink()
    assert input_ready(spark, table, require_success=True).reason == "no _SUCCESS marker"
    assert input_ready(spark, table).ready


def test_check_inputs_logs_a_skip(spark, tmp_path, caplog):
    present = tmp_path / "silver"
    present.mkdir()
    (present / "part-00000.parquet").write_bytes(b"x")
    inputs = {"silver": to_spark_path(present), "fear_greed": to_spark_path(tmp_path / "missing")}

    with caplog.at_level(logging.INFO, logger="cryptopipe.common.orchestration"):
        assert check_inputs(spark, "batch_gold", inputs) is False

    skips = [r for r in caplog.records if r.getMessage() == "batch_skip"]
    assert len(skips) == 1 and skips[0].input == "fear_greed" and skips[0].reason == "missing"
    assert any(r.getMessage() == "batch_input_ready" and r.input == "silver" for r in caplog.records)
    assert check_inputs(spark, "batch_gold", {"silver": inputs["silver"]}) is True

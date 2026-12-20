import pytest
from pyspark.sql import functions as F

from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.quality import validate_trades
from tests.unit.jobs.test_streaming import put
from tests.unit.transforms.test_pipeline_transforms import kafka_df, trade


def test_silver_reuses_unknown_field_flag_and_hides_it_from_outputs(spark, monkeypatch):
    rows = parse_trades(kafka_df(spark, [trade(trade_id="ok"), trade(trade_id="bad", extra=True)]))
    rows = rows.withColumn("_unknown_fields", F.col("trade_id") == "bad")
    monkeypatch.setattr(F, "json_object_keys", lambda *_: pytest.fail("Silver already parsed the keys"))
    good, bad = validate_trades(rows)
    assert "_unknown_fields" not in good.columns + bad.columns
    assert [row.trade_id for row in good.collect()] == ["ok"]
    assert [(row.trade_id, row.reason) for row in bad.collect()] == [("bad", "unknown_fields")]


def test_observation_counts_one_reason_per_quarantined_row(spark, tmp_path):
    source = tmp_path / "input"
    put(source, 0, [trade(), trade(price=-1.0, qty=0.0), trade(qty=-1.0), trade(extra=True), "{invalid"])
    put(source, 1, [trade()])
    raw = spark.readStream.option("maxFilesPerTrigger", 1).text(str(source))
    _, bad = validate_trades(parse_trades(raw), observe_rejects=True)
    query = (
        bad.writeStream.format("parquet")
        .option("checkpointLocation", str(tmp_path / "state"))
        .option("path", str(tmp_path / "bad"))
        .trigger(availableNow=True)
        .start()
    )
    try:
        assert query.awaitTermination(60)
        first, second = [p["observedMetrics"]["rejects"] for p in query.recentProgress]
    finally:
        if query.isActive:
            query.stop()
    assert first["malformed"] == first["non_positive_price"] == first["non_positive_qty"] == 1
    assert first["unknown_fields"] == 1
    assert sum(first.values()) == spark.read.parquet(str(tmp_path / "bad")).count() == 4
    assert sum(second.values()) == 0

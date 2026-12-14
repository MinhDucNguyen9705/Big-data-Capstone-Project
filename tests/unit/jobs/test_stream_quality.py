from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.quality import validate_trades
from tests.unit.jobs.test_streaming import put
from tests.unit.transforms.test_pipeline_transforms import trade


def test_observation_counts_one_reason_per_quarantined_row(spark, tmp_path):
    source = tmp_path / "input"
    put(source, 0, [trade(), trade(price=-1.0, qty=0.0), trade(qty=-1.0), "{invalid"])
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
    assert sum(first.values()) == spark.read.parquet(str(tmp_path / "bad")).count() == 3
    assert sum(second.values()) == 0

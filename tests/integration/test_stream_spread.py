import pytest
from tests.unit.jobs.test_streaming import args, put
from tests.unit.transforms.test_pipeline_transforms import T, trade

from cryptopipe.config import Settings
from cryptopipe.jobs import stream_ohlcv, stream_spread


@pytest.mark.integration
def test_raw_trades_to_final_candles_to_join(spark, tmp_path):
    settings = Settings(lake_root=tmp_path.as_uri(), checkpoint_root="")
    source = tmp_path / "source"
    put(source, 0, [trade(), trade(exchange="coinbase", price=100.25), trade(trade_id="2", event_ts=T + 120000)])
    options = args(source, run_id="full", watermark="2 minutes")
    stream_ohlcv.run(spark, settings, options)
    stream_spread.run(spark, settings, options)
    assert [
        r.spread_bps
        for r in spark.read.parquet(stream_spread.preview_root(settings, "full") + "/spread_preview").collect()
    ] == [25.0]

from argparse import Namespace

import pytest

from cryptopipe import contracts
from cryptopipe.config import Settings
from cryptopipe.jobs import stream_spread
from cryptopipe.transforms.normalize import parse_trades
from cryptopipe.transforms.ohlcv import ohlcv_1m
from tests.unit.transforms.test_pipeline_transforms import T, kafka_df, trade


@pytest.mark.parametrize("name", ["", "../other", "a/b", ".."])
def test_isolated_preview(name):
    with pytest.raises(ValueError):
        stream_spread.preview_root(Settings(), name)


def test_delayed_match_state_cleanup_and_recovery(spark, tmp_path):
    settings = Settings(lake_root=tmp_path.as_uri())
    args = Namespace(run_id="demo", once=True, watermark="2 minutes")

    def drain(*events):
        if events:
            rows = [trade(exchange=venue, event_ts=T + minute * 60000, price=price) for venue, minute, price in events]
            bars = ohlcv_1m(parse_trades(kafka_df(spark, rows)))
            bars.write.mode("append").partitionBy("date").parquet(settings.lake_path(contracts.LAKE_GOLD_OHLCV_1M))
        return stream_spread.run(spark, settings, args)

    drain(("coinbase", 0, 100.25), ("binance", 1, 100.0))
    drain(("binance", 0, 100.0))
    progress = drain(("binance", 7, 100.0), ("coinbase", 7, 99.75))
    assert any(s["numRowsRemoved"] for p in progress for s in p["stateOperators"])
    drain(("coinbase", 1, 110.0))
    drain()
    out = spark.read.parquet(stream_spread.preview_root(settings, "demo") + "/spread_preview")
    assert sorted(r.spread_bps for r in out.collect()) == [-25.0, 25.0]

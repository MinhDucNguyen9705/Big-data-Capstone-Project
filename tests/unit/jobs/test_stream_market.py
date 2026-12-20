from argparse import Namespace

import pytest

from cryptopipe import contracts
from cryptopipe.config import Settings
from cryptopipe.jobs import stream_market
from tests.unit.transforms.test_market import bars


def test_market_complete_snapshot_and_final_volatility_after_restart(spark, tmp_path):
    settings = Settings(lake_root=tmp_path.as_uri())
    args = Namespace(once=True, view="all", sink="parquet", exchange="binance", volatility_path=None)
    gold = settings.lake_path(contracts.LAKE_GOLD_OHLCV_1M)

    def append(minutes):
        rows = [("binance", "BTC-USDT", i, 100.0, 100.0 + i, 1.0) for i in minutes]
        bars(spark, rows).write.mode("append").parquet(gold)
        stream_market.run(spark, settings, args)

    append(range(5))
    append(range(5, 8))
    stream_market.run(spark, settings, args)
    boards = spark.read.parquet(settings.lake_path("_preview", "top_movers"))
    assert boards.count() == 4
    assert boards.filter("batch_id=1 AND board='5m'").first().volume == 5
    latest = boards.filter("batch_id=1 AND board='1h'").first()
    assert latest.volume == 8 and latest.change_pct == pytest.approx(7)
    vol = spark.read.parquet(settings.lake_path("_preview", "volatility_5m"))
    assert vol.count() == 2
    assert vol.filter("volatility > 0").count() == 2

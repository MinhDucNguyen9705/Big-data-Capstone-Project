"""C4. Requires a disposable broker allowing topic creation and a fresh HDFS test prefix."""

import json
import os

import pytest

from cryptopipe.config import Settings
from cryptopipe.jobs.stream_load import measure


@pytest.mark.integration
def test_replay_to_bronze_and_observe_kafka_lag(spark, fixtures_dir):
    root = os.environ.get("CRYPTO_SPEED_TEST_LAKE_ROOT", "")
    assert root.startswith("hdfs://"), "Set CRYPTO_SPEED_TEST_LAKE_ROOT on a disposable cluster"
    settings = Settings(lake_root=root, checkpoint_root="")
    for speed in (10, 50, 100):
        result = measure(spark, settings, fixtures_dir / "archive_trades_sample.csv", speed, 2, 200)
        print(json.dumps(result))
        assert result["sent"] == result["bronze"] == 1000
        assert result["progress_complete"]
        assert result["peak_offset_lag"] is not None
        if speed == 100:
            assert result["peak_offset_lag"] > 0


@pytest.mark.integration
def test_hot_symbol_distribution_and_prefill(spark, fixtures_dir, tmp_path):
    root = os.environ.get("CRYPTO_SPEED_TEST_LAKE_ROOT", "")
    assert root.startswith("hdfs://")
    settings = Settings(lake_root=root, checkpoint_root="")
    lines = (fixtures_dir / "archive_trades_sample.csv").read_text().splitlines()
    for symbol, n in [("BTCUSDT", 800), ("ETHUSDT", 100), ("SOLUSDT", 100)]:
        (tmp_path / f"{symbol}-sample.csv").write_text("\n".join(lines[:n]) + "\n")
    result = measure(spark, settings, tmp_path, 0, 3, 250, prefill=True)
    assert result["mode"] == "prefill"
    assert sum(result["partition_rows"]) == result["bronze"] == 1000
    assert result["hottest_share"] >= 0.8
    assert result["active_partitions"] >= 2 and result["progress_batches"] >= 4

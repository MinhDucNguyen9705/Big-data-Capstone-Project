"""C6-C8. Point CRYPTO_SPEED_TEST_KEYSPACE at a fresh, isolated speed_test_* schema."""

import json
import os

import pytest
from tests.unit.transforms.test_pipeline_transforms import T

from cryptopipe.config import Settings
from cryptopipe.jobs.stream_load import measure_candles


@pytest.mark.integration
def test_burst_to_cassandra(spark, tmp_path):
    keyspace = os.environ.get("CRYPTO_SPEED_TEST_KEYSPACE")
    if not keyspace:
        pytest.skip("Provide an empty speed_test_* keyspace via CRYPTO_SPEED_TEST_KEYSPACE")
    root = os.environ.get("CRYPTO_SPEED_TEST_LAKE_ROOT", "")
    assert root.startswith("hdfs://")
    settings = Settings(lake_root=root, checkpoint_root="", cassandra_keyspace=keyspace)
    phases = []
    for i, speed in enumerate((10, 100, 10)):
        folder = tmp_path / str(i)
        folder.mkdir()
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "ADAUSDT"):
            (folder / f"{symbol}-trades.csv").write_text(
                "".join(f"{i * 20 + j},{100 + j},1,0,{T + i * 20000 + j * 900},false,true\n" for j in range(20))
            )
        phases.append((folder, speed))
    result = measure_candles(spark, settings, phases, 3, 60, trigger_s=1, timeout=60)
    print(json.dumps(result))
    assert result["matched"] == result["expected"] == 4
    assert result["sent"] == sum(result["partition_rows"]) == 240
    assert result["active_partitions"] >= 2
    assert result["offset_drain_s"] is not None and result["p95_s"] > 0
    assert result["progress_complete"]
    assert sum(r["input_rows"] > 0 for r in result["progress"] if r["query"] == "stream_ohlcv_dedupe") >= 2
    with pytest.raises(ValueError, match="empty Cassandra"):
        measure_candles(spark, settings, phases, 3, 60)

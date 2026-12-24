from unittest.mock import Mock

import pytest

from cryptopipe.jobs import stream_load


def test_hot_partition_and_offset_accounting(monkeypatch):
    monkeypatch.setattr(stream_load, "Producer", Mock())
    producer = stream_load.IsolatedProducer(Mock(kafka_client_config=lambda: {}), "temporary")
    assert producer.distribution(3)["hottest_share"] is None
    for part, offset in [(0, 0), (0, 1), (2, 0), (0, 2)]:
        producer._delivered(None, Mock(partition=lambda p=part: p, offset=lambda o=offset: o))
    assert producer.distribution(3) == dict(
        kafka_partitions=3, active_partitions=2, partition_rows=[3, 0, 1], hottest_share=0.75
    )
    assert producer.ends == {("temporary", "0"): 3, ("temporary", "2"): 1}


@pytest.mark.parametrize(
    "args",
    [
        ["--trigger-seconds", "0"],
        ["--speeds", "nan"],
        ["--ohlcv", "--prefill"],
        ["--max-offsets-per-trigger", "-1"],
        ["--ohlcv", "--partitions", "1", "2"],
    ],
)
def test_bad_load_options_fail_before_opening_services(tmp_path, args):
    with pytest.raises(SystemExit):
        stream_load.main(["--csv", str(tmp_path), *args])

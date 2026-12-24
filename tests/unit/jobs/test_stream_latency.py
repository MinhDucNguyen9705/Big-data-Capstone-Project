import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cryptopipe import contracts
from cryptopipe.config import Settings
from cryptopipe.jobs import stream_latency
from cryptopipe.jobs.stream_latency import Candle, Progress, Reference, visibility
from cryptopipe.jobs.stream_load import measure_candles
from tests.unit.transforms.test_pipeline_transforms import T, trade


def test_visibility_uses_last_send_and_first_complete_match():
    c = Candle("BTC-USDT", T)
    c.add(json.loads(trade(trade_id="2", price=110.0)), 1)
    c.add(json.loads(trade(trade_id="1")), 2)
    row = SimpleNamespace(
        trades=1, open=100.0, close=110.0, high=110.0, low=100.0, volume=2.0, quote_volume=210.0, vwap=105.0
    )
    c.sent_at = 12.0
    c.observe(row, 12.5)
    row.trades = 2
    row.vwap = 104.0
    c.observe(row, 13.0)
    assert c.seconds is None
    row.vwap = 105.0
    c.observe(row, 14.0)
    c.observe(row, 15.0)
    summary = visibility([c, Candle("ETH-USDT", T)])
    assert summary["p95_s"] == 2 and summary["p99_s"] is None
    assert summary["matched"] == summary["timeouts"] == 1


def test_sorted_input_limit_and_recovery_guards():
    reference = Reference(2)

    def send(i):
        reference.produce(contracts.TOPIC_RAW_TRADES.name, key="BTC-USDT", value=trade(event_ts=T + i * 60000))

    for n in range(5):
        send(n)
    assert [c.ordinal for c in reference.samples()] == [4, 5]
    with pytest.raises(ValueError, match="event-time order"):
        send(0)
    with pytest.raises(ValueError, match="speed_test"):
        measure_candles(None, Settings(cassandra_keyspace="crypto"), [], 1, 20)


def test_progress_idle_duplicate_gap_missing_partition_and_metric_failure(monkeypatch):
    p = Progress(2)
    q = SimpleNamespace(id="q", isActive=True, name="stream_ohlcv_dedupe", recentProgress=[{"batchId": 0}])
    p.update(q, 0)
    assert not p.records
    monkeypatch.setattr(stream_latency.metrics, "record", Mock(side_effect=OSError))
    batch = {
        "batchId": 0,
        "numInputRows": 4,
        "durationMs": {"addBatch": 1, "triggerExecution": 2},
        "sources": [{"latestOffset": {"t": {"0": 5}}, "endOffset": {"t": {"0": 4}}}],
    }
    q.recentProgress.extend([batch, batch, batch | {"batchId": 2}])
    p.update(q, 0)
    assert len(p.records) == 2 and not p.complete
    assert p.records[0]["lag"] is None and p.records[0]["lag_by_partition"] == {"0": 1}
    assert p.consumed == {("t", "0"): 4}


def test_timeout_reports_missing_sample_when_export_is_down(monkeypatch):
    from cryptopipe.jobs.stream_latency import monitor

    sample = Candle("BTC-USDT", T)
    sample.add(json.loads(trade()), 1)
    producer = SimpleNamespace(ends={("t", "0"): 1})

    def play(phases, producer):
        sample.sent_at = 1.0
        return [], 1.0

    monkeypatch.setattr(stream_latency, "play", play)
    monkeypatch.setattr(stream_latency, "time", SimpleNamespace(monotonic=lambda: 3.0, sleep=lambda duration: None))
    monkeypatch.setattr(stream_latency.metrics.timeouts, "inc", Mock(side_effect=OSError))
    result = monitor([], producer, [], [sample], lambda candle: None, 1, 1, 1, 0.01)
    assert result["matched"] == 0 and result["timeouts"] == 1
    assert result["offset_drain_s"] is None and result["peak_offset_lag"] is None

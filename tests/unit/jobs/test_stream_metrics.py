from urllib.request import urlopen

from cryptopipe.config import Settings
from cryptopipe.jobs.stream_metrics import StreamMetrics, offset_lag


def test_lag_uses_matching_offsets_and_skips_unknown_values():
    batch = {
        "sources": [
            {
                "latestOffset": '{"raw.trades":{"0":15,"1":7,"2":0,"3":3}}',
                "endOffset": {"raw.trades": {"0": 11, "1": 7, "3": 5}},
            },
            {"latestOffset": None, "endOffset": {"raw.klines": {"0": 1}}},
            {"latestOffset": "broken", "endOffset": "{}"},
            {"latestOffset": {"logOffset": 5}, "endOffset": {"logOffset": 4}},
        ]
    }
    assert offset_lag(batch) == {("raw.trades", "0"): 4, ("raw.trades", "1"): 0}


def test_live_endpoint_reject_counters_and_stale_partition_cleanup():
    exporter = StreamMetrics()
    with exporter.serve(Settings(metrics_port=0), True) as server:

        def scrape():
            with urlopen(f"http://127.0.0.1:{server.server_port}/metrics", timeout=5) as data:
                return data.read().decode()

        exporter.record(
            "bronze",
            {
                "sources": [{"latestOffset": {"raw.trades": {"2": 11}}, "endOffset": {"raw.trades": {"2": 7}}}],
                "durationMs": {"triggerExecution": 250},
                "stateOperators": [{"memoryUsedBytes": 24}, {"memoryUsedBytes": 32}],
            },
        )
        exporter.record("quarantine", {"observedMetrics": {"rejects": {"malformed": 3}}})
        data = scrape()
        assert 'crypto_stream_offset_lag{partition="2",query="bronze",topic="raw.trades"} 4.0' in data
        assert 'crypto_stream_state_bytes{query="bronze"} 56.0' in data
        assert 'crypto_stream_batch_duration_seconds{query="bronze"} 0.25' in data
        assert 'crypto_stream_batch_rejects{query="quarantine",reason="malformed"} 3.0' in data
        exporter.record("bronze", {"sources": []})
        exporter.record("quarantine", {"observedMetrics": {"rejects": {"malformed": 0}}})
        data = scrape()
        assert "crypto_stream_offset_lag{" not in data
        assert 'crypto_stream_batch_rejects{query="quarantine",reason="malformed"} 0.0' in data
        assert 'crypto_stream_rejects_total{query="quarantine",reason="malformed"} 3.0' in data


def test_progress_polling_counts_each_committed_batch_once(monkeypatch):
    from unittest.mock import Mock

    from cryptopipe.jobs import streaming

    exporter = StreamMetrics()
    monkeypatch.setattr(streaming, "metrics", exporter)
    idle = {"batchId": 1, "numInputRows": 0, "durationMs": {}}
    data = {"batchId": 1, "numInputRows": 3, "observedMetrics": {"rejects": {"malformed": 2}}}
    query = Mock(isActive=False, recentProgress=[idle, data, data])
    query.name = "quarantine"
    query.exception.return_value = None
    streaming.wait_queries([query])
    assert (
        exporter.registry.get_sample_value(
            "crypto_stream_rejects_total", {"query": "quarantine", "reason": "malformed"}
        )
        == 2
    )

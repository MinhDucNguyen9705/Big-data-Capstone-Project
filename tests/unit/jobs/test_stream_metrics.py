from unittest.mock import Mock
from urllib.request import urlopen

from cryptopipe.config import Settings
from cryptopipe.jobs import streaming
from cryptopipe.jobs.stream_metrics import StreamMetrics, offset_lag
from cryptopipe.serving import telemetry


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
        assert 'crypto_stream_partition_offset_lag{partition="2",query="bronze",topic="raw.trades"} 4.0' in data
        assert 'crypto_stream_state_bytes{query="bronze"} 56.0' in data
        assert 'crypto_stream_batch_duration_seconds{query="bronze"} 0.25' in data
        assert 'crypto_stream_batch_rejects{query="quarantine",reason="malformed"} 3.0' in data
        exporter.record("bronze", {"sources": []})
        exporter.record("quarantine", {"observedMetrics": {"rejects": {"malformed": 0}}})
        data = scrape()
        assert "crypto_stream_partition_offset_lag{" not in data
        assert 'crypto_stream_batch_rejects{query="quarantine",reason="malformed"} 0.0' in data
        assert 'crypto_stream_rejects_total{query="quarantine",reason="malformed"} 3.0' in data


def test_driver_exposes_serving_totals_and_partition_lag_on_one_port(monkeypatch):
    second_server = Mock(side_effect=AssertionError("only the driver should bind the metrics port"))
    monkeypatch.setattr(telemetry, "start_http_server", second_server)
    source = {"latestOffset": {"t": {"0": 10, "1": 8}}, "endOffset": {"t": {"0": 9, "1": 5}}}
    batch = {"batchId": 0, "numInputRows": 3, "sources": [source], "durationMs": {"triggerExecution": 750}}
    query = Mock(isActive=False, recentProgress=[batch])
    query.name = "merged_driver"
    query.exception.return_value = None
    with streaming.metrics.serve(Settings(metrics_port=0), True) as server:
        streaming.wait_queries([query])
        with urlopen(f"http://127.0.0.1:{server.server_port}/metrics", timeout=5) as response:
            data = response.read().decode()
    second_server.assert_not_called()
    assert 'crypto_stream_offset_lag{query="merged_driver"} 4.0' in data
    assert 'crypto_stream_lag_available{query="merged_driver"} 1.0' in data
    assert 'crypto_stream_trigger_duration_seconds{query="merged_driver"} 0.75' in data
    assert 'crypto_stream_partition_offset_lag{partition="1",query="merged_driver",topic="t"} 3.0' in data


def test_metrics_outage_does_not_stop_the_driver(monkeypatch, caplog):
    from cryptopipe.jobs import stream_metrics

    monkeypatch.setattr(stream_metrics, "start_http_server", Mock(side_effect=OSError("port in use")))
    with streaming.metrics.serve(Settings(), True) as server:
        assert server is None
        query = Mock(isActive=False, recentProgress=[{"batchId": 0, "numInputRows": 2}])
        query.name = "metrics_outage"
        query.exception.return_value = None
        monkeypatch.setattr(streaming.metrics, "record", Mock(side_effect=RuntimeError("offline")))
        streaming.wait_queries([query])
    assert "stream_metrics_bind_failed" in caplog.text
    assert "stream_metrics_failed" in caplog.text


def test_progress_polling_counts_each_committed_batch_once(monkeypatch):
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


def test_idle_start_seeds_no_input_alert_without_consuming_the_batch_id(monkeypatch):
    publish = Mock(wraps=telemetry.publish_progress)
    monkeypatch.setattr(telemetry, "publish_progress", publish)
    idle = {"batchId": 0, "numInputRows": 0}
    query = Mock(isActive=False, recentProgress=[idle, idle])
    query.name = "idle_start"
    query.exception.return_value = None
    streaming.wait_queries([query])
    publish.assert_called_once_with("idle_start", idle, serve=False)
    assert telemetry.REGISTRY.get_sample_value("crypto_stream_last_input_timestamp_seconds", {"query": query.name})

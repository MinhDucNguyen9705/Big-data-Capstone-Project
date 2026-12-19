import json

import pytest

from cryptopipe.serving import telemetry as t


def test_offsets_are_per_partition_and_missing_offsets_are_unknown():
    source = {
        "description": "KafkaV2",
        "latestOffset": json.dumps({"raw.trades": {"0": 15, "1": 9}}),
        "endOffset": {"raw.trades": {"0": 10, "1": 8}},
    }
    assert t.offset_lag([source]) == 6
    source["endOffset"]["raw.trades"].pop("1")
    assert t.offset_lag([source]) is None
    assert t.offset_lag([{"description": "FileStreamSource"}]) is None


def test_unknown_lag_removes_old_gauge_and_empty_batches_do_not_refresh_input_time(monkeypatch):
    import time

    monkeypatch.setattr(time, "time", lambda: 100.0)
    batch = {
        "numInputRows": 1,
        "sources": [{"description": "Kafka", "latestOffset": {"t": {"0": 10}}, "endOffset": {"t": {"0": 7}}}],
    }
    t.publish_progress("test_query", batch, serve=False)
    assert t.LAG.labels("test_query")._value.get() == 3
    monkeypatch.setattr(time, "time", lambda: 200.0)
    t.publish_progress("test_query", {"numInputRows": 0, "sources": []}, serve=False)
    assert t.KNOWN.labels("test_query")._value.get() == 0
    assert t.LAST_INPUT.labels("test_query")._value.get() == 100
    assert not any(s.labels.get("query") == "test_query" for m in t.LAG.collect() for s in m.samples)


def test_batch_metrics_outage_does_not_break_data_job(monkeypatch, caplog):
    monkeypatch.setenv("PROMETHEUS_PUSHGATEWAY_URL", "http://unreachable")

    def fail(*args, **kwargs):
        raise OSError("offline")

    monkeypatch.setattr(t, "pushadd_to_gateway", fail)
    t.push_batch_metrics("batch_stats", 3, success=False)
    assert "batch_metrics_push_failed" in caplog.text


@pytest.mark.parametrize("sources", [[], [{"description": "Kafka", "latestOffset": None}]])
def test_unavailable_progress_does_not_invent_zero(sources):
    assert t.offset_lag(sources) is None


@pytest.mark.parametrize(
    ("latest", "end"),
    [
        ("invalid", {}),
        ({"t": {"0": 2}}, {"t": {"0": 3}}),
        ({"t": []}, {"t": {}}),
        ({"t": {"0": 2}}, {"other": {"0": 1}}),
    ],
)
def test_invalid_offset_snapshots_are_unknown(latest, end):
    assert t.offset_lag([{"description": "Kafka", "latestOffset": latest, "endOffset": end}]) is None

# Owner: C | C4
"""Prometheus metrics from committed Spark progress, independent of Kafka consumer groups."""

import json
import logging
from contextlib import contextmanager

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

from cryptopipe.config import Settings
from cryptopipe.serving import telemetry

LOG = logging.getLogger(__name__)


def _offsets(raw) -> dict[tuple[str, str], int]:
    """Spark exposes offsets as either a JSON object or an encoded JSON string."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    if not isinstance(raw, dict):
        return {}
    return {
        (topic, str(p)): offset
        for topic, partitions in raw.items()
        if isinstance(partitions, dict)
        for p, offset in partitions.items()
        if isinstance(offset, int) and offset >= 0
    }


def end_offsets(progress: dict) -> dict[tuple[str, str], int]:
    return {
        key: value for source in progress.get("sources", []) for key, value in _offsets(source.get("endOffset")).items()
    }


def offset_lag(progress: dict) -> dict[tuple[str, str], int]:
    """Both offsets are exclusive. Missing observations must not look like zero lag."""
    result = {}
    for source in progress.get("sources", []):
        latest = _offsets(source.get("latestOffset"))
        end = _offsets(source.get("endOffset"))
        for key in latest.keys() & end.keys():
            if latest[key] >= end[key]:
                result[key] = latest[key] - end[key]
    return result


class StreamMetrics:
    def __init__(self, registry: CollectorRegistry | None = None):
        self.registry = registry if registry is not None else CollectorRegistry()
        self.visibility = Histogram(
            "crypto_stream_candle_visibility_seconds",
            "Last replay send to first observed complete sampled candle",
            buckets=(0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300),
            registry=self.registry,
        )
        self.timeouts = Counter("crypto_stream_candle_timeouts", "Unmatched samples at timeout", registry=self.registry)
        self.lag = Gauge(
            "crypto_stream_partition_offset_lag",
            "Latest minus processed Kafka offset",
            ["query", "topic", "partition"],
            registry=self.registry,
        )
        self.rejects = Gauge(
            "crypto_stream_batch_rejects",
            "Rejected rows in the latest batch",
            ["query", "reason"],
            registry=self.registry,
        )
        self.total = Counter(
            "crypto_stream_rejects",
            "Rejected rows observed since driver startup",
            ["query", "reason"],
            registry=self.registry,
        )
        self.memory = Gauge(
            "crypto_stream_state_bytes", "Memory used by state operators", ["query"], registry=self.registry
        )
        self.duration = Gauge(
            "crypto_stream_batch_duration_seconds", "Last completed Spark trigger", ["query"], registry=self.registry
        )
        self._partitions: dict[str, set[tuple[str, str]]] = {}

    def record(self, query: str, batch: dict):
        current = offset_lag(batch)
        for topic, part in self._partitions.get(query, set()) - current.keys():
            self.lag.remove(query, topic, part)
        for (topic, part), value in current.items():
            self.lag.labels(query, topic, part).set(value)
        self._partitions[query] = set(current)
        for reason, n in batch.get("observedMetrics", {}).get("rejects", {}).items():
            self.rejects.labels(query, reason).set(n)
            self.total.labels(query, reason).inc(n)
        duration = batch.get("durationMs", {}).get("triggerExecution")
        if duration is not None:
            self.duration.labels(query).set(duration / 1000)
        self.memory.labels(query).set(sum(s.get("memoryUsedBytes", 0) for s in batch.get("stateOperators", [])))

    @contextmanager
    def serve(self, settings: Settings, enabled: bool):
        if not enabled:
            yield None
            return
        try:
            server, thread = start_http_server(settings.metrics_port, registry=self.registry)
        except OSError:
            LOG.warning("stream_metrics_bind_failed", exc_info=True)
            yield None
            return
        try:
            yield server
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


# E owns crypto_stream_offset_lag{query} and the alert rules that consume it.
metrics = StreamMetrics(telemetry.REGISTRY)

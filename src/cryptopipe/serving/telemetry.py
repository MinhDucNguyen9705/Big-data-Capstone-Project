# Owner: E | Task: E2/E4; called from C's existing progress loop.
"""Prometheus stream metrics. Missing latest Kafka offsets mean unknown lag, never zero."""

from __future__ import annotations

import contextlib
import json
import logging
import os

from prometheus_client import CollectorRegistry, Gauge, pushadd_to_gateway, start_http_server

LOG = logging.getLogger(__name__)
REGISTRY = CollectorRegistry()
LAG = Gauge("crypto_stream_offset_lag", "Available minus processed offsets", ["query"], registry=REGISTRY)
KNOWN = Gauge("crypto_stream_lag_available", "Whether latest offsets are present", ["query"], registry=REGISTRY)
LAST_INPUT = Gauge("crypto_stream_last_input_timestamp_seconds", "Last nonempty batch", ["query"], registry=REGISTRY)
DURATION = Gauge("crypto_stream_trigger_duration_seconds", "Latest trigger wall time", ["query"], registry=REGISTRY)
_SERVER = None
_SEEN: set[str] = set()


def offset_lag(sources: list[dict]) -> int | None:
    total = 0
    kafka = [s for s in sources if "Kafka" in s.get("description", "") or "latestOffset" in s]
    if not kafka:
        return None
    for source in kafka:
        latest, end = source.get("latestOffset"), source.get("endOffset")
        if latest is None or end is None:
            return None
        try:
            latest = json.loads(latest) if isinstance(latest, str) else latest
            end = json.loads(end) if isinstance(end, str) else end
        except (TypeError, ValueError):
            return None
        if not isinstance(latest, dict) or not isinstance(end, dict) or set(latest) != set(end):
            return None
        for topic, partitions in latest.items():
            if (
                not isinstance(partitions, dict)
                or not isinstance(end[topic], dict)
                or set(partitions) != set(end[topic])
            ):
                return None
            for part, offset in partitions.items():
                processed = end.get(topic, {}).get(part)
                if not isinstance(offset, int) or not isinstance(processed, int) or not 0 <= processed <= offset:
                    return None
                total += offset - processed
    return total


def publish_progress(query: str, batch: dict, *, serve: bool = True) -> None:
    global _SERVER
    import time

    if serve and _SERVER is None:
        _SERVER = start_http_server(8000, registry=REGISTRY)
    lag = offset_lag(batch.get("sources", []))
    KNOWN.labels(query).set(int(lag is not None))
    if lag is not None:
        LAG.labels(query).set(lag)
    else:
        with contextlib.suppress(KeyError):
            LAG.remove(query)
    if query not in _SEEN or batch.get("numInputRows", 0):
        LAST_INPUT.labels(query).set(time.time())
        _SEEN.add(query)
    DURATION.labels(query).set(batch.get("durationMs", {}).get("triggerExecution", 0) / 1000)


def push_batch_metrics(job: str, seconds: float, success: bool = True) -> None:
    """Optional Pushgateway for short-lived jobs. Metrics outages must not fail a completed data write."""
    gateway = os.environ.get("PROMETHEUS_PUSHGATEWAY_URL")
    if not gateway:
        return
    registry = CollectorRegistry()
    Gauge("crypto_batch_success", "Whether latest batch completed with data", registry=registry).set(int(success))
    Gauge("crypto_batch_duration_seconds", "Latest batch duration", registry=registry).set(seconds)
    Gauge("crypto_batch_expected_interval_seconds", "Scheduled daily interval", registry=registry).set(86400)
    try:
        pushadd_to_gateway(gateway, job=job, registry=registry, timeout=5)
    except Exception:
        LOG.warning("batch_metrics_push_failed", exc_info=True)

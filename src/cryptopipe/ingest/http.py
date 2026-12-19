# Owner: B (Ingestion) | Task: B5
"""Resilient REST calls for the pollers and the Binance gap backfill: retries that honour HTTP 429 / 418
`Retry-After`, exponential backoff with jitter, a circuit breaker per upstream API, and Prometheus metrics.

    data = get_json(COINGECKO_URL, params, source="coingecko", breaker=COINGECKO_BREAKER)

Retried: 429 (rate limited), 418 (Binance IP ban, also with Retry-After), 5xx and transport errors (timeouts,
connection resets). Not retried: other 4xx (a bad request will not get better) and they do not count against the
breaker. After `failure_threshold` failed calls in a row the breaker opens: calls fail fast with CircuitOpenError for
`reset_timeout_s`, then one trial call is let through (half-open) and its result closes or reopens the breaker.

Short-lived CronJob pollers end with `log_summary()` (one `http_summary` JSON log line, plus a Pushgateway push
when PROMETHEUS_PUSHGATEWAY_URL is set), since Prometheus cannot scrape a process that already exited.
"""

from __future__ import annotations

import asyncio
import os
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from prometheus_client import REGISTRY, Counter, Gauge

from cryptopipe.common.logging import get_logger

log = get_logger(__name__)

HTTP_REQUESTS = Counter("crypto_ingest_http_requests", "REST calls by outcome (one per attempt)", ["source", "outcome"])
HTTP_RETRIES = Counter("crypto_ingest_http_retries", "REST attempts that were retried", ["source"])
HTTP_RETRY_WAIT = Counter("crypto_ingest_http_retry_wait_seconds", "Seconds slept before retries", ["source"])
CIRCUIT_STATE = Gauge(
    "crypto_ingest_circuit_state", "Circuit breaker state: 0 closed, 1 half-open, 2 open", ["breaker"]
)
CIRCUIT_OPENED = Counter("crypto_ingest_circuit_opened", "Times a circuit breaker opened", ["breaker"])

RETRY_STATUS = {418, 429}  # plus every 5xx


class CircuitOpenError(RuntimeError):
    """The breaker is open: the call was not made."""


class RetriesExhaustedError(RuntimeError):
    """Every attempt failed with a retryable error."""


# ---------------------------------------------------------------------------------------------------------
# Circuit breaker

CLOSED, HALF_OPEN, OPEN = "closed", "half_open", "open"
_STATE_VALUE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 3,
        reset_timeout_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self._clock = clock
        self._lock = threading.Lock()
        self._failures = 0
        self._opened_at = 0.0
        self._state = CLOSED
        CIRCUIT_STATE.labels(name).set(0)

    @property
    def state(self) -> str:
        with self._lock:
            return self._current()

    def _current(self) -> str:
        if self._state == OPEN and self._clock() - self._opened_at >= self.reset_timeout_s:
            self._set(HALF_OPEN)
        return self._state

    def _set(self, state: str) -> None:
        if state != self._state:
            log.info("circuit_state", extra={"breaker": self.name, "from": self._state, "to": state})
        self._state = state
        CIRCUIT_STATE.labels(self.name).set(_STATE_VALUE[state])

    def before_call(self) -> None:
        """Raise CircuitOpenError while open; otherwise let the call through (one trial when half-open)."""
        with self._lock:
            if self._current() == OPEN:
                remaining = self.reset_timeout_s - (self._clock() - self._opened_at)
                raise CircuitOpenError(f"circuit {self.name!r} is open for another {remaining:.0f} s")

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._set(CLOSED)

    def record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            if self._current() == HALF_OPEN or self._failures >= self.failure_threshold:
                self._opened_at = self._clock()
                if self._state != OPEN:
                    CIRCUIT_OPENED.labels(self.name).inc()
                self._set(OPEN)


# ---------------------------------------------------------------------------------------------------------
# Retry policy


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 4
    backoff_base_s: float = 1.0
    backoff_max_s: float = 60.0
    max_retry_after_s: float = 120.0  # never sleep longer than this, whatever Retry-After says

    def backoff(self, attempt: int, rng: Callable[[], float] = random.random) -> float:
        """Exponential backoff with jitter for retry number `attempt` (1-based): base * 2^(n-1) * [1, 1.5)."""
        delay = min(self.backoff_base_s * 2 ** (attempt - 1), self.backoff_max_s)
        return min(delay * (1 + rng() / 2), self.backoff_max_s)


DEFAULT_POLICY = RetryPolicy()


def retry_after_seconds(response: httpx.Response, now: Callable[[], float] = time.time) -> float | None:
    """`Retry-After` as seconds: either delta-seconds or an HTTP date. None when absent or unparsable."""
    value = response.headers.get("Retry-After")
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        return max(parsedate_to_datetime(value).timestamp() - now(), 0.0)
    except (TypeError, ValueError):
        return None


def _outcome(response: httpx.Response) -> str:
    code = response.status_code
    if code < 400:
        return "ok"
    if code in RETRY_STATUS:
        return "rate_limited"
    if code >= 500:
        return "server_error"
    return "client_error"


@dataclass
class _Attempt:
    """What to do after one attempt: return the data, raise, or sleep `wait` seconds and retry."""

    data: Any = None
    error: Exception | None = None
    wait: float | None = None


def _judge(
    source: str,
    breaker: CircuitBreaker | None,
    policy: RetryPolicy,
    attempt: int,
    response: httpx.Response | None,
    exc: Exception | None,
) -> _Attempt:
    if exc is not None:  # transport error: timeout, connection refused/reset, DNS
        HTTP_REQUESTS.labels(source, "transport_error").inc()
        failure: Exception = exc
        wait = policy.backoff(attempt)
    else:
        assert response is not None
        outcome = _outcome(response)
        HTTP_REQUESTS.labels(source, outcome).inc()
        if outcome == "ok":
            if breaker:
                breaker.record_success()
            return _Attempt(data=response.json())
        if outcome == "client_error":  # our request is wrong: no retry, not the upstream's fault
            return _Attempt(error=httpx.HTTPStatusError(f"{response.status_code} from {response.url}",
                                                        request=response.request, response=response))  # fmt: skip
        failure = httpx.HTTPStatusError(
            f"{response.status_code} from {response.url}", request=response.request, response=response
        )
        hinted = retry_after_seconds(response)
        wait = min(hinted, policy.max_retry_after_s) if hinted is not None else policy.backoff(attempt)
    if breaker:
        breaker.record_failure()
    if attempt >= policy.max_attempts:
        return _Attempt(error=RetriesExhaustedError(f"{source}: {attempt} attempts failed, last: {failure}"))
    if breaker and breaker.state == OPEN:
        return _Attempt(error=CircuitOpenError(f"{source}: circuit {breaker.name!r} opened after: {failure}"))
    HTTP_RETRIES.labels(source).inc()
    HTTP_RETRY_WAIT.labels(source).inc(wait)
    log.warning("http_retry", extra={"source": source, "attempt": attempt, "wait_s": round(wait, 2),
                                     "error": str(failure)[:300]})  # fmt: skip
    return _Attempt(wait=wait)


def _circuit_check(source: str, breaker: CircuitBreaker | None) -> None:
    if breaker is None:
        return
    try:
        breaker.before_call()
    except CircuitOpenError:
        HTTP_REQUESTS.labels(source, "circuit_open").inc()
        raise


def get_json(
    url: str,
    params: dict[str, Any] | None = None,
    *,
    source: str,
    breaker: CircuitBreaker | None = None,
    policy: RetryPolicy = DEFAULT_POLICY,
    client: httpx.Client | None = None,
    timeout: float = 20.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Any:
    """GET `url` and return the decoded JSON, retrying and tripping `breaker` as described in the module doc."""
    own = client is None
    client = client or httpx.Client(timeout=timeout)
    try:
        for attempt in range(1, policy.max_attempts + 1):
            _circuit_check(source, breaker)
            response, exc = None, None
            try:
                response = client.get(url, params=params)
            except httpx.TransportError as e:
                exc = e
            step = _judge(source, breaker, policy, attempt, response, exc)
            if step.error is not None:
                raise step.error
            if step.wait is None:
                return step.data
            sleep(step.wait)
        raise AssertionError("unreachable")
    finally:
        if own:
            client.close()


async def aget_json(
    client: httpx.AsyncClient,
    url: str,
    params: dict[str, Any] | None = None,
    *,
    source: str,
    breaker: CircuitBreaker | None = None,
    policy: RetryPolicy = DEFAULT_POLICY,
    sleep: Callable[[float], Any] = asyncio.sleep,
) -> Any:
    """Async twin of get_json (the WebSocket producers' event loop must not block on time.sleep)."""
    for attempt in range(1, policy.max_attempts + 1):
        _circuit_check(source, breaker)
        response, exc = None, None
        try:
            response = await client.get(url, params=params)
        except httpx.TransportError as e:
            exc = e
        step = _judge(source, breaker, policy, attempt, response, exc)
        if step.error is not None:
            raise step.error
        if step.wait is None:
            return step.data
        await sleep(step.wait)
    raise AssertionError("unreachable")


# ---------------------------------------------------------------------------------------------------------
# Summary for short-lived pollers

_METRIC_NAMES = ("crypto_ingest_http_requests", "crypto_ingest_http_retries", "crypto_ingest_http_retry_wait_seconds",
                 "crypto_ingest_circuit_opened")  # fmt: skip


def http_counters(source: str) -> dict[str, float]:
    """Current counter values of `source` (and its breaker), e.g. {"requests{outcome=ok}": 1.0, "retries": 2.0}."""
    out: dict[str, float] = {}
    for metric in REGISTRY.collect():
        if metric.name not in _METRIC_NAMES:
            continue
        for s in metric.samples:
            if not s.name.endswith("_total") or source not in (s.labels.get("source"), s.labels.get("breaker")):
                continue
            short = metric.name.removeprefix("crypto_ingest_http_").removeprefix("crypto_ingest_")
            extra = ",".join(f"{k}={v}" for k, v in s.labels.items() if k not in ("source", "breaker"))
            out[f"{short}{{{extra}}}" if extra else short] = s.value
    return out


def log_summary(source: str) -> dict[str, float]:
    """One `http_summary` log line for this run; push to a Pushgateway when PROMETHEUS_PUSHGATEWAY_URL is set."""
    counters = http_counters(source)
    log.info("http_summary", extra={"source": source, **counters})
    gateway = os.environ.get("PROMETHEUS_PUSHGATEWAY_URL")
    if gateway:
        from prometheus_client import push_to_gateway

        try:
            push_to_gateway(gateway, job=f"crypto-poller-{source}", registry=REGISTRY)
        except Exception as e:  # noqa: BLE001  (metrics must never fail the poll)
            log.warning("pushgateway_failed", extra={"source": source, "error": str(e)[:300]})
    return counters

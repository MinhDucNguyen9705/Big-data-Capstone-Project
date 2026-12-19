# Owner: B | Task: B5. Retries, Retry-After and the circuit breaker, with httpx.MockTransport and a fake clock.
import asyncio
import json

import httpx
import pytest

from cryptopipe.ingest import binance_ws, coingecko, fear_greed, http


class Clock:
    def __init__(self):
        self.t = 1000.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.t += s

    async def asleep(self, s: float) -> None:
        self.sleep(s)


def scripted(*responses):
    """MockTransport answering with the given responses in order (an Exception instance is raised)."""
    calls = []
    queue = list(responses)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    return httpx.MockTransport(handler), calls


def ok(payload=None):
    return httpx.Response(200, json=payload if payload is not None else {"ok": True})


def counter(source, outcome):
    return http.HTTP_REQUESTS.labels(source, outcome)._value.get()


def test_429_waits_retry_after_then_succeeds():
    clock = Clock()
    transport, calls = scripted(httpx.Response(429, headers={"Retry-After": "7"}), ok([1, 2]))
    before = counter("t429", "rate_limited")
    with httpx.Client(transport=transport) as client:
        data = http.get_json("https://api.test/x", source="t429", client=client, sleep=clock.sleep)
    assert data == [1, 2] and len(calls) == 2
    assert clock.slept == [7.0]
    assert counter("t429", "rate_limited") == before + 1
    assert http.HTTP_RETRIES.labels("t429")._value.get() >= 1


def test_retry_after_http_date_and_cap():
    resp = httpx.Response(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:30 GMT"})
    now = 1792567700.0  # 10 s before that date
    assert http.retry_after_seconds(resp, now=lambda: now) == pytest.approx(10.0)
    assert http.retry_after_seconds(httpx.Response(429)) is None
    assert http.retry_after_seconds(httpx.Response(429, headers={"Retry-After": "soon"})) is None
    clock = Clock()
    transport, _ = scripted(httpx.Response(418, headers={"Retry-After": "3600"}), ok())
    with httpx.Client(transport=transport) as client:
        http.get_json("https://api.test/x", source="tcap", client=client, sleep=clock.sleep)
    assert clock.slept == [http.DEFAULT_POLICY.max_retry_after_s]  # a Binance ban is not slept out in one go


def test_5xx_and_timeouts_back_off_exponentially_then_give_up():
    clock = Clock()
    policy = http.RetryPolicy(max_attempts=3, backoff_base_s=1, backoff_max_s=60)
    transport, calls = scripted(httpx.Response(503), httpx.ConnectTimeout("slow"), httpx.Response(500))
    with httpx.Client(transport=transport) as client, pytest.raises(http.RetriesExhaustedError, match="3 attempts"):
        http.get_json("https://api.test/x", source="t5xx", client=client, policy=policy, sleep=clock.sleep)
    assert len(calls) == 3
    assert 1 <= clock.slept[0] < 1.5 and 2 <= clock.slept[1] < 3  # base * 2^(n-1) with up to +50 % jitter
    assert counter("t5xx", "transport_error") >= 1


def test_client_errors_are_not_retried_and_do_not_trip_the_breaker():
    breaker = http.CircuitBreaker("t400", failure_threshold=1)
    transport, calls = scripted(httpx.Response(400, json={"error": "bad symbol"}))
    with httpx.Client(transport=transport) as client, pytest.raises(httpx.HTTPStatusError):
        http.get_json("https://api.test/x", source="t400", client=client, breaker=breaker, sleep=lambda s: None)
    assert len(calls) == 1 and breaker.state == http.CLOSED


def test_breaker_opens_fails_fast_half_opens_and_closes():
    clock = Clock()
    breaker = http.CircuitBreaker("tcb", failure_threshold=2, reset_timeout_s=30, clock=clock)
    opened_before = http.CIRCUIT_OPENED.labels("tcb")._value.get()
    transport, calls = scripted(httpx.Response(503), httpx.Response(503), ok({"v": 1}), ok({"v": 2}))
    policy = http.RetryPolicy(max_attempts=5)
    with httpx.Client(transport=transport) as client:
        kw = dict(source="tcb", client=client, breaker=breaker, policy=policy, sleep=clock.sleep)
        with pytest.raises(http.CircuitOpenError, match="opened after"):
            http.get_json("https://api.test/x", **kw)  # 2 failures -> open, no 3rd attempt
        assert len(calls) == 2 and breaker.state == http.OPEN
        assert http.CIRCUIT_STATE.labels("tcb")._value.get() == 2
        with pytest.raises(http.CircuitOpenError, match="is open"):
            http.get_json("https://api.test/x", **kw)  # fails fast: no request made
        assert len(calls) == 2
        clock.t += 31
        assert breaker.state == http.HALF_OPEN
        assert http.get_json("https://api.test/x", **kw) == {"v": 1}  # the trial call succeeds -> closed
        assert breaker.state == http.CLOSED and http.CIRCUIT_STATE.labels("tcb")._value.get() == 0
    assert http.CIRCUIT_OPENED.labels("tcb")._value.get() == opened_before + 1


def test_half_open_failure_reopens_immediately():
    clock = Clock()
    breaker = http.CircuitBreaker("thalf", failure_threshold=3, reset_timeout_s=10, clock=clock)
    for _ in range(3):
        breaker.record_failure()
    clock.t += 11
    assert breaker.state == http.HALF_OPEN
    breaker.record_failure()  # one failure is enough in half-open
    assert breaker.state == http.OPEN


def test_async_backfill_stops_when_the_breaker_opens(monkeypatch):
    """Binance answers 429 to everything: the backfill gives up after the breaker opens, without calling the API
    for the remaining symbols."""
    clock = Clock()
    calls = []

    def handler(request):
        calls.append(request.url.params["symbol"])
        return httpx.Response(429, headers={"Retry-After": "1"})

    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        binance_ws.httpx, "AsyncClient", lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw)
    )
    monkeypatch.setattr(binance_ws, "REST_BREAKER", http.CircuitBreaker("tbf", failure_threshold=3, clock=clock))
    original = http.aget_json

    async def fake_sleep_aget(*a, **kw):
        return await original(*a, **{**kw, "sleep": clock.asleep})

    monkeypatch.setattr(binance_ws.http, "aget_json", fake_sleep_aget)
    last_ids = {"BTCUSDT": 1, "ETHUSDT": 1, "SOLUSDT": 1}
    asyncio.run(binance_ws._backfill(last_ids, producer=None))
    assert calls == ["BTCUSDT"] * 3  # opened on the 3rd failure; ETH and SOL never called
    assert last_ids == {"BTCUSDT": 1, "ETHUSDT": 1, "SOLUSDT": 1}


def test_pollers_use_the_resilient_client(monkeypatch, fixtures_dir, capsys):
    markets = json.loads((fixtures_dir / "coingecko_markets.json").read_text())
    seen = []

    def fake_get_json(url, params=None, **kw):
        seen.append((url, kw["source"], kw["breaker"].name))
        return markets if "coingecko" in url else json.loads((fixtures_dir / "fear_greed.json").read_text())

    monkeypatch.setattr(http, "get_json", fake_get_json)
    assert coingecko.run_once(None) > 0
    assert fear_greed.run_once(None) > 0
    assert [(s, b) for _, s, b in seen] == [("coingecko", "coingecko"), ("fear_greed", "fear_greed")]


def test_summary_lists_this_sources_counters(monkeypatch):
    transport, _ = scripted(httpx.Response(429, headers={"Retry-After": "0"}), ok())
    with httpx.Client(transport=transport) as client:
        http.get_json("https://api.test/x", source="tsum", client=client, sleep=lambda s: None)
    pushed = []
    monkeypatch.setenv("PROMETHEUS_PUSHGATEWAY_URL", "http://pushgateway:9091")
    monkeypatch.setattr("prometheus_client.push_to_gateway", lambda gw, job, registry: pushed.append((gw, job)))
    out = http.log_summary("tsum")
    assert out["requests{outcome=rate_limited}"] == 1 and out["requests{outcome=ok}"] == 1
    assert out["retries"] == 1
    assert pushed == [("http://pushgateway:9091", "crypto-poller-tsum")]

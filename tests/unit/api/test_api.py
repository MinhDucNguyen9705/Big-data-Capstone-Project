"""The web API against fake stores: what it returns, how it joins history with today, and that Redis is optional."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402
from redis.exceptions import ConnectionError as RedisConnectionError  # noqa: E402

from cryptopipe.api import whales  # noqa: E402
from cryptopipe.api.app import create_app, cutover  # noqa: E402
from cryptopipe.api.cache import Cache  # noqa: E402
from cryptopipe.api.candles import activity, pace, roll_up  # noqa: E402
from cryptopipe.api.live import Broadcaster  # noqa: E402
from cryptopipe.api.publisher import Newest  # noqa: E402

NOW = datetime(2026, 12, 25, 12, 30, tzinfo=UTC)
MIDNIGHT = int(datetime(2026, 12, 25, tzinfo=UTC).timestamp())


def bar(t: int, price: float = 100.0) -> dict:
    return {"t": t, "o": price, "h": price + 1, "l": price - 1, "c": price, "v": 1.0, "q": price, "n": 2}


CUT = (MIDNIGHT + 12 * 3600) * 1000


def large(trade_id: str, ts: int, usd: float, side: str = "buy", symbol: str = "BTC-USDT") -> dict:
    trade = {"exchange": "binance", "symbol": symbol, "trade_id": trade_id, "side": side}
    return whales.as_whale({**trade, "price": 100.0, "qty": usd / 100, "event_ts": ts})


class FakeRedis:
    """Dict with the two calls the cache uses; `down` makes both fail."""

    def __init__(self, down: bool = False):
        self.data, self.down, self.calls = {}, down, 0

    async def get(self, key):
        self._check()
        return self.data.get(key)

    async def set(self, key, value, px):
        self._check()
        assert px > 0
        self.data[key] = value

    async def lrange(self, key, start, end):
        self._check()
        return self.data.get(key, [])

    async def ping(self):
        self._check()
        return True

    async def aclose(self):
        pass

    def _check(self):
        self.calls += 1
        if self.down:
            raise RedisConnectionError("down")

    def pubsub(self, **_):
        raise RedisConnectionError("down")


class Speed:
    def __init__(self):
        self.calls, self.down = [], False

    def _call(self, name):
        self.calls.append(name)
        if self.down:
            raise ConnectionError("cassandra is down")

    def latest_prices(self, symbols):
        self._call("latest_prices")
        return [{"symbol": "BTC-USDT", "exchange": "binance", "price": 110.0, "ts": MIDNIGHT * 1000}]

    def minutes(self, symbols, start, end, exchange):
        self._call("minutes")
        assert exchange in ("binance", "coinbase")
        bars = [bar(t) for t in range(MIDNIGHT, MIDNIGHT + 7200, 60) if start.timestamp() <= t < end.timestamp()]
        return {s: bars if s == "BTC-USDT" else [] for s in symbols}

    def alerts(self, symbols, days, limit):
        self._call("alerts")
        return [{"symbol": s} for s in symbols][:limit]

    def movers(self, board):
        self._call("movers")
        return []


class Batch:
    def __init__(self):
        self.calls, self.down = [], False

    def candles(self, symbol, interval, end, limit):
        self.calls.append((symbol, interval, end, limit))
        if self.down:
            raise TimeoutError("trino is down")
        # Includes a bar of the live day on purpose: it must not survive the join.
        return [bar(int(end.timestamp()) + 3600 * n, 50.0) for n in range(-3, 1)]

    def whales(self, symbol, since, min_usd, limit):
        if self.down:
            raise TimeoutError("trino is down")
        old = large("old", CUT - 1, 3e5, "sell")
        hours = [{"t": (CUT - 1) // 3_600_000 * 3600, "symbol": "BTC-USDT", "side": "sell", "usd": 3e5, "n": 1}]
        return {"cut": CUT, "rows": [old], "hours": hours}

    def correlations(self):
        return {"date": "2026-12-24", "pairs": []}

    def network(self):
        return {"date": "2026-12-26", "assets": [], "edges": [], "components": {"groups": []}, "cycles": {"paths": []}}

    def ping(self):
        return True


class Reference:
    assets = {"BTC-USDT": {"name": "Bitcoin", "market_cap": 1e12}}

    def start(self): ...
    def stop(self): ...

    def fear_greed(self):
        return [{"ts": MIDNIGHT, "value": 40, "classification": "Fear"}]


@pytest.fixture(params=["redis", "redis down", "no redis"])
def world(request):
    redis = None if request.param == "no redis" else FakeRedis(down=request.param == "redis down")
    speed, batch = Speed(), Batch()
    app = create_app(cache=Cache(redis), speed=speed, batch=batch, reference=Reference(), now=lambda: NOW)
    with TestClient(app) as client:
        client.redis = redis
        yield client, speed, batch, request.param


def test_overview_is_the_same_with_and_without_redis(world):
    client, speed, _, mode = world
    body = client.get("/api/market/overview").json()
    coins = {c["symbol"]: c for c in body["coins"]}
    btc = coins["BTC-USDT"]
    assert (btc["name"], btc["price"], btc["market_cap"], btc["change_hours"]) == ("Bitcoin", 110.0, 1e12, 2.0)
    assert btc["change_pct"] == pytest.approx(10)
    assert len(btc["spark"]) == 8
    assert (btc["trades"], btc["avg_trade"], btc["vwap"], btc["usual_trades_per_min"]) == (240, 50, 100, 2)
    assert sum(a["n"] for a in body["activity"]) == 240
    assert coins["ETH-USDT"]["price"] is None and coins["ETH-USDT"]["change_pct"] is None
    assert body["fear_greed"][0]["value"] == 40
    before = speed.calls.count("minutes")
    client.get("/api/market/overview")
    assert speed.calls.count("minutes") - before == (0 if mode == "redis" else 1)


def test_candles_take_history_before_midnight_and_live_after(world):
    client, _, batch, _ = world
    body = client.get("/api/candles/btc-usdt?interval=1h").json()
    assert [b["t"] - MIDNIGHT for b in body["bars"]] == [-10800, -7200, -3600, 0, 3600]
    assert [b["c"] for b in body["bars"]] == [50, 50, 50, 100, 100]
    assert body["bars"][-1]["n"] == 120 and body["missing"] == []
    assert batch.calls[0][2] == datetime(2026, 12, 25, tzinfo=UTC)


def test_older_pages_never_touch_the_live_layer(world):
    client, speed, batch, _ = world
    before = MIDNIGHT - 86400 * 30
    body = client.get(f"/api/candles/BTC-USDT?interval=1h&before={before}&limit=10").json()
    assert speed.calls.count("minutes") == 0
    assert batch.calls[-1][2] == datetime.fromtimestamp(before, UTC)
    assert all(b["t"] < before + 1 for b in body["bars"])


def test_a_missing_part_is_named_and_not_cached(world):
    client, speed, batch, _ = world
    batch.down = True
    body = client.get("/api/candles/BTC-USDT?interval=1h").json()
    assert body["missing"] == ["history"] and len(body["bars"]) == 2
    speed.down = True
    batch.down = False
    assert len(client.get("/api/candles/BTC-USDT?interval=1h").json()["bars"]) >= 3
    batch.down = True
    assert client.get("/api/candles/ETH-USDT?interval=1h").status_code == 503


def test_coinbase_has_no_history(world):
    client, _, batch, _ = world
    assert client.get("/api/candles/BTC-USDT?exchange=coinbase").json()["missing"] == []
    assert batch.calls == []


@pytest.mark.parametrize(
    ("path", "status"),
    [
        ("/api/candles/NOPE", 404),
        ("/api/candles/BTC-USDT?interval=7m", 422),
        ("/api/candles/BTC-USDT?limit=100000", 422),
        ("/api/analytics/spread/BTC-USDT?days=400", 422),
        ("/api/analytics/correlations", 200),
        ("/api/analytics/network", 200),
        ("/api/signals/alerts?symbol=BTC-USDT", 200),
        ("/api/health/live", 200),
    ],
)
def test_input_is_validated(world, path, status):
    assert world[0].get(path).status_code == status


def test_whales_join_the_lake_and_redis_without_counting_twice(world):
    client, _, batch, mode = world
    if mode == "redis":
        new, overlap = large("new", CUT + 5, 5e5), large("old", CUT - 1, 3e5, "sell")
        small, other = large("small", CUT + 6, 1.5e5), large("eth", CUT + 7, 2e5, symbol="ETH-USDT")
        client.redis.data |= {
            whales.KEY: [json.dumps(w) for w in (other, small, new, new, overlap)], whales.SINCE: str(CUT - 10),
        }  # fmt: skip
    body = client.get("/api/whales?symbol=BTC-USDT").json()
    (btc,) = body["by_symbol"]
    if mode == "redis":
        assert [w["usd"] for w in body["largest"]] == [5e5, 3e5, 1.5e5]
        assert [w["id"].split(":")[-1] for w in body["newest"]] == ["small", "new", "old"]
        assert (btc["buy_usd"], btc["sell_usd"], btc["buys"], btc["sells"]) == (6.5e5, 3e5, 2, 1)
        assert sum(h["buys"] + h["sells"] for h in body["by_hour"]) == 3 and body["gap"] is None
        batch.down = True
        alone = client.get("/api/whales?symbol=BTC-USDT&hours=2").json()
        assert alone["missing"] == ["history"] and len(alone["largest"]) == 3
    else:  # the lake alone, and it says from when on trades are missing
        assert (btc["sells"], body["gap"]) == (1, {"from": CUT, "to": None})
        batch.down = True
        assert client.get("/api/whales?symbol=BTC-USDT").status_code == 503
    assert client.get("/api/whales?min_usd=5").status_code == 422


def test_only_large_trades_are_whales():
    trade = {"exchange": "binance", "symbol": "BTC-USDT", "trade_id": "1", "price": 50000.0, "side": "buy"}
    assert whales.as_whale({**trade, "qty": 1.99, "event_ts": 1}) is None
    assert whales.as_whale({**trade, "qty": 2.0, "event_ts": 1})["usd"] == whales.MIN_USD


def test_pace_ignores_minutes_that_are_still_filling():
    bars = [{**bar(60 * i), "n": n} for i, n in enumerate([10] * 10 + [70, 70, 0, 70, 90, 1, 1])]
    # now = 16:30: minutes 16 and 15 may be incomplete, "now" is 10..14
    assert pace(bars, 16 * 60 + 30)["trades_per_min"] == 60
    assert pace(bars[:12], 16 * 60 + 30)["trades_per_min"] == 28  # minutes without a bar count as zero


def test_activity_adds_coins_and_counts_the_minutes_covered():
    day = [bar(t) for t in range(600, 1860, 60)]
    out = activity([day, day], 1830)
    assert [(b["t"], b["n"], b["m"]) for b in out] == [(0, 20, 5), (900, 60, 15)]


def test_health_reports_redis(world):
    client, _, _, mode = world
    assert client.get("/api/health").json() == {
        "cassandra": True, "trino": True, "redis": mode == "redis", "reference": True,
    }  # fmt: skip


def test_live_socket_starts_with_a_snapshot_and_keeps_going_without_redis(world):
    client = world[0]
    with client.websocket_connect("/api/live") as socket:
        assert socket.receive_json()["source"] == "snapshot"
        second = socket.receive_json()  # Redis has no pub/sub here: the poll takes over
    assert second["source"] == "poll" and second["prices"][0]["price"] == 110.0


def test_cache_sends_one_query_for_many_waiting_users():
    async def run():
        cache, loads = Cache(FakeRedis()), 0

        async def load():
            nonlocal loads
            loads += 1
            await asyncio.sleep(0.01)
            return None  # an empty answer is cached too

        assert await asyncio.gather(*(cache.get_or_load("k", 5, load) for _ in range(20))) == [None] * 20
        return loads

    assert asyncio.run(run()) == 1


def test_cache_stops_asking_a_dead_redis():
    async def run():
        redis = FakeRedis(down=True)
        cache = Cache(redis)

        async def load():
            return 1

        for _ in range(10):
            assert await cache.get_or_load("k", 5, load) == 1
        return redis.calls

    assert asyncio.run(run()) == 1


def test_a_slow_client_loses_old_messages_only():
    async def run():
        hub = Broadcaster(Cache(None), poll=None)
        queue = hub.subscribe()
        for n in range(50):
            hub.send([{"price": n}], "stream")
        return [queue.get_nowait()["prices"][0]["price"] for _ in range(queue.qsize())]

    received = asyncio.run(run())
    assert received[-1] == 49 and len(received) == 20


def test_publisher_keeps_the_newest_trade_and_never_goes_back():
    newest = Newest()
    trade = {"symbol": "BTC-USDT", "exchange": "binance"}
    for ts, price in ((2, 20.0), (1, 10.0), (3, 30.0)):
        newest.add({**trade, "event_ts": ts, "price": price})
    assert [(p["price"], p["ts"]) for p in newest.take()] == [(30.0, 3)]
    newest.add({**trade, "event_ts": 2, "price": 20.0})  # late, after it was sent
    assert newest.take() == []


def test_roll_up():
    out = roll_up([bar(120, 5), bar(0, 1), bar(60, 9), bar(300, 7)], "5m")
    assert [(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]) for b in out] == [
        (0, 1, 10, 0, 5, 3.0),
        (300, 7, 8, 6, 7, 1),
    ]


def test_cutover_waits_for_the_hourly_job_after_midnight():
    midnight = datetime(2026, 12, 25, tzinfo=UTC)
    assert cutover(midnight + timedelta(minutes=30)) == midnight - timedelta(days=1)
    assert cutover(midnight + timedelta(hours=2)) == midnight


def test_api_does_not_need_spark():
    code = "import sys, cryptopipe.api.app, cryptopipe.api.publisher; print('pyspark' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"


def test_json_values_are_decoded():
    from cryptopipe.api.messages import make_decoder

    assert make_decoder()(json.dumps({"a": 1}).encode()) == {"a": 1}


def test_network_rebuilds_the_market_graph_edges_from_the_vertices():
    from cryptopipe.api.stores import TrinoStore

    rows = {
        "graph_pagerank": [
            {"date": "2026-12-26", "asset": a, "pagerank": r, "in_degree": d, "out_degree": d}
            for a, r, d in [("USD", 2.7, 3), ("USDT", 2.7, 4), ("BTC", 0.6, 2), ("ETH", 0.6, 2), ("BNB", 0.3, 1)]
        ],
        "graph_components": [{"date": "2026-12-24", "component_id": 0, "symbols": ["BTC-USDT", "ETH-USDT"]}],
        "max_by(net": [
            {"date": "2026-12-26", "path": "USDT>USD>BTC>USDT", "exchange": "cross", "n": 3, "gross_bps": 9.0,
             "net_bps": -61.0, "ts": "2026-12-26T00:50:00Z"},
            {"date": "2026-12-26", "path": "USDT>BTC>USD>USDT", "exchange": "cross", "n": 2, "gross_bps": -9.0,
             "net_bps": -79.0, "ts": "2026-12-26T01:00:00Z"},
        ],
        "date_trunc": [{"t": "2026-12-26T00:00:00Z", "n": 5, "gross_bps": 9.0, "net_bps": -61.0}],
    }  # fmt: skip
    store = TrinoStore.__new__(TrinoStore)
    store._query = lambda sql, parameters=None: next(v for k, v in rows.items() if k in sql)
    out = store.network()
    assert out["date"] == "2026-12-26" and "date" not in out["assets"][0]
    edges = {(e["src"], e["dst"], e["exchange"]) for e in out["edges"]}
    assert edges == {
        ("BTC", "USDT", "binance"), ("BTC", "USD", "coinbase"), ("ETH", "USDT", "binance"), ("ETH", "USD", "coinbase"),
        ("BNB", "USDT", "binance"), ("USD", "USDT", "peg"),
    }  # fmt: skip
    assert out["components"] == {"date": "2026-12-24", "threshold": 0.8, "groups": [["BTC-USDT", "ETH-USDT"]]}
    assert out["cycles"]["checked"] == 5 and out["cycles"]["date"] == "2026-12-26"
    assert [p["path"] for p in out["cycles"]["paths"]] == ["USDT>USD>BTC>USDT", "USDT>BTC>USD>USDT"]
    assert out["cycles"]["hours"][0]["n"] == 5

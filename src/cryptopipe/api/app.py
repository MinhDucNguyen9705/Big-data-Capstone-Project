"""The web app's API. Run: `uvicorn cryptopipe.api.app:app`. OpenAPI docs at /api/docs."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal

from fastapi import FastAPI, HTTPException, Path, Query, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware

from cryptopipe.api import whales
from cryptopipe.api.cache import Cache
from cryptopipe.api.candles import activity, join_at, pace, roll_up
from cryptopipe.api.live import Broadcaster
from cryptopipe.api.reference import ReferenceData
from cryptopipe.api.settings import ApiSettings
from cryptopipe.api.stores import CassandraStore, TrinoStore
from cryptopipe.common.logging import get_logger, setup_logging
from cryptopipe.config import Settings
from cryptopipe.symbols import load_symbols

LOG = get_logger(__name__)
Interval = Literal["1m", "5m", "15m", "1h", "4h", "1d"]
Exchange = Literal["binance", "coinbase"]
GRACE = timedelta(hours=2)  # after midnight, until batch-silver has the last hour of yesterday
HOUR = 3600


def cutover(now: datetime) -> datetime:
    """Where history (Trino) ends and the live layer (Cassandra) starts: a UTC midnight, like `merge_candles`."""
    return (now - GRACE).replace(hour=0, minute=0, second=0, microsecond=0)


def create_app(
    *,
    settings: Settings | None = None,
    api: ApiSettings | None = None,
    cache: Cache | None = None,
    speed: Any = None,
    batch: Any = None,
    reference: Any = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> FastAPI:
    settings, api = settings or Settings(), api or ApiSettings()
    cache = cache or Cache.from_url(api.redis_url)
    speed, batch = speed or CassandraStore(settings), batch or TrinoStore(api)
    reference = reference or ReferenceData(settings)
    symbols = load_symbols().canonicals

    async def source(name: str, call: Callable[..., Any], *args: Any) -> Any:
        """Run a blocking read in a thread; an unreachable store is a 503 that names it, not a 500."""
        try:
            return await run_in_threadpool(call, *args)
        except Exception as exc:
            LOG.warning("source_failed", extra={"source": name, "error": f"{type(exc).__name__}: {exc}"[:500]})
            raise HTTPException(503, f"{name} is unavailable") from exc

    def cached(key: str, ttl: float, name: str, call: Callable[..., Any], *args: Any) -> Awaitable[Any]:
        return cache.get_or_load(key, ttl, lambda: source(name, call, *args))

    def latest() -> Awaitable[Any]:
        return cached("latest", 1, "live data", speed.latest_prices, symbols)

    broadcaster = Broadcaster(cache, latest)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        setup_logging()
        reference.start()
        broadcaster.start()
        yield
        await broadcaster.stop()
        reference.stop()
        await cache.close()

    app = FastAPI(title="Crypto market API", docs_url="/api/docs", openapi_url="/api/openapi.json", lifespan=lifespan)
    app.add_middleware(GZipMiddleware, minimum_size=1000)
    if origins := [o.strip() for o in api.cors_origins.split(",") if o.strip()]:
        app.add_middleware(CORSMiddleware, allow_origins=origins, allow_methods=["GET"])

    def tracked(symbol: str) -> str:
        if symbol.upper() not in symbols:
            raise HTTPException(404, f"unknown symbol {symbol!r}")
        return symbol.upper()

    def day_stats() -> dict[str, Any]:
        """Last 24 h per symbol from the live layer (Binance)."""
        end = now()
        minutes = speed.minutes(symbols, end - timedelta(days=1), end + timedelta(minutes=1), "binance")
        out = {}
        for symbol, bars in minutes.items():
            if not bars:
                continue
            bars = sorted(bars, key=lambda b: b["t"])
            out[symbol] = {
                "open": bars[0]["o"],
                "high": max(b["h"] for b in bars),
                "low": min(b["l"] for b in bars),
                "quote_volume": sum(b["q"] for b in bars),
                "volume": sum(b["v"] for b in bars),
                "trades": sum(b["n"] for b in bars),
                **pace(bars, int(end.timestamp())),
                # A cluster that started an hour ago must not call its change "24h".
                "hours": round((bars[-1]["t"] + 60 - bars[0]["t"]) / HOUR, 1),
                "spark": [b["c"] for b in roll_up(bars, "15m")],
            }
        return {"coins": out, "activity": activity(minutes.values(), int(end.timestamp()))}

    @app.get("/api/symbols")
    async def list_symbols() -> list[dict[str, Any]]:
        return [{"symbol": s, "name": (reference.assets.get(s) or {}).get("name", s.split("-")[0])} for s in symbols]

    @app.get("/api/market/overview")
    async def overview() -> dict[str, Any]:
        """Every coin with price, 24 h change, volume, trades, market cap and a sparkline; `activity` is the volume and
        the trades of all coins together per 15 minutes."""
        prices, stats = await asyncio.gather(latest(), cached("market-day", 30, "live data", day_stats))
        by_symbol: dict[str, dict[str, Any]] = {s: {} for s in symbols}
        for p in prices:
            by_symbol[p["symbol"]][p["exchange"]] = p
        coins = []
        for symbol in symbols:
            meta, day = reference.assets.get(symbol) or {}, stats["coins"].get(symbol)
            quote = by_symbol[symbol].get("binance") or by_symbol[symbol].get("coinbase")
            change = 100 * (quote["price"] / day["open"] - 1) if quote and day and day["open"] else None
            coins.append(
                {
                    "symbol": symbol,
                    "name": meta.get("name") or symbol.split("-")[0],
                    "price": quote and quote["price"],
                    "price_ts": quote and quote["ts"],
                    "change_pct": change,
                    "change_hours": day and day["hours"],
                    "high": day and day["high"],
                    "low": day and day["low"],
                    "quote_volume": day and day["quote_volume"],
                    "trades": day and day["trades"],
                    "trades_per_min": day and day["trades_per_min"],  # now: the last complete minutes
                    "usual_trades_per_min": day and day["usual_trades_per_min"],  # over all hours covered
                    "avg_trade": day["quote_volume"] / day["trades"] if day and day["trades"] else None,
                    "vwap": day["quote_volume"] / day["volume"] if day and day["volume"] else None,
                    "market_cap": meta.get("market_cap"),
                    "spark": day["spark"] if day else [],
                }
            )
        return {
            "coins": coins,
            "activity": stats["activity"],
            "fear_greed": reference.fear_greed(),
            "as_of": int(time.time()),
        }

    @app.get("/api/candles/{symbol}")
    async def candles(
        symbol: Annotated[str, Path()],
        interval: Interval = "1h",
        exchange: Exchange = "binance",
        limit: Annotated[int, Query(ge=10, le=1000)] = 500,
        before: Annotated[int | None, Query(ge=0, description="Only bars opening before this epoch second")] = None,
    ) -> dict[str, Any]:
        """Bars oldest first: history from the lake, today from the live layer. `missing` names a part that could not
        be read, so the page can say so instead of showing a silent gap."""
        symbol, boundary = tracked(symbol), cutover(now())
        until = datetime.fromtimestamp(before, UTC) if before is not None else None
        missing: list[str] = []

        async def part(name: str, work: Awaitable[Any]) -> list[dict[str, Any]]:
            try:
                return await work
            except HTTPException:
                missing.append(name)
                return []

        def live_bars() -> list[dict[str, Any]]:
            end = now() + timedelta(minutes=1)
            return roll_up(speed.minutes([symbol], boundary, end, exchange)[symbol], interval)

        async def nothing() -> list[dict[str, Any]]:
            return []

        end = min(until, boundary) if until else boundary
        history = (  # Coinbase has no candles in the lake
            cached(f"history:{symbol}:{interval}:{int(end.timestamp())}:{limit}", HOUR if until else 600,
                   "history", batch.candles, symbol, interval, end, limit)
            if exchange == "binance" else nothing()
        )  # fmt: skip
        live = (
            cached(f"live:{symbol}:{interval}:{exchange}", 5, "live data", live_bars)
            if until is None or until > boundary else nothing()
        )  # fmt: skip
        old, new = await asyncio.gather(part("history", history), part("live", live))
        if len(missing) == 2:
            raise HTTPException(503, "history and live data are unavailable")
        if until:
            new = [b for b in new if b["t"] < before]
        bars = join_at(old, new, int(boundary.timestamp()), limit)
        return {"symbol": symbol, "interval": interval, "exchange": exchange, "bars": bars, "missing": missing}

    @app.get("/api/analytics/correlations")
    async def correlations() -> dict[str, Any]:
        return await cached("correlations", 600, "history", batch.correlations)

    @app.get("/api/analytics/clusters")
    async def clusters() -> dict[str, Any]:
        return await cached("clusters", 600, "history", batch.clusters)

    @app.get("/api/analytics/network")
    async def network() -> dict[str, Any]:
        return await cached("network", 600, "history", batch.network)

    @app.get("/api/analytics/spread/{symbol}")
    async def spread(symbol: str, days: Annotated[int, Query(ge=1, le=7)] = 1) -> dict[str, Any]:
        symbol = tracked(symbol)
        return {
            "symbol": symbol,
            "points": await cached(f"spread:{symbol}:{days}", 600, "history", batch.spread, symbol, days),
        }

    @app.get("/api/signals/alerts")
    async def alerts(symbol: str | None = None, limit: Annotated[int, Query(ge=1, le=200)] = 50) -> list[dict]:
        wanted = [tracked(symbol)] if symbol else symbols
        today = now().date()
        days = [today, today - timedelta(days=1)]
        return await cached(f"alerts:{symbol or '*'}:{limit}", 10, "live data", speed.alerts, wanted, days, limit)

    @app.get("/api/signals/movers")
    async def movers(board: Literal["5m", "1h"] = "1h") -> list[dict]:
        return await cached(f"movers:{board}", 10, "live data", speed.movers, board)

    @app.get("/api/whales")
    async def large_trades(
        symbol: str | None = None,
        hours: Annotated[int, Query(ge=1, le=168)] = 24,
        min_usd: Annotated[float, Query(ge=whales.MIN_USD, le=1e9)] = whales.MIN_USD,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> dict[str, Any]:
        """Single trades of at least `min_usd`: the largest, the newest, and bought against sold per coin and hour."""
        symbol = tracked(symbol) if symbol else None
        since = int((now() - timedelta(hours=hours)).timestamp() * 1000)

        def lake() -> dict[str, Any]:
            return batch.whales(symbol, since, min_usd, limit) | {"since": since}

        missing = []
        try:
            history = await cached(f"whales:{symbol or '*'}:{hours}:{min_usd:.0f}:{limit}", 300, "history", lake)
        except HTTPException:
            missing, history = ["history"], {"cut": since, "since": since, "rows": [], "hours": []}
        live, live_since = await cache.live_whales()
        if missing and live_since is None:
            raise HTTPException(503, "history and live data are unavailable")
        live = [w for w in live if symbol in (None, w["symbol"])]
        found = whales.combine(history, live, live_since, since=history["since"], min_usd=min_usd, limit=limit)
        return {"hours": hours, "min_usd": min_usd, "missing": missing, **found}

    @app.get("/api/signals/predictions")
    async def predictions() -> list[dict]:
        return await cached("predictions", 600, "history", batch.predictions)

    @app.get("/api/health/live")
    async def alive() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        """State of every source, for people and dashboards. The probes use /api/health/live: a store being down
        must not restart the API."""

        async def ok(call: Callable[..., Any], *args: Any) -> bool:
            try:
                await asyncio.wait_for(run_in_threadpool(call, *args), 5)
                return True
            except Exception:
                return False

        cassandra, trino, redis = await asyncio.gather(
            ok(speed.latest_prices, symbols[:1]), ok(batch.ping), cache.ping()
        )
        return {"cassandra": cassandra, "trino": trino, "redis": redis, "reference": bool(reference.assets)}

    @app.websocket("/api/live")
    async def live_prices(socket: WebSocket) -> None:
        await socket.accept()
        queue = broadcaster.subscribe()

        async def pump() -> None:
            with contextlib.suppress(HTTPException):
                await socket.send_json({"type": "prices", "source": "snapshot", "prices": await latest()})
            while True:
                await socket.send_json(await queue.get())

        # Reading is what notices that the browser went away.
        tasks = [asyncio.create_task(pump()), asyncio.create_task(_drain(socket))]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            broadcaster.unsubscribe(queue)
            for task in tasks:
                task.cancel()
            # Not gather(): cancelled here itself, it raises a new CancelledError that the server's scope does not know.
            await asyncio.wait(tasks)
            for task in tasks:
                if not task.cancelled():
                    task.exception()  # a send to a closed socket is expected: mark it as seen

    return app


async def _drain(socket: WebSocket) -> None:
    with contextlib.suppress(WebSocketDisconnect):
        while True:
            await socket.receive_text()


app = create_app()

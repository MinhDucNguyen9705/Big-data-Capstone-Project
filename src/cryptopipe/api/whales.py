"""Large trades. History comes from silver.trades (rebuilt hourly); the publisher keeps the newer ones in Redis.

The two parts meet at `cut`: silver before it, Redis from it on, so no trade is counted twice. One row is one trade as
the exchange reports it: a big order that fills in many small trades is not recognised as one.
"""

from __future__ import annotations

from typing import Any

MIN_USD = 100_000.0  # udfs.business.WHALE_NOTIONAL_USD; USDT is taken as USD, like everywhere in the pipeline
KEY = "live:whales"  # Redis list, newest first
SINCE = "live:whales:since"  # epoch ms from which the list is complete
KEEP = 5000
HOUR_MS = 3_600_000
Whale = dict[str, Any]  # id, symbol, exchange, side (taker: buy | sell), price, qty, usd, ts (epoch ms)


def as_whale(trade: dict[str, Any]) -> Whale | None:
    usd = trade["price"] * trade["qty"]
    if usd < MIN_USD:
        return None
    fields = ("symbol", "exchange", "side", "price", "qty")
    return {
        "id": f"{trade['exchange']}:{trade['symbol']}:{trade['trade_id']}",
        **{f: trade[f] for f in fields}, "usd": usd, "ts": trade["event_ts"],
    }  # fmt: skip


def combine(
    history: dict[str, Any], live: list[Whale], live_since: int | None, *, since: int, min_usd: float, limit: int
) -> dict[str, Any]:
    """`history` is TrinoStore.whales: cut, rows and hourly sums per symbol and side."""
    cut = history["cut"]
    # A redelivered Kafka message puts a trade in the list twice.
    fresh = {w["id"]: w for w in live if w["ts"] >= max(cut, since) and w["usd"] >= min_usd}.values()
    rows = {r["id"]: r for r in [*history["rows"], *fresh] if r["ts"] >= since}.values()

    symbols: dict[str, dict[str, Any]] = {}
    hours: dict[int, dict[str, Any]] = {}
    parts = [(h["t"], h["symbol"], h["side"], h["usd"], h["n"]) for h in history["hours"]]
    parts += [(w["ts"] // HOUR_MS * 3600, w["symbol"], w["side"], w["usd"], 1) for w in fresh]
    for t, symbol, side, usd, n in parts:
        for total in (
            symbols.setdefault(symbol, {"symbol": symbol, **_ZERO}),
            hours.setdefault(t, {"t": t, **_ZERO}),
        ):
            total[f"{side}_usd"] += usd
            total[f"{side}s"] += n
    newest_first = sorted(rows, key=lambda r: r["ts"], reverse=True)
    return {
        "largest": sorted(newest_first, key=lambda r: r["usd"], reverse=True)[:limit],
        "newest": newest_first[:limit],
        "by_symbol": sorted(symbols.values(), key=lambda s: s["buy_usd"] + s["sell_usd"], reverse=True),
        "by_hour": [hours[t] for t in sorted(hours)],
        # Trades in here are not known yet; the next hourly silver run adds them. None = nothing is missing.
        "gap": None if live_since is not None and live_since <= cut else {"from": cut, "to": live_since},
    }


_ZERO = {"buy_usd": 0.0, "sell_usd": 0.0, "buys": 0, "sells": 0}

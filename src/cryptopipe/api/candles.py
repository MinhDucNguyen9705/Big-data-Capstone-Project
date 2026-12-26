"""Candle arithmetic: roll 1-minute bars up, join history and today. Pure functions."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

INTERVALS = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}  # seconds; all divide a UTC day
Bar = dict[str, Any]  # t (epoch seconds, bar open), o, h, l, c, v, q (quote volume), n (trades)


def roll_up(minutes: list[Bar], interval: str) -> list[Bar]:
    """1-minute bars (any order, unique by `t`) -> bars of `interval`, oldest first."""
    size, out = INTERVALS[interval], []
    for bar in sorted(minutes, key=lambda b: b["t"]):
        start = bar["t"] - bar["t"] % size
        if not out or out[-1]["t"] != start:
            out.append({**bar, "t": start})
            continue
        last = out[-1]
        last["h"], last["l"], last["c"] = max(last["h"], bar["h"]), min(last["l"], bar["l"]), bar["c"]
        for field in ("v", "q", "n"):
            last[field] += bar[field]
    return out


def join_at(history: list[Bar], live: list[Bar], cutover: int, limit: int) -> list[Bar]:
    """History strictly before `cutover` (UTC midnight), live from it on: a day is never counted twice."""
    bars = [b for b in history if b["t"] < cutover] + [b for b in live if b["t"] >= cutover]
    return sorted(bars, key=lambda b: b["t"])[-limit:]


NOW_MINUTES = 5


def pace(bars: list[Bar], now: int) -> dict[str, float]:
    """Trades per minute now and usually. The running minute and the one before it may still be filling, so "now" is
    the five minutes before those; a minute without a bar had no trades."""
    end = now - now % 60 - 60
    recent = sum(b["n"] for b in bars if end - 60 * NOW_MINUTES <= b["t"] < end)
    covered = (max(b["t"] for b in bars) - min(b["t"] for b in bars)) / 60 + 1
    return {
        "trades_per_min": recent / NOW_MINUTES,
        "usual_trades_per_min": sum(b["n"] for b in bars) / covered,
    }


def activity(coins: Iterable[list[Bar]], now: int) -> list[dict[str, Any]]:
    """Quote volume `q` and trades `n` of all coins per 15 minutes. `m` is how many minutes of the bucket have data:
    the first and the last bucket are partly filled, so a rate has to divide by it."""
    size, out = INTERVALS["15m"], {}
    for bar in (b for bars in coins for b in bars if b["t"] < now - now % 60):
        bucket = out.setdefault(bar["t"] - bar["t"] % size, {"q": 0.0, "n": 0, "m": set()})
        bucket["q"] += bar["q"]
        bucket["n"] += bar["n"]
        bucket["m"].add(bar["t"])
    return [{"t": t, **out[t], "m": len(out[t]["m"])} for t in sorted(out)]

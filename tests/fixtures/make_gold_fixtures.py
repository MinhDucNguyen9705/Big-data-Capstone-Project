"""Seeded fixtures for contract v2 (gold tables, alerts, top movers). Called by make_fixtures.py.

Consumers build against these files until the producer's real output exists (milestone plan, section 2).
Every gold file matches `cryptopipe.contracts.GOLD_TABLES[name].schema` (JSON lines, columns in schema order,
timestamps as ISO-8601 UTC strings), so `spark.read.schema(table.schema).json(path)` reads it.

The indicator columns are computed from the synthetic bars with the definitions in contracts.py, so this file is
also a small reference implementation D can compare against (sma, ema seeded with sma, Wilder RSI, Bollinger,
volatility of log returns).

Outputs (relative to tests/fixtures):
* gold/<table>.jsonl for every table in GOLD_TABLES
* alerts.jsonl: `Alert` messages (topic `alerts`, Cassandra `alerts`), two per alert type
* serving/top_movers.jsonl: rows of Cassandra `top_movers` for each board
"""

from __future__ import annotations

import hashlib
import json
import math
import random
import statistics
from datetime import UTC, datetime, timedelta

SEED = 20251201
SERIES_SYMBOLS = {"BTC-USDT": 109_000.0, "ETH-USDT": 4_400.0, "SOL-USDT": 205.0}  # start prices
ALL_SYMBOLS = [
    "BTC-USDT", "ETH-USDT", "BNB-USDT", "SOL-USDT", "XRP-USDT",
    "ADA-USDT", "DOGE-USDT", "AVAX-USDT", "LINK-USDT", "LTC-USDT",
]  # fmt: skip
T0 = datetime(2025, 9, 28, tzinfo=UTC)
RUN_DATE = "2025-09-30"
MODEL_VERSION = "gbt-20250930-1"
KMEANS_VERSION = "kmeans-20250930-1"
ALERT_TYPES = ("whale_trade", "volume_spike", "pump_dump")
TOP_MOVERS_BOARDS = ("5m", "1h")


def _ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _r(x: float | None, nd: int = 6) -> float | None:
    return None if x is None else round(x, nd)


def _jsonl(rows: list[dict]) -> str:
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows)


# ------------------------------------------------------------------------------------------- indicators


def _bars(rng: random.Random, start: float, n: int, sigma: float) -> list[dict]:
    bars, prev = [], start
    for _ in range(n):
        close = prev * math.exp(rng.gauss(0, sigma))
        hi = max(prev, close) * (1 + abs(rng.gauss(0, sigma / 2)))
        lo = min(prev, close) * (1 - abs(rng.gauss(0, sigma / 2)))
        volume = rng.uniform(5, 50) * 100_000 / start
        vwap = rng.uniform(lo, hi)
        bars.append(
            {"open": prev, "high": hi, "low": lo, "close": close, "volume": volume,
             "quote_volume": volume * vwap, "trades": rng.randint(200, 5_000)}
        )  # fmt: skip
        prev = close
    return bars


def _sma(closes: list[float], i: int, n: int) -> float | None:
    return statistics.fmean(closes[i - n + 1 : i + 1]) if i >= n - 1 else None


def _ema_series(closes: list[float], n: int) -> list[float | None]:
    out: list[float | None] = [None] * len(closes)
    alpha = 2 / (n + 1)
    for i in range(n - 1, len(closes)):
        prev = out[i - 1]
        out[i] = _sma(closes, i, n) if prev is None else alpha * closes[i] + (1 - alpha) * prev
    return out


def _rsi_series(closes: list[float], n: int = 14) -> list[float | None]:
    out: list[float | None] = [None] * len(closes)
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    if len(deltas) < n:
        return out
    gain = statistics.fmean(max(d, 0) for d in deltas[:n])
    loss = statistics.fmean(max(-d, 0) for d in deltas[:n])
    for i in range(n, len(closes)):
        if i > n:
            d = deltas[i - 1]
            gain = (gain * (n - 1) + max(d, 0)) / n
            loss = (loss * (n - 1) + max(-d, 0)) / n
        out[i] = 100.0 if loss == 0 else 100 - 100 / (1 + gain / loss)
    return out


def indicator_rows(rng: random.Random, n: int, step: timedelta, sigma: float) -> list[dict]:
    rows = []
    for symbol, start in SERIES_SYMBOLS.items():
        bars = _bars(rng, start, n, sigma)
        closes = [b["close"] for b in bars]
        returns = [None] + [math.log(closes[i] / closes[i - 1]) for i in range(1, n)]
        ema12, ema26, rsi = _ema_series(closes, 12), _ema_series(closes, 26), _rsi_series(closes)
        for i, b in enumerate(bars):
            ts = T0 + i * step
            mid = _sma(closes, i, 20)
            sd = statistics.stdev(closes[i - 19 : i + 1]) if i >= 19 else None
            vol = statistics.stdev(returns[i - 19 : i + 1]) if i >= 20 else None
            rows.append(
                {
                    "symbol": symbol, "ts": _ts(ts),
                    **{k: _r(b[k]) for k in ("open", "high", "low", "close", "volume", "quote_volume")},
                    "trades": b["trades"],
                    "vwap": _r(b["quote_volume"] / b["volume"]) if b["volume"] else None,
                    "log_return": _r(returns[i], 8),
                    "sma_20": _r(mid), "sma_50": _r(_sma(closes, i, 50)),
                    "ema_12": _r(ema12[i]), "ema_26": _r(ema26[i]), "rsi_14": _r(rsi[i], 4),
                    "bb_middle_20": _r(mid),
                    "bb_upper_20": _r(mid + 2 * sd) if sd is not None else None,
                    "bb_lower_20": _r(mid - 2 * sd) if sd is not None else None,
                    "volatility_20": _r(vol, 8),
                    "date": ts.strftime("%Y-%m-%d"),
                }
            )  # fmt: skip
    return rows


# ------------------------------------------------------------------------------------------- other gold


def spread_rows(rng: random.Random) -> list[dict]:
    rows = []
    for symbol, start in SERIES_SYMBOLS.items():
        price = start
        for m in range(30):
            price *= math.exp(rng.gauss(0, 0.0008))
            bps = rng.gauss(1.5, 2.0)
            minute = T0 + timedelta(days=2, hours=12, minutes=m)
            rows.append(
                {"symbol": symbol, "minute": _ts(minute), "binance_price": _r(price),
                 "coinbase_price": _r(price * (1 + bps / 10_000)), "spread_bps": _r(bps, 4),
                 "binance_trades": rng.randint(300, 3_000), "coinbase_trades": rng.randint(30, 600),
                 "date": minute.strftime("%Y-%m-%d")}
            )  # fmt: skip
    return rows


def correlation_rows(rng: random.Random) -> list[dict]:
    syms = sorted(SERIES_SYMBOLS)
    rows = []
    for d in range(3):
        date = (T0 + timedelta(days=d)).strftime("%Y-%m-%d")
        for i, a in enumerate(syms):
            for b in syms[i + 1 :]:
                rows.append(
                    {"date": date, "symbol_a": a, "symbol_b": b, "corr": _r(rng.uniform(0.6, 0.95), 4),
                     "n_obs": 720 - rng.randint(0, 6)}
                )  # fmt: skip
    return rows


def prediction_rows(rng: random.Random) -> list[dict]:
    rows = []
    for symbol in SERIES_SYMBOLS:
        for h in range(24):
            ts = T0 + timedelta(days=2, hours=h)
            prob = rng.uniform(0.3, 0.7)
            rows.append(
                {"symbol": symbol, "ts": _ts(ts), "target_ts": _ts(ts + timedelta(hours=1)),
                 "prob_up": _r(prob, 4), "prediction": int(prob >= 0.5),
                 "label": None if h == 23 else rng.randint(0, 1),  # the last target hour is not known yet
                 "model_version": MODEL_VERSION, "date": ts.strftime("%Y-%m-%d")}
            )  # fmt: skip
    return rows


def cluster_rows(rng: random.Random) -> list[dict]:
    return [
        {"date": RUN_DATE, "symbol": s, "cluster_id": i % 3, "mean_log_return": _r(rng.gauss(0, 0.0004), 8),
         "volatility": _r(rng.uniform(0.002, 0.012), 6), "distance": _r(rng.uniform(0.05, 1.5), 4),
         "model_version": KMEANS_VERSION}
        for i, s in enumerate(ALL_SYMBOLS)
    ]  # fmt: skip


def pagerank_rows(rng: random.Random) -> list[dict]:
    assets = {"USDT": (10, 10), "USD": (3, 3), "BTC": (4, 4), "ETH": (3, 3), "SOL": (2, 2), "BNB": (1, 1)}
    weights = {a: rng.uniform(0.5, 1.0) * (i + o) for a, (i, o) in assets.items()}
    total = sum(weights.values())
    return [
        {"date": RUN_DATE, "asset": a, "pagerank": _r(weights[a] / total * len(assets), 6),
         "in_degree": i, "out_degree": o}
        for a, (i, o) in assets.items()
    ]  # fmt: skip


def component_rows() -> list[dict]:
    groups = [["BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT", "AVAX-USDT", "LINK-USDT"],
              ["XRP-USDT", "ADA-USDT"], ["DOGE-USDT"], ["LTC-USDT"]]  # fmt: skip
    return [
        {"date": RUN_DATE, "symbol": s, "component_id": cid, "component_size": len(g)}
        for cid, g in enumerate(groups)
        for s in g
    ]


def arbitrage_rows(rng: random.Random) -> list[dict]:
    paths = ["USDT>BTC>ETH>USDT", "USDT>ETH>BTC>USDT", "USD>BTC>USDT>USD", "USDT>SOL>BTC>USDT"]
    rows = []
    for m in range(10):
        gross = rng.gauss(0, 6)
        rows.append(
            {"ts": _ts(T0 + timedelta(days=2, hours=12, minutes=m)),
             "exchange": ("binance", "coinbase", "cross")[m % 3], "path": paths[m % len(paths)],
             "gross_return_bps": _r(gross, 4), "net_return_bps": _r(gross - 3 * 10.0, 4),
             "date": RUN_DATE}
        )  # fmt: skip
    return rows


# ------------------------------------------------------------------------------------------- serving


def alert_rows(rng: random.Random) -> list[dict]:
    spec = {  # type -> (value range, threshold, unit of value)
        "whale_trade": ((1_200_000, 5_000_000), 1_000_000.0),
        "volume_spike": ((4.0, 12.0), 3.0),
        "pump_dump": ((-9.0, 9.0), 5.0),
    }
    rows = []
    for n, (atype, symbol) in enumerate((t, s) for t in ALERT_TYPES for s in ("BTC-USDT", "SOL-USDT")):
        (lo, hi), threshold = spec[atype]
        value = rng.uniform(lo, hi)
        if atype == "pump_dump" and abs(value) < threshold:
            value = math.copysign(threshold + 1, value)
        event_ts = int((T0 + timedelta(days=2, hours=12, minutes=7 * n)).timestamp() * 1000)
        alert_id = hashlib.sha1(f"{atype}|{symbol}|{event_ts}".encode()).hexdigest()[:16]
        rows.append(
            {"alert_id": alert_id, "symbol": symbol, "type": atype,
             "severity": "critical" if abs(value) > 2 * threshold else "warning",
             "value": _r(value, 4), "threshold": threshold, "event_ts": event_ts,
             "details": {"window": "1m" if atype != "pump_dump" else "5m"}, "schema_version": 1}
        )  # fmt: skip
    return rows


def top_mover_rows(rng: random.Random) -> list[dict]:
    end = T0 + timedelta(days=2, hours=12)
    rows = []
    for board, span in zip(TOP_MOVERS_BOARDS, (timedelta(minutes=5), timedelta(hours=1)), strict=True):
        changes = sorted(((rng.gauss(0, 1.5), s) for s in SERIES_SYMBOLS), reverse=True)
        for rank, (chg, symbol) in enumerate(changes, start=1):
            rows.append(
                {"board": board, "rank": rank, "symbol": symbol, "change_pct": _r(chg, 4),
                 "close": _r(SERIES_SYMBOLS[symbol] * (1 + chg / 100)), "volume": _r(rng.uniform(10, 500), 4),
                 "window_start": _ts(end - span), "window_end": _ts(end)}
            )  # fmt: skip
    return rows


def close_matrix_rows(hourly: list[dict]) -> list[dict]:
    """The pivot of the indicators_1h fixture: one row per hour, a close column per tracked symbol (T3).
    Derived, not drawn from the RNG, so the other fixtures keep their values."""
    from cryptopipe.contracts import CLOSE_MATRIX_1H_SCHEMA, close_matrix_column

    columns = [f.name for f in CLOSE_MATRIX_1H_SCHEMA.fields if f.name not in ("ts", "date")]
    by_ts: dict[str, dict] = {}
    for r in hourly:
        row = by_ts.setdefault(r["ts"], {"ts": r["ts"], **dict.fromkeys(columns), "date": r["date"]})
        row[close_matrix_column(r["symbol"])] = r["close"]
    return [by_ts[ts] for ts in sorted(by_ts)]


def build_gold() -> dict[str, str]:
    rng = random.Random(SEED)
    minute = indicator_rows(rng, 120, timedelta(minutes=1), 0.0009)
    hourly = indicator_rows(rng, 72, timedelta(hours=1), 0.006)
    return {
        "gold/indicators_1m.jsonl": _jsonl(minute),
        "gold/indicators_1h.jsonl": _jsonl(hourly),
        "gold/close_matrix_1h.jsonl": _jsonl(close_matrix_rows(hourly)),
        "gold/spread_1m.jsonl": _jsonl(spread_rows(rng)),
        "gold/correlations.jsonl": _jsonl(correlation_rows(rng)),
        "gold/ml_predictions.jsonl": _jsonl(prediction_rows(rng)),
        "gold/coin_clusters.jsonl": _jsonl(cluster_rows(rng)),
        "gold/graph_pagerank.jsonl": _jsonl(pagerank_rows(rng)),
        "gold/graph_components.jsonl": _jsonl(component_rows()),
        "gold/arbitrage_cycles.jsonl": _jsonl(arbitrage_rows(rng)),
        "alerts.jsonl": _jsonl(alert_rows(rng)),
        "serving/top_movers.jsonl": _jsonl(top_mover_rows(rng)),
    }

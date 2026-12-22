# Owner: E | Task: E2
"""UTC cutover and presentation helpers. No Spark/cluster dependency, shared by app and tests."""

from __future__ import annotations

import pandas as pd


def merge_candles(history: pd.DataFrame, live: pd.DataFrame, cutover, exchange: str = "binance") -> pd.DataFrame:
    """Minute bars strictly before cutover from batch, at/after cutover from live, keys unique and sorted.

    Batch indicators have no exchange field and represent Binance. Coinbase therefore has no batch fallback.
    A missing live minute stays missing; old batch data must not silently fill an unfinished live day.
    """
    boundary = pd.to_datetime(cutover, utc=True)
    if boundary != boundary.normalize():
        raise ValueError("cutover must be UTC midnight")
    frames = []
    if exchange == "binance" and not history.empty:
        h = history.copy()
        h["ts"] = pd.to_datetime(h["ts"], utc=True)
        h = h[h["ts"] < boundary]
        h["exchange"], h["layer"] = "binance", "batch"
        frames.append(h)
    if not live.empty:
        live = live.rename(columns={"window_start": "ts"}).copy()
        live["ts"] = pd.to_datetime(live["ts"], utc=True)
        live = live[(live["ts"] >= boundary) & (live["exchange"] == exchange)]
        live["layer"] = "realtime"
        frames.append(live)
    if not frames:
        return pd.DataFrame()
    return (
        pd.concat(frames, ignore_index=True)
        .drop_duplicates(["symbol", "exchange", "ts"], keep="last")
        .sort_values(["symbol", "ts"])
        .reset_index(drop=True)
    )


def merge_daily(history: pd.DataFrame, candles: pd.DataFrame, cutover) -> pd.DataFrame:
    """Historical daily views plus preliminary intraday aggregates; never add today's batch to today's stream."""
    boundary = pd.to_datetime(cutover, utc=True)
    if boundary != boundary.normalize():
        raise ValueError("cutover must be UTC midnight")
    parts = []
    if not history.empty:
        old = history.copy()
        old["date"] = pd.to_datetime(old["date"], utc=True).dt.strftime("%Y-%m-%d")
        old = old[old["date"] < boundary.strftime("%Y-%m-%d")]
        old["preliminary"] = old["n_bars"].lt(1440) if "n_bars" in old else True
        parts.append(old)
    if not candles.empty:
        current = candles.rename(columns={"window_start": "ts"}).copy()  # Cassandra ohlcv_1m names it window_start
        current["ts"] = pd.to_datetime(current["ts"], utc=True)
        current = current[(current["ts"] >= boundary) & (current["exchange"] == "binance")]
        current = current.drop_duplicates(["symbol", "ts"]).sort_values("ts")
        current["date"] = current["ts"].dt.strftime("%Y-%m-%d")
        daily = current.groupby(["symbol", "date"], as_index=False).agg(
            open=("open", "first"),
            high=("high", "max"),
            low=("low", "min"),
            close=("close", "last"),
            volume=("volume", "sum"),
            quote_volume=("quote_volume", "sum"),
            trades=("trades", "sum"),
            n_bars=("ts", "size"),
        )
        daily["vwap"] = daily["quote_volume"] / daily["volume"].where(daily["volume"] > 0)
        daily["preliminary"] = True
        parts.append(daily)
    return pd.concat(parts, ignore_index=True).sort_values(["symbol", "date"]) if parts else pd.DataFrame()


def correlation_matrix(rows: pd.DataFrame) -> pd.DataFrame:
    if rows.empty:
        return pd.DataFrame()
    current = rows[rows["date"] == rows["date"].max()]
    symbols = sorted(set(current["symbol_a"]) | set(current["symbol_b"]))
    matrix = pd.DataFrame(float("nan"), index=symbols, columns=symbols)
    for row in current.itertuples():
        matrix.loc[row.symbol_a, row.symbol_b] = matrix.loc[row.symbol_b, row.symbol_a] = row.corr
    for symbol in symbols:
        matrix.loc[symbol, symbol] = 1.0
    return matrix


def cutover_example(reference: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Tiny teaching scenario, isolated from market/statistical datasets; duplicate boundary records are intentional."""
    boundary = pd.to_datetime(reference["ts"], utc=True).max().normalize() + pd.Timedelta(days=1)
    last = reference.iloc[-1]
    rows = [
        dict(
            symbol=last["symbol"],
            ts=ts,
            open=last["close"],
            high=last["close"],
            low=last["close"],
            close=last["close"],
            volume=1.0,
            quote_volume=last["close"],
            trades=1,
        )
        for ts in (boundary - pd.Timedelta(minutes=1), boundary)
    ]
    history = pd.DataFrame(rows)
    live = history.copy()
    live["exchange"] = "binance"
    live["volume"], live["quote_volume"], live["trades"] = 2.0, live["close"] * 2, 2
    return history, live, merge_candles(history, live, boundary)


def normalized_closes(matrix: pd.DataFrame) -> pd.DataFrame:
    """Unpivot gold/close_matrix_1h (one close column per symbol) to (ts, symbol, close, index_100), where
    index_100 rebases each symbol to 100 at its first close in the window, so all symbols share one axis."""
    if matrix.empty:
        return pd.DataFrame(columns=["ts", "symbol", "close", "index_100"])
    long = matrix.drop(columns=["date"], errors="ignore").melt(id_vars="ts", var_name="symbol", value_name="close")
    long = long.dropna(subset=["close"]).copy()
    long["ts"] = pd.to_datetime(long["ts"], utc=True)
    long["symbol"] = long["symbol"].str.upper().str.replace("_", "-", regex=False)
    long = long.sort_values(["symbol", "ts"]).reset_index(drop=True)
    long["index_100"] = 100 * long["close"] / long.groupby("symbol")["close"].transform("first")
    return long

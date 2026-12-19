# Owner: B | Task: B2
"""Inputs for the ML tests: the gold fixture, and synthetic indicators_1h with a planted, learnable signal."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from cryptopipe import contracts


def synthetic_indicators(symbols=("BTC-USDT", "ETH-USDT", "SOL-USDT"), days=30, seed=7, persistence=0.85):
    """1h bars per symbol whose return *sign* repeats with probability `persistence` (momentum), so the next-hour
    direction is predictable from log_return. Indicators follow the contract definitions closely enough for
    features (rolling means/stddev, EMA, a simple RSI)."""
    rng = np.random.default_rng(seed)
    start = datetime(2025, 9, 1, tzinfo=UTC)
    n = days * 24
    frames = []
    for i, sym in enumerate(symbols):
        signs = np.empty(n)
        signs[0] = 1
        flips = rng.random(n) > persistence
        for t in range(1, n):
            signs[t] = -signs[t - 1] if flips[t] else signs[t - 1]
        r = signs * np.abs(rng.normal(0.002, 0.004, n))
        close = (100.0 * (i + 1)) * np.exp(np.cumsum(r))
        df = pd.DataFrame({"symbol": sym, "ts": [start + timedelta(hours=h) for h in range(n)], "close": close})
        df["open"] = df["close"].shift(1).fillna(df["close"])
        df["high"] = df[["open", "close"]].max(axis=1) * 1.001
        df["low"] = df[["open", "close"]].min(axis=1) * 0.999
        df["volume"] = rng.uniform(10, 50, n)
        df["quote_volume"] = df["volume"] * df["close"]
        df["trades"] = rng.integers(100, 1000, n)
        df["vwap"] = df["quote_volume"] / df["volume"]
        df["log_return"] = np.log(df["close"] / df["close"].shift(1))
        for p in (20, 50):
            df[f"sma_{p}"] = df["close"].rolling(p).mean()
        for p in (12, 26):
            df[f"ema_{p}"] = df["close"].ewm(span=p, adjust=False).mean().where(df.index >= p - 1)
        delta = df["close"].diff()
        gain = delta.clip(lower=0).rolling(14).mean()
        loss = (-delta.clip(upper=0)).rolling(14).mean()
        df["rsi_14"] = 100 - 100 / (1 + gain / loss.replace(0, np.nan))
        std = df["close"].rolling(20).std()
        df["bb_middle_20"] = df["sma_20"]
        df["bb_upper_20"] = df["sma_20"] + 2 * std
        df["bb_lower_20"] = df["sma_20"] - 2 * std
        df["volatility_20"] = df["log_return"].rolling(20).std()
        frames.append(df)
    out = pd.concat(frames, ignore_index=True)
    out["date"] = out["ts"].dt.strftime("%Y-%m-%d")
    out["rsi_14"] = out["rsi_14"].fillna(50.0)
    return out


def to_spark(spark, pdf: pd.DataFrame):
    schema = contracts.INDICATORS_SCHEMA
    rows = []
    for rec in pdf[schema.fieldNames()].to_dict("records"):
        rows.append({k: (None if isinstance(v, float) and np.isnan(v) else v) for k, v in rec.items()})
    for r in rows:
        r["ts"] = r["ts"].to_pydatetime() if hasattr(r["ts"], "to_pydatetime") else r["ts"]  # tz-aware UTC
        r["trades"] = int(r["trades"])
    return spark.createDataFrame(rows, schema)


@pytest.fixture(scope="session")
def fixture_indicators(spark, fixtures_dir):
    t = contracts.GOLD_TABLES["indicators_1h"]
    return spark.read.schema(t.schema).json(str(fixtures_dir / t.fixture))


@pytest.fixture(scope="session")
def synthetic(spark):
    return to_spark(spark, synthetic_indicators())


def write_lake(df, root, name="indicators_1h"):
    """Write a DataFrame as the gold table `name` under a temp lake root (like D's job does)."""
    df.write.mode("overwrite").partitionBy("date").parquet(f"{root}/{contracts.GOLD_TABLES[name].path}")


def fear_greed_file(path, start="2025-08-25", days=45):
    """Raw API response shape (as tests/fixtures/fear_greed.json) covering the synthetic and fixture dates."""
    d0 = datetime.fromisoformat(start).replace(tzinfo=UTC)
    data = [
        {
            "value": str(30 + (i * 7) % 50),
            "value_classification": "Fear",
            "timestamp": str(int((d0 + timedelta(days=i)).timestamp())),
        }
        for i in range(days)
    ]
    path.write_text(json.dumps({"name": "Fear and Greed Index", "data": data}))
    return path

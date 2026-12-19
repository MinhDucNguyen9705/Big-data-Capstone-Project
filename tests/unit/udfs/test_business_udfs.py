# Owner: B | Task: B1
import math

import pytest
from pyspark.sql import functions as F

from cryptopipe.symbols import load_symbols
from cryptopipe.udfs.business import (
    IMPLEMENTATIONS,
    RULES,
    WHALE_NOTIONAL_USD,
    SymbolTables,
    normalize_symbol,
    normalize_symbol_column,
    whale_tier,
    whale_tier_column,
    with_normalized_symbol,
    with_whale_tier,
)

SYMBOL_IMPLS = RULES["normalize_symbol"].impls

TABLES = SymbolTables.from_map()


@pytest.mark.parametrize(
    ("price", "qty", "tier"),
    [
        (100.0, 9.99, "shrimp"),
        (100.0, 10.0, "fish"),  # exactly 1,000 USD: boundaries are inclusive
        (1_000.0, 10.0, "dolphin"),
        (50_000.0, 2.0, "whale"),
        (100_000.0, 10.0, "mega_whale"),
        (None, 1.0, None),
        (1.0, None, None),
        (0.0, 1.0, None),
        (-5.0, 1.0, None),
        (math.nan, 1.0, None),
    ],
)
def test_whale_tier_reference(price, qty, tier):
    assert whale_tier(price, qty) == tier


def test_whale_threshold_is_the_whale_tier():
    assert whale_tier(WHALE_NOTIONAL_USD, 1.0) == "whale"
    assert whale_tier(WHALE_NOTIONAL_USD * 0.999, 1.0) == "dolphin"
    assert whale_tier(1.0, 1_000.0, quote_to_usd=1.1) == "fish"


@pytest.mark.parametrize(
    ("exchange", "raw", "canonical"),
    [
        ("binance", "BTCUSDT", "BTC-USDT"),
        ("binance", "btcusdt", "BTC-USDT"),  # stream names are lower case
        ("coinbase", "ETH-USD", "ETH-USDT"),
        ("coingecko", "solana", "SOL-USDT"),
        ("coinbase", " avax-usd ", "AVAX-USDT"),
        ("kraken", "XBT/USD", "BTC-USDT"),  # alias + generic parse, any exchange
        (None, "DOGE_USDC", "DOGE-USDT"),
        ("coinbase", "BNB-USD", "BNB-USDT"),  # not listed on Coinbase, still the same asset
        ("binance", "BNBUSD", "BNB-USDT"),  # not BN + BUSD
        ("binance", "ETHBUSD", "ETH-USDT"),
        ("binance", "PEPEUSDT", None),  # not tracked
        ("binance", "BTCEUR", None),  # not a stable quote
        ("binance", "", None),
        ("binance", None, None),
    ],
)
def test_normalize_symbol_reference(exchange, raw, canonical):
    assert normalize_symbol(exchange, raw, TABLES) == canonical


def test_every_configured_exchange_name_maps_back():
    for e in load_symbols().entries:
        for ex in ("binance", "coinbase", "coingecko"):
            if getattr(e, ex):
                assert normalize_symbol(ex, getattr(e, ex), TABLES) == e.canonical


WHALE_CASES = [
    (100.0, 9.99), (100.0, 10.0), (1_000.0, 10.0), (50_000.0, 2.0), (100_000.0, 10.0),
    (None, 1.0), (1.0, None), (0.0, 1.0), (-5.0, 1.0), (math.nan, 1.0), (1.0, math.nan), (math.inf, 1.0),
]  # fmt: skip
SYMBOL_CASES = [
    ("binance", "BTCUSDT"), ("binance", "btcusdt"), ("coinbase", "ETH-USD"), ("coingecko", "solana"),
    ("coinbase", " avax-usd "), ("kraken", "XBT/USD"), (None, "DOGE_USDC"), ("coinbase", "BNB-USD"),
    ("binance", "PEPEUSDT"), ("binance", "BTCEUR"), ("binance", ""), ("binance", None), (None, None),
    ("BINANCE", "LtcUsdt"), ("coinbase", "LINK--USD"), ("binance", "USDT"), ("binance", "BNBUSD"),
    ("binance", "ETHBUSD"), ("binance", "BUSDUSDT"),
]  # fmt: skip


@pytest.mark.parametrize("impl", IMPLEMENTATIONS)
def test_whale_tier_implementations_match_the_reference(spark, impl):
    df = spark.createDataFrame(WHALE_CASES, "price double, qty double")
    got = [r.out for r in with_whale_tier(df, impl, out="out").collect()]
    assert got == [whale_tier(p, q) for p, q in WHALE_CASES]


@pytest.mark.parametrize("impl", SYMBOL_IMPLS)
def test_normalize_implementations_match_the_reference(spark, impl):
    df = spark.createDataFrame(SYMBOL_CASES, "exchange string, raw_symbol string")
    out = with_normalized_symbol(df, impl, out="out", tables=TABLES)
    assert out.columns == ["exchange", "raw_symbol", "out"]  # the staged native drops its helper columns
    got = [r.out for r in out.collect()]
    assert got == [normalize_symbol(e, r, TABLES) for e, r in SYMBOL_CASES]


@pytest.mark.parametrize("impl", IMPLEMENTATIONS)
def test_on_the_trades_fixture(spark, fixtures_dir, impl):
    """Real normalised trades: tracked symbols map to themselves (the fixture's FOO-USDT is not tracked -> null),
    every tier matches the reference."""
    trades = spark.read.json(str(fixtures_dir / "trades_normalized.jsonl"))
    out = with_whale_tier(trades, impl, out="tier")
    out = with_normalized_symbol(out, impl, raw="symbol", out="norm", tables=TABLES).collect()
    assert len(out) == 500
    tracked = set(load_symbols().canonicals)
    assert all(r.norm == (r.symbol if r.symbol in tracked else None) for r in out)
    assert any(r.symbol not in tracked for r in out)
    assert all(r.tier == whale_tier(r.price, r.qty) for r in out)


def test_unknown_implementation():
    with pytest.raises(ValueError, match="unknown implementation"):
        whale_tier_column("scala", F.col("price"), F.col("qty"))
    with pytest.raises(ValueError, match="unknown implementation"):
        normalize_symbol_column("native", F.col("exchange"), F.col("raw"))  # staged: a DataFrame transform

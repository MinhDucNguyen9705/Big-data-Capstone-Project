# Owner: B | Task: B3
from datetime import UTC, datetime

import pytest
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.graph import market as mk
from cryptopipe.graph.correlation import correlation_components

FEES = mk.Fees(binance_bps=10, coinbase_bps=60, peg_bps=1)


@pytest.fixture(scope="module")
def cycles(spread):
    return mk.arbitrage_cycles(mk.minute_edges(spread, FEES)).cache()


def test_two_cross_cycles_per_symbol_minute_and_no_rotations(spread, cycles):
    assert cycles.columns == contracts.ARBITRAGE_CYCLES_SCHEMA.fieldNames()
    assert cycles.count() == 2 * spread.count()
    assert cycles.groupBy("ts", "exchange", "path").count().filter("count > 1").count() == 0
    paths = {r.path for r in cycles.select("path").distinct().collect()}
    assert "USDT>BTC>USD>USDT" in paths and "USDT>USD>BTC>USDT" in paths
    assert all(p.startswith("USDT>") for p in paths)  # canonical rotation
    assert {r.exchange for r in cycles.select("exchange").distinct().collect()} == {"cross"}


def test_gross_return_is_the_exchange_spread_and_net_pays_three_fees(spread, cycles):
    row = spread.filter(F.col("symbol") == "BTC-USDT").orderBy("minute").first()
    got = {r.path: r for r in cycles.filter(F.col("ts") == F.lit(row.minute)).collect()}
    buy_binance = got["USDT>BTC>USD>USDT"]  # buy on Binance, sell on Coinbase, USD -> USDT at par
    gross = row.coinbase_price / row.binance_price
    assert buy_binance.gross_return_bps == pytest.approx((gross - 1) * 1e4)
    assert buy_binance.gross_return_bps == pytest.approx(row.spread_bps, abs=1e-3)
    assert buy_binance.net_return_bps == pytest.approx((gross * 0.999 * 0.994 * 0.9999 - 1) * 1e4)
    other = got["USDT>USD>BTC>USDT"]
    assert other.gross_return_bps == pytest.approx((row.binance_price / row.coinbase_price - 1) * 1e4)


def test_single_exchange_triangle_with_a_cross_pair(gspark):
    """BTC/USDT, ETH/USDT and ETH/BTC on Binance only: the triangle is labelled `binance`."""
    ts = datetime(2025, 9, 30, 12, 0, tzinfo=UTC)
    rows = [
        ("BTC", "USDT", 100_000.0),
        ("ETH", "USDT", 4_000.0),
        ("ETH", "BTC", 0.0401),  # 1 ETH = 0.0401 BTC: buying ETH with USDT and selling via BTC returns +25 bps
    ]
    edges = []
    for base, quote, p in rows:
        edges += [("k", ts, "2025-09-30", base, quote, p, "binance", 10.0),
                  ("k", ts, "2025-09-30", quote, base, 1 / p, "binance", 10.0)]  # fmt: skip
    df = gspark.createDataFrame(edges, "key string, ts timestamp, date string, src_asset string, "
                                       "dst_asset string, rate double, exchange string, fee_bps double")  # fmt: skip
    got = {r.path: r for r in mk.arbitrage_cycles(df).collect()}
    assert set(got) == {"USDT>ETH>BTC>USDT", "USDT>BTC>ETH>USDT"}
    win = got["USDT>ETH>BTC>USDT"]
    assert win.exchange == "binance"
    assert win.gross_return_bps == pytest.approx((1 / 4000 * 0.0401 * 100_000 - 1) * 1e4)
    assert mk.arbitrage_cycles(df, min_gross_bps=0).count() == 1


def test_pagerank_per_day(spread):
    ranks = mk.pagerank(mk.daily_edges(spread, FEES)).cache()
    assert ranks.columns == contracts.GRAPH_PAGERANK_SCHEMA.fieldNames()
    n_coins = spread.select("symbol").distinct().count()
    for day in [r.date for r in ranks.select("date").distinct().collect()]:
        rows = {r.asset: r for r in ranks.filter(F.col("date") == day).collect()}
        assert len(rows) == n_coins + 2  # coins + USDT + USD
        assert sum(r.pagerank for r in rows.values()) == pytest.approx(len(rows))
        # the stablecoins are the hubs; every fixture coin trades on both exchanges, so USDT and USD tie
        coins = [r.pagerank for a, r in rows.items() if a not in ("USDT", "USD")]
        assert min(rows["USDT"].pagerank, rows["USD"].pagerank) > max(coins)
        assert rows["USDT"].in_degree == n_coins + 1 and rows["USDT"].out_degree == n_coins + 1  # coins + USD peg
        assert rows["BTC"].in_degree == 2  # from USDT (Binance) and USD (Coinbase)


def _finder(parent):
    def find(x):
        while parent[x] != x:
            x = parent[x]
        return x

    return find


def test_correlation_components(correlations):
    comps = correlation_components(correlations).cache()
    assert comps.columns == contracts.GRAPH_COMPONENTS_SCHEMA.fieldNames()
    # expected from the fixture: union-find over pairs with corr > 0.8
    for day in [r.date for r in correlations.select("date").distinct().collect()]:
        pairs = correlations.filter(F.col("date") == day).collect()
        parent = {s: s for p in pairs for s in (p.symbol_a, p.symbol_b)}

        find = _finder(parent)

        for p in pairs:
            if p.corr > contracts.CORRELATION_EDGE_MIN:
                parent[find(p.symbol_a)] = find(p.symbol_b)
        got = {r.symbol: r for r in comps.filter(F.col("date") == day).collect()}
        assert set(got) == set(parent)
        for a in parent:
            for b in parent:
                assert (got[a].component_id == got[b].component_id) == (find(a) == find(b))
            assert got[a].component_size == sum(find(x) == find(a) for x in parent)
        assert {r.component_id for r in got.values()} == set(range(len({find(x) for x in parent})))


def test_threshold_is_strict(gspark):
    corr = gspark.createDataFrame(
        [("2025-09-30", "A-USDT", "B-USDT", 0.8, 10), ("2025-09-30", "B-USDT", "C-USDT", 0.81, 10)],
        contracts.CORRELATIONS_SCHEMA,
    )
    got = {r.symbol: r.component_id for r in correlation_components(corr).collect()}
    assert got == {"A-USDT": 0, "B-USDT": 1, "C-USDT": 1}

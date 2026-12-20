# Owner: B | Task: B3
"""Market graph: assets as vertices, trading pairs as directed edges carrying the exchange rate of one exchange.

An edge src -> dst with `rate` means: 1 unit of src buys `rate` units of dst on `exchange`, paying `fee_bps`.
For a pair X/Q at price p: X -> Q has rate p and Q -> X has rate 1/p.

The tracked pairs are X/USDT on Binance and X/USD on Coinbase, so on their own the graph is bipartite (coins vs
{USDT, USD}) and has no 3-cycles. A `peg` edge USD <-> USDT (rate `usd_usdt_rate`, 1.0 by default: the same
approximation conf/symbols.yaml makes) closes the cross-exchange triangles USDT>X>USD>USDT and USDT>USD>X>USDT,
whose gross return is the Binance/Coinbase spread of gold/spread_1m. Single-exchange triangles (`binance`,
`coinbase`) are found the same way as soon as cross pairs such as ETH/BTC are in the edges.

Time-expanded graphs: vertex ids are "<key>|<asset>", where key is the minute (arbitrage) or the day (PageRank),
so one GraphFrames run covers every minute / day and a motif can never join edges of two different minutes.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

QUOTE = {"binance": "USDT", "coinbase": "USD"}
PEG = "peg"
STABLE_ORDER = ("USDT", "USD")  # a cycle's path starts at the first of these it contains, else at the min asset

# Columns of an edge table (one row per directed edge per key)
EDGE_COLUMNS = ["key", "ts", "date", "src_asset", "dst_asset", "rate", "exchange", "fee_bps"]


@dataclass(frozen=True)
class Fees:
    """Taker fees in basis points. Binance spot VIP0 taker 0.10 %; Coinbase Advanced lowest-tier taker 0.60 %;
    `peg` is the cost of swapping USD <-> USDT (e.g. a USDT-USD market or a stablecoin conversion)."""

    binance_bps: float = 10.0
    coinbase_bps: float = 60.0
    peg_bps: float = 1.0

    def of(self, exchange: str) -> float:
        return {"binance": self.binance_bps, "coinbase": self.coinbase_bps, PEG: self.peg_bps}[exchange]


def _base(symbol: str = "symbol") -> F.Column:
    return F.split(F.col(symbol), "-").getItem(0)


def _edges(rows: DataFrame, src: F.Column, dst: F.Column, rate: F.Column, exchange: str, fee_bps: float) -> DataFrame:
    """One directed edge per row of `rows` (which has key, ts, date), in EDGE_COLUMNS order."""
    return rows.select(
        "key",
        "ts",
        "date",
        src.alias("src_asset"),
        dst.alias("dst_asset"),
        rate.cast("double").alias("rate"),
        F.lit(exchange).alias("exchange"),
        F.lit(float(fee_bps)).alias("fee_bps"),
    )


def _pair_edges(rows: DataFrame, price_col: str, exchange: str, fees: Fees) -> DataFrame:
    """Rows with key, ts, date, symbol and a price -> the two directed edges of that pair on `exchange`."""
    quote, fee, price = F.lit(QUOTE[exchange]), fees.of(exchange), F.col(price_col)
    priced = rows.filter(price > 0)
    sell = _edges(priced, _base(), quote, price, exchange, fee)
    buy = _edges(priced, quote, _base(), 1 / price, exchange, fee)
    return sell.unionByName(buy)


def _peg_edges(keys: DataFrame, usd_usdt_rate: float, fees: Fees) -> DataFrame:
    usd, usdt = F.lit("USD"), F.lit("USDT")
    usd_to_usdt = _edges(keys, usd, usdt, F.lit(usd_usdt_rate), PEG, fees.peg_bps)
    usdt_to_usd = _edges(keys, usdt, usd, F.lit(1 / usd_usdt_rate), PEG, fees.peg_bps)
    return usd_to_usdt.unionByName(usdt_to_usd)


def minute_edges(spread: DataFrame, fees: Fees, usd_usdt_rate: float = 1.0) -> DataFrame:
    """gold/spread_1m -> per-minute edges: both exchanges' pairs (VWAP of the minute) plus the USD/USDT peg."""
    rows = spread.select(
        F.col("minute").cast("long").cast("string").alias("key"),
        F.col("minute").alias("ts"),
        "date",
        "symbol",
        "binance_price",
        "coinbase_price",
    )
    pairs = _pair_edges(rows, "binance_price", "binance", fees).unionByName(
        _pair_edges(rows, "coinbase_price", "coinbase", fees)
    )
    return pairs.unionByName(_peg_edges(rows.select("key", "ts", "date").distinct(), usd_usdt_rate, fees))


def daily_edges(spread: DataFrame, fees: Fees, usd_usdt_rate: float = 1.0) -> DataFrame:
    """gold/spread_1m -> per-day market graph: a pair is an edge on a day when it traded on that exchange;
    its rate is the mean of the minute VWAPs."""
    daily = spread.groupBy("date", "symbol").agg(
        F.when(F.sum("binance_trades") > 0, F.avg("binance_price")).alias("binance_price"),
        F.when(F.sum("coinbase_trades") > 0, F.avg("coinbase_price")).alias("coinbase_price"),
    )
    rows = daily.select(
        F.col("date").alias("key"), F.to_timestamp("date").alias("ts"), "date", "symbol", "binance_price",
        "coinbase_price",
    )  # fmt: skip
    pairs = _pair_edges(rows.filter(F.col("binance_price").isNotNull()), "binance_price", "binance", fees)
    pairs = pairs.unionByName(
        _pair_edges(rows.filter(F.col("coinbase_price").isNotNull()), "coinbase_price", "coinbase", fees)
    )
    return pairs.unionByName(_peg_edges(rows.select("key", "ts", "date").distinct(), usd_usdt_rate, fees))


def to_graph(edges: DataFrame):
    """Edge table -> GraphFrame with time-expanded vertex ids "<key>|<asset>" (vertex columns: id, key, ts, date,
    asset)."""
    from graphframes import GraphFrame

    vid = lambda asset: F.concat_ws("|", F.col("key"), F.col(asset))  # noqa: E731
    e = edges.select(vid("src_asset").alias("src"), vid("dst_asset").alias("dst"), *EDGE_COLUMNS)
    v = (
        edges.select("key", "ts", "date", F.col("src_asset").alias("asset"))
        .unionByName(edges.select("key", "ts", "date", F.col("dst_asset").alias("asset")))
        .distinct()
        .withColumn("id", vid("asset"))
    )
    return GraphFrame(v, e)


# ---------------------------------------------------------------------------------------------------------
# Triangular arbitrage


def _order(asset: F.Column) -> F.Column:
    rank = F.lit(len(STABLE_ORDER))
    for i, s in reversed(list(enumerate(STABLE_ORDER))):
        rank = F.when(asset == s, F.lit(i)).otherwise(rank)
    return rank


def _before(x: F.Column, y: F.Column) -> F.Column:
    rx, ry = _order(x), _order(y)
    return (rx < ry) | ((rx == ry) & (x < y))


def arbitrage_cycles(edges: DataFrame, min_gross_bps: float | None = None) -> DataFrame:
    """Every directed 3-cycle per key, once (the rotation that starts at USDT, else USD, else the smallest asset)
    -> contracts.ARBITRAGE_CYCLES_SCHEMA columns."""
    g = to_graph(edges)
    motifs = g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
    a, b, c = F.col("a.asset"), F.col("b.asset"), F.col("c.asset")
    motifs = motifs.filter(_before(a, b) & _before(a, c))
    venues = F.array_distinct(F.filter(F.array("e1.exchange", "e2.exchange", "e3.exchange"), lambda x: x != F.lit(PEG)))
    gross = F.col("e1.rate") * F.col("e2.rate") * F.col("e3.rate")
    keep = F.lit(1.0)
    for e in ("e1", "e2", "e3"):
        keep = keep * (1 - F.col(f"{e}.fee_bps") / 10_000)
    out = motifs.select(
        F.col("a.ts").alias("ts"),
        F.when(F.size(venues) == 1, venues.getItem(0)).otherwise(F.lit("cross")).alias("exchange"),
        F.concat_ws(">", a, b, c, a).alias("path"),
        ((gross - 1) * 10_000).alias("gross_return_bps"),
        ((gross * keep - 1) * 10_000).alias("net_return_bps"),
        F.col("a.date").alias("date"),
    )
    if min_gross_bps is not None:
        out = out.filter(F.col("gross_return_bps") >= min_gross_bps)
    return out


# ---------------------------------------------------------------------------------------------------------
# PageRank


def pagerank(edges: DataFrame, reset_probability: float = 0.15, max_iter: int = 20) -> DataFrame:
    """PageRank of every asset per key (day) -> contracts.GRAPH_PAGERANK_SCHEMA columns.

    Scores are rescaled so they sum to the number of vertices of each day (GraphX convention: 1.0 = average)."""
    g = to_graph(edges)
    ranks = g.pageRank(resetProbability=reset_probability, maxIter=max_iter).vertices
    per_day = Window.partitionBy("key")
    ranks = ranks.withColumn(
        "pagerank", F.col("pagerank") * F.count("*").over(per_day) / F.sum("pagerank").over(per_day)
    )
    deg = g.inDegrees.join(g.outDegrees, "id", "full")
    return ranks.join(deg, "id", "left").select(
        "date",
        "asset",
        "pagerank",
        F.coalesce("inDegree", F.lit(0)).cast("int").alias("in_degree"),
        F.coalesce("outDegree", F.lit(0)).cast("int").alias("out_degree"),
    )

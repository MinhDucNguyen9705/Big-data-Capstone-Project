# Owner: B | Task: B3
"""Correlation graph: symbols as vertices, an undirected edge when the 30-day Pearson correlation of their 1h log
returns (gold/correlations, E1) is above contracts.CORRELATION_EDGE_MIN; connected components per day.

Time-expanded like the market graph (vertex id "<date>|<symbol>"), so one connectedComponents run covers every
day. Uses the GraphX algorithm, which needs no checkpoint directory.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cryptopipe.contracts import CORRELATION_EDGE_MIN


def correlation_components(corr: DataFrame, edge_min: float = CORRELATION_EDGE_MIN) -> DataFrame:
    """gold/correlations -> contracts.GRAPH_COMPONENTS_SCHEMA columns. component_id is renumbered 0, 1, ... per
    date, in the order of each component's smallest symbol, so ids are stable and readable across runs."""
    from graphframes import GraphFrame

    vid = lambda s: F.concat_ws("|", F.col("date"), F.col(s))  # noqa: E731
    v = (
        corr.select("date", F.col("symbol_a").alias("symbol"))
        .unionByName(corr.select("date", F.col("symbol_b").alias("symbol")))
        .distinct()
        .withColumn("id", vid("symbol"))
    )
    e = corr.filter(F.col("corr") > edge_min).select(vid("symbol_a").alias("src"), vid("symbol_b").alias("dst"), "corr")
    comps = GraphFrame(v, e).connectedComponents(algorithm="graphx")
    per_comp = Window.partitionBy("date", "component")
    comps = comps.withColumn("component_size", F.count("*").over(per_comp).cast("int")).withColumn(
        "first_symbol", F.min("symbol").over(per_comp)
    )
    renumber = Window.partitionBy("date").orderBy("first_symbol")
    return comps.select(
        "date",
        "symbol",
        (F.dense_rank().over(renumber) - 1).cast("long").alias("component_id"),
        "component_size",
    )

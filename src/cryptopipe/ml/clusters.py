# Owner: B | Task: B2
"""KMeans clusters of coins by their behaviour over a trailing window of 1h bars (gold/indicators_1h).

One vector per symbol: mean and stddev of 1h log returns (the two columns gold/coin_clusters keeps for
Streamlit, unscaled), skewness, beta to BTC, log of the mean hourly quote volume and the max drawdown. Features
are standardised, k is picked from CANDIDATE_K by silhouette. With 10 tracked coins this is a small,
illustrative clustering: the silhouette of every k is kept in the metrics so the report can say how clear it is.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cryptopipe.ml.features import MARKET_SYMBOL

MODEL_NAME = "kmeans_coins"  # models/kmeans_coins/<version>/
VERSION_PREFIX = "kmeans"
CANDIDATE_K = (2, 3, 4)
SEED = 42
CLUSTER_FEATURES = ["mean_log_return", "volatility", "skewness", "beta_btc", "log_quote_volume", "max_drawdown"]


def coin_profiles(indicators: DataFrame, run_date: str, window_days: int) -> DataFrame:
    """One row per symbol with CLUSTER_FEATURES over the `window_days` UTC days ending on `run_date`."""
    first = (date.fromisoformat(run_date) - timedelta(days=window_days - 1)).isoformat()
    day = F.date_format("ts", "yyyy-MM-dd")
    bars = indicators.filter((day >= first) & (day <= run_date))
    btc = bars.filter(F.col("symbol") == MARKET_SYMBOL).select("ts", F.col("log_return").alias("btc_r"))
    peak = F.max("close").over(Window.partitionBy("symbol").orderBy("ts").rowsBetween(Window.unboundedPreceding, 0))
    bars = bars.join(btc, "ts", "left").withColumn("drawdown", F.col("close") / peak - 1)
    profiles = bars.groupBy("symbol").agg(
        F.avg("log_return").alias("mean_log_return"),
        F.stddev_samp("log_return").alias("volatility"),
        F.skewness("log_return").alias("skewness"),
        (F.covar_samp("log_return", "btc_r") / F.var_samp("btc_r")).alias("beta_btc"),
        F.log1p(F.avg("quote_volume")).alias("log_quote_volume"),
        F.min("drawdown").alias("max_drawdown"),
        F.count("log_return").alias("n_returns"),
    )
    return profiles.filter(F.col("n_returns") >= 2).fillna(0.0, subset=CLUSTER_FEATURES)


def _pipeline(k: int) -> Pipeline:
    return Pipeline(
        stages=[
            VectorAssembler(inputCols=CLUSTER_FEATURES, outputCol="raw_features"),
            StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
            KMeans(k=k, seed=SEED, featuresCol="features", predictionCol="cluster_id", maxIter=50),
        ]
    )


@dataclass
class ClusterResult:
    model: PipelineModel
    assigned: DataFrame  # profiles + cluster_id + distance
    metrics: dict[str, Any]


def cluster_coins(profiles: DataFrame) -> ClusterResult:
    """Fit KMeans for every candidate k < number of coins, keep the k with the best silhouette."""
    profiles = profiles.cache()
    n = profiles.count()
    candidates = [k for k in CANDIDATE_K if k < n]
    if not candidates:
        raise ValueError(f"need at least {min(CANDIDATE_K) + 1} coins with returns to cluster, got {n}")
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster_id", metricName="silhouette")
    tried: list[dict[str, Any]] = []
    best: tuple[float, int, PipelineModel] | None = None
    for k in candidates:
        model = _pipeline(k).fit(profiles)
        sil = float(evaluator.evaluate(model.transform(profiles)))
        tried.append({"k": k, "silhouette": sil})
        if best is None or sil > best[0]:
            best = (sil, k, model)
    assert best is not None
    sil, k, model = best
    centers = [c.tolist() for c in model.stages[-1].clusterCenters()]
    assigned = _with_distance(model.transform(profiles), centers)
    sizes = {int(r.cluster_id): int(r["count"]) for r in assigned.groupBy("cluster_id").count().collect()}
    metrics = {
        "coins": n,
        "features": CLUSTER_FEATURES,
        "silhouette_by_k": tried,
        "k": k,
        "silhouette": sil,
        "cluster_sizes": sizes,
        "centers_scaled": centers,
    }
    return ClusterResult(model=model, assigned=assigned, metrics=metrics)


def _with_distance(scored: DataFrame, centers: list[list[float]]) -> DataFrame:
    """Euclidean distance to the assigned centre, in the scaled feature space (contract column `distance`)."""
    c = np.array(centers)
    rows = scored.select("symbol", "cluster_id", vector_to_array("features").alias("f")).collect()
    dist = {r.symbol: float(np.linalg.norm(np.array(r.f) - c[r.cluster_id])) for r in rows}
    spark = scored.sparkSession
    d = spark.createDataFrame(list(dist.items()), "symbol string, distance double")
    return scored.join(d, "symbol").withColumn("cluster_id", F.col("cluster_id").cast("int"))


def cluster_rows(assigned: DataFrame, run_date: str, model_version: str) -> DataFrame:
    return assigned.select(
        F.lit(run_date).alias("date"),
        "symbol",
        "cluster_id",
        "mean_log_return",
        "volatility",
        "distance",
        F.lit(model_version).alias("model_version"),
    )

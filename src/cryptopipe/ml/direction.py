# Owner: B | Task: B2
"""Next-hour direction: GBTClassifier tuned with a blocked (time-ordered) CrossValidator, evaluated on a later
test period against three baselines (majority class, momentum, logistic regression).

Output rows follow contracts.ML_PREDICTIONS_SCHEMA: prob_up = P(close(ts + 1h) > close(ts)), prediction =
prob_up >= 0.5, label = the actual direction (null until the next bar is known).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cryptopipe.ml.features import FEATURE_COLS

MODEL_NAME = "gbt_direction"  # models/gbt_direction/<version>/
VERSION_PREFIX = "gbt"
SEED = 42


@dataclass(frozen=True)
class TrainConfig:
    folds: int = 4
    max_depth: tuple[int, ...] = (3, 5)
    max_iter: tuple[int, ...] = (40, 80)
    step_size: tuple[float, ...] = (0.05, 0.1)
    subsampling_rate: float = 0.8
    parallelism: int = 2

    @classmethod
    def fast(cls) -> TrainConfig:
        """One small model, two folds: unit tests and laptop smoke runs."""
        return cls(folds=2, max_depth=(3,), max_iter=(10,), step_size=(0.1,), parallelism=1)


def _prep_stages(scale: bool) -> list:
    stages = [
        StringIndexer(inputCol="symbol", outputCol="symbol_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["symbol_idx"], outputCols=["symbol_vec"], handleInvalid="keep"),
        VectorAssembler(inputCols=[*FEATURE_COLS, "symbol_vec"], outputCol="raw_features" if scale else "features"),
    ]
    if scale:
        stages.append(StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True))
    return stages


def gbt_pipeline(cfg: TrainConfig) -> tuple[Pipeline, GBTClassifier]:
    gbt = GBTClassifier(labelCol="label", featuresCol="features", seed=SEED, subsamplingRate=cfg.subsampling_rate)
    return Pipeline(stages=[*_prep_stages(scale=False), gbt]), gbt


def logistic_pipeline() -> Pipeline:
    lr = LogisticRegression(labelCol="label", featuresCol="features", regParam=0.01, elasticNetParam=0.0)
    return Pipeline(stages=[*_prep_stages(scale=True), lr])


# ---------------------------------------------------------------------------------------------------------
# Metrics


def _auc(df: DataFrame, score_col: str) -> float | None:
    labelled = df.filter(F.col("label").isNotNull())
    counts = labelled.groupBy("label").count().collect()
    if len(counts) < 2:  # AUC is undefined with one class
        return None
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol=score_col, metricName="areaUnderROC")
    return float(ev.evaluate(labelled.withColumn("label", F.col("label").cast("double"))))


def classification_metrics(df: DataFrame, pred_col: str = "prediction", score_col: str | None = None) -> dict:
    """accuracy, precision/recall of class 1 (up) and the confusion counts, on rows with a known label."""
    row = (
        df.filter(F.col("label").isNotNull())
        .agg(
            F.sum(((F.col(pred_col) == 1) & (F.col("label") == 1)).cast("int")).alias("tp"),
            F.sum(((F.col(pred_col) == 1) & (F.col("label") == 0)).cast("int")).alias("fp"),
            F.sum(((F.col(pred_col) == 0) & (F.col("label") == 0)).cast("int")).alias("tn"),
            F.sum(((F.col(pred_col) == 0) & (F.col("label") == 1)).cast("int")).alias("fn"),
        )
        .first()
    )
    tp, fp, tn, fn = (int(row[k] or 0) for k in ("tp", "fp", "tn", "fn"))
    n = tp + fp + tn + fn
    out: dict[str, Any] = {
        "n": n,
        "accuracy": (tp + tn) / n if n else None,
        "precision_up": tp / (tp + fp) if tp + fp else None,
        "recall_up": tp / (tp + fn) if tp + fn else None,
        "confusion": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
    }
    if score_col:
        out["auc"] = _auc(df, score_col)
    return out


def with_prob_up(scored: DataFrame) -> DataFrame:
    prob = vector_to_array("probability")[1]
    return scored.withColumn("prob_up", prob).withColumn("prediction", (F.col("prob_up") >= 0.5).cast("int"))


def feature_importances(model: PipelineModel, scored: DataFrame, top: int = 15) -> list[dict[str, Any]]:
    """GBT feature importances with names from the assembled vector's ML attributes (incl. one-hot symbols)."""
    imp = model.stages[-1].featureImportances.toArray()
    meta = scored.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
    names = {a["idx"]: a["name"] for group in meta.values() for a in group}
    ranked = sorted(((float(v), names.get(i, f"f{i}")) for i, v in enumerate(imp)), reverse=True)
    return [{"feature": n, "importance": round(v, 6)} for v, n in ranked[:top] if v > 0]


# ---------------------------------------------------------------------------------------------------------
# Training


@dataclass
class TrainResult:
    model: PipelineModel
    scored_test: DataFrame  # test rows with prob_up and prediction
    metrics: dict[str, Any] = field(default_factory=dict)


def _param_name(p) -> str:
    return p.name


def train_direction(train: DataFrame, test: DataFrame, cfg: TrainConfig) -> TrainResult:
    """Blocked CV over the param grid on `train` (needs the `fold` column), refit on all of `train`, then evaluate
    the best model and the baselines on the labelled rows of `test`."""
    pipeline, gbt = gbt_pipeline(cfg)
    grid = (
        ParamGridBuilder()
        .addGrid(gbt.maxDepth, list(cfg.max_depth))
        .addGrid(gbt.maxIter, list(cfg.max_iter))
        .addGrid(gbt.stepSize, list(cfg.step_size))
        .build()
    )
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=grid,
        evaluator=evaluator,
        numFolds=cfg.folds,
        foldCol="fold",
        parallelism=cfg.parallelism,
        seed=SEED,
    )
    train_d = train.withColumn("label", F.col("label").cast("double"))
    started = time.monotonic()
    cv_model = cv.fit(train_d)
    cv_seconds = time.monotonic() - started
    best_i = max(range(len(grid)), key=lambda i: cv_model.avgMetrics[i])
    best_params = {_param_name(p): v for p, v in grid[best_i].items()}
    model: PipelineModel = cv_model.bestModel

    scored = with_prob_up(model.transform(test))
    gbt_metrics = classification_metrics(scored, score_col="prob_up")
    symbols = [r.symbol for r in test.select("symbol").distinct().orderBy("symbol").collect()]
    gbt_metrics["auc_by_symbol"] = {s: _auc(scored.filter(F.col("symbol") == s), "prob_up") for s in symbols}

    metrics: dict[str, Any] = {
        "rows": {"train": train.count(), "test_labelled": test.filter(F.col("label").isNotNull()).count()},
        "train_up_share": train.agg(F.avg("label")).first()[0],
        "cv": {
            "folds": cfg.folds,
            "metric": "areaUnderROC",
            "grid": [
                {"params": {_param_name(p): v for p, v in pm.items()}, "auc": float(m)}
                for pm, m in zip(grid, cv_model.avgMetrics, strict=True)
            ],
            "best_params": best_params,
            "seconds": round(cv_seconds, 1),
        },
        "gbt": gbt_metrics,
        "baselines": _baselines(train_d, test),
        "feature_importances": feature_importances(model, scored),
        "features": [*FEATURE_COLS, "symbol (one-hot)"],
    }
    return TrainResult(model=model, scored_test=scored, metrics=metrics)


def _baselines(train: DataFrame, test: DataFrame) -> dict[str, Any]:
    labelled = test.filter(F.col("label").isNotNull())
    up_share = train.agg(F.avg("label")).first()[0] or 0.0
    majority = 1 if up_share >= 0.5 else 0
    out: dict[str, Any] = {}
    maj = labelled.withColumn("pred", F.lit(majority)).withColumn("score", F.lit(0.5))
    out["majority"] = {"predicts": majority, **classification_metrics(maj, "pred", "score")}
    mom = labelled.withColumn("pred", (F.col("log_return") > 0).cast("int")).withColumn("score", F.col("log_return"))
    out["momentum"] = classification_metrics(mom, "pred", "score")
    lr_model = logistic_pipeline().fit(train)
    lr_scored = with_prob_up(lr_model.transform(labelled))
    out["logistic_regression"] = classification_metrics(lr_scored, score_col="prob_up")
    return out


def score(model: PipelineModel, rows: DataFrame, model_version: str) -> DataFrame:
    """Rows from add_label(build_features(...)) -> ML_PREDICTIONS_SCHEMA columns (plus nothing else)."""
    scored = with_prob_up(model.transform(rows))
    return scored.select(
        "symbol",
        "ts",
        "target_ts",
        "prob_up",
        "prediction",
        "label",
        F.lit(model_version).alias("model_version"),
        "date",
    )

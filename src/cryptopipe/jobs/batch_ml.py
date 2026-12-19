# Owner: B | Task: B2
"""MLlib batch job: next-hour direction model and coin clusters, from gold/indicators_1h (+ ref.fear_greed).

Stages (`--stage`):
  train     blocked-CV GBT + baselines -> models/gbt_direction/<version>/{model,metrics.json},
            test-period and newest-hour predictions -> gold/ml_predictions (and Cassandra `predictions`)
  predict   score the newest `--predict-hours` with the latest (or `--model-version`) saved model
  clusters  KMeans over the `--cluster-window-days` ending on the run date -> models/kmeans_coins/<version>/,
            gold/coin_clusters
  all       train + clusters (the daily schedule, deploy/spark/batch-ml.yaml)

The run date defaults to the newest date in gold/indicators_1h; with `--run-date` only data up to that day is used,
so a past run can be reproduced. Examples:
  python -m cryptopipe.jobs.batch_ml --local --lake-root ./data/lake --fear-greed fng.json --fast
  make batch-run JOB=batch-ml ARGS="--stage train --run-date 2025-09-30" WAIT=1
"""

from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.common.logging import get_logger
from cryptopipe.common.orchestration import check_inputs, partition_path
from cryptopipe.jobs._batch import base_parser, lake_path, lake_root, session
from cryptopipe.ml import clusters as km
from cryptopipe.ml import direction as gbt
from cryptopipe.ml import io as mlio
from cryptopipe.ml.features import add_label, assign_folds, build_features, time_split

LOG = get_logger(__name__)
JOB = "batch_ml"


def build_parser() -> argparse.ArgumentParser:
    p = base_parser(JOB, "B2: MLlib next-hour direction (GBT) and coin clusters (KMeans) from gold/indicators_1h")
    p.add_argument("--stage", choices=("train", "predict", "clusters", "all"), default="all")
    p.add_argument("--run-date", help="UTC day yyyy-MM-dd to run as of (default: newest date in indicators_1h)")
    p.add_argument("--fear-greed", help="Fear & Greed file (raw API JSON or FearGreed JSON lines) instead of Kafka")
    p.add_argument("--no-fear-greed", action="store_true", help="Do not use Fear & Greed (features flag it missing)")
    p.add_argument("--test-days", type=float, default=60, help="Last N days of the data are the test period")
    p.add_argument("--embargo-hours", type=float, default=24, help="Gap before the test period and CV boundaries")
    p.add_argument("--folds", type=int, help="Blocked CV folds (default 4, or 2 with --fast)")
    p.add_argument("--fast", action="store_true", help="One small GBT, 2 folds: tests and laptop smoke runs")
    p.add_argument("--model-version", help="predict: saved version to use (default: the latest)")
    p.add_argument("--predict-hours", type=int, default=48, help="predict: score the newest N hours")
    p.add_argument("--cluster-window-days", type=int, default=30)
    p.add_argument("--write-cassandra", action="store_true", help="Also upsert predictions into Cassandra")
    p.add_argument("--cassandra-days", type=float, default=7, help="Only the newest N days go to Cassandra")
    return p


# ---------------------------------------------------------------------------------------------------------
# Inputs


def load_indicators(spark: SparkSession, root: str, run_date: str | None) -> DataFrame:
    schema = contracts.INDICATORS_SCHEMA
    raw = spark.read.parquet(lake_path(root, contracts.GOLD_TABLES["indicators_1h"].path))
    df = raw.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields])
    return df.filter(F.col("date") <= run_date) if run_date else df


def load_fear_greed(spark: SparkSession, args: argparse.Namespace) -> tuple[DataFrame | None, str]:
    if args.no_fear_greed:
        return None, "disabled"
    if args.fear_greed:
        return mlio.read_fear_greed_file(spark, args.fear_greed), f"file:{args.fear_greed}"
    if args.local:
        LOG.warning("fear_greed_missing", extra={"job": JOB, "reason": "--local without --fear-greed"})
        return None, "none"
    try:
        fg = mlio.read_fear_greed_kafka(spark).cache()
        n = fg.count()
        if n:
            return fg, f"kafka:{contracts.TOPIC_FEAR_GREED.name} ({n} days)"
        LOG.warning("fear_greed_missing", extra={"job": JOB, "reason": "topic is empty"})
    except Exception as exc:  # noqa: BLE001  (the model still trains, with fg_missing = 1)
        LOG.warning("fear_greed_missing", extra={"job": JOB, "reason": f"{type(exc).__name__}: {exc}"[:500]})
    return None, "none"


# ---------------------------------------------------------------------------------------------------------
# Outputs


def _gold(root: str, name: str) -> str:
    return lake_path(root, contracts.GOLD_TABLES[name].path)


def _model_dir(root: str, name: str) -> str:
    return lake_path(root, contracts.LAKE_MODELS, name)


def write_predictions(spark: SparkSession, root: str, preds: DataFrame, args: argparse.Namespace) -> dict[str, int]:
    preds = preds.cache()
    out = {
        "gold_rows": mlio.write_gold_partitions(
            preds, _gold(root, "ml_predictions"), contracts.ML_PREDICTIONS_SCHEMA, keep_other="model_version"
        )
    }
    if args.write_cassandra:
        out["cassandra_rows"] = write_predictions_cassandra(spark, preds, args.cassandra_days)
    preds.unpersist()
    return out


def write_predictions_cassandra(spark: SparkSession, preds: DataFrame, days: float) -> int:
    """Upsert the newest `days` of predictions into Cassandra `predictions` (PK symbol, target_ts)."""
    from cryptopipe.config import settings

    for key, value in settings.spark_cassandra_conf().items():
        spark.conf.set(key, value)
    newest = preds.agg(F.max("ts")).first()[0]
    if newest is None:
        return 0
    rows = (
        preds.filter(F.col("ts") >= F.lit(newest - timedelta(days=days)))
        .select("symbol", "target_ts", "ts", "prob_up", "prediction", "label", "model_version")
        .withColumn("updated_at", F.current_timestamp())
    )
    n = rows.count()
    (
        rows.write.format("org.apache.spark.sql.cassandra")
        .options(keyspace=settings.cassandra_keyspace, table=contracts.CASSANDRA_PREDICTIONS)
        .mode("append")
        .save()
    )
    return n


# ---------------------------------------------------------------------------------------------------------
# Stages


def stage_train(spark: SparkSession, root: str, indicators: DataFrame, run_date: str, args) -> dict[str, Any]:
    fg, fg_source = load_fear_greed(spark, args)
    cfg = gbt.TrainConfig.fast() if args.fast else gbt.TrainConfig()
    if args.folds:
        cfg = gbt.TrainConfig(**{**cfg.__dict__, "folds": args.folds})
    labelled = add_label(build_features(indicators, fg)).persist()
    split = time_split(labelled, args.test_days, args.embargo_hours)
    train = assign_folds(split.train, cfg.folds, args.embargo_hours).persist()
    folds_present = {r.fold for r in train.select("fold").distinct().collect()}
    if len(folds_present) < cfg.folds:
        raise ValueError(
            f"training set too small: {train.count()} rows in folds {sorted(folds_present)} of {cfg.folds}; "
            "lower --test-days / --embargo-hours or add history"
        )
    test = split.test.persist()

    result = gbt.train_direction(train, test, cfg)
    model_dir = _model_dir(root, gbt.MODEL_NAME)
    version = mlio.next_version(spark, model_dir, gbt.VERSION_PREFIX, run_date)
    result.model.write().overwrite().save(lake_path(model_dir, version, "model"))
    metrics = {
        "model_version": version,
        "run_date": run_date,
        "train_end_exclusive": split.train_end,
        "test_start": split.test_start,
        "embargo_hours": args.embargo_hours,
        "fear_greed_source": fg_source,
        "config": cfg.__dict__,
        **result.metrics,
    }
    mlio.write_json(spark, lake_path(model_dir, version, "metrics.json"), metrics)
    written = write_predictions(spark, root, gbt.score(result.model, test, version), args)
    for df in (labelled, train, test):
        df.unpersist()
    return {
        "model_version": version,
        "auc": result.metrics["gbt"].get("auc"),
        "accuracy": result.metrics["gbt"].get("accuracy"),
        "baseline_auc": {k: v.get("auc") for k, v in result.metrics["baselines"].items()},
        "best_params": result.metrics["cv"]["best_params"],
        **written,
    }


def stage_predict(spark: SparkSession, root: str, indicators: DataFrame, args) -> dict[str, Any]:
    from pyspark.ml import PipelineModel

    model_dir = _model_dir(root, gbt.MODEL_NAME)
    version = args.model_version or mlio.latest_version(spark, model_dir, gbt.VERSION_PREFIX)
    if version is None:
        LOG.warning("batch_skip", extra={"job": JOB, "reason": f"no saved model under {model_dir}"})
        return {"skipped": "no model"}
    model = PipelineModel.load(lake_path(model_dir, version, "model"))
    fg, _ = load_fear_greed(spark, args)
    labelled = add_label(build_features(indicators, fg))
    newest = labelled.agg(F.max("ts")).first()[0]
    if newest is None:
        return {"skipped": "no feature rows"}
    rows = labelled.filter(F.col("ts") > F.lit(newest - timedelta(hours=args.predict_hours)))
    return {"model_version": version, **write_predictions(spark, root, gbt.score(model, rows, version), args)}


def stage_clusters(spark: SparkSession, root: str, indicators: DataFrame, run_date: str, args) -> dict[str, Any]:
    profiles = km.coin_profiles(indicators, run_date, args.cluster_window_days)
    result = km.cluster_coins(profiles)
    model_dir = _model_dir(root, km.MODEL_NAME)
    version = mlio.next_version(spark, model_dir, km.VERSION_PREFIX, run_date)
    result.model.write().overwrite().save(lake_path(model_dir, version, "model"))
    metrics = {"model_version": version, "run_date": run_date, "window_days": args.cluster_window_days,
               **result.metrics}  # fmt: skip
    mlio.write_json(spark, lake_path(model_dir, version, "metrics.json"), metrics)
    rows = mlio.write_gold_partitions(
        km.cluster_rows(result.assigned, run_date, version), _gold(root, "coin_clusters"),
        contracts.COIN_CLUSTERS_SCHEMA,
    )  # fmt: skip
    return {"model_version": version, "k": result.metrics["k"], "silhouette": result.metrics["silhouette"],
            "gold_rows": rows}  # fmt: skip


def run(spark: SparkSession, root: str, args: argparse.Namespace) -> dict[str, Any]:
    """Run the requested stages; returns a summary (also printed as one JSON line by main)."""
    table = _gold(root, "indicators_1h")
    ready_path = partition_path(table, date=args.run_date) if args.run_date else table
    if not check_inputs(spark, JOB, {"indicators_1h": ready_path}):
        return {"skipped": "input not ready"}
    indicators = load_indicators(spark, root, args.run_date).persist()
    run_date = args.run_date or indicators.agg(F.max("date")).first()[0]
    if run_date is None:
        return {"skipped": "indicators_1h is empty"}
    summary: dict[str, Any] = {"run_date": run_date}
    if args.stage in ("train", "all"):
        summary["direction"] = stage_train(spark, root, indicators, run_date, args)
    if args.stage == "predict":
        summary["predict"] = stage_predict(spark, root, indicators, args)
    if args.stage in ("clusters", "all"):
        summary["clusters"] = stage_clusters(spark, root, indicators, run_date, args)
    indicators.unpersist()
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.run_date:
        date.fromisoformat(args.run_date)
    if args.test_days <= 0 or args.embargo_hours < 0:
        parser.error("--test-days must be > 0 and --embargo-hours >= 0")
    root = lake_root(args)
    spark = session(JOB, args.local)
    summary = run(spark, root, args)
    print(json.dumps({"job": JOB, **summary}, default=str))
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main(sys.argv[1:]))

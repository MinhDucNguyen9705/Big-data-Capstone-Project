# Owner: B | Task: B2
"""batch_ml end to end on a temp lake: synthetic gold/indicators_1h in, models + gold tables out."""

import json

import pytest
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.jobs import batch_ml
from cryptopipe.ml import io as mlio

from .conftest import fear_greed_file, write_lake


@pytest.fixture(scope="module")
def lake(synthetic, tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    write_lake(synthetic, root)
    fng = fear_greed_file(root / "fng.json")
    return root, fng


def _run(spark, root, *args):
    parsed = batch_ml.build_parser().parse_args(["--local", "--lake-root", str(root), *args])
    return batch_ml.run(spark, f"file://{root}", parsed)


def _gold(spark, root, name):
    t = contracts.GOLD_TABLES[name]
    return spark.read.schema(t.schema).parquet(f"file://{root}/{t.path}")


def test_all_stages_write_models_and_gold_tables(spark, lake):
    root, fng = lake
    summary = _run(spark, root, "--fast", "--test-days", "7", "--fear-greed", str(fng))
    assert summary["run_date"] == "2025-09-30"
    d, c = summary["direction"], summary["clusters"]
    assert d["model_version"] == "gbt-20250930-1" and c["model_version"] == "kmeans-20250930-1"
    assert d["gold_rows"] > 0 and c["gold_rows"] == 3

    metrics = json.loads((root / "models/gbt_direction/gbt-20250930-1/metrics.json").read_text())
    assert metrics["fear_greed_source"].startswith("file:")
    assert {"gbt", "baselines", "cv", "feature_importances", "test_start"} <= set(metrics)
    assert (root / "models/gbt_direction/gbt-20250930-1/model/metadata").exists()
    assert (root / "models/kmeans_coins/kmeans-20250930-1/metrics.json").exists()

    preds = _gold(spark, root, "ml_predictions")
    assert preds.groupBy("symbol", "ts", "model_version").count().filter("count > 1").count() == 0
    assert _gold(spark, root, "coin_clusters").count() == 3


def test_rerun_adds_a_version_and_keeps_the_old_predictions(spark, lake):
    root, fng = lake
    _run(spark, root, "--stage", "train", "--fast", "--test-days", "7", "--fear-greed", str(fng))
    versions = {
        r.model_version for r in _gold(spark, root, "ml_predictions").select("model_version").distinct().collect()
    }
    assert {"gbt-20250930-1", "gbt-20250930-2"} <= versions
    assert mlio.latest_version(spark, f"file://{root}/models/gbt_direction", "gbt") == "gbt-20250930-2"


def test_predict_uses_the_latest_model(spark, lake):
    root, fng = lake
    summary = _run(spark, root, "--stage", "predict", "--predict-hours", "6", "--fear-greed", str(fng))
    assert summary["predict"]["model_version"] == mlio.latest_version(
        spark, f"file://{root}/models/gbt_direction", "gbt"
    )
    assert summary["predict"]["gold_rows"] >= 6 * 3


def test_run_date_limits_the_data(spark, lake):
    root, fng = lake
    summary = _run(spark, root, "--stage", "clusters", "--run-date", "2025-09-20", "--cluster-window-days", "10")
    assert summary["run_date"] == "2025-09-20"
    rows = _gold(spark, root, "coin_clusters").filter(F.col("date") == "2025-09-20")
    assert rows.count() == 3


def test_missing_input_is_a_skip(spark, tmp_path):
    assert _run(spark, tmp_path, "--fast") == {"skipped": "input not ready"}


def test_too_little_history_fails_clearly(spark, lake):
    root, _ = lake
    with pytest.raises(ValueError, match="training set too small"):
        _run(spark, root, "--stage", "train", "--fast", "--no-fear-greed", "--test-days", "29")

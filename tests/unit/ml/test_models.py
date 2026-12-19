# Owner: B | Task: B2
import pytest
from pyspark.sql import functions as F

from cryptopipe import contracts
from cryptopipe.ml import clusters as km
from cryptopipe.ml import direction as gbt
from cryptopipe.ml.features import add_label, assign_folds, build_features, time_split


@pytest.fixture(scope="module")
def trained(synthetic):
    labelled = add_label(build_features(synthetic)).cache()
    split = time_split(labelled, test_days=7, embargo_hours=24)
    cfg = gbt.TrainConfig.fast()
    train = assign_folds(split.train, cfg.folds, 24).cache()
    return gbt.train_direction(train, split.test.cache(), cfg), split


def test_gbt_learns_a_planted_signal_and_beats_majority(trained):
    result, _ = trained
    m = result.metrics
    # the synthetic return sign repeats with p = 0.85: a correct, leak-free pipeline finds it
    assert m["gbt"]["auc"] > 0.7
    assert m["gbt"]["accuracy"] > m["baselines"]["majority"]["accuracy"]
    assert m["baselines"]["majority"]["auc"] == pytest.approx(0.5)
    assert set(m["baselines"]) == {"majority", "momentum", "logistic_regression"}
    assert m["cv"]["best_params"] and len(m["cv"]["grid"]) == 1
    assert m["feature_importances"] and all("feature" in f for f in m["feature_importances"])
    assert set(m["gbt"]["auc_by_symbol"]) == {"BTC-USDT", "ETH-USDT", "SOL-USDT"}


def test_score_matches_the_prediction_contract(trained):
    result, split = trained
    out = gbt.score(result.model, split.test, "gbt-20250930-1")
    expected = contracts.ML_PREDICTIONS_SCHEMA
    assert out.columns == expected.fieldNames()
    rows = out.collect()
    assert all(0.0 <= r.prob_up <= 1.0 and r.prediction == int(r.prob_up >= 0.5) for r in rows)
    # the newest hour of every symbol has no label yet: it is the live prediction
    newest = out.groupBy("symbol").agg(F.max("ts").alias("ts")).join(out, ["symbol", "ts"])
    assert newest.filter(F.col("label").isNotNull()).count() == 0


def test_kmeans_clusters_coins(synthetic):
    run_date = synthetic.agg(F.max("date")).first()[0]
    profiles = km.coin_profiles(synthetic, run_date, window_days=30)
    assert profiles.count() == 3
    res = km.cluster_coins(profiles)
    assert res.metrics["k"] == 2  # only k < number of coins is tried
    rows = km.cluster_rows(res.assigned, run_date, "kmeans-20250930-1")
    assert rows.columns == contracts.COIN_CLUSTERS_SCHEMA.fieldNames()
    assert {r.cluster_id for r in rows.collect()} <= {0, 1}
    assert all(r.distance >= 0 for r in rows.collect())
    btc = profiles.filter("symbol = 'BTC-USDT'").first()
    assert btc.beta_btc == pytest.approx(1.0)


def test_kmeans_needs_enough_coins(synthetic):
    run_date = synthetic.agg(F.max("date")).first()[0]
    two = km.coin_profiles(synthetic.filter("symbol != 'SOL-USDT'"), run_date, 30)
    with pytest.raises(ValueError, match="need at least"):
        km.cluster_coins(two)

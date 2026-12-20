# Owner: B | Task: B2
from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from cryptopipe.ml import io as mlio
from cryptopipe.ml.features import FEATURE_COLS, add_label, assign_folds, build_features, time_split

from .conftest import fear_greed_file


def test_features_have_no_nulls_after_warmup(fixture_indicators):
    feats = build_features(fixture_indicators)
    assert feats.count() > 0
    nulls = feats.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in FEATURE_COLS]).first().asDict()
    assert all(v == 0 for v in nulls.values()), nulls
    # warm-up: sma_50 needs 50 bars, so the first 49 hours of every symbol are dropped
    first = feats.groupBy("symbol").agg(F.min("ts").alias("t")).collect()
    raw_first = {r.symbol: r.t for r in fixture_indicators.groupBy("symbol").agg(F.min("ts").alias("t")).collect()}
    for r in first:
        assert r.t >= raw_first[r.symbol] + timedelta(hours=49)


def test_label_is_next_hour_direction_and_null_on_gaps(fixture_indicators):
    sym = "BTC-USDT"
    feats = build_features(fixture_indicators).filter(F.col("symbol") == sym)
    rows = feats.orderBy("ts").collect()
    gap_ts = rows[10].ts  # remove one bar -> the bar before it has no next-hour label
    labelled = {r.ts: r for r in add_label(feats.filter(F.col("ts") != F.lit(gap_ts))).collect()}
    for prev, nxt in zip(rows, rows[1:], strict=False):
        if prev.ts == gap_ts or nxt.ts == gap_ts:
            continue
        assert labelled[prev.ts].label == int(nxt.close > prev.close)
        assert labelled[prev.ts].target_ts == prev.ts + timedelta(hours=1)
    assert labelled[rows[9].ts].label is None  # next bar missing
    assert labelled[rows[-1].ts].label is None  # newest hour: the live prediction


def test_features_do_not_look_ahead(synthetic):
    """Changing every bar after T must not change any feature of a row at or before T."""
    cut = synthetic.agg(F.min("ts")).first()[0] + timedelta(days=10)
    changed = synthetic.withColumn(
        "close", F.when(F.col("ts") > F.lit(cut), F.col("close") * 3).otherwise(F.col("close"))
    ).withColumn("volume", F.when(F.col("ts") > F.lit(cut), F.lit(1e9)).otherwise(F.col("volume")))
    a = build_features(synthetic).filter(F.col("ts") <= F.lit(cut))
    b = build_features(changed).filter(F.col("ts") <= F.lit(cut))
    cols = ["symbol", "ts", *FEATURE_COLS]
    assert a.select(cols).exceptAll(b.select(cols)).count() == 0


def test_fear_greed_uses_previous_day_and_flags_missing(spark, fixture_indicators, tmp_path):
    fg = mlio.read_fear_greed_file(spark, str(fear_greed_file(tmp_path / "fng.json")))
    by_day = {r.day: r.fg_value for r in fg.collect()}
    feats = build_features(fixture_indicators, fg).collect()
    for r in feats:
        prev = (date.fromisoformat(r.date) - timedelta(days=1)).isoformat()
        assert r.fg_missing == 0.0
        assert r.fg_value == pytest.approx(by_day[prev] / 100)
    none = build_features(fixture_indicators).first()
    assert none.fg_missing == 1.0 and none.fg_value == 0.5


def test_fear_greed_parser_reads_the_repo_fixture(fixtures_dir):
    rows = mlio.parse_fear_greed_text((fixtures_dir / "fear_greed.json").read_text())
    assert rows and all(0 <= v <= 100 for _, v in rows)
    assert [d for d, _ in rows] == sorted({d for d, _ in rows})
    jsonl = '{"value": 40, "classification": "Fear", "ts": 1756684800000}\n'
    assert mlio.parse_fear_greed_text(jsonl) == [("2025-09-01", 40.0)]


def test_time_split_and_blocked_folds(synthetic):
    labelled = add_label(build_features(synthetic))
    split = time_split(labelled, test_days=5, embargo_hours=24)
    max_train = split.train.agg(F.max("ts")).first()[0]
    min_test = split.test.agg(F.min("ts")).first()[0]
    assert max_train + timedelta(hours=24) <= min_test
    assert split.train.filter(F.col("label").isNull()).count() == 0

    folded = assign_folds(split.train, folds=3, purge_hours=12)
    agg = folded.groupBy("fold").agg(F.min("ts").alias("lo"), F.max("ts").alias("hi"))
    spans = {r.fold: (r.lo, r.hi) for r in agg.collect()}
    assert sorted(spans) == [0, 1, 2]
    for i in (0, 1):  # contiguous blocks in time order, with a purge gap between them
        assert spans[i][1] + timedelta(hours=12) <= spans[i + 1][0] + timedelta(hours=1)
    assert dict((f.name, f.dataType.simpleString()) for f in folded.schema.fields)["fold"] == "int"


def test_time_split_on_empty_input_raises(spark, synthetic):
    empty = add_label(build_features(synthetic.limit(0)))
    with pytest.raises(ValueError, match="no feature rows"):
        time_split(empty, 5, 24)

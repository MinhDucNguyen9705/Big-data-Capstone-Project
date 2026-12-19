from datetime import UTC, datetime

import pytest

from cryptopipe.serving import statistics as s


def returns(spark):
    rows = []
    for hour, value in [(0, 1.0), (1, 2.0), (2, 4.0)]:
        for symbol, scale in [("BTC-USDT", 1.0), ("ETH-USDT", 2.0), ("FLAT-USDT", 0.0)]:
            rows.append((symbol, datetime(2025, 9, 30, hour, tzinfo=UTC), scale * value))
    # Future values must not influence the requested day's correlation or beta.
    rows.extend(
        [
            ("BTC-USDT", datetime(2025, 10, 1, tzinfo=UTC), 100.0),
            ("ETH-USDT", datetime(2025, 10, 1, tzinfo=UTC), -100.0),
        ]
    )
    return spark.createDataFrame(rows, "symbol string, ts timestamp, log_return double")


def test_correlations_and_beta_have_exact_pairs_no_future_or_constant_series(spark):
    frame = returns(spark)
    corr = s.correlations(s.paired_returns(frame), "2025-09-30").collect()
    assert len(corr) == 1
    assert (corr[0].symbol_a, corr[0].symbol_b, corr[0].n_obs) == ("BTC-USDT", "ETH-USDT", 3)
    assert corr[0].corr == pytest.approx(1)
    beta = {r.symbol: r.beta for r in s.rolling_beta(frame, "2025-09-30").collect()}
    assert beta["BTC-USDT"] == pytest.approx(1)
    assert beta["ETH-USDT"] == pytest.approx(2)


def test_missing_hour_does_not_count_as_lag_one(spark):
    frame = spark.createDataFrame(
        [("BTC-USDT", datetime(2025, 9, 30, h, tzinfo=UTC), float(h)) for h in (0, 2, 3)],
        "symbol string, ts timestamp, log_return double",
    )
    row = s.autocorrelation(frame, "2025-09-30", lags=(1,)).first()
    assert row.n_obs == 1


def test_daily_bars_have_vwap_and_gap_aware_volatility(spark):
    bars = spark.createDataFrame(
        [
            ("BTC-USDT", datetime(2025, 9, 30, 0, 0, tzinfo=UTC), 10.0, 13.0, 9.0, 12.0, 2.0, 24.0, 3),
            ("BTC-USDT", datetime(2025, 9, 30, 0, 1, tzinfo=UTC), 12.0, 16.0, 11.0, 15.0, 3.0, 45.0, 4),
            ("BTC-USDT", datetime(2025, 9, 30, 0, 3, tzinfo=UTC), 15.0, 20.0, 14.0, 18.0, 1.0, 18.0, 2),
        ],
        "symbol string, ts timestamp, open double, high double, low double, close double, "
        "volume double, quote_volume double, trades long",
    )
    row = s.daily_stats(bars, ["2025-09-30"]).first()
    assert (row.open, row.close, row.high, row.low, row.trades) == (10, 18, 20, 9, 9)
    assert row.vwap == pytest.approx(87 / 6)
    assert row.volatility_1m is None  # only one consecutive minute return: sample stddev undefined


def test_batch_job_exports_snapshots_and_reruns_without_duplicates(spark, tmp_path):
    from cryptopipe.jobs.batch_stats import build_parser, run
    from cryptopipe.serving.data import load_snapshots

    source = spark.createDataFrame(
        [
            (
                "binance",
                "BTC-USDT",
                "1m",
                int(datetime(2025, 9, 30, h, tzinfo=UTC).timestamp() * 1000),
                10.0,
                12.0,
                9.0,
                float(10 + h),
                1.0,
                11.0,
                1,
                "2025-09-30",
            )
            for h in range(3)
        ],
        "exchange string, symbol string, interval string, open_ts long, open double, high double, low double, "
        "close double, volume double, quote_volume double, trades long, date string",
    )
    root = str(tmp_path / "lake")
    source.write.partitionBy("date").parquet(root + "/silver/klines")
    args = build_parser().parse_args(["--dates", "2025-09-30", "--export-serving"])
    for _ in range(2):
        result = run(spark, root, args)
        assert result["rows"]["daily_stats"] == 1
    tables, manifest = load_snapshots(root + "/_profile/serving")
    assert len(tables["daily_stats"]) == 1
    assert not manifest["tables"]["ml_predictions"]["available"]
    with pytest.raises(ValueError, match="missing"):
        run(spark, root, build_parser().parse_args(["--dates", "2025-10-01"]))

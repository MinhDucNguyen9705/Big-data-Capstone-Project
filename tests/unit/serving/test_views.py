from datetime import UTC, datetime

import pandas as pd
import pytest

from cryptopipe.serving.views import correlation_matrix, cutover_example, merge_candles, merge_daily

CUTOVER = datetime(2025, 10, 1, tzinfo=UTC)


def candle(ts, **kwargs):
    return dict(
        symbol="BTC-USDT",
        ts=ts,
        open=10.0,
        high=12.0,
        low=9.0,
        close=11.0,
        volume=2.0,
        quote_volume=21.0,
        trades=3,
        **kwargs,
    )


def test_merge_has_exact_utc_boundary_and_no_double_count():
    history = pd.DataFrame([candle("2025-09-30T23:59:00Z"), candle("2025-10-01T00:00:00Z")])
    live = pd.DataFrame(
        [candle("2025-09-30T23:59:00Z", exchange="binance"), candle("2025-10-01T00:00:00Z", exchange="binance")]
    )
    out = merge_candles(history, live, CUTOVER)
    assert list(out.layer) == ["batch", "realtime"]
    assert out.volume.sum() == 4
    assert merge_candles(history, live, CUTOVER, "coinbase").empty
    assert len(merge_candles(history, pd.DataFrame(), CUTOVER)) == 1


def test_daily_view_replaces_today_instead_of_adding_it():
    history = pd.DataFrame(
        [
            dict(symbol="BTC-USDT", date="2025-09-30", volume=100.0, n_bars=1440),
            dict(symbol="BTC-USDT", date="2025-10-01", volume=999.0),
        ]
    )
    live = pd.DataFrame([candle("2025-10-01T00:00:00Z", exchange="binance")])
    out = merge_daily(history, live, CUTOVER)
    assert list(out.volume) == [100, 2]
    assert list(out.preliminary) == [False, True]
    with pytest.raises(ValueError, match="midnight"):
        merge_candles(pd.DataFrame(), pd.DataFrame(), "2025-10-01T12:00:00Z")


def test_daily_view_accepts_cassandra_window_start_column():
    # Live candles from Cassandra ohlcv_1m carry window_start, not ts (crashed the Statistics tab in live mode).
    live = pd.DataFrame([candle("2025-10-01T00:00:00Z", exchange="binance")]).rename(columns={"ts": "window_start"})
    out = merge_daily(pd.DataFrame(), live, CUTOVER)
    assert list(out.date) == ["2025-10-01"]
    assert list(out.volume) == [2]


def test_heatmap_is_symmetric_latest_day_and_unknown_pairs_stay_missing():
    frame = pd.DataFrame(
        [
            dict(date="2025-09-29", symbol_a="A", symbol_b="B", corr=0.1),
            dict(date="2025-09-30", symbol_a="A", symbol_b="B", corr=0.9),
            dict(date="2025-09-30", symbol_a="A", symbol_b="C", corr=0.4),
        ]
    )
    matrix = correlation_matrix(frame)
    assert matrix.loc["A", "B"] == matrix.loc["B", "A"] == 0.9
    assert matrix.loc["A", "A"] == 1
    assert pd.isna(matrix.loc["B", "C"])


def test_cutover_teaching_scenario_demonstrates_ownership_without_changing_input():
    reference = pd.DataFrame([candle("2025-09-30T23:59:00Z")])
    original = reference.copy(deep=True)
    batch, live, merged = cutover_example(reference)
    assert (len(batch), len(live), len(merged)) == (2, 2, 2)
    assert list(merged.layer) == ["batch", "realtime"]
    assert list(merged.volume) == [1, 2]
    pd.testing.assert_frame_equal(reference, original)

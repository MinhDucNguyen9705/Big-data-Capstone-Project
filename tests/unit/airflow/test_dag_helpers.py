"""The Airflow-free half of deploy/airflow/dags. The DAG files themselves are imported when the image is built
(docker/airflow/Dockerfile)."""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[3] / "deploy" / "airflow" / "dags"))

from cryptodag import checks  # noqa: E402
from cryptodag.plan import SYMBOLS, plan_chunks  # noqa: E402

from cryptopipe.symbols import load_symbols  # noqa: E402

TODAY = date(2026, 1, 10)


def days(chunks):
    return [d for c in chunks for d in c["dates"].split(",")]


def test_default_symbols_are_the_tracked_ones():
    assert sorted(SYMBOLS.split(",")) == sorted(e.binance for e in load_symbols().entries if e.binance)


def test_trades_are_split_into_small_chunks_without_gaps():
    chunks = plan_chunks("trades", "2025-09-01", "2025-09-30", TODAY)
    assert len(chunks) == 10
    assert days(chunks) == [f"2025-09-{d:02}" for d in range(1, 31)]
    assert chunks[0] == {
        "kind": "trades", "start": "2025-09-01", "end": "2025-09-03",
        "periods": "2025-09-01,2025-09-02,2025-09-03", "dates": "2025-09-01,2025-09-02,2025-09-03",
    }  # fmt: skip
    assert len(plan_chunks("trades", "2025-09-01", "2025-09-04", TODAY)) == 2


def test_klines_cover_whole_months_across_a_year_end():
    chunks = plan_chunks("klines", "2024-01-15", "2025-12-02", date(2026, 3, 1))
    assert len(chunks) == 4
    assert (chunks[0]["start"], chunks[-1]["end"]) == ("2024-01-01", "2025-12-31")
    assert chunks[0]["periods"] == "2024-01,2024-02,2024-03,2024-04,2024-05,2024-06"
    every = days(chunks)
    assert len(every) == len(set(every)) == 366 + 365


def test_klines_of_the_current_month_use_daily_files_up_to_yesterday():
    (chunk,) = plan_chunks("klines", "2025-11-20", "2026-01-05", TODAY)
    assert (chunk["start"], chunk["end"]) == ("2025-11-01", "2026-01-09")
    periods = chunk["periods"].split(",")
    assert "2025-11" in periods and "2025-11-30" not in periods
    assert {"2025-12", "2025-12-31", "2026-01", "2026-01-09"} <= set(periods)
    assert "2026-01-10" not in periods


@pytest.mark.parametrize(
    ("kind", "start", "end"),
    [
        ("trades", "2025-09-02", "2025-09-01"),
        ("trades", "2026-01-09", "2026-01-10"),  # today is not in the archive yet
        ("klines", "2025-12-01", "2026-01-10"),
        ("candles", "2025-09-01", "2025-09-01"),
    ],
)
def test_impossible_ranges_are_refused(kind, start, end):
    with pytest.raises(ValueError):
        plan_chunks(kind, start, end, TODAY)


def test_checks_accept_only_real_dates():
    assert "DATE '2025-09-01'" in " ".join(checks.backfill_checks("trades", ["2025-09-01"], 10).values())
    with pytest.raises(ValueError):
        checks.backfill_checks("klines", ["2025-09-01' OR 1=1 --"], 10)


class FakeTrino:
    def __init__(self, rows):
        self.rows, self.description = rows, [("date",), ("duplicates",)]

    def connect(self, **_):
        return self

    cursor = connect

    def execute(self, sql):
        self.sql = sql

    def fetchall(self):
        return self.rows if "duplicates" in self.sql else []


def test_a_long_range_stays_one_query_stage():
    days = [str(date(2025, 1, 1) + timedelta(days=i)) for i in range(180)]
    assert all("UNION" not in sql for sql in checks.backfill_checks("klines", days, 10).values())


def test_a_check_that_returns_rows_fails_the_task(monkeypatch, capsys):
    queries = checks.backfill_checks("trades", ["2025-09-01"], 10)
    for rows, passes in (([], True), ([("2025-09-01", 7)], False)):
        fake = FakeTrino(rows)
        monkeypatch.setitem(sys.modules, "trino", type("trino", (), {"dbapi": fake}))
        if passes:
            checks.run_checks(queries)
        else:
            with pytest.raises(ValueError, match="no duplicate trades on 2025-09-01"):
                checks.run_checks(queries)
    assert "'duplicates': '7'" in capsys.readouterr().out

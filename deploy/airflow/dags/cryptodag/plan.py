"""Backfill planning: split a date range into chunks that one download pod and one Spark job can hold.

No Airflow import here, so the unit tests run in the project's own environment.
"""

from __future__ import annotations

import calendar
from datetime import UTC, date, datetime, timedelta

SYMBOLS = "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT,ADAUSDT,DOGEUSDT,AVAXUSDT,LINKUSDT,LTCUSDT"
TRADE_DAYS = 3  # 10 symbols x 3 days = about 3 GB of CSV and 40M trades
KLINE_MONTHS = 6  # 10 symbols x 6 months = 2.6M bars


def _months(start: date, end: date) -> list[date]:
    months, current = [], start.replace(day=1)
    while current <= end:
        months.append(current)
        current = (current + timedelta(days=31)).replace(day=1)
    return months


def plan_chunks(kind: str, start: str, end: str, today: date | None = None) -> list[dict[str, str]]:
    """Chunks of `[start, end]`, oldest first. Each has the download range, the file `periods` that
    `batch_load_archive --periods` reads, and the event `dates` that `batch_silver --dates` rebuilds.

    Trades are loaded by day. Klines are loaded by whole month, up to yesterday for the current month.
    """
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    today = today or datetime.now(UTC).date()
    if last < first:
        raise ValueError(f"end {end} is before start {start}")
    if last >= today:
        raise ValueError(f"{end} is not published yet: the archive ends yesterday")
    if kind == "trades":
        days = _days(first, last)
        groups = [days[i : i + TRADE_DAYS] for i in range(0, len(days), TRADE_DAYS)]
        return [_chunk(kind, g, [d.isoformat() for d in g]) for g in groups]
    if kind != "klines":
        raise ValueError(f"kind must be trades or klines, got {kind!r}")
    months = _months(first, last)
    # A month that just ended may not have its monthly file yet; the downloader then fetches the daily ones.
    recent = (today.replace(day=1) - timedelta(days=1)).replace(day=1)
    chunks = []
    for i in range(0, len(months), KLINE_MONTHS):
        days, periods = [], []
        for month in months[i : i + KLINE_MONTHS]:
            month_end = month.replace(day=calendar.monthrange(month.year, month.month)[1])
            month_days = _days(month, min(month_end, today - timedelta(days=1)))
            days += month_days
            periods.append(f"{month:%Y-%m}")
            if month >= recent:
                periods += [d.isoformat() for d in month_days]
        chunks.append(_chunk(kind, days, periods))
    return chunks


def _days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def _chunk(kind: str, days: list[date], periods: list[str]) -> dict[str, str]:
    dates = [d.isoformat() for d in days]
    return {"kind": kind, "start": dates[0], "end": dates[-1], "periods": ",".join(periods), "dates": ",".join(dates)}

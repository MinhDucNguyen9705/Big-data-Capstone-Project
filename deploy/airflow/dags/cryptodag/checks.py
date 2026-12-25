"""Data quality rules as SQL over the lake (Trino). Every query returns the offending rows: none = pass.

Checks fail the task, so nothing downstream (gold, ML) is built on bad data.
"""

from __future__ import annotations

import os
from datetime import date


def _dates(dates: list[str]) -> str:
    return ", ".join(f"DATE '{date.fromisoformat(d)}'" for d in dates)


def _no_duplicates(table: str, key: str, where: str) -> str:
    # DISTINCT over a 64-bit hash of the key: over the strings themselves 40M trades need gigabytes.
    return (
        f"SELECT date, count(*) - count(DISTINCT xxhash64(to_utf8({key}))) AS duplicates "
        f"FROM lake.silver.{table} WHERE {where} GROUP BY date "
        f"HAVING count(*) <> count(DISTINCT xxhash64(to_utf8({key})))"
    )


TRADE_KEY = "exchange || '|' || symbol || '|' || trade_id"
KLINE_KEY = "exchange || '|' || symbol || '|' || \"interval\" || '|' || cast(open_ts AS varchar)"


def backfill_checks(kind: str, dates: list[str], symbols: int) -> dict[str, str]:
    days = _dates(dates)
    # VALUES, not UNION ALL: a stage per day passes Trino's limit of 150 stages on a half-year chunk.
    expected = ", ".join(f"(DATE '{date.fromisoformat(d)}')" for d in dates)
    checks = {
        "every requested day has every symbol": (
            f"SELECT d.date, count(DISTINCT s.symbol) AS symbols FROM (VALUES {expected}) d(date) "
            f"LEFT JOIN lake.silver.{kind} s ON s.date = d.date GROUP BY d.date "
            f"HAVING count(DISTINCT s.symbol) < {int(symbols)}"
        ),
    }
    if kind == "trades":
        for d in dates:  # one day at a time bounds the memory of the query
            checks[f"no duplicate trades on {d}"] = _no_duplicates(
                "trades", TRADE_KEY, f"date = DATE '{date.fromisoformat(d)}'"
            )
    else:
        checks["no duplicate klines"] = _no_duplicates("klines", KLINE_KEY, f"date IN ({days})")
        checks["1440 one-minute bars per symbol and day"] = (
            "SELECT date, symbol, count(*) AS bars FROM lake.silver.klines "
            f"WHERE date IN ({days}) AND exchange = 'binance' AND \"interval\" = '1m' "
            "GROUP BY date, symbol HAVING count(*) <> 1440"
        )
    return checks


def hourly_checks() -> dict[str, str]:
    recent = "date >= current_date - INTERVAL '1' DAY"
    return {
        "silver holds every symbol bronze received today": (
            "SELECT b.symbol FROM (SELECT DISTINCT key AS symbol FROM lake.bronze.trades "
            "WHERE date = current_date AND kafka_ts < now() - INTERVAL '1' HOUR) b "
            "LEFT JOIN (SELECT DISTINCT symbol FROM lake.silver.trades WHERE date = current_date) s "
            "ON s.symbol = b.symbol WHERE s.symbol IS NULL"
        ),
        # Bronze itself being old means the producers or the stream are down.
        "newest trade is at most 2 hours old": (
            f"SELECT max(event_time) AS newest FROM lake.silver.trades WHERE {recent} "
            "HAVING coalesce(max(event_time), TIMESTAMP '1970-01-01 00:00:00 UTC') < now() - INTERVAL '2' HOUR"
        ),
        "no duplicate trades": _no_duplicates("trades", TRADE_KEY, recent),
        "no duplicate klines": _no_duplicates("klines", KLINE_KEY, recent),
    }


def run_checks(checks: dict[str, str]) -> None:
    """Run every check, print each verdict, raise if any returned rows."""
    import trino

    connection = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino.query"), port=8080, user="airflow", request_timeout=300
    )
    failed = []
    for name, sql in checks.items():
        cursor = connection.cursor()
        cursor.execute(sql)
        rows = cursor.fetchall()
        print(f"{'FAIL' if rows else 'ok  '} {name}")
        if rows:
            columns = [c[0] for c in cursor.description]
            for row in rows[:10]:
                print("     ", dict(zip(columns, map(str, row), strict=True)))
            failed.append(f"{name} ({len(rows)} rows)")
    if failed:
        raise ValueError("data quality: " + "; ".join(failed))

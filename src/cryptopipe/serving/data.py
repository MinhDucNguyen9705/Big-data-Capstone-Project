# Owner: E | Task: E2/E3
"""Bounded readers for fixtures, published HDFS snapshots and Cassandra. Live errors never fall back to fixtures."""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pandas as pd

TABLES = (
    "indicators_1m",
    "indicators_1h",
    "close_matrix_1h",
    "spread_1m",
    "correlations",
    "ml_predictions",
    "coin_clusters",
    "graph_pagerank",
    "graph_components",
    "arbitrage_cycles",
    "daily_stats",
    "return_distribution",
    "autocorrelation",
    "rolling_beta",
)
FIXTURE_TABLES = (*TABLES, "alerts", "top_movers")


def read_json(location: str) -> dict:
    if location.startswith(("http://", "https://")):
        with httpx.Client(timeout=15, follow_redirects=True) as client:
            response = client.get(location, params={"op": "OPEN", "user.name": "serving"})
            response.raise_for_status()
            return response.json()
    return json.loads(Path(location).read_text())


def load_snapshots(location: str) -> tuple[dict[str, pd.DataFrame], dict]:
    manifest = read_json(f"{location.rstrip('/')}/manifest.json")
    tables = {}
    for name in TABLES:
        info = manifest["tables"].get(name, {})
        if info.get("available"):
            relative = info["file"]
            if ".." in relative or relative.startswith(("/", "http:", "https:")):
                raise ValueError("snapshot file must be relative to the published directory")
            tables[name] = pd.DataFrame(read_json(f"{location.rstrip('/')}/{relative}")["rows"])
        else:
            tables[name] = pd.DataFrame()
    return tables, manifest


def load_fixtures(directory: str) -> tuple[dict[str, pd.DataFrame], dict]:
    tables = {}
    for name in FIXTURE_TABLES:
        path = Path(directory) / f"{name}.jsonl"
        supplemental = Path(__file__).parent / "fixtures" / f"{name}.jsonl"
        # E's correlation fixture is calculated from the displayed hourly series; the shared one is a contract stub.
        if (name == "correlations" and supplemental.exists()) or not path.exists():
            path = supplemental
        tables[name] = pd.read_json(path, lines=True, convert_dates=False) if path.exists() else pd.DataFrame()
    metadata = {
        name: {
            "available": not frame.empty,
            "rows": len(frame),
            "truncated": False,
            "latest_date": str(frame["date"].max()) if "date" in frame and not frame.empty else None,
        }
        for name, frame in tables.items()
    }
    return tables, {"mode": "fixtures", "built_at": None, "tables": metadata}


def read_realtime(symbol: str, start: datetime, end: datetime, settings=None) -> dict[str, pd.DataFrame]:
    """Bound each query by partition, time and limit; up to seven UTC days, no ALLOW FILTERING."""
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster

    from cryptopipe.config import Settings

    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("timestamps must include a timezone")
    if not timedelta(0) < end - start <= timedelta(days=7):
        raise ValueError("live range must be positive and at most seven days")
    settings = settings or Settings()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", settings.cassandra_keyspace):
        raise ValueError("invalid Cassandra keyspace")
    auth = (
        PlainTextAuthProvider(username=settings.cassandra_username, password=settings.cassandra_password)
        if settings.cassandra_username
        else None
    )
    cluster = Cluster(settings.cassandra_host_list, auth_provider=auth)
    session = None
    try:
        session = cluster.connect(settings.cassandra_keyspace)
        result = {}
        for table, clock, limit in (("ohlcv_1m", "window_start", 2880), ("alerts", "event_ts", 1000)):
            query = session.prepare(
                f"SELECT * FROM {settings.cassandra_keyspace}.{table} WHERE symbol=? AND day=? "
                f"AND {clock}>=? AND {clock}<? LIMIT {limit}"
            )
            rows = []
            day = start.astimezone(UTC).date()
            while day <= end.astimezone(UTC).date():
                rows.extend(r._asdict() for r in session.execute(query, (symbol, day, start, end)))
                day += timedelta(days=1)
            result[table] = pd.DataFrame(rows)
        query = session.prepare(f"SELECT * FROM {settings.cassandra_keyspace}.top_movers WHERE board=? LIMIT 100")
        result["top_movers"] = pd.DataFrame(
            [r._asdict() for board in ("5m", "1h") for r in session.execute(query, (board,))]
        )
        return result
    finally:
        if session is not None:
            session.shutdown()
        cluster.shutdown()


def default_fixture_dir() -> str:
    return os.environ.get("SERVING_FIXTURES", str(Path(__file__).resolve().parents[3] / "tests/fixtures/gold"))

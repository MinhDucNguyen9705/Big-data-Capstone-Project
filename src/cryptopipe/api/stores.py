"""Blocking readers of Cassandra and Trino; the app runs them in threads. Every query is bounded."""

from __future__ import annotations

import threading
from datetime import UTC, date, datetime, timedelta
from typing import Any

from cryptopipe.api.candles import INTERVALS, Bar
from cryptopipe.api.settings import ApiSettings
from cryptopipe.config import Settings

SILVER_TAIL_MS = 120_000
# contracts.CORRELATION_EDGE_MIN, the edge threshold of batch_graph's correlation graph. Not imported: contracts needs
# pyspark, which the API image does not have (test_network_threshold_matches_the_contract keeps them equal).
CORRELATION_EDGE_MIN = 0.8
QUOTES = {"USDT": "binance", "USD": "coinbase"}  # the quote asset of each exchange in batch_graph's market graph


def _epoch(value: datetime) -> int:
    return int((value if value.tzinfo else value.replace(tzinfo=UTC)).timestamp())


def _epoch_ms(value: datetime) -> int:
    return int((value if value.tzinfo else value.replace(tzinfo=UTC)).timestamp() * 1000)


def _iso(value: Any) -> Any:
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).astimezone(UTC).isoformat().replace("+00:00", "Z")
    return value.isoformat() if isinstance(value, date) else value


class CassandraStore:
    """Speed layer: latest prices, minute candles, alerts, movers, predictions."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self._session = None
        self._prepared: dict[str, Any] = {}
        self._lock = threading.Lock()

    def _connect(self):
        with self._lock:
            if self._session is None:
                from cassandra.auth import PlainTextAuthProvider
                from cassandra.cluster import Cluster

                s = self.settings
                auth = (
                    PlainTextAuthProvider(s.cassandra_username, s.cassandra_password) if s.cassandra_username else None
                )
                cluster = Cluster(s.cassandra_host_list, auth_provider=auth, connect_timeout=10)
                try:
                    self._session = cluster.connect(s.cassandra_keyspace)
                except Exception:
                    cluster.shutdown()
                    raise
                self._session.default_timeout = 10
            return self._session

    def _query(self, cql: str, parameters: list[tuple]) -> list[dict[str, Any]]:
        session = self._connect()
        with self._lock:
            statement = self._prepared.get(cql) or self._prepared.setdefault(cql, session.prepare(cql))
        futures = [session.execute_async(statement, p) for p in parameters]
        return [row._asdict() for f in futures for row in f.result()]

    def latest_prices(self, symbols: list[str]) -> list[dict[str, Any]]:
        rows = self._query("SELECT * FROM latest_price WHERE symbol = ?", [(s,) for s in symbols])
        return [
            {"symbol": r["symbol"], "exchange": r["exchange"], "price": r["price"], "ts": _epoch_ms(r["event_ts"])}
            for r in rows
        ]

    def minutes(self, symbols: list[str], start: datetime, end: datetime, exchange: str) -> dict[str, list[Bar]]:
        """1-minute bars per symbol in [start, end): one partition per symbol and UTC day."""
        days = [start.date() + timedelta(days=n) for n in range((end.date() - start.date()).days + 1)]
        rows = self._query(
            "SELECT symbol, window_start, exchange, open, high, low, close, volume, quote_volume, trades FROM ohlcv_1m "
            "WHERE symbol = ? AND day = ? AND window_start >= ? AND window_start < ? LIMIT 5000",
            [(s, d, start, end) for s in symbols for d in days],
        )
        out: dict[str, list[Bar]] = {s: [] for s in symbols}
        for r in rows:
            if r["exchange"] == exchange:
                bar = {"o": r["open"], "h": r["high"], "l": r["low"], "c": r["close"]}
                bar |= {"v": r["volume"], "q": r["quote_volume"], "n": r["trades"]}
                out[r["symbol"]].append({"t": _epoch(r["window_start"]), **bar})
        return out

    def alerts(self, symbols: list[str], days: list[date], limit: int) -> list[dict[str, Any]]:
        rows = self._query(
            "SELECT * FROM alerts WHERE symbol = ? AND day = ? LIMIT 100", [(s, d) for s in symbols for d in days]
        )
        rows.sort(key=lambda r: r["event_ts"], reverse=True)
        fields = ("alert_id", "symbol", "type", "severity", "value", "threshold")
        return [{f: r[f] for f in fields} | {"ts": _iso(r["event_ts"])} for r in rows[:limit]]

    def movers(self, board: str) -> list[dict[str, Any]]:
        rows = self._query("SELECT * FROM top_movers WHERE board = ? LIMIT 100", [(board,)])
        return [
            {
                "rank": r["rank"],
                "symbol": r["symbol"],
                "change_pct": r["change_pct"],
                "updated_at": _iso(r["updated_at"]),
            }
            for r in rows
        ]


class TrinoStore:
    """Batch layer: the Iceberg tables. `date` predicates keep every query to a few partitions."""

    def __init__(self, settings: ApiSettings):
        self.settings = settings

    def _query(self, sql: str, parameters: list[Any] | None = None) -> list[dict[str, Any]]:
        import trino

        s = self.settings
        with trino.dbapi.connect(
            host=s.trino_host, port=s.trino_port, user="api", catalog=s.trino_catalog,
            request_timeout=s.trino_timeout_s, max_attempts=2,
        ) as connection:  # fmt: skip
            cursor = connection.cursor()
            try:
                cursor.execute(sql, parameters or None)
                rows = cursor.fetchall()
            except trino.exceptions.TrinoUserError as exc:
                if exc.error_name in ("TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"):  # its batch job has not run yet
                    return []
                raise
            names = [c[0] for c in cursor.description]
        return [{n: _iso(v) for n, v in zip(names, row, strict=True)} for row in rows]

    def ping(self) -> bool:
        return self._query("SELECT 1 AS ok") == [{"ok": 1}]

    def candles(self, symbol: str, interval: str, end: datetime, limit: int) -> list[Bar]:
        """The last `limit` bars that open before `end`, rolled up from silver's 1-minute klines (Binance)."""
        size = INTERVALS[interval]
        first = (end - timedelta(seconds=size * limit)).date()
        rows = self._query(
            f"""SELECT open_ts / 1000 / {size} * {size} AS t, min_by(open, open_ts) AS o, max(high) AS h, min(low) AS l,
                       max_by(close, open_ts) AS c, sum(volume) AS v, sum(quote_volume) AS q, sum(trades) AS n
                FROM silver.klines
                WHERE symbol = ? AND exchange = 'binance' AND "interval" = '1m'
                  AND date >= CAST(? AS date) AND date <= CAST(? AS date) AND open_ts < ?
                GROUP BY 1 ORDER BY 1 DESC LIMIT {int(limit)}""",
            [symbol, first.isoformat(), end.date().isoformat(), _epoch(end) * 1000],
        )
        return rows[::-1]

    def correlations(self) -> dict[str, Any]:
        rows = self._query(
            "SELECT date, symbol_a, symbol_b, corr, n_obs FROM gold.correlations "
            "WHERE date = (SELECT max(date) FROM gold.correlations) ORDER BY symbol_a, symbol_b"
        )
        return {"date": rows[0].pop("date") if rows else None, "pairs": [_without(r, "date") for r in rows]}

    def clusters(self) -> dict[str, Any]:
        rows = self._query(
            "SELECT date, symbol, cluster_id, mean_log_return, volatility FROM gold.coin_clusters "
            "WHERE date = (SELECT max(date) FROM gold.coin_clusters) ORDER BY cluster_id, symbol"
        )
        return {"date": rows[0].pop("date") if rows else None, "coins": [_without(r, "date") for r in rows]}

    def spread(self, symbol: str, days: int) -> list[dict[str, Any]]:
        """Coinbase minus Binance in basis points, 5-minute averages of the newest `days` days that have data."""
        return self._query(
            f"""SELECT date_add('minute', -(minute(minute) % 5), date_trunc('minute', minute)) AS ts,
                       avg(spread_bps) AS spread_bps
                FROM gold.spread_1m
                WHERE symbol = ? AND date > (SELECT max(date) FROM gold.spread_1m) - INTERVAL '{int(days)}' DAY
                GROUP BY 1 ORDER BY 1""",
            [symbol],
        )

    def whales(self, symbol: str | None, since: int, min_usd: float, limit: int) -> dict[str, Any]:
        """Trades of at least `min_usd` from `since` (epoch ms) up to `cut`: the largest and the newest `limit`, and
        sums per hour, symbol and side."""
        day = datetime.fromtimestamp(since / 1000, UTC).date().isoformat()
        newest = self._query("SELECT max(event_ts) AS ts FROM silver.trades WHERE date >= CAST(? AS date)", [day])
        if not newest or newest[0]["ts"] is None:
            return {"cut": since, "rows": [], "hours": []}
        # The bronze partitions of silver's last minutes may not all have arrived when it was built.
        cut = max(since, newest[0]["ts"] - SILVER_TAIL_MS)
        where = (
            "date >= CAST(? AS date) AND event_ts >= ? AND event_ts < ? AND price * qty >= CAST(? AS double)"
            + (" AND symbol = ?" if symbol else "")
        )  # fmt: skip
        values = [day, since, cut, str(min_usd), *([symbol] if symbol else [])]
        rows = self._query(
            f"""SELECT id, symbol, exchange, side, price, qty, usd, ts FROM (
                  SELECT *, row_number() OVER (ORDER BY usd DESC, id) AS by_size,
                         row_number() OVER (ORDER BY ts DESC, id) AS by_time
                  FROM (SELECT exchange || ':' || symbol || ':' || trade_id AS id, symbol, exchange, side, price, qty,
                               price * qty AS usd, event_ts AS ts FROM silver.trades WHERE {where}))
                WHERE by_size <= {int(limit)} OR by_time <= {int(limit)}""",
            values,
        )
        hours = self._query(
            f"""SELECT event_ts / 3600000 * 3600 AS t, symbol, side, sum(price * qty) AS usd, count(*) AS n
                FROM silver.trades WHERE {where} GROUP BY 1, 2, 3""",
            values,
        )
        return {"cut": cut, "rows": rows, "hours": hours}

    def network(self) -> dict[str, Any]:
        """The GraphFrames results of batch_graph (gold): the market graph with PageRank, the triangles it found, and
        the correlation groups (connected components).

        The market graph has the edges batch_graph builds: X/USDT on Binance, X/USD on Coinbase, and the USD-USDT peg.
        Its table keeps only the vertices, so the edges are rebuilt from each coin's degree (2 = on both exchanges).
        """
        assets = self._query(
            "SELECT date, asset, pagerank, in_degree, out_degree FROM gold.graph_pagerank "
            "WHERE date = (SELECT max(date) FROM gold.graph_pagerank) ORDER BY pagerank DESC, asset"
        )
        groups = self._query(
            "SELECT date, component_id, array_agg(symbol ORDER BY symbol) AS symbols FROM gold.graph_components "
            "WHERE date = (SELECT max(date) FROM gold.graph_components) "
            "GROUP BY date, component_id ORDER BY count(*) DESC, component_id"
        )
        paths = self._query(
            """SELECT date, path, exchange, count(*) AS n, max(gross_return_bps) AS gross_bps,
                      max_by(net_return_bps, gross_return_bps) AS net_bps, max_by(ts, gross_return_bps) AS ts
               FROM gold.arbitrage_cycles WHERE date = (SELECT max(date) FROM gold.arbitrage_cycles)
               GROUP BY date, path, exchange ORDER BY gross_bps DESC"""
        )
        hours = self._query(
            """SELECT date_trunc('hour', ts) AS t, count(*) AS n, max(gross_return_bps) AS gross_bps,
                      max(net_return_bps) AS net_bps
               FROM gold.arbitrage_cycles WHERE date > (SELECT max(date) FROM gold.arbitrage_cycles) - INTERVAL '3' DAY
               GROUP BY 1 ORDER BY 1"""
        )
        coins = [a["asset"] for a in assets if a["asset"] not in QUOTES]
        degree = {a["asset"]: a["in_degree"] for a in assets}
        edges = [
            {"src": coin, "dst": quote, "exchange": exchange}
            for coin in coins
            for quote, exchange in QUOTES.items()
            if quote in degree and (exchange == "binance" or degree[coin] > 1)
        ]
        if {"USD", "USDT"} <= degree.keys():
            edges.append({"src": "USD", "dst": "USDT", "exchange": "peg"})
        return {
            "date": assets[0].pop("date") if assets else None,
            "assets": [_without(a, "date") for a in assets],
            "edges": edges,
            "components": {
                "date": groups[0]["date"] if groups else None,
                "threshold": CORRELATION_EDGE_MIN,
                "groups": [g["symbols"] for g in groups],
            },
            "cycles": {
                "date": paths[0]["date"] if paths else None,
                "checked": sum(p["n"] for p in paths),
                "paths": [_without(p, "date") for p in paths],
                "hours": hours,
            },
        }

    def predictions(self) -> list[dict[str, Any]]:
        """Per symbol: the newest prediction of its newest model, and how that model did on hours already known.

        `baseline` is the accuracy of always predicting the more common direction: a model below it is useless.
        """
        return self._query(
            """WITH newest AS (SELECT max(date) AS d FROM gold.ml_predictions),
                 current AS (SELECT max_by(model_version, ts) AS v FROM gold.ml_predictions, newest WHERE date = d),
                 p AS (SELECT * FROM gold.ml_predictions, current WHERE model_version = v)
               SELECT symbol, max(model_version) AS model_version, max(ts) AS ts, max(target_ts) AS target_ts,
                      max_by(prob_up, ts) AS prob_up, max_by(prediction, ts) AS prediction, count(label) AS n_known,
                      avg(IF(label IS NULL, NULL, IF(prediction = label, 1e0, 0e0))) AS accuracy,
                      greatest(avg(CAST(label AS double)), 1 - avg(CAST(label AS double))) AS baseline
               FROM p GROUP BY symbol ORDER BY symbol"""
        )


def _without(row: dict[str, Any], *names: str) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in names}

"""Sample contract records and an in-memory Confluent-compatible registry (httpx.MockTransport)."""

from __future__ import annotations

import copy
import json
import re

import httpx
import pytest

from cryptopipe import contracts
from cryptopipe.avro.registry import RegistryClient
from cryptopipe.avro.schemas import backward_problems, load_avsc
from cryptopipe.schemas import Alert, AssetMeta, DlqRecord, FearGreed, Kline, Trade

TS = 1_760_000_000_000
BASE = "http://registry.test/apis/ccompat/v7"

SAMPLES = {
    contracts.TOPIC_RAW_TRADES.name: Trade(
        exchange="binance", symbol="BTC-USDT", trade_id="5205379727", price=62000.5, qty=0.01, side="buy",
        event_ts=TS, ingest_ts=TS + 120,
    ),
    contracts.TOPIC_RAW_KLINES.name: Kline(
        exchange="binance", symbol="ETH-USDT", interval="1m", open_ts=TS, close_ts=TS + 59_999,
        open=10.0, high=12.0, low=9.0, close=11.0, volume=5, quote_volume=55, trades=3, is_closed=True,
    ),
    "ref.asset_meta": AssetMeta(coingecko_id="bitcoin", symbol="BTC-USDT", name="Bitcoin", snapshot_ts=TS),
    "ref.fear_greed": FearGreed(value=42, classification="Fear", ts=TS),
    "alerts": Alert(
        alert_id="a1", symbol="SOL-USDT", type="pump_dump", severity="warning",
        value=7.0, threshold=5.0, event_ts=TS, details={"window": "5m"},
    ),
    contracts.TOPIC_DLQ.name: DlqRecord(source="binance_ws", reason="bad json", raw="{", ingest_ts=TS),
}  # fmt: skip


def trades_v2() -> dict:
    """Simulated version 2 of raw.trades: an optional `raw_symbol` (exchange spelling) with default null."""
    schema = copy.deepcopy(load_avsc(contracts.TOPIC_RAW_TRADES.name))
    schema["fields"].insert(-1, {"name": "raw_symbol", "type": ["null", "string"], "default": None})
    return schema


class FakeRegistry:
    """Subjects, versions, global ids and the BACKWARD rule, enough for the ccompat calls RegistryClient makes."""

    def __init__(self):
        self.subjects: dict[str, list[tuple[int, dict]]] = {}
        self.ids: dict[int, dict] = {}
        self.config: dict[str, str] = {}
        self.calls: list[str] = []

    @staticmethod
    def _json(status: int, body) -> httpx.Response:
        return httpx.Response(status, json=body)

    def _version(self, subject: str, version: str):
        versions = self.subjects.get(subject)
        if not versions:
            return None
        n = len(versions) if version == "latest" else int(version)
        sid, schema = versions[n - 1]
        return {"subject": subject, "version": n, "id": sid, "schema": json.dumps(schema)}

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/apis/ccompat/v7")
        self.calls.append(f"{request.method} {path}")
        body = json.loads(request.content) if request.content else {}
        if request.method == "PUT" and (m := re.fullmatch(r"/config/(.+)", path)):
            self.config[m[1]] = body["compatibility"]
            return self._json(200, body)
        if request.method == "GET" and path == "/subjects":
            return self._json(200, list(self.subjects))
        if m := re.fullmatch(r"/subjects/([^/]+)/versions", path):
            subject = m[1]
            if request.method == "GET":
                if subject not in self.subjects:
                    return self._json(404, {"error_code": 40401, "message": "subject not found"})
                return self._json(200, list(range(1, len(self.subjects[subject]) + 1)))
            schema = json.loads(body["schema"])
            versions = self.subjects.setdefault(subject, [])
            for sid, existing in versions:
                if existing == schema:
                    return self._json(200, {"id": sid})
            if versions and backward_problems(schema, versions[-1][1]):
                return self._json(409, {"error_code": 409, "message": "incompatible schema"})
            sid = len(self.ids) + 1
            self.ids[sid] = schema
            versions.append((sid, schema))
            return self._json(200, {"id": sid})
        if request.method == "GET" and (m := re.fullmatch(r"/subjects/([^/]+)/versions/([^/]+)", path)):
            found = self._version(m[1], m[2])
            return self._json(200, found) if found else self._json(404, {"error_code": 40402})
        if request.method == "GET" and (m := re.fullmatch(r"/schemas/ids/(\d+)", path)):
            sid = int(m[1])
            return self._json(200, {"schema": json.dumps(self.ids[sid])}) if sid in self.ids else self._json(404, {})
        if request.method == "POST" and (m := re.fullmatch(r"/compatibility/subjects/([^/]+)/versions/latest", path)):
            found = self._version(m[1], "latest")
            if not found:
                return self._json(404, {"error_code": 40401})
            ok = not backward_problems(json.loads(body["schema"]), json.loads(found["schema"]))
            return self._json(200, {"is_compatible": ok})
        return self._json(404, {"message": f"unhandled {request.method} {path}"})


@pytest.fixture
def fake_registry() -> FakeRegistry:
    return FakeRegistry()


@pytest.fixture
def registry(fake_registry) -> RegistryClient:
    return RegistryClient(BASE, client=httpx.Client(transport=httpx.MockTransport(fake_registry.handler)))

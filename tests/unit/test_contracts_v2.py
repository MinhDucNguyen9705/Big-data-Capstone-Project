"""Contract v2: gold tables, their fixtures, the new Cassandra tables, alert types and the Avro/security settings."""

from __future__ import annotations

import json
import re
from datetime import datetime

import pytest
from pydantic import ValidationError
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, TimestampType

from cryptopipe import contracts
from cryptopipe.config import Settings
from cryptopipe.schemas import Alert

GOLD = sorted(contracts.GOLD_TABLES)
ISO_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _rows(path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _cql_columns(cql: str, table: str) -> list[str]:
    body = re.search(rf"CREATE TABLE IF NOT EXISTS crypto\.{table} \((.*?)PRIMARY KEY", cql, re.S)
    assert body, f"crypto.{table} not in schema.cql"
    return [line.split()[0] for line in body.group(1).strip().splitlines() if line.strip()]


def test_gold_tables_are_in_the_lake_layout():
    assert contracts.CONTRACT_VERSION == 3
    lake = set(contracts.LAKE_PATHS.values())
    for name, table in contracts.GOLD_TABLES.items():
        assert table.path == f"{contracts.LAKE_GOLD}/{name}" and table.path in lake
        cols = table.schema.fieldNames()
        assert set(table.key) <= set(cols), name
        assert set(table.partition_by) <= set(cols), name
    for rel in (contracts.LAKE_DEV, contracts.LAKE_MODELS, contracts.LAKE_WAREHOUSE):
        assert rel in lake


@pytest.mark.parametrize("name", GOLD)
def test_gold_fixture_matches_schema(fixtures_dir, name):
    table = contracts.GOLD_TABLES[name]
    rows = _rows(fixtures_dir / table.fixture)
    assert rows, f"{table.fixture} is empty"
    fields = table.schema.fields
    keys = set()
    for row in rows:
        assert list(row) == [f.name for f in fields], f"{name}: columns differ from the schema (order matters)"
        for f in fields:
            value = row[f.name]
            if value is None:
                assert f.nullable, f"{name}.{f.name} is null but not nullable"
                continue
            if isinstance(f.dataType, DoubleType):
                assert isinstance(value, int | float), (name, f.name, value)
            elif isinstance(f.dataType, LongType | IntegerType):
                assert isinstance(value, int) and not isinstance(value, bool), (name, f.name, value)
            elif isinstance(f.dataType, TimestampType):
                assert ISO_UTC.match(value), (name, f.name, value)
            elif isinstance(f.dataType, StringType) and f.name == "date":
                assert DAY.match(value), (name, value)
        keys.add(tuple(row[k] for k in table.key))
    assert len(keys) == len(rows), f"{name}: duplicate keys {table.key}"


def test_indicator_fixture_follows_the_definitions(fixtures_dir):
    rows = [r for r in _rows(fixtures_dir / "gold/indicators_1h.jsonl") if r["symbol"] == "BTC-USDT"]
    closes = [r["close"] for r in rows]
    assert rows[18]["sma_20"] is None and rows[19]["sma_20"] == pytest.approx(sum(closes[:20]) / 20, rel=1e-6)
    assert rows[48]["sma_50"] is None and rows[49]["sma_50"] is not None
    assert rows[13]["rsi_14"] is None and 0 <= rows[14]["rsi_14"] <= 100
    assert rows[19]["volatility_20"] is None and rows[20]["volatility_20"] > 0
    assert rows[0]["log_return"] is None
    for r in rows[19:]:
        assert r["bb_lower_20"] < r["bb_middle_20"] == r["sma_20"] < r["bb_upper_20"]
        assert r["date"] == r["ts"][:10]


def test_gold_fixtures_read_with_spark(spark, fixtures_dir):
    for name in GOLD:
        table = contracts.GOLD_TABLES[name]
        df = spark.read.schema(table.schema).json(str(fixtures_dir / table.fixture))
        required = [f.name for f in table.schema.fields if not f.nullable]
        broken = df.filter(" OR ".join(f"`{c}` IS NULL" for c in required)).count()
        assert broken == 0, f"{name}: {broken} rows lost a required value when parsed by Spark"


def test_cassandra_v2_tables_match_gold_schemas(fixtures_dir):
    cql = (fixtures_dir.parents[1] / "cql" / "schema.cql").read_text()
    indicators = [c for c in contracts.INDICATORS_SCHEMA.fieldNames() if c != "date"]
    assert _cql_columns(cql, contracts.CASSANDRA_INDICATORS_1H) == [*indicators, "updated_at"]
    predictions = set(contracts.ML_PREDICTIONS_SCHEMA.fieldNames()) - {"date"}
    assert set(_cql_columns(cql, contracts.CASSANDRA_PREDICTIONS)) == predictions | {"updated_at"}
    assert {"board", "rank", "symbol", "change_pct"} <= set(_cql_columns(cql, contracts.CASSANDRA_TOP_MOVERS))


def test_alert_types_and_fixture(fixtures_dir):
    assert contracts.ALERT_TYPES == ("whale_trade", "volume_spike", "pump_dump")
    alerts = [Alert.model_validate_json(line) for line in (fixtures_dir / "alerts.jsonl").read_text().splitlines()]
    assert {a.type for a in alerts} == set(contracts.ALERT_TYPES)
    assert len({a.alert_id for a in alerts}) == len(alerts)


def test_top_movers_fixture(fixtures_dir):
    rows = _rows(fixtures_dir / "serving/top_movers.jsonl")
    assert {r["board"] for r in rows} == set(contracts.TOP_MOVERS_BOARDS)
    for board in contracts.TOP_MOVERS_BOARDS:
        ranked = sorted((r for r in rows if r["board"] == board), key=lambda r: r["rank"])
        assert [r["rank"] for r in ranked] == list(range(1, len(ranked) + 1))
        assert [r["change_pct"] for r in ranked] == sorted((r["change_pct"] for r in ranked), reverse=True)
        assert datetime.fromisoformat(ranked[0]["window_start"]) < datetime.fromisoformat(ranked[0]["window_end"])


def test_avro_and_security_settings():
    assert contracts.avro_subject(contracts.TOPIC_RAW_TRADES) == "raw.trades-value"
    s = Settings(_env_file=None)
    assert s.kafka_value_format == "json" and s.schema_registry_url == ""
    assert s.kafka_sasl_username == "" and s.cassandra_username == "" and s.hive_metastore_uri == ""
    with pytest.raises(ValidationError):
        Settings(_env_file=None, kafka_value_format="avro")
    assert Settings(_env_file=None, kafka_value_format="avro", schema_registry_url="http://r:8080").kafka_value_format


@pytest.mark.parametrize("generator", ["deploy/kafka/gen_topics.py", "deploy/hdfs/gen_lake_dirs.py"])
def test_generated_deploy_files_match_contracts(generator):
    """make deploy refuses stale generated files; catch a contracts change that skipped the generator here."""
    import subprocess
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    result = subprocess.run([sys.executable, str(root / generator), "--check"], capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_web_api_correlation_threshold_matches_the_contract():
    # The API keeps its own copy: importing contracts would pull pyspark into the API image.
    from cryptopipe.api import stores

    assert stores.CORRELATION_EDGE_MIN == contracts.CORRELATION_EDGE_MIN

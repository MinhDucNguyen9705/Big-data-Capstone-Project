# Owner: A (integration) | Task: T3. Pivot/unpivot gold output, business UDFs in the pipeline, Kafka references.
import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest
import yaml

from cryptopipe import contracts
from cryptopipe.jobs import batch_analytics, batch_silver
from cryptopipe.serving.views import normalized_closes
from cryptopipe.transforms.alerts import Detector, Minute, Rules

T0 = 1_756_684_800_000  # 2025-09-01T00:00Z
HOUR = 3_600_000


def _indicators(spark, symbols=("BTC-USDT", "ETH-USDT"), hours=3, missing=(("ETH-USDT", 1),)):
    rows = [
        (s, datetime.utcfromtimestamp((T0 + h * HOUR) / 1000), 100.0 * (i + 1) + h)
        for i, s in enumerate(symbols)
        for h in range(hours)
        if (s, h) not in missing
    ]
    return spark.createDataFrame(rows, "symbol string, ts timestamp, close double")


def test_close_matrix_pivots_to_the_contract_and_unpivots_back(spark):
    indicators = _indicators(spark)
    wide = batch_analytics.close_matrix(indicators)
    assert [(f.name, f.dataType) for f in wide.schema] == [
        (f.name, f.dataType) for f in contracts.CLOSE_MATRIX_1H_SCHEMA
    ]
    rows = {r.ts.hour: r for r in wide.collect()}
    assert len(rows) == 3  # one row per hour
    assert rows[0].btc_usdt == 100.0 and rows[0].eth_usdt == 200.0
    assert rows[1].eth_usdt is None  # the missing bar stays a gap, not a zero
    assert rows[0].sol_usdt is None and rows[0].date == "2025-09-01"  # tracked but no data: null column
    back = {(r.symbol, r.ts.hour, r.close) for r in batch_analytics.unpivot_close_matrix(wide).collect()}
    assert back == {(r.symbol, r.ts.hour, r.close) for r in indicators.collect()}


def test_close_matrix_is_written_as_gold(spark, tmp_path):
    root = str(tmp_path / "lake")
    assert batch_analytics._write_close_matrix(_indicators(spark), root, []) == 3
    out = spark.read.parquet(str(tmp_path / "lake" / contracts.LAKE_GOLD_CLOSE_MATRIX_1H))
    assert out.count() == 3 and "btc_usdt" in out.columns


def test_streamlit_overview_unpivots_and_rebases_the_matrix():
    matrix = pd.DataFrame(
        {"ts": ["2025-09-01T00:00:00Z", "2025-09-01T01:00:00Z"], "btc_usdt": [100.0, 110.0],
         "eth_usdt": [None, 50.0], "date": ["2025-09-01"] * 2}
    )  # fmt: skip
    long = normalized_closes(matrix)
    btc = long[long.symbol == "BTC-USDT"]
    assert list(btc.index_100.round(6)) == [100.0, 110.0]
    eth = long[long.symbol == "ETH-USDT"]
    assert list(eth.index_100) == [100.0]  # rebased at its own first close; the null cell is dropped
    assert normalized_closes(pd.DataFrame()).empty


def test_whale_alert_carries_the_business_tier_and_old_state_still_loads():
    detector = Detector("BTC-USDT", Rules(whale_usd=100_000))
    detector.add(T0 + 1_000, "binance", "1", 100_000.0, 2.0, "whale")  # 200k notional
    detector.add(T0 + 2_000, "binance", "2", 100_000.0, 20.0, "mega_whale")  # 2M, the largest
    alerts = detector.advance(T0 + 120_000)
    whale = next(a for a in alerts if a.type == "whale_trade")
    assert whale.details["tier"] == "mega_whale" and whale.details["trade_id"] == "2"
    # state saved before T3 has no `tier`: it must still load (and alert without a tier)
    old = {"pending": {str(T0): {"volume": 1.0, "first": [T0, "binance", "9", 1.0], "last": [T0, "binance", "9", 1.0],
                                 "largest": [2e6, T0, "binance", "9"], "whales": 1}}, "history": {}}  # fmt: skip
    restored = Detector("BTC-USDT", Rules(whale_usd=100_000), json.loads(json.dumps(old)))
    assert isinstance(restored.pending[T0], Minute) and restored.pending[T0].tier == ""
    assert "tier" not in next(a for a in restored.advance(T0 + 120_000) if a.type == "whale_trade").details


def test_latest_per_key_keeps_the_newest_value_and_drops_tombstones(spark):
    rows = [
        ("BTC-USDT", '{"v":1}', datetime(2025, 9, 1), 0, 1),
        ("BTC-USDT", '{"v":2}', datetime(2025, 9, 2), 0, 5),
        ("ETH-USDT", '{"v":3}', datetime(2025, 9, 1), 0, 2),
        ("ETH-USDT", None, datetime(2025, 9, 3), 0, 6),  # tombstone: deleted key
    ]
    records = spark.createDataFrame(rows, "key string, value string, timestamp timestamp, partition int, offset long")
    latest = {r.key: r.value for r in batch_analytics.latest_per_key(records).collect()}
    assert latest == {"BTC-USDT": '{"v":2}'}
    parsed = batch_analytics.parse_reference(batch_analytics.latest_per_key(records), "v int").collect()
    assert [r.v for r in parsed] == [2]


def test_reference_tables_prefer_files_and_fall_back_to_kafka_only_on_request(spark, tmp_path, monkeypatch):
    meta = tmp_path / "meta.jsonl"
    meta.write_text(json.dumps({"coingecko_id": "bitcoin", "symbol": "BTC-USDT", "name": "Bitcoin",
                                "snapshot_ts": T0}))  # fmt: skip
    calls = []
    monkeypatch.setattr(batch_analytics, "read_reference", lambda spark, topic, schema: calls.append(topic) or None)
    m, f = batch_analytics.reference_tables(spark, str(meta), None, from_kafka=False)
    assert m.count() == 1 and f is None and calls == []  # default: files only, as before
    batch_analytics.reference_tables(spark, str(meta), None, from_kafka=True)
    assert calls == [contracts.TOPIC_FEAR_GREED.name]  # the file wins for metadata, Kafka fills the gap


def test_join_recent_days_is_validated():
    with pytest.raises(SystemExit):
        batch_analytics.main(["--local", "--stage", "joins", "--join-recent-days", "0"])


def test_silver_repairs_exchange_spellings_with_the_business_rule(spark):
    schema = "exchange string, symbol string"
    trades = spark.createDataFrame(
        [("binance", "BTC-USDT"), ("binance", "BTCUSDT"), ("coinbase", "eth-usd"), ("binance", "PEPEUSDT")], schema
    )
    out = [r.symbol for r in batch_silver.canonical_symbols(trades).collect()]
    assert out == ["BTC-USDT", "BTC-USDT", "ETH-USDT", "PEPEUSDT"]  # untracked keeps its value -> unknown_symbol
    assert batch_silver.canonical_symbols(trades).columns == ["exchange", "symbol"]


def test_scheduled_gold_runs_the_multi_join_from_kafka():
    root = Path(__file__).resolve().parents[3]
    doc = yaml.safe_load((root / "deploy/spark/batch-gold.yaml").read_text())
    args = doc["spec"]["template"]["arguments"]
    assert args[args.index("--stage") + 1] == "all"
    assert "--reference-from-kafka" in args and args[args.index("--join-recent-days") + 1] == "2"
    parsed = batch_analytics.build_parser().parse_args([str(a) for a in args])
    assert parsed.reference_from_kafka and parsed.join_recent_days == 2

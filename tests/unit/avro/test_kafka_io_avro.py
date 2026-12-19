import json

import pytest

from cryptopipe import contracts
from cryptopipe.avro import codec
from cryptopipe.avro.codec import AvroSerializer
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.config import settings
from cryptopipe.ingest import kafka_io

from .conftest import BASE, SAMPLES


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, value, key, on_delivery):
        self.sent.append((topic, value, key))

    def poll(self, timeout):
        return 0


@pytest.fixture
def avro_mode(monkeypatch, registry):
    monkeypatch.setattr(settings, "kafka_value_format", "avro")
    monkeypatch.setattr(settings, "schema_registry_url", BASE)
    monkeypatch.setattr(kafka_io, "_serializer", AvroSerializer(registry))


def test_send_produces_confluent_avro(avro_mode, registry):
    producer = FakeProducer()
    trade = SAMPLES[contracts.TOPIC_RAW_TRADES.name]
    kafka_io.send(producer, contracts.TOPIC_RAW_TRADES, trade)
    kafka_io.send_dlq(producer, b"{bad", "bad json", "binance_ws")
    (t1, v1, k1), (t2, v2, k2) = producer.sent
    assert (t1, k1, t2, k2) == ("raw.trades", "BTC-USDT", "dlq.ingest", "binance_ws")
    assert isinstance(v1, bytes) and v1[0] == 0
    sid = codec.schema_id(v1)
    writer = codec.parse(registry.schema_by_id(sid))
    assert json.loads(codec.to_json(codec.decode(v1, writer))) == json.loads(trade.to_json())
    dlq = codec.decode(v2, codec.parse(load_avsc("dlq.ingest")))
    assert dlq["raw"] == "{bad" and dlq["source"] == "binance_ws"


def test_dry_run_still_prints_json(avro_mode, capsys):
    trade = SAMPLES[contracts.TOPIC_RAW_TRADES.name]
    kafka_io.send(None, contracts.TOPIC_RAW_TRADES, trade)
    assert json.loads(capsys.readouterr().out) == json.loads(trade.to_json())


def test_json_stays_the_default():
    producer = FakeProducer()
    trade = SAMPLES[contracts.TOPIC_RAW_TRADES.name]
    assert settings.kafka_value_format == "json"
    kafka_io.send(producer, contracts.TOPIC_RAW_TRADES, trade)
    assert producer.sent[0][1] == trade.to_json()

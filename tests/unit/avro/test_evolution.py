"""Registry + wire format + schema evolution: version 2 of raw.trades next to version 1."""

import json

import pytest

from cryptopipe import contracts
from cryptopipe.avro import codec
from cryptopipe.avro.codec import AvroSerializer
from cryptopipe.avro.registry import RegistryError
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.avro.spark import make_decoder

from .conftest import SAMPLES, trades_v2

TOPIC = contracts.TOPIC_RAW_TRADES
SUBJECT = contracts.avro_subject(TOPIC)


def test_serializer_registers_once_and_caches_the_id(registry, fake_registry):
    ser = AvroSerializer(registry)
    a = ser.serialize(TOPIC, SAMPLES[TOPIC.name])
    b = ser.serialize(TOPIC, SAMPLES[TOPIC.name])
    assert a == b and codec.schema_id(a) == 1
    assert fake_registry.calls.count(f"POST /subjects/{SUBJECT}/versions") == 1
    assert registry.version(SUBJECT).schema == load_avsc(TOPIC.name)


def test_register_is_idempotent_and_rejects_incompatible(registry):
    v1 = load_avsc(TOPIC.name)
    registry.set_compatibility(SUBJECT, contracts.AVRO_COMPATIBILITY)
    assert registry.register(SUBJECT, v1) == registry.register(SUBJECT, v1)
    v2_id = registry.register(SUBJECT, trades_v2())
    assert registry.versions(SUBJECT) == [1, 2] and v2_id == 2
    bad = {**v1, "fields": [*v1["fields"], {"name": "venue", "type": "string"}]}
    assert registry.is_compatible(SUBJECT, trades_v2())
    assert not registry.is_compatible(SUBJECT, bad)
    with pytest.raises(RegistryError, match="409"):
        registry.register(SUBJECT, bad)
    assert [r.version for r in registry.all_versions(SUBJECT)] == [1, 2]
    assert registry.all_versions("nope-value") == []


def _v2_value(registry) -> tuple[int, bytes]:
    v2 = trades_v2()
    registry.register(SUBJECT, load_avsc(TOPIC.name))
    sid = registry.register(SUBJECT, v2)
    record = {**SAMPLES[TOPIC.name].model_dump(), "raw_symbol": "BTCUSDT"}
    return sid, codec.encode(sid, codec.parse(v2), record)


def test_old_consumer_reads_version_2(registry):
    """A consumer still on v1 (reader = committed .avsc) drops the new field and gets the v1 JSON."""
    _, value = _v2_value(registry)
    writers = {r.id: r.schema for r in registry.all_versions(SUBJECT)}
    out = make_decoder(writers, load_avsc(TOPIC.name))(value)
    assert json.loads(out) == json.loads(SAMPLES[TOPIC.name].to_json())


def test_new_consumer_reads_version_1(registry):
    """A consumer on v2 reads v1 data: the missing field gets its default (null)."""
    v1_id = registry.register(SUBJECT, load_avsc(TOPIC.name))
    value = codec.encode(v1_id, codec.parse(load_avsc(TOPIC.name)), SAMPLES[TOPIC.name].model_dump())
    record = json.loads(make_decoder({v1_id: load_avsc(TOPIC.name)}, trades_v2())(value))
    assert record["raw_symbol"] is None and record["price"] == 62000.5


def test_decoder_fetches_unknown_ids_and_passes_through_json(registry, monkeypatch):
    sid, value = _v2_value(registry)
    monkeypatch.setattr("cryptopipe.avro.registry.RegistryClient", lambda url: registry)
    decode = make_decoder({}, load_avsc(TOPIC.name), "http://registry.test")  # nothing prefetched
    assert json.loads(decode(value))["symbol"] == "BTC-USDT"
    legacy = SAMPLES[TOPIC.name].to_json()
    assert decode(legacy.encode()) == legacy
    assert decode(None) is None
    assert decode(b"\x00\x00\x00\x03\xe7garbage").startswith("\x00")  # unknown id 999: raw text, no exception

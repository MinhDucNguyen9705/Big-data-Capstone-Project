import copy
import json

import pytest

from cryptopipe import contracts
from cryptopipe.avro import codec
from cryptopipe.avro.schemas import (
    AVSC_DIR,
    avro_schema,
    backward_problems,
    load_avsc,
    stale_avsc,
    topic_schemas,
    write_avsc,
)
from cryptopipe.schemas import Trade

from .conftest import SAMPLES, trades_v2

TRADES = contracts.TOPIC_RAW_TRADES.name


def test_committed_avsc_match_the_models():
    assert stale_avsc() == [], "run `crypto schemas generate`"
    assert sorted(p.name for p in AVSC_DIR.glob("*.avsc")) == sorted(f"{t.name}.avsc" for t in contracts.TOPICS)


def test_stale_detection(tmp_path):
    write_avsc(tmp_path)
    assert stale_avsc(tmp_path) == []
    (tmp_path / f"{TRADES}.avsc").write_text("{}")
    assert stale_avsc(tmp_path) == [TRADES]


def test_type_mapping():
    schema = avro_schema(Trade)
    fields = {f["name"]: f for f in schema["fields"]}
    assert schema["name"] == "Trade" and schema["namespace"] == "io.cryptopipe.contract"
    assert [f["name"] for f in schema["fields"]] == list(Trade.model_fields)
    assert fields["price"]["type"] == "double" and fields["event_ts"]["type"] == "long"
    assert fields["exchange"]["type"] == "string"  # Literal -> string, not an enum
    assert fields["schema_version"] == {"name": "schema_version", "type": "long", "default": 1}
    alert = {f["name"]: f for f in load_avsc("alerts")["fields"]}
    assert alert["details"] == {"name": "details", "type": {"type": "map", "values": "string"}, "default": {}}


@pytest.mark.parametrize("topic", sorted(SAMPLES))
def test_every_model_round_trips_through_avro(topic):
    model = SAMPLES[topic]
    parsed = codec.parse(load_avsc(topic))
    value = codec.encode(7, parsed, model.model_dump())
    assert value[0] == 0 and codec.schema_id(value) == 7
    record = codec.decode(value, parsed)
    assert type(model).model_validate_json(codec.to_json(record)) == model
    assert json.loads(codec.to_json(record)) == json.loads(model.to_json())


def test_all_topic_schemas_parse():
    for schema in topic_schemas().values():
        codec.parse(schema)


# ---- BACKWARD rules


def test_adding_an_optional_field_is_compatible_both_ways():
    v1, v2 = load_avsc(TRADES), trades_v2()
    assert backward_problems(v2, v1) == []  # new reader, old data
    assert backward_problems(v1, v2) == []  # old reader ignores the extra field (FORWARD as well)


def test_new_required_field_is_incompatible():
    v1 = load_avsc(TRADES)
    bad = copy.deepcopy(v1)
    bad["fields"].append({"name": "venue", "type": "string"})
    assert backward_problems(bad, v1) == ["venue: new field without a default (old data does not have it)"]


def test_type_change_and_promotion():
    v1 = load_avsc(TRADES)
    bad = copy.deepcopy(v1)
    next(f for f in bad["fields"] if f["name"] == "price")["type"] = "string"
    assert backward_problems(bad, v1) == ["price: double cannot be read as string"]
    widen = {"type": "record", "name": "R", "fields": [{"name": "n", "type": "double"}]}
    narrow = {"type": "record", "name": "R", "fields": [{"name": "n", "type": "long"}]}
    assert backward_problems(widen, narrow) == []  # long data read as double: promotion
    assert backward_problems(narrow, widen) == ["n: double cannot be read as long"]


def test_nullable_unions():
    req = {"type": "record", "name": "R", "fields": [{"name": "s", "type": "string"}]}
    opt = {"type": "record", "name": "R", "fields": [{"name": "s", "type": ["null", "string"], "default": None}]}
    assert backward_problems(opt, req) == []  # string data fits the union
    assert backward_problems(req, opt) == ["s: writer type null has no matching reader branch"]


def test_removing_a_field_is_compatible():
    v1 = load_avsc(TRADES)
    fewer = copy.deepcopy(v1)
    fewer["fields"] = [f for f in fewer["fields"] if f["name"] != "qty"]
    assert backward_problems(fewer, v1) == []

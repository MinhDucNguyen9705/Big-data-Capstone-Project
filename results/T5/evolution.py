"""T5 schema evolution demo against the real Schema Registry (Apicurio ccompat) and Kafka, on a scratch subject/topic.

1. register raw.trades v1 (the committed .avsc) under the scratch subject, BACKWARD
2. a required new field is rejected (incompatible); v2 = v1 + optional `raw_symbol` (default null) is accepted
3. produce one v1-encoded and one v2-encoded trade (Confluent framing) to the scratch topic
4. consume them and decode with the decoder the streams use (make_decoder), holding ONLY v1 as reader and as known
   writer: the v2 writer schema is fetched by id from the registry, `raw_symbol` is dropped, the result is the
   v1 contract JSON -> the old consumer reads the new data.
5. delete the scratch subject (the scratch topic is a KafkaTopic deleted by the runner)
Prints one JSON line per step.
"""

import copy
import json
import sys
import time

from confluent_kafka import Consumer, Producer

from cryptopipe import contracts
from cryptopipe.avro import codec
from cryptopipe.avro.registry import RegistryClient, RegistryError
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.avro.spark import make_decoder
from cryptopipe.config import settings

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "tmp.avro-evolution"
SUBJECT = f"{TOPIC}-value"


def step(name, **kw):
    print(json.dumps({"step": name, **kw}, default=str), flush=True)


reg = RegistryClient(settings.schema_registry_url)
v1 = load_avsc(contracts.TOPIC_RAW_TRADES.name)
v2 = copy.deepcopy(v1)
v2["fields"].insert(-1, {"name": "raw_symbol", "type": ["null", "string"], "default": None})
bad = {**v1, "fields": [*v1["fields"], {"name": "venue", "type": "string"}]}  # required, no default

reg.set_compatibility(SUBJECT, contracts.AVRO_COMPATIBILITY)
v1_id = reg.register(SUBJECT, v1)
try:
    live = reg.versions(contracts.avro_subject(contracts.TOPIC_RAW_TRADES))
except RegistryError as e:
    live = str(e)[:120]
step("register_v1", subject=SUBJECT, id=v1_id, compatibility=contracts.AVRO_COMPATIBILITY, live_subject_versions=live)
step("check_required_field", compatible=reg.is_compatible(SUBJECT, bad))
try:
    reg.register(SUBJECT, bad)
    step("register_required_field", accepted=True)
except RegistryError as e:
    step("register_required_field", accepted=False, error=str(e)[:200])
step("check_optional_field", compatible=reg.is_compatible(SUBJECT, v2))
v2_id = reg.register(SUBJECT, v2)
step("register_v2", id=v2_id, versions=reg.versions(SUBJECT))

ts = int(time.time() * 1000)
base = {"exchange": "binance", "symbol": "BTC-USDT", "price": 62000.5, "qty": 0.01, "side": "buy",
        "event_ts": ts, "ingest_ts": ts + 5, "schema_version": 1}
rec1 = {**base, "trade_id": "evo-v1"}
rec2 = {**base, "trade_id": "evo-v2", "raw_symbol": "BTCUSDT"}
missing = [f["name"] for f in v1["fields"] if f["name"] not in rec1 and "default" not in f]
if missing:
    sys.exit(f"sample lacks v1 fields {missing}")
p = Producer(settings.kafka_client_config())
for rec, sid, schema in ((rec1, v1_id, v1), (rec2, v2_id, v2)):
    p.produce(TOPIC, key=rec["symbol"], value=codec.encode(sid, codec.parse(schema), rec))
p.flush(30)
step("produced", records=[rec1["trade_id"], rec2["trade_id"]], writer_ids=[v1_id, v2_id])

c = Consumer({**settings.kafka_client_config(), "group.id": f"t5-evolution-{ts}", "auto.offset.reset": "earliest"})
c.subscribe([TOPIC])
values, deadline = [], time.time() + 60
while len(values) < 2 and time.time() < deadline:
    m = c.poll(2.0)
    if m is not None and not m.error():
        values.append(m.value())
c.close()
decode = make_decoder({v1_id: v1}, v1, settings.schema_registry_url)  # the old consumer: knows v1 only
for v in values:
    out = json.loads(decode(v))
    step("decoded_by_v1_consumer", writer_id=codec.schema_id(v), trade_id=out.get("trade_id"),
         has_raw_symbol="raw_symbol" in out, fields=sorted(out))
ok = len(values) == 2 and all("raw_symbol" not in json.loads(decode(v)) for v in values)
reg._call("DELETE", f"/subjects/{SUBJECT}")
step("cleanup", deleted_subject=SUBJECT, result="PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)

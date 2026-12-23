"""Sample the newest messages of raw.trades / raw.klines: share that is Confluent-framed Avro, schema ids, and
whether the streams' decoder (make_decoder with the committed .avsc as reader) turns them into contract JSON."""
import json
import sys
import time

from confluent_kafka import Consumer, TopicPartition

from cryptopipe.avro import codec
from cryptopipe.avro.registry import RegistryClient
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.avro.spark import make_decoder
from cryptopipe.config import settings

N = int(sys.argv[1]) if len(sys.argv) > 1 else 500
reg = RegistryClient(settings.schema_registry_url)
for topic in ("raw.trades", "raw.klines"):
    c = Consumer({**settings.kafka_client_config(), "group.id": f"t5-wire-{time.time_ns()}", "enable.auto.commit": False})
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    tps = []
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, max(lo, hi - N // len(parts))))
    c.assign(tps)
    vals, deadline = [], time.time() + 30
    while len(vals) < N and time.time() < deadline:
        m = c.poll(1.0)
        if m is not None and not m.error():
            vals.append(m.value())
    c.close()
    avro = [v for v in vals if codec.is_avro(v)]
    ids = sorted({codec.schema_id(v) for v in avro})
    writers = {i: reg.schema_by_id(i) for i in ids}
    dec = make_decoder(writers, load_avsc(topic), settings.schema_registry_url)
    ok = 0
    for v in avro:
        try:
            json.loads(dec(v)); ok += 1
        except Exception:
            pass
    print(json.dumps({"topic": topic, "sampled": len(vals), "avro": len(avro), "json": len(vals) - len(avro),
                      "schema_ids": ids, "decoded_ok": ok}), flush=True)

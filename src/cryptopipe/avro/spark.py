# Owner: B | Task: B4
"""Decode Avro Kafka values back to the contract JSON right at the source, so bronze keeps a readable payload and
the silver parsers (`from_json` on `value`) stay unchanged whichever format the producers use.

    raw = spark.readStream.format("kafka")...load()
    raw = decode_kafka_values(raw, "raw.trades")          # value: binary Avro -> JSON string

- writer schema: from the 4-byte id of each message (the driver prefetches every registered version of the
  subject; executors fetch an unknown id from the registry once and cache it);
- reader schema: the committed .avsc of this code version, so a new consumer reads v1 data (missing fields get
  their defaults) and an old consumer reads v2 data (unknown fields are dropped);
- values without the magic byte (JSON written before the switch) pass through unchanged; an undecodable value
  passes through as UTF-8 text, so it lands in bronze and the parser's quarantine instead of failing the batch.
"""

# no `from __future__ import annotations`: pandas_udf reads the real type hints of the inner function

from collections.abc import Callable
from typing import Any

from cryptopipe.avro import codec
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.contracts import TOPICS, avro_subject


def make_decoder(
    writers: dict[int, dict[str, Any]], reader: dict[str, Any], registry_url: str = ""
) -> Callable[[bytes | None], str | None]:
    """Pure-Python value decoder (also used by tests): bytes -> JSON string."""
    parsed_reader = codec.parse(reader)
    parsed: dict[int, Any] = {sid: codec.parse(s) for sid, s in writers.items()}
    registry = None

    def writer(sid: int):
        nonlocal registry
        if sid not in parsed:
            if registry is None:
                from cryptopipe.avro.registry import RegistryClient

                registry = RegistryClient(registry_url)
            parsed[sid] = codec.parse(registry.schema_by_id(sid))
        return parsed[sid]

    def decode(value: bytes | None) -> str | None:
        if value is None:
            return None
        value = bytes(value)
        if not codec.is_avro(value):
            return value.decode("utf-8", errors="replace")
        try:
            return codec.to_json(codec.decode(value, writer(codec.schema_id(value)), parsed_reader))
        except Exception:  # noqa: BLE001 - keep the raw bytes visible downstream instead of killing the query
            return value.decode("utf-8", errors="replace")

    return decode


def decode_kafka_values(df, topic: str, settings=None, writers: dict[int, dict[str, Any]] | None = None):
    """Replace the binary `value` column of a Kafka DataFrame by its contract JSON (string)."""
    import pandas as pd
    from pyspark.sql import functions as F
    from pyspark.sql.functions import pandas_udf

    if settings is None:
        from cryptopipe.config import settings
    url = settings.schema_registry_url
    if writers is None:
        from cryptopipe.avro.registry import RegistryClient

        subject = avro_subject(next(t for t in TOPICS if t.name == topic))
        writers = {r.id: r.schema for r in RegistryClient(url).all_versions(subject)}
    reader = load_avsc(topic)

    @pandas_udf("string")
    def avro_to_json(values: pd.Series) -> pd.Series:
        decode = make_decoder(writers, reader, url)  # built once per Arrow batch; schemas are already parsed JSON
        return values.map(decode)

    return df.withColumn("value", avro_to_json(F.col("value")))

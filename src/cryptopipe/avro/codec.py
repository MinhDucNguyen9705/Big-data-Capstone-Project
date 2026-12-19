# Owner: B | Task: B4
"""Confluent wire format (magic byte 0, 4-byte big-endian schema id, Avro binary body) with fastavro, and the
producers' serializer.

    serializer = AvroSerializer(RegistryClient(settings.schema_registry_url))
    value: bytes = serializer.serialize(contracts.TOPIC_RAW_TRADES, trade)

The serializer registers each topic's committed .avsc once (the registry returns the existing id when the schema
is already there, and rejects a schema that breaks BACKWARD compatibility), then caches the id.
"""

from __future__ import annotations

import io
import json
import struct
from typing import Any

import fastavro

from cryptopipe.avro.registry import RegistryClient
from cryptopipe.avro.schemas import load_avsc
from cryptopipe.contracts import Topic, avro_subject
from cryptopipe.schemas.common import ContractModel

MAGIC = 0
HEADER = struct.Struct(">bI")  # magic byte, schema id


def parse(schema: dict[str, Any]):
    return fastavro.parse_schema(schema)


def encode(schema_id: int, parsed_schema, record: dict[str, Any]) -> bytes:
    buf = io.BytesIO()
    buf.write(HEADER.pack(MAGIC, schema_id))
    fastavro.schemaless_writer(buf, parsed_schema, record)
    return buf.getvalue()


def is_avro(value: bytes | None) -> bool:
    return value is not None and len(value) >= HEADER.size and value[0] == MAGIC


def schema_id(value: bytes) -> int:
    magic, sid = HEADER.unpack_from(value)
    if magic != MAGIC:
        raise ValueError(f"not a Confluent Avro value (magic byte {magic})")
    return sid


def decode(value: bytes, writer_schema, reader_schema=None) -> dict[str, Any]:
    """Body of a wire-format value -> record, resolving writer -> reader (Avro schema evolution)."""
    return fastavro.schemaless_reader(io.BytesIO(value[HEADER.size :]), writer_schema, reader_schema)


def to_json(record: dict[str, Any]) -> str:
    """Compact JSON like pydantic's model_dump_json (same field order, no spaces, UTF-8 kept)."""
    return json.dumps(record, separators=(",", ":"), ensure_ascii=False)


class AvroSerializer:
    def __init__(self, registry: RegistryClient):
        self.registry = registry
        self._ids: dict[str, tuple[int, Any]] = {}

    def _schema(self, topic: Topic) -> tuple[int, Any]:
        if topic.name not in self._ids:
            schema = load_avsc(topic.name)
            self._ids[topic.name] = (self.registry.register(avro_subject(topic), schema), parse(schema))
        return self._ids[topic.name]

    def serialize(self, topic: Topic, model: ContractModel) -> bytes:
        sid, parsed = self._schema(topic)
        return encode(sid, parsed, model.model_dump())

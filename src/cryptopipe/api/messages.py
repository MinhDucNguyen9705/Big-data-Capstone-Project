"""Kafka values without the Spark stack: JSON, or Confluent-framed Avro when the cluster runs WITH_AVRO=1."""

from __future__ import annotations

import io
import json
import struct
from collections.abc import Callable
from typing import Any


def make_decoder(registry_url: str = "") -> Callable[[bytes], dict[str, Any]]:
    schemas: dict[int, Any] = {}

    def decode(value: bytes) -> dict[str, Any]:
        if value[:1] != b"\x00":
            return json.loads(value)
        import fastavro

        from cryptopipe.avro.registry import RegistryClient

        (schema_id,) = struct.unpack(">I", value[1:5])
        if schema_id not in schemas:
            schemas[schema_id] = fastavro.parse_schema(RegistryClient(registry_url).schema_by_id(schema_id))
        return fastavro.schemaless_reader(io.BytesIO(value[5:]), schemas[schema_id], None)

    return decode

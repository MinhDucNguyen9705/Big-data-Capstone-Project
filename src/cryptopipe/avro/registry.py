# Owner: B | Task: B4
"""Client for the Confluent-compatible REST API of the Apicurio Schema Registry (`/apis/ccompat/v7`).

In the cluster the base URL is settings.schema_registry_url (http://schema-registry.kafka:8080/apis/ccompat/v7).
Subjects follow TopicNameStrategy (contracts.avro_subject: "<topic>-value"); compatibility is BACKWARD.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import httpx

CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


@dataclass(frozen=True)
class RegisteredSchema:
    subject: str
    version: int
    id: int
    schema: dict[str, Any]


class RegistryError(RuntimeError):
    pass


class RegistryClient:
    def __init__(self, base_url: str, client: httpx.Client | None = None, timeout: float = 10.0):
        if not base_url:
            raise RegistryError("no schema registry URL (CRYPTO_SCHEMA_REGISTRY_URL)")
        self.base_url = base_url.rstrip("/")
        self._client = client or httpx.Client(timeout=timeout)
        self._by_id: dict[int, dict[str, Any]] = {}

    def _call(self, method: str, path: str, body: dict | None = None) -> Any:
        r = self._client.request(
            method,
            f"{self.base_url}{path}",
            content=json.dumps(body) if body is not None else None,
            headers={"Content-Type": CONTENT_TYPE, "Accept": CONTENT_TYPE},
        )
        if r.status_code >= 400:
            raise RegistryError(f"{method} {path}: HTTP {r.status_code} {r.text[:300]}")
        return r.json()

    # ---- writes
    def set_compatibility(self, subject: str, level: str) -> None:
        self._call("PUT", f"/config/{subject}", {"compatibility": level})

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        """Register (idempotent: an identical schema returns its existing id). Rejected when incompatible."""
        sid = int(self._call("POST", f"/subjects/{subject}/versions", {"schema": json.dumps(schema)})["id"])
        self._by_id[sid] = schema
        return sid

    # ---- reads
    def subjects(self) -> list[str]:
        return list(self._call("GET", "/subjects"))

    def versions(self, subject: str) -> list[int]:
        return [int(v) for v in self._call("GET", f"/subjects/{subject}/versions")]

    def version(self, subject: str, version: int | str = "latest") -> RegisteredSchema:
        d = self._call("GET", f"/subjects/{subject}/versions/{version}")
        schema = json.loads(d["schema"])
        self._by_id[int(d["id"])] = schema
        return RegisteredSchema(subject, int(d["version"]), int(d["id"]), schema)

    def schema_by_id(self, schema_id: int) -> dict[str, Any]:
        if schema_id not in self._by_id:
            self._by_id[schema_id] = json.loads(self._call("GET", f"/schemas/ids/{schema_id}")["schema"])
        return self._by_id[schema_id]

    def all_versions(self, subject: str) -> list[RegisteredSchema]:
        try:
            return [self.version(subject, v) for v in self.versions(subject)]
        except RegistryError as e:
            if "HTTP 404" in str(e):
                return []
            raise

    def is_compatible(self, subject: str, schema: dict[str, Any]) -> bool:
        try:
            d = self._call("POST", f"/compatibility/subjects/{subject}/versions/latest", {"schema": json.dumps(schema)})
        except RegistryError as e:
            if "HTTP 404" in str(e):  # no version yet: anything is compatible
                return True
            raise
        return bool(d.get("is_compatible"))

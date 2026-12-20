# Owner: B | Task: B4
"""Avro schemas of the Kafka topics, generated from the pydantic contract models (single source of truth), and a
local BACKWARD compatibility check.

The committed files live in `cryptopipe/schemas/avro/<topic>.avsc` (contracts.AVRO_SCHEMA_DIR); `crypto schemas
check` (CI) fails when they drift from the models. Type mapping: str -> string, int -> long, float -> double,
bool -> boolean, Literal -> its value type (string, not an Avro enum: adding an exchange stays compatible),
list[X] -> array, dict[str, X] -> map, X | None -> ["null", X] with default null. Model defaults become Avro
defaults (a field with a default can be added to or removed from a schema compatibly).
"""

from __future__ import annotations

import json
import types
import typing
from pathlib import Path
from typing import Annotated, Any, Literal, Union, get_args, get_origin

from pydantic import BaseModel

from cryptopipe import contracts

NAMESPACE = "io.cryptopipe.contract"
AVSC_DIR = Path(__file__).resolve().parents[1] / contracts.AVRO_SCHEMA_DIR

_SCALARS = {str: "string", int: "long", float: "double", bool: "boolean"}


def _avro_type(annotation: Any) -> tuple[Any, bool]:
    """(Avro type, nullable) of a field annotation."""
    origin = get_origin(annotation)
    if origin is Annotated:
        return _avro_type(get_args(annotation)[0])
    if origin in (Union, types.UnionType):
        args = [a for a in get_args(annotation) if a is not type(None)]
        if len(args) != 1:
            raise TypeError(f"unsupported union {annotation}")
        return _avro_type(args[0])[0], True
    if origin is Literal:
        return _SCALARS[type(get_args(annotation)[0])], False
    if origin is list:
        return {"type": "array", "items": _avro_type(get_args(annotation)[0])[0]}, False
    if origin is dict:
        key, value = get_args(annotation)
        if key is not str:
            raise TypeError("Avro maps need string keys")
        return {"type": "map", "values": _avro_type(value)[0]}, False
    if annotation in _SCALARS:
        return _SCALARS[annotation], False
    raise TypeError(f"no Avro type for {annotation!r}")


def avro_schema(model: type[BaseModel]) -> dict[str, Any]:
    """Avro record schema of a contract model, fields in declaration order."""
    hints = typing.get_type_hints(model, include_extras=True)
    fields = []
    for name, info in model.model_fields.items():
        avro_type, nullable = _avro_type(hints[name])
        field: dict[str, Any] = {"name": name, "type": ["null", avro_type] if nullable else avro_type}
        if nullable:
            field["default"] = None
        elif not info.is_required():
            field["default"] = info.get_default(call_default_factory=True)
        fields.append(field)
    doc = (model.__doc__ or "").strip().splitlines()[0] if model.__doc__ else ""
    return {"type": "record", "name": model.__name__, "namespace": NAMESPACE, "doc": doc, "fields": fields}


def topic_schemas() -> dict[str, dict[str, Any]]:
    """topic name -> Avro schema of its value model, for every contract topic."""
    return {t.name: avro_schema(t.value_model) for t in contracts.TOPICS}


def avsc_text(schema: dict[str, Any]) -> str:
    return json.dumps(schema, indent=2) + "\n"


def write_avsc(directory: Path = AVSC_DIR) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    for topic, schema in topic_schemas().items():
        path = directory / f"{topic}.avsc"
        path.write_text(avsc_text(schema), encoding="utf-8")
        paths.append(path)
    return paths


def stale_avsc(directory: Path = AVSC_DIR) -> list[str]:
    """Topics whose committed .avsc is missing or differs from the generated schema."""
    out = []
    for topic, schema in topic_schemas().items():
        path = directory / f"{topic}.avsc"
        if not path.exists() or path.read_text(encoding="utf-8") != avsc_text(schema):
            out.append(topic)
    return out


def load_avsc(topic: str, directory: Path = AVSC_DIR) -> dict[str, Any]:
    return json.loads((directory / f"{topic}.avsc").read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------------------------------------
# BACKWARD compatibility: can a reader with `new` read data written with `old`? (Avro schema resolution rules,
# for the shapes the contract uses: records, primitives, nullable unions, arrays, maps.)

_PROMOTIONS = {("int", "long"), ("int", "float"), ("int", "double"), ("long", "float"), ("long", "double"),
               ("float", "double"), ("string", "bytes"), ("bytes", "string")}  # fmt: skip


def _branches(t: Any) -> list[Any]:
    return t if isinstance(t, list) else [t]


def _name(t: Any) -> str:
    return t if isinstance(t, str) else t["type"]


def _readable(writer: Any, reader: Any, path: str, problems: list[str]) -> None:
    w_branches, r_branches = _branches(writer), _branches(reader)
    if len(w_branches) > 1 or len(r_branches) > 1:  # unions: every writer branch must match some reader branch
        for wb in w_branches:
            if not any(not _check(wb, rb, path, []) for rb in r_branches):  # each trial gets its own problem list
                problems.append(f"{path}: writer type {_name(wb)} has no matching reader branch")
        return
    w, r = w_branches[0], r_branches[0]
    wn, rn = _name(w), _name(r)
    if wn == "record" and rn == "record":
        _record(w, r, path, problems)
    elif wn == rn == "array":
        _readable(w["items"], r["items"], f"{path}[]", problems)
    elif wn == rn == "map":
        _readable(w["values"], r["values"], f"{path}{{}}", problems)
    elif wn != rn and (wn, rn) not in _PROMOTIONS:
        problems.append(f"{path}: {wn} cannot be read as {rn}")


def _check(writer: Any, reader: Any, path: str, problems: list[str]) -> list[str]:
    _readable(writer, reader, path, problems)
    return problems


def _record(writer: dict, reader: dict, path: str, problems: list[str]) -> None:
    w_fields = {f["name"]: f for f in writer["fields"]}
    for f in reader["fields"]:
        where = f"{path}.{f['name']}" if path else f["name"]
        if f["name"] in w_fields:
            _readable(w_fields[f["name"]]["type"], f["type"], where, problems)
        elif "default" not in f:
            problems.append(f"{where}: new field without a default (old data does not have it)")


def backward_problems(new: dict[str, Any], old: dict[str, Any]) -> list[str]:
    """Why a reader using `new` could not read data written with `old` (empty list = BACKWARD compatible)."""
    problems: list[str] = []
    _readable(old, new, "", problems)
    return problems

"""Light Avro-schema validation for records before they enter the pipeline."""

from __future__ import annotations

import json
from functools import lru_cache
from typing import Any

from featurelib.config import REPO_ROOT

SCHEMA_DIR = REPO_ROOT / "schemas"


class ValidationError(ValueError):
    pass


@lru_cache(maxsize=8)
def load_schema(name: str) -> dict[str, Any]:
    return json.loads((SCHEMA_DIR / f"{name}.avsc").read_text())


def _check(value: Any, typ: Any, field: str) -> None:
    if isinstance(typ, list):  # union
        for t in typ:
            try:
                _check(value, t, field)
                return
            except ValidationError:
                continue
        raise ValidationError(f"{field}: {value!r} matches none of {typ}")
    if isinstance(typ, dict):
        if typ["type"] == "enum":
            if value not in typ["symbols"]:
                raise ValidationError(f"{field}: {value!r} not in {typ['symbols']}")
            return
        if typ["type"] == "array":
            if not isinstance(value, list):
                raise ValidationError(f"{field}: expected array")
            for i, v in enumerate(value):
                _check(v, typ["items"], f"{field}[{i}]")
            return
        typ = typ["type"]
    ok = {
        "null": value is None,
        "string": isinstance(value, str),
        "boolean": isinstance(value, bool),
        "long": isinstance(value, int) and not isinstance(value, bool),
        "int": isinstance(value, int) and not isinstance(value, bool),
        "double": isinstance(value, int | float) and not isinstance(value, bool),
        "float": isinstance(value, int | float) and not isinstance(value, bool),
    }.get(typ)
    if ok is None:
        raise ValidationError(f"{field}: unsupported type {typ}")
    if not ok:
        raise ValidationError(f"{field}: {value!r} is not {typ}")


def validate(record: Any, schema_name: str) -> dict[str, Any]:
    if not isinstance(record, dict):
        raise ValidationError("record is not an object")
    schema = load_schema(schema_name)
    for f in schema["fields"]:
        name = f["name"]
        if name not in record:
            if "default" in f:
                continue
            raise ValidationError(f"missing field {name}")
        _check(record[name], f["type"], name)
    return record

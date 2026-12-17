"""Message (de)serialisation.

JSON by default so the pipeline runs without a registry. When SCHEMA_REGISTRY_URL
is set, values use Confluent Avro wire format and schemas are registered under
`<topic>-value` (registry enforces BACKWARD compatibility).
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from typing import Any

from featurelib.schema import SCHEMA_DIR

Serializer = Callable[[dict[str, Any]], bytes]
Deserializer = Callable[[bytes], dict[str, Any]]


def _registry():  # type: ignore[no-untyped-def]
    from confluent_kafka.schema_registry import SchemaRegistryClient

    return SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]})


def make_serializer(schema_name: str, topic: str) -> Serializer:
    if not os.environ.get("SCHEMA_REGISTRY_URL"):
        return lambda v: json.dumps(v, separators=(",", ":")).encode()
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    ser = AvroSerializer(_registry(), (SCHEMA_DIR / f"{schema_name}.avsc").read_text())
    ctx = SerializationContext(topic, MessageField.VALUE)
    return lambda v: ser(v, ctx)


def make_deserializer(topic: str) -> Deserializer:
    if not os.environ.get("SCHEMA_REGISTRY_URL"):
        return lambda b: json.loads(b)
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    de = AvroDeserializer(_registry())
    ctx = SerializationContext(topic, MessageField.VALUE)
    return lambda b: de(b, ctx)

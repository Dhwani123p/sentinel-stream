from __future__ import annotations

import json
import sys
from typing import Any, Protocol

from stream.codec import make_serializer


class Sink(Protocol):
    def send(self, topic: str, key: str, value: dict[str, Any]) -> None: ...
    def close(self) -> None: ...


class StdoutSink:
    def __init__(self, out: Any = None) -> None:
        self.out = out or sys.stdout

    def send(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self.out.write(json.dumps({"topic": topic, "key": key, "value": value}) + "\n")

    def close(self) -> None:
        self.out.flush()


class KafkaSink:
    """Idempotent producer: enable.idempotence=true, acks=all (spec §5.1)."""

    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer

        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "batch.size": 256 * 1024,
            "compression.type": "lz4",
        })
        self.ser = {
            "transactions": make_serializer("transaction", "transactions"),
            "labels": make_serializer("label", "labels"),
        }
        self.errors = 0

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.errors += 1
            print(f"delivery failed: {err}", file=sys.stderr)

    def send(self, topic: str, key: str, value: dict[str, Any]) -> None:
        payload = self.ser[topic](value)
        while True:
            try:
                self.producer.produce(topic, key=key.encode(), value=payload,
                                      on_delivery=self._on_delivery)
                break
            except BufferError:
                self.producer.poll(0.05)
        self.producer.poll(0)

    def close(self) -> None:
        remaining = self.producer.flush(30)
        if remaining or self.errors:
            raise RuntimeError(f"{remaining} undelivered, {self.errors} failed deliveries")

"""Message bus abstraction.

* KafkaBus  - production path. One consumer group per service (Kafka / Redpanda).
* MemoryBus - runs every service in one process with no broker. Used for local
              development, the unit tests and quick demos.

Services only ever call ``publish``; runners deliver messages to ``Service.handle``.
"""
from __future__ import annotations

import json
import logging
from collections import deque

log = logging.getLogger("autoheal.bus")


class Bus:
    def publish(self, topic: str, event: dict) -> None:  # pragma: no cover - interface
        raise NotImplementedError


class MemoryBus(Bus):
    def __init__(self) -> None:
        self.queue: deque[tuple[str, dict]] = deque()
        self.history: list[tuple[str, dict]] = []
        self.keep_history = False

    def publish(self, topic: str, event: dict) -> None:
        self.queue.append((topic, event))
        if self.keep_history:
            self.history.append((topic, event))

    def drain(self, services) -> int:
        """Deliver every queued message to every subscribed service."""
        delivered = 0
        while self.queue:
            topic, event = self.queue.popleft()
            for svc in services:
                if topic in svc.subscribes:
                    svc.handle(topic, event)
            delivered += 1
        return delivered


class KafkaBus(Bus):
    """Thin wrapper around confluent-kafka with JSON values and the element id as key."""

    def __init__(self, bootstrap: str, group_id: str, topics: list[str]) -> None:
        from confluent_kafka import Consumer, Producer  # imported lazily so tests need no Kafka

        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5,
                                  "enable.idempotence": True})
        self.consumer = None
        if topics:
            self.consumer = Consumer({
                "bootstrap.servers": bootstrap,
                "group.id": group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            })
            self.consumer.subscribe(topics)

    def publish(self, topic: str, event: dict) -> None:
        key = str(event.get("data", {}).get("element") or event.get("data", {}).get("incident_id") or "")
        self.producer.produce(topic, key=key.encode() or None, value=json.dumps(event).encode())
        self.producer.poll(0)

    def poll(self, timeout: float = 0.2):
        if not self.consumer:
            return None
        msg = self.consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            log.warning("kafka error: %s", msg.error())
            return None
        try:
            return msg.topic(), json.loads(msg.value())
        except (ValueError, TypeError):
            log.warning("dropping malformed message on %s", msg.topic())
            return None

    def close(self) -> None:
        self.producer.flush(5)
        if self.consumer:
            self.consumer.close()

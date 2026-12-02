from __future__ import annotations

import logging
import time
from collections.abc import Callable

from autoheal.bus import Bus
from autoheal.events import make_event


class Service:
    """Base class for every microservice.

    ``subscribes`` - topics this service consumes
    ``handle``     - called once per message
    ``tick``       - called on a fixed interval (timers, windows, telemetry)
    """

    name = "service"
    subscribes: tuple[str, ...] = ()
    tick_interval = 1.0

    def __init__(self, bus: Bus, clock: Callable[[], float] | None = None) -> None:
        self.bus = bus
        self.clock = clock or time.time
        self.log = logging.getLogger(f"autoheal.{self.name}")

    def emit(self, topic: str, **data) -> dict:
        event = make_event(topic, self.name, self.clock(), **data)
        self.bus.publish(topic, event)
        return event

    def handle(self, topic: str, event: dict) -> None:
        pass

    def tick(self, now: float) -> None:
        pass

import pytest

from autoheal import events as T
from autoheal.bus import MemoryBus
from autoheal.events import make_event
from autoheal.services.copilot import Copilot
from autoheal.services.correlator import Correlator
from autoheal.services.detector import Detector
from autoheal.services.remediator import Remediator
from autoheal.services.simulator import Simulator
from autoheal.services.state import StateStore
from autoheal.services.verifier import Verifier
from autoheal.services.ztp import ZTP


class Harness:
    """Runs the whole closed loop in-process on a fake clock: 1 step = 1 simulated second."""

    def __init__(self, policy=None, ml=False):
        self.now = 1_000_000.0
        self.bus = MemoryBus()
        self.bus.keep_history = True
        clock = lambda: self.now  # noqa: E731
        kw = {"policy": policy} if policy else {}
        self.sim = Simulator(self.bus, clock)
        self.store = StateStore(self.bus, clock, **kw)
        self.services = [self.sim, Detector(self.bus, clock, use_ml=ml), Correlator(self.bus, clock),
                         Remediator(self.bus, clock, **kw), Verifier(self.bus, clock, **kw),
                         Copilot(self.bus, clock), ZTP(self.bus, clock), self.store]

    def step(self, n=1):
        for _ in range(n):
            self.now += 1
            for s in self.services:
                s.tick(self.now)
            self.bus.drain(self.services)

    def send(self, topic, **data):
        self.bus.publish(topic, make_event(topic, "test", self.now, **data))
        self.bus.drain(self.services)

    def events(self, topic):
        return [e["data"] for t, e in self.bus.history if t == topic]

    def run_until(self, topic, max_steps=120, **match):
        for _ in range(max_steps):
            self.step()
            hits = [e for e in self.events(topic) if all(e.get(k) == v for k, v in match.items())]
            if hits:
                return hits[-1]
        raise AssertionError(f"no {topic} {match} within {max_steps} steps")


@pytest.fixture
def h():
    harness = Harness()
    harness.step(70)  # warm up: detector trains its ML models on normal traffic
    assert harness.events(T.INCIDENT_CORRELATED) == [], "false positive during warm-up"
    return harness

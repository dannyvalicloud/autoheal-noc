import random

from autoheal import events as T
from autoheal.bus import MemoryBus
from autoheal.events import make_event
from autoheal.services.detector import Detector
from tests.conftest import Harness


def _site(latency, loss, prb, reachable=True):
    return make_event(T.TELEMETRY, "test", 0, element="DEN-E01", kind="site", reachable=reachable,
                      latency_ms=latency, loss_pct=loss, prb_util=prb)


def test_rules_catch_hard_faults():
    bus = MemoryBus()
    d = Detector(bus, use_ml=False)
    d.handle(T.TELEMETRY, _site(10, 0.01, 50, reachable=False))
    (_, ev), = bus.queue
    assert ev["data"]["signals"] == ["unreachable"]


def test_ml_flags_drift_that_rules_miss():
    """Latency of 30 ms and 1% loss are under the hard thresholds, but far from this site's normal."""
    bus, rng = MemoryBus(), random.Random(1)
    d = Detector(bus, use_ml=True)
    for _ in range(80):
        d.handle(T.TELEMETRY, _site(rng.uniform(7, 13), rng.uniform(0, 0.1), rng.uniform(30, 70)))
    assert not bus.queue, "no anomalies on normal traffic"
    for _ in range(6):
        d.handle(T.TELEMETRY, _site(30, 1.0, 50))
    (_, ev), = bus.queue
    assert ev["data"]["signals"] == ["ml_outlier"] and ev["data"]["ml_score"] < 0


def test_full_loop_with_ml_has_no_false_positives():
    h = Harness(ml=True)
    h.step(120)
    assert h.events(T.INCIDENT_CORRELATED) == []
    h.send(T.CHAOS_INJECT, fault="bad_config")
    assert h.run_until(T.REMEDIATION_VERIFIED)["fault_type"] == "bad_config"

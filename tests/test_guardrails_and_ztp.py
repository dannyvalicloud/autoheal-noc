import copy

from autoheal import events as T
from autoheal.policy import load_policy
from autoheal.services.ztp import ZTP
from tests.conftest import Harness


def _harness(policy):
    h = Harness(policy=policy)
    h.step(70)
    return h


def test_dry_run_only_proposes():
    p = copy.deepcopy(load_policy())
    p["guardrails"]["dry_run"] = True
    h = _harness(p)
    h.send(T.CHAOS_INJECT, fault="cpu_spike")
    pending = h.run_until(T.REMEDIATION_PENDING)
    assert any("Dry-run" in r for r in pending["reasons"])
    h.step(10)
    assert h.events(T.NETWORK_COMMAND) == []


def test_circuit_breaker_escalates():
    p = copy.deepcopy(load_policy())
    p["guardrails"]["max_auto_actions_per_hour"] = 0
    h = _harness(p)
    h.send(T.CHAOS_INJECT, fault="ru_freeze")
    esc = h.run_until(T.REMEDIATION_ESCALATED)
    assert "Circuit breaker" in esc["reason"]


def test_ztp_turns_up_a_site(h):
    h.send(T.ZTP_REQUEST, serial="SN-9F8E7D6C", agg="AGG-S")
    done = h.run_until(T.ZTP_COMPLETED)
    assert done["element"] == "DEN-S06"
    assert "DEN-S06" in h.sim.topo.elements
    h.step(15)
    assert h.events(T.INCIDENT_CORRELATED) == [], "new site should come up healthy"


def test_ztp_rejects_unknown_serial(h):
    h.send(T.ZTP_REQUEST, serial="rogue-device")
    assert "inventory" in h.run_until(T.ZTP_FAILED)["reason"]


def test_day0_template_validates():
    z = ZTP(bus=None)
    cfg = z.render("AGG-E", "DEN-E06")
    assert ZTP.validate(cfg) == []
    assert "hostname DEN-E06" in cfg and "10.20.2.16" in cfg

"""End-to-end: inject each fault and check the loop detects, diagnoses, fixes and verifies it."""
import pytest

from autoheal import events as T

AUTO_FAULTS = [
    ("fiber_cut", "AGG-E", "reroute"),
    ("cpu_spike", "AGG-W", "restart_process"),
    ("bad_config", "AGG-N", "rollback_config"),
    ("ru_freeze", "DEN-S03", "power_cycle_ru"),
]


@pytest.mark.parametrize("fault,root,action", AUTO_FAULTS)
def test_fault_is_fixed_automatically(h, fault, root, action):
    h.send(T.CHAOS_INJECT, fault=fault)
    inc = h.run_until(T.INCIDENT_CORRELATED)
    assert inc["fault_type"] == fault
    assert inc["root"] == root
    assert len(h.events(T.INCIDENT_CORRELATED)) == 1, "alarm storm should collapse into one incident"

    done = h.run_until(T.REMEDIATION_VERIFIED, incident_id=inc["incident_id"])
    executed = h.events(T.REMEDIATION_EXECUTED)[-1]
    assert executed["action"] == action and executed["mode"] == "auto"
    assert done["mttr_s"] < 60

    summary = h.run_until(T.INCIDENT_SUMMARY, incident_id=inc["incident_id"])
    assert root in summary["summary"]
    assert h.store.incidents[inc["incident_id"]]["status"] == "resolved"


def test_core_failover_waits_for_human_approval(h):
    h.send(T.CHAOS_INJECT, fault="core_pod_crash")
    inc = h.run_until(T.INCIDENT_CORRELATED)
    assert inc["fault_type"] == "core_pod_crash"
    assert len(inc["affected_sites"]) == 10

    pending = h.run_until(T.REMEDIATION_PENDING, incident_id=inc["incident_id"])
    assert "requires human approval" in pending["reasons"][0]
    h.step(10)
    assert h.events(T.REMEDIATION_EXECUTED) == [], "high-risk action must not run without approval"

    h.send(T.APPROVAL_GRANTED, incident_id=inc["incident_id"], approver="oncall@example.com")
    h.run_until(T.REMEDIATION_VERIFIED, incident_id=inc["incident_id"])
    assert h.events(T.REMEDIATION_EXECUTED)[-1]["approver"] == "oncall@example.com"


def test_fiber_stays_cut_but_does_not_retrigger(h):
    """After a reroute the fiber is still cut (crew dispatched). That known condition must not loop."""
    h.send(T.CHAOS_INJECT, fault="fiber_cut")
    h.run_until(T.REMEDIATION_VERIFIED)
    h.step(30)
    assert len(h.events(T.INCIDENT_CORRELATED)) == 1


def test_two_faults_two_incidents(h):
    h.send(T.CHAOS_INJECT, fault="cpu_spike")
    h.send(T.CHAOS_INJECT, fault="ru_freeze", target="DEN-N02")
    h.step(8)
    kinds = sorted(i["fault_type"] for i in h.events(T.INCIDENT_CORRELATED))
    assert kinds == ["cpu_spike", "ru_freeze"]


def test_kpis_and_roi(h):
    h.send(T.CHAOS_INJECT, fault="ru_freeze")
    h.run_until(T.REMEDIATION_VERIFIED)
    m = h.store.metrics()
    assert m["incidents_resolved"] == 1 and m["truck_rolls_avoided"] == 1
    assert m["engineer_hours_saved"] > 5
    roi = h.store.roi()
    assert roi["mttr_source"] == "measured" and roi["annual_opex_savings_usd"] > 0
    assert "autoheal_incidents_total 1" in h.store.prometheus()

"""Closed-loop verifier.

After a fix runs, watches the customer-facing elements (cell sites) until they
are healthy again, then closes the loop with ``remediation.verified`` and the
measured MTTR. If recovery does not happen in time, it escalates to a human.
"""
from __future__ import annotations

from autoheal import events as T
from autoheal.policy import load_policy
from autoheal.services.base import Service

SOAK_S = 3.0


class Verifier(Service):
    name = "verifier"
    subscribes = (T.INCIDENT_CORRELATED, T.REMEDIATION_EXECUTED, T.NETWORK_COMMAND_RESULT,
                  T.REMEDIATION_ESCALATED, T.ANOMALY_DETECTED, T.ANOMALY_CLEARED)

    def __init__(self, bus, clock=None, policy: dict | None = None) -> None:
        super().__init__(bus, clock)
        self.timeout = (policy or load_policy())["guardrails"]["verify_timeout_s"]
        self.unhealthy: set[str] = set()
        self.incidents: dict[str, dict] = {}

    def handle(self, topic: str, event: dict) -> None:
        d = event["data"]
        if topic == T.ANOMALY_DETECTED:
            self.unhealthy.add(d["element"])
        elif topic == T.ANOMALY_CLEARED:
            self.unhealthy.discard(d["element"])
        elif topic == T.INCIDENT_CORRELATED:
            self.incidents[d["incident_id"]] = {
                "watch": d["affected_sites"] or [d["root"]], "detected_at": d["detected_at"],
                "fault_type": d["fault_type"], "executed_at": None}
        elif topic == T.REMEDIATION_ESCALATED:
            self.incidents.pop(d.get("incident_id"), None)
        elif topic == T.REMEDIATION_EXECUTED and d["incident_id"] in self.incidents:
            self.incidents[d["incident_id"]]["executed_at"] = event["ts"]
        elif topic == T.NETWORK_COMMAND_RESULT and not d.get("ok") and d.get("incident_id") in self.incidents:
            reason = f"Command '{d.get('action')}' failed on {d.get('target')}."
            self._close(d["incident_id"], T.REMEDIATION_FAILED, reason=reason)

    def tick(self, now: float) -> None:
        for inc_id, inc in list(self.incidents.items()):
            if inc["executed_at"] is None:
                continue
            if now - inc["executed_at"] >= SOAK_S and not (set(inc["watch"]) & self.unhealthy):
                self._close(inc_id, T.REMEDIATION_VERIFIED, mttr_s=round(now - inc["detected_at"], 1),
                            fix_time_s=round(now - inc["executed_at"], 1), checked=inc["watch"])
            elif now - inc["executed_at"] > self.timeout:
                self._close(inc_id, T.REMEDIATION_FAILED, reason="No recovery within verify timeout. Escalated to on-call.")

    def _close(self, inc_id: str, topic: str, **data) -> None:
        inc = self.incidents.pop(inc_id)
        self.emit(topic, incident_id=inc_id, fault_type=inc["fault_type"], **data)

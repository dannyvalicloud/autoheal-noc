"""Policy and remediation engine.

Looks up the runbook for each incident and decides, using guardrails from
config/policy.yaml, whether to fix it automatically or ask a human first.
Every decision is published as an event, which doubles as the audit trail.
"""
from __future__ import annotations

from autoheal import events as T
from autoheal.policy import load_policy
from autoheal.services.base import Service


class Remediator(Service):
    name = "remediator"
    subscribes = (T.INCIDENT_CORRELATED, T.APPROVAL_GRANTED)

    def __init__(self, bus, clock=None, policy: dict | None = None) -> None:
        super().__init__(bus, clock)
        self.policy = policy or load_policy()
        self.awaiting: dict[str, dict] = {}
        self.auto_actions: list[float] = []

    def handle(self, topic: str, event: dict) -> None:
        d = event["data"]
        if topic == T.INCIDENT_CORRELATED:
            self.decide(d)
        elif topic == T.APPROVAL_GRANTED:
            cmd = self.awaiting.pop(d.get("incident_id"), None)
            if cmd:
                self.execute(cmd, mode="approved", approver=d.get("approver", "unknown"))

    def decide(self, inc: dict) -> None:
        g = self.policy["guardrails"]
        rb = self.policy["runbooks"].get(inc["fault_type"])
        if not rb:
            self.emit(T.REMEDIATION_ESCALATED, incident_id=inc["incident_id"],
                      reason=f"No runbook for '{inc['fault_type']}'. Routed to NOC on-call.")
            return
        cmd = {"incident_id": inc["incident_id"], "action": rb["action"], "target": inc["root"],
               "params": inc.get("params", {}), "risk": rb["risk"], "description": rb["description"]}

        now = self.clock()
        self.auto_actions = [t for t in self.auto_actions if now - t < 3600]
        if len(self.auto_actions) >= g["max_auto_actions_per_hour"]:
            self.emit(T.REMEDIATION_ESCALATED, incident_id=inc["incident_id"], proposed=cmd,
                      reason="Circuit breaker: hourly automation limit reached.")
            return

        reasons = []
        if rb["risk"] in g["approval_required_for_risk"]:
            reasons.append(f"Risk level '{rb['risk']}' requires human approval.")
        if len(inc["affected"]) > g["max_auto_blast_radius"]:
            reasons.append(f"Blast radius {len(inc['affected'])} elements exceeds auto limit {g['max_auto_blast_radius']}.")
        if g.get("dry_run"):
            reasons.append("Dry-run mode: actions are proposed, not executed.")
        if reasons:
            self.awaiting[inc["incident_id"]] = cmd
            self.emit(T.REMEDIATION_PENDING, incident_id=inc["incident_id"], proposed=cmd, reasons=reasons)
        else:
            self.execute(cmd, mode="auto")

    def execute(self, cmd: dict, mode: str, approver: str | None = None) -> None:
        if mode == "auto":
            self.auto_actions.append(self.clock())
        self.emit(T.NETWORK_COMMAND, **{k: cmd[k] for k in ("incident_id", "action", "target", "params")})
        self.emit(T.REMEDIATION_EXECUTED, mode=mode, approver=approver, **cmd)

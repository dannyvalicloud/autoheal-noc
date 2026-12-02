"""GenAI copilot.

When an incident closes, writes the ticket a NOC engineer would otherwise
write by hand: impact, root cause, action, result and follow-up.

If ANTHROPIC_API_KEY is set it asks an LLM to write the summary from the
incident's event timeline; otherwise it uses a deterministic template, so the
demo works offline. The LLM only writes text here: it never takes actions.
"""
from __future__ import annotations

import json
import os
import urllib.request

from autoheal import events as T
from autoheal.services.base import Service

FOLLOW_UP = {
    "fiber_cut": "Dispatch fiber crew to splice the span and review path diversity for this router.",
    "cpu_spike": "Check the router's software release for known memory leaks and schedule a patch.",
    "bad_config": "Add a pre-push validation test for the rule that broke, then re-plan the change.",
    "core_pod_crash": "Review UPF memory limits and node capacity; add a pod disruption budget.",
    "ru_freeze": "Check radio unit firmware version across the fleet for the same hang.",
}


class Copilot(Service):
    name = "copilot"
    subscribes = (T.INCIDENT_CORRELATED, T.REMEDIATION_PENDING, T.REMEDIATION_EXECUTED,
                  T.REMEDIATION_VERIFIED, T.REMEDIATION_FAILED, T.REMEDIATION_ESCALATED)

    def __init__(self, bus, clock=None) -> None:
        super().__init__(bus, clock)
        self.timeline: dict[str, list[dict]] = {}
        self.api_key = os.environ.get("ANTHROPIC_API_KEY")
        self.model = os.environ.get("COPILOT_MODEL", "claude-sonnet-5-5")

    def handle(self, topic: str, event: dict) -> None:
        inc_id = event["data"].get("incident_id")
        if not inc_id:
            return
        self.timeline.setdefault(inc_id, []).append({"topic": topic, "ts": event["ts"], **event["data"]})
        if topic in (T.REMEDIATION_VERIFIED, T.REMEDIATION_FAILED, T.REMEDIATION_ESCALATED):
            events = self.timeline.pop(inc_id)
            text, engine = None, "template"
            if self.api_key:
                try:
                    text, engine = self._llm(events), self.model
                except Exception as e:  # never let the copilot break the loop
                    self.log.warning("LLM summary failed, using template: %s", e)
            self.emit(T.INCIDENT_SUMMARY, incident_id=inc_id, engine=engine, summary=text or self._template(events))

    @staticmethod
    def _template(events: list[dict]) -> str:
        get = lambda t: next((e for e in events if e["topic"] == t), {})  # noqa: E731
        inc, ex = get(T.INCIDENT_CORRELATED), get(T.REMEDIATION_EXECUTED)
        ok, bad = get(T.REMEDIATION_VERIFIED), get(T.REMEDIATION_FAILED) or get(T.REMEDIATION_ESCALATED)
        fault = inc.get("fault_type", "unknown")
        lines = [
            f"{inc.get('incident_id')} · {fault.replace('_', ' ')} on {inc.get('root')}",
            f"Impact: {len(inc.get('affected_sites', []))} cell sites affected; "
            f"{inc.get('raw_alarms')} raw alarms grouped into 1 incident.",
            f"Root cause: {fault.replace('_', ' ')} on {inc.get('root')} "
            f"(evidence: {', '.join(inc.get('evidence', []))}; confidence {inc.get('confidence')}).",
        ]
        if ex:
            who = f"approved by {ex['approver']}" if ex.get("mode") == "approved" else "automatically"
            lines.append(f"Action: {ex.get('description')} Executed {who}.")
        if ok:
            lines.append(f"Result: service verified restored. MTTR {ok.get('mttr_s')} s.")
        if bad:
            lines.append(f"Result: not resolved automatically. {bad.get('reason')}")
        lines.append(f"Follow-up: {FOLLOW_UP.get(fault, 'NOC to investigate.')}")
        return "\n".join(lines)

    def _llm(self, events: list[dict]) -> str:
        prompt = ("You are a NOC incident writer. From this JSON event timeline, write a concise incident "
                  "ticket with these lines: Title, Impact, Root cause, Action taken, Result (with MTTR), Follow-up. "
                  "Use only facts in the timeline.\n\n" + json.dumps(events, default=str))
        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages",
            data=json.dumps({"model": self.model, "max_tokens": 400,
                             "messages": [{"role": "user", "content": prompt}]}).encode(),
            headers={"x-api-key": self.api_key, "anthropic-version": "2023-06-01", "content-type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=20) as r:
            body = json.loads(r.read())
        return "".join(b.get("text", "") for b in body.get("content", []))

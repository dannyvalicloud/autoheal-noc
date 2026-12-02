"""Read model for the API: builds incident records and KPIs from the event stream.

Kept separate from the web framework so it can be unit-tested without FastAPI.
"""
from __future__ import annotations

from autoheal import events as T
from autoheal.policy import load_policy
from autoheal.services.base import Service

ENGINEERS_PER_MANUAL_INCIDENT = 1.5


class StateStore(Service):
    name = "api"
    subscribes = (T.INCIDENT_CORRELATED, T.REMEDIATION_PENDING, T.REMEDIATION_EXECUTED, T.REMEDIATION_VERIFIED,
                  T.REMEDIATION_FAILED, T.REMEDIATION_ESCALATED, T.INCIDENT_SUMMARY, T.ANOMALY_DETECTED,
                  T.ANOMALY_CLEARED, T.TOPOLOGY_SNAPSHOT, T.ZTP_COMPLETED, T.ZTP_FAILED)

    def __init__(self, bus, clock=None, policy: dict | None = None) -> None:
        super().__init__(bus, clock)
        self.policy = policy or load_policy()
        self.incidents: dict[str, dict] = {}
        self.unhealthy: dict[str, list[str]] = {}
        self.topology: dict = {}
        self.ztp: list[dict] = []

    def handle(self, topic: str, event: dict) -> None:
        d = event["data"]
        inc = self.incidents.get(d.get("incident_id", ""))
        if topic == T.INCIDENT_CORRELATED:
            self.incidents[d["incident_id"]] = {**d, "status": "open", "timeline": [{"ts": event["ts"], "event": topic}]}
            return
        if topic == T.ANOMALY_DETECTED:
            self.unhealthy[d["element"]] = d["signals"]
        elif topic == T.ANOMALY_CLEARED:
            self.unhealthy.pop(d["element"], None)
        elif topic == T.TOPOLOGY_SNAPSHOT:
            self.topology = d
        elif topic in (T.ZTP_COMPLETED, T.ZTP_FAILED):
            self.ztp.append({"event": topic, "ts": event["ts"], **d})
        if not inc:
            return
        inc["timeline"].append({"ts": event["ts"], "event": topic})
        if topic == T.REMEDIATION_PENDING:
            inc.update(status="awaiting_approval", proposed=d["proposed"], reasons=d["reasons"])
        elif topic == T.REMEDIATION_EXECUTED:
            inc.update(status="remediating", action=d["action"], mode=d["mode"], approver=d.get("approver"))
        elif topic == T.REMEDIATION_VERIFIED:
            inc.update(status="resolved", mttr_s=d["mttr_s"], resolved_at=event["ts"])
        elif topic == T.REMEDIATION_FAILED:
            inc.update(status="failed", reason=d.get("reason"))
        elif topic == T.REMEDIATION_ESCALATED:
            inc.update(status="escalated", reason=d.get("reason"))
        elif topic == T.INCIDENT_SUMMARY:
            inc.update(summary=d["summary"], summary_engine=d["engine"])

    # ---------------- KPIs ----------------
    def _baseline_s(self, fault: str) -> float | None:
        rb = self.policy["runbooks"].get(fault)
        return rb["manual_baseline_min"] * 60 if rb else None

    def metrics(self) -> dict:
        incs = list(self.incidents.values())
        resolved = [i for i in incs if i["status"] == "resolved"]
        auto = [i for i in resolved if i.get("mode") == "auto"]
        avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None  # noqa: E731
        saved_h = sum(max(0, (self._baseline_s(i["fault_type"]) or 0) - i["mttr_s"]) / 3600 * ENGINEERS_PER_MANUAL_INCIDENT
                      for i in resolved)
        return {
            "incidents_total": len(incs),
            "incidents_open": sum(i["status"] in ("open", "awaiting_approval", "remediating") for i in incs),
            "incidents_resolved": len(resolved),
            "incidents_resolved_fully_automatic": len(auto),
            "incidents_escalated_or_failed": sum(i["status"] in ("failed", "escalated") for i in incs),
            "mttr_avg_s": avg([i["mttr_s"] for i in resolved]),
            "manual_baseline_mttr_avg_s": avg([b for i in resolved if (b := self._baseline_s(i["fault_type"]))]),
            "raw_alarms_suppressed": sum(max(0, i["raw_alarms"] - 1) for i in incs),
            "truck_rolls_avoided": sum(bool(self.policy["runbooks"].get(i["fault_type"], {}).get("truck_roll_avoided"))
                                       for i in resolved),
            "engineer_hours_saved": round(saved_h, 2),
            "elements_unhealthy": len(self.unhealthy),
        }

    def roi(self, incidents_per_month: float = 900, auto_share: float = 0.55, engineer_rate: float = 110,
            truck_roll_cost: float = 525, truck_roll_share: float = 0.12) -> dict:
        m = self.metrics()
        rbs = self.policy["runbooks"].values()
        manual = m["manual_baseline_mttr_avg_s"] or sum(r["manual_baseline_min"] * 60 for r in rbs) / len(rbs)
        auto = m["mttr_avg_s"] or 90.0
        n = incidents_per_month * 12 * auto_share
        hours = n * max(0.0, manual - auto) / 3600 * ENGINEERS_PER_MANUAL_INCIDENT
        trucks = n * truck_roll_share
        return {
            "mttr_source": "measured" if m["mttr_avg_s"] else "policy baseline + 90 s assumption",
            "manual_mttr_s": round(manual), "automated_mttr_s": round(auto),
            "mttr_reduction_pct": round((1 - auto / manual) * 100, 1),
            "automated_incidents_per_year": round(n), "engineer_hours_saved_per_year": round(hours),
            "truck_rolls_avoided_per_year": round(trucks),
            "annual_opex_savings_usd": round(hours * engineer_rate + trucks * truck_roll_cost),
        }

    def prometheus(self) -> str:
        lines = []
        for k, v in self.metrics().items():
            if v is not None:
                lines += [f"# TYPE autoheal_{k} gauge", f"autoheal_{k} {v}"]
        return "\n".join(lines) + "\n"

"""Correlation and root-cause service.

Turns a storm of per-element anomalies into a small number of incidents:
* waits a short window so related alarms arrive together,
* walks the topology (core -> aggregation -> site) to find the common parent,
* classifies the fault from the evidence on the root element and recent changes.

The classifier is deliberately rule-based and explainable. It is the natural
place to plug in a trained model or an LLM later; the event contract stays the same.
"""
from __future__ import annotations

from collections import defaultdict

from autoheal import events as T
from autoheal.services.base import Service
from autoheal.topology import AGGS, Topology

WINDOW_S = 3.0
CHANGE_LOOKBACK_S = 600.0
CONSEQUENCE = {"loss_pct_high", "latency_ms_high", "ml_outlier", "unreachable"}


class Correlator(Service):
    name = "correlator"
    subscribes = (T.ANOMALY_DETECTED, T.ANOMALY_CLEARED, T.CONFIG_CHANGE, T.TOPOLOGY_SNAPSHOT,
                  T.REMEDIATION_VERIFIED, T.REMEDIATION_FAILED, T.REMEDIATION_ESCALATED)

    def __init__(self, bus, clock=None) -> None:
        super().__init__(bus, clock)
        topo = Topology()
        self.kind = {e: v["kind"] for e, v in topo.snapshot().items()}
        self.parent = {e: v["parent"] for e, v in topo.snapshot().items()}
        self.primaries = dict(AGGS)
        self.pending: dict[str, dict] = {}
        self.owned: dict[str, dict] = {}  # element -> {"incident": id, "signals": set}
        self.open: set[str] = set()
        self.changes: list[dict] = []
        self.raw = defaultdict(int)
        self.seq = 10420

    def handle(self, topic: str, event: dict) -> None:
        d, ts = event["data"], event["ts"]
        if topic == T.ANOMALY_DETECTED:
            el, sigs = d["element"], set(d["signals"])
            own = self.owned.get(el)
            if own and (own["incident"] in self.open or sigs <= own["signals"]):
                own["signals"] |= sigs
                return
            if own:  # closed incident, but genuinely new evidence -> new problem
                sigs = sigs - own["signals"]
            p = self.pending.setdefault(el, {"first_ts": ts, "signals": set(), "kind": d.get("kind")})
            p["signals"] |= sigs
            self.raw[el] += 1
        elif topic == T.ANOMALY_CLEARED:
            self.pending.pop(d["element"], None)
            self.owned.pop(d["element"], None)
        elif topic == T.CONFIG_CHANGE and d.get("kind") == "push":
            self.changes.append({"ts": ts, **d})
        elif topic == T.TOPOLOGY_SNAPSHOT:
            for e, v in d["elements"].items():
                self.kind[e], self.parent[e] = v["kind"], v["parent"]
            self.primaries.update(d.get("primaries", {}))
        elif topic in (T.REMEDIATION_VERIFIED, T.REMEDIATION_FAILED, T.REMEDIATION_ESCALATED):
            self.open.discard(d.get("incident_id"))

    def tick(self, now: float) -> None:
        if not self.pending or now - min(p["first_ts"] for p in self.pending.values()) < WINDOW_S:
            return
        self.changes = [c for c in self.changes if now - c["ts"] <= CHANGE_LOOKBACK_S]
        for inc in self.classify(now):
            self.seq += 1
            inc_id = f"INC-{self.seq}"
            raw = sum(self.raw.pop(e, 1) for e in inc["affected"])
            first = min(self.pending[e]["first_ts"] for e in inc["affected"])
            for e in inc["affected"]:
                self.owned[e] = {"incident": inc_id, "signals": self.pending.pop(e)["signals"]}
            self.open.add(inc_id)
            self.emit(T.INCIDENT_CORRELATED, incident_id=inc_id, detected_at=first, raw_alarms=raw,
                      affected_sites=[e for e in inc["affected"] if self.kind.get(e) == "site"], **inc)

    # ---------------- classification ----------------
    def _sites_pending(self, agg: str) -> list[str]:
        return [e for e in self.pending if self.parent.get(e) == agg and self.kind.get(e) == "site"]

    def classify(self, now: float) -> list[dict]:
        out, used = [], set()
        sig = {e: p["signals"] for e, p in self.pending.items()}

        for core in [e for e in sig if self.kind.get(e) == "core" and "upf_down" in sig[e]]:
            affected = [core]
            for agg, primary in self.primaries.items():
                if primary == core:
                    affected += [agg] if agg in sig else []
                    affected += self._sites_pending(agg)
            out.append(self._inc("core_pod_crash", core, affected, sig[core], 0.95))
            used |= set(affected)

        for agg in [e for e in sig if self.kind.get(e) == "agg" and e not in used]:
            s = sig[agg]
            affected = [agg] + [x for x in self._sites_pending(agg) if x not in used]
            link = next((x.split(":")[1] for x in s if x.startswith("link_down:")), None)
            change = next((c for c in reversed(self.changes) if c["element"] == agg), None)
            if link:
                inc = self._inc("fiber_cut", agg, affected, s, 0.93, core=link)
            elif "unreachable" in s and change:
                inc = self._inc("bad_config", agg, affected, s, 0.91, change_id=change["change_id"])
            elif "cpu_high" in s:
                inc = self._inc("cpu_spike", agg, affected, s, 0.9)
            elif "unreachable" in s:
                inc = self._inc("node_down", agg, affected, s, 0.6)
            else:
                inc = self._inc("unknown_degradation", agg, affected, s, 0.4)
            out.append(inc)
            used |= set(affected)

        for site in [e for e in sig if e not in used]:
            s = sig[site]
            if self.kind.get(site) == "site" and "unreachable" in s:
                out.append(self._inc("ru_freeze", site, [site], s, 0.88))
            else:
                out.append(self._inc("unknown_degradation", site, [site], s, 0.4))
        return out

    @staticmethod
    def _inc(fault: str, root: str, affected: list[str], evidence, confidence: float, **params) -> dict:
        return {"fault_type": fault, "root": root, "affected": list(dict.fromkeys(affected)),
                "evidence": sorted(evidence), "confidence": confidence, "params": params}

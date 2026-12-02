"""Network simulator.

Stands in for the real network so the whole closed loop can run on a laptop.
* Emits streaming telemetry for every core, aggregation router and cell site.
* Accepts chaos faults on ``chaos.inject``.
* Executes remediation commands on ``network.command`` after a realistic delay.

In production this service is replaced by real telemetry collectors (gNMI,
streaming PM counters, syslog) and real southbound controllers (NETCONF,
O-RAN O1, Kubernetes API).
"""
from __future__ import annotations

import random

from autoheal import events as T
from autoheal.services.base import Service
from autoheal.topology import AGGS, CORES, Topology

DEFAULT_TARGETS = {
    "fiber_cut": ("AGG-E", {"core": "CORE-1"}),
    "cpu_spike": ("AGG-W", {}),
    "bad_config": ("AGG-N", {}),
    "core_pod_crash": ("CORE-2", {}),
    "ru_freeze": ("DEN-S03", {}),
}
COMMAND_DELAY_S = {"reroute": 2, "restart_process": 5, "rollback_config": 3, "core_failover": 4,
                   "power_cycle_ru": 8, "add_site": 1, "repair_link": 1}


class Simulator(Service):
    name = "simulator"
    subscribes = (T.CHAOS_INJECT, T.NETWORK_COMMAND)

    def __init__(self, bus, clock=None, seed: int = 7) -> None:
        super().__init__(bus, clock)
        self.rng = random.Random(seed)
        self.topo = Topology()
        self.links = {(agg, core): True for agg in AGGS for core in CORES}
        self.aggs = {agg: {"primary": core, "cpu_spike": False, "config_ok": True} for agg, core in AGGS.items()}
        self.cores = {core: {"upf_ok": True} for core in CORES}
        self.sites = {s: {"ru_ok": True} for s in self.topo.ids("site")}
        self.pending: list[tuple[float, dict]] = []
        self.change_seq = 5520
        self._last_snapshot = 0.0

    # ---------- inputs ----------
    def handle(self, topic: str, event: dict) -> None:
        data = event.get("data", {})
        if topic == T.CHAOS_INJECT:
            self.inject(data.get("fault", ""), data.get("target"), data.get("params") or {})
        elif topic == T.NETWORK_COMMAND:
            delay = COMMAND_DELAY_S.get(data.get("action"), 2)
            self.pending.append((self.clock() + delay, data))

    def inject(self, fault: str, target: str | None = None, params: dict | None = None) -> None:
        if fault not in DEFAULT_TARGETS:
            self.log.warning("unknown fault %s", fault)
            return
        d_target, d_params = DEFAULT_TARGETS[fault]
        target = target or d_target
        params = {**d_params, **(params or {})}
        self.log.info("CHAOS %s on %s %s", fault, target, params)
        if fault == "fiber_cut":
            self.links[(target, params["core"])] = False
        elif fault == "cpu_spike":
            self.aggs[target]["cpu_spike"] = True
        elif fault == "bad_config":
            self.aggs[target]["config_ok"] = False
            self.change_seq += 1
            self.emit(T.CONFIG_CHANGE, element=target, change_id=f"CHG-{self.change_seq}",
                      kind="push", summary="ACL update on backhaul VLANs")
        elif fault == "core_pod_crash":
            self.cores[target]["upf_ok"] = False
        elif fault == "ru_freeze":
            self.sites[target]["ru_ok"] = False

    # ---------- remediation commands ----------
    def apply(self, cmd: dict) -> bool:
        action, target, params = cmd.get("action"), cmd.get("target"), cmd.get("params") or {}
        if action == "reroute":
            other = next(c for c in CORES if c != self.aggs[target]["primary"])
            if not self.links[(target, other)] or not self.cores[other]["upf_ok"]:
                return False
            self.aggs[target]["primary"] = other
        elif action == "restart_process":
            self.aggs[target]["cpu_spike"] = False
        elif action == "rollback_config":
            self.aggs[target]["config_ok"] = True
            self.emit(T.CONFIG_CHANGE, element=target, change_id=params.get("change_id"), kind="rollback",
                      summary="Rolled back to last known-good config")
        elif action == "core_failover":
            other = next(c for c in CORES if c != target)
            for agg, st in self.aggs.items():
                if st["primary"] == target and self.links[(agg, other)]:
                    st["primary"] = other
            self.cores[target]["upf_ok"] = True  # Kubernetes rescheduled the pod
        elif action == "power_cycle_ru":
            self.sites[target]["ru_ok"] = True
        elif action == "add_site":
            agg, site = params["agg"], target
            if site not in self.topo.elements:
                self.topo.add_site(agg, site)
                self.sites[site] = {"ru_ok": True}
        elif action == "repair_link":
            self.links[(target, params["core"])] = True
        else:
            return False
        return True

    # ---------- telemetry ----------
    def _agg_metrics(self, agg: str) -> dict:
        st = self.aggs[agg]
        primary = st["primary"]
        loss = self.rng.uniform(0, 0.05)
        if not self.links[(agg, primary)]:
            loss += 30
        if not self.cores[primary]["upf_ok"]:
            loss += 40
        return {
            "reachable": st["config_ok"],
            "cpu": 97.0 if st["cpu_spike"] else self.rng.uniform(20, 40),
            "loss_pct": round(min(loss, 100), 3),
            "latency_ms": round((85 if st["cpu_spike"] else 0) + self.rng.uniform(4, 7), 2),
            "links": {core: self.links[(agg, core)] for core in CORES},
            "primary_core": primary,
        }

    def tick(self, now: float) -> None:
        due = [c for c in self.pending if c[0] <= now]
        self.pending = [c for c in self.pending if c[0] > now]
        for _, cmd in due:
            ok = self.apply(cmd)
            self.emit(T.NETWORK_COMMAND_RESULT, incident_id=cmd.get("incident_id"), action=cmd.get("action"),
                      target=cmd.get("target"), ok=ok)

        for core in CORES:
            self.emit(T.TELEMETRY, element=core, kind="core", reachable=True,
                      cpu=round(self.rng.uniform(25, 45), 1), upf_ok=self.cores[core]["upf_ok"])
        for agg in AGGS:
            m = self._agg_metrics(agg)
            self.emit(T.TELEMETRY, element=agg, kind="agg", **m)
            for site in self.topo.sites_of(agg):
                self.emit(T.TELEMETRY, element=site, kind="site",
                          reachable=m["reachable"] and self.sites[site]["ru_ok"],
                          loss_pct=round(m["loss_pct"] + self.rng.uniform(0, 0.05), 3),
                          latency_ms=round(m["latency_ms"] + self.rng.uniform(3, 6), 2),
                          prb_util=round(self.rng.uniform(30, 70), 1))

        if now - self._last_snapshot >= 5:
            self._last_snapshot = now
            self.emit(T.TOPOLOGY_SNAPSHOT, elements=self.topo.snapshot(),
                      primaries={a: s["primary"] for a, s in self.aggs.items()},
                      links=[{"agg": a, "core": c, "up": up} for (a, c), up in self.links.items()])

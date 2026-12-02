"""Anomaly detector.

Two layers, which is how most production NOC analytics start:
1. Rules for hard faults that need no ML (unreachable, link down, pod down,
   thresholds). Fast, explainable, zero false positives.
2. An Isolation Forest per element kind, trained on the first normal samples,
   that catches "something looks off" drift the rules miss. An ML-only finding
   must persist for several samples before it raises an anomaly.

Publishes ``anomaly.detected`` when an element turns unhealthy (or its signals
change) and ``anomaly.cleared`` when it has been healthy for a few samples.
"""
from __future__ import annotations

from collections import defaultdict

from autoheal import events as T
from autoheal.services.base import Service

THRESHOLDS = {"cpu": 90.0, "loss_pct": 2.0, "latency_ms": 50.0}
FEATURES = {"core": ["cpu"], "agg": ["cpu", "loss_pct", "latency_ms"], "site": ["loss_pct", "latency_ms", "prb_util"]}
TRAIN_SAMPLES = 60
ML_PERSIST = 5
CLEAR_AFTER = 2


def rule_signals(d: dict) -> list[str]:
    s = []
    if d.get("reachable") is False:
        s.append("unreachable")
    if d.get("upf_ok") is False:
        s.append("upf_down")
    for core, up in (d.get("links") or {}).items():
        if not up:
            s.append(f"link_down:{core}")
    if d.get("reachable") is not False:
        for metric, limit in THRESHOLDS.items():
            if d.get(metric) is not None and d[metric] > limit:
                s.append(f"{metric}_high")
    return s


class Detector(Service):
    name = "detector"
    subscribes = (T.TELEMETRY,)

    def __init__(self, bus, clock=None, use_ml: bool = True) -> None:
        super().__init__(bus, clock)
        self.state: dict[str, dict] = defaultdict(lambda: {"active": False, "signals": [], "ok_streak": 0, "ml_streak": 0})
        self.samples: dict[str, list[list[float]]] = defaultdict(list)
        self.models: dict[str, object] = {}
        self.use_ml = use_ml
        if use_ml:
            try:
                from sklearn.ensemble import IsolationForest  # noqa: F401
            except ImportError:  # pragma: no cover
                self.log.warning("scikit-learn not installed: rules only")
                self.use_ml = False

    def _ml_score(self, kind: str, d: dict) -> float | None:
        feats = FEATURES.get(kind)
        if not self.use_ml or not feats or any(d.get(f) is None for f in feats):
            return None
        x = [float(d[f]) for f in feats]
        model = self.models.get(kind)
        if model is None:
            if not rule_signals(d):
                self.samples[kind].append(x)
            if len(self.samples[kind]) >= TRAIN_SAMPLES:
                from sklearn.ensemble import IsolationForest
                self.models[kind] = IsolationForest(n_estimators=100, contamination=0.01, random_state=0).fit(self.samples[kind])
                self.log.info("trained isolation forest for %s on %d samples", kind, len(self.samples[kind]))
            return None
        return float(model.decision_function([x])[0])  # < 0 means outlier

    def handle(self, topic: str, event: dict) -> None:
        d = event["data"]
        el, kind = d["element"], d.get("kind")
        st = self.state[el]
        signals = rule_signals(d)
        score = self._ml_score(kind, d)
        st["ml_streak"] = st["ml_streak"] + 1 if (score is not None and score < 0 and not signals) else 0
        if st["ml_streak"] >= ML_PERSIST:
            signals.append("ml_outlier")

        if signals:
            st["ok_streak"] = 0
            if not st["active"] or set(signals) - set(st["signals"]):
                st["signals"] = sorted(set(signals) | (set(st["signals"]) if st["active"] else set()))
                st["active"] = True
                self.emit(T.ANOMALY_DETECTED, element=el, kind=kind, signals=st["signals"],
                          ml_score=None if score is None else round(score, 3),
                          metrics={k: d.get(k) for k in ("cpu", "loss_pct", "latency_ms") if k in d})
        elif st["active"]:
            st["ok_streak"] += 1
            if st["ok_streak"] >= CLEAR_AFTER:
                st.update(active=False, signals=[], ok_streak=0)
                self.emit(T.ANOMALY_CLEARED, element=el, kind=kind)

"""REST API: inject chaos, approve fixes, trigger ZTP, read incidents and KPIs.

Open http://localhost:8080/docs for the interactive Swagger UI.
"""
from __future__ import annotations

from collections.abc import Callable

from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from autoheal import events as T
from autoheal.events import make_event
from autoheal.services.simulator import DEFAULT_TARGETS
from autoheal.services.state import StateStore


class ChaosRequest(BaseModel):
    target: str | None = Field(None, description="Element to break. Defaults to a sensible target per fault.")
    params: dict = Field(default_factory=dict)


class ApprovalRequest(BaseModel):
    approver: str = Field(..., min_length=2, description="Who approved, for the audit trail")


class ZTPRequest(BaseModel):
    serial: str = Field("SN-A1B2C3D4", description="Device serial; must match the approved inventory pattern")
    agg: str | None = None


def create_app(store: StateStore, publish: Callable[[str, dict], None]) -> FastAPI:
    app = FastAPI(title="AutoHeal NOC", version="0.1.0",
                  description="Closed-loop network automation: detect, correlate, remediate, verify.")

    def send(topic: str, **data) -> dict:
        ev = make_event(topic, "api", store.clock(), **data)
        publish(topic, ev)
        return ev

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/faults")
    def faults():
        return {f: {"default_target": t, "params": p} for f, (t, p) in DEFAULT_TARGETS.items()}

    @app.post("/chaos/{fault}", status_code=202)
    def chaos(fault: str, req: ChaosRequest | None = None):
        if fault not in DEFAULT_TARGETS:
            raise HTTPException(404, f"Unknown fault. Choose from {sorted(DEFAULT_TARGETS)}")
        req = req or ChaosRequest()
        return send(T.CHAOS_INJECT, fault=fault, target=req.target, params=req.params)

    @app.get("/incidents")
    def incidents(status: str | None = None):
        items = sorted(store.incidents.values(), key=lambda i: i["detected_at"], reverse=True)
        return [i for i in items if status is None or i["status"] == status]

    @app.get("/incidents/{incident_id}")
    def incident(incident_id: str):
        if incident_id not in store.incidents:
            raise HTTPException(404, "Incident not found")
        return store.incidents[incident_id]

    @app.post("/incidents/{incident_id}/approve", status_code=202)
    def approve(incident_id: str, req: ApprovalRequest):
        inc = store.incidents.get(incident_id)
        if not inc or inc["status"] != "awaiting_approval":
            raise HTTPException(409, "Incident is not awaiting approval")
        return send(T.APPROVAL_GRANTED, incident_id=incident_id, approver=req.approver)

    @app.post("/ztp", status_code=202)
    def ztp(req: ZTPRequest | None = None):
        req = req or ZTPRequest()
        return send(T.ZTP_REQUEST, serial=req.serial, agg=req.agg)

    @app.get("/ztp")
    def ztp_log():
        return store.ztp

    @app.get("/network")
    def network():
        return {"topology": store.topology, "unhealthy": store.unhealthy}

    @app.get("/kpis")
    def kpis():
        return store.metrics()

    @app.get("/roi")
    def roi(incidents_per_month: float = 900, auto_share: float = 0.55, engineer_rate: float = 110,
            truck_roll_cost: float = 525, truck_roll_share: float = 0.12):
        return store.roi(incidents_per_month, auto_share, engineer_rate, truck_roll_cost, truck_roll_share)

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics():
        return store.prometheus()

    return app

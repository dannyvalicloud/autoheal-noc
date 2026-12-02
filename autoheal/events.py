"""Kafka topic names and the event envelope shared by every service.

Every message on the bus is a JSON object:
    {"id": "...", "type": "<topic>", "ts": <epoch seconds>, "source": "<service>", "data": {...}}
"""
from __future__ import annotations

import uuid

# Raw data from the network
TELEMETRY = "telemetry.raw"
CONFIG_CHANGE = "config.change"
TOPOLOGY_SNAPSHOT = "topology.snapshot"

# Closed loop
ANOMALY_DETECTED = "anomaly.detected"
ANOMALY_CLEARED = "anomaly.cleared"
INCIDENT_CORRELATED = "incident.correlated"
REMEDIATION_PENDING = "remediation.pending_approval"
APPROVAL_GRANTED = "approval.granted"
REMEDIATION_EXECUTED = "remediation.executed"
REMEDIATION_ESCALATED = "remediation.escalated"
REMEDIATION_VERIFIED = "remediation.verified"
REMEDIATION_FAILED = "remediation.failed"
INCIDENT_SUMMARY = "incident.summary"

# Control of the (simulated) network
NETWORK_COMMAND = "network.command"
NETWORK_COMMAND_RESULT = "network.command.result"
CHAOS_INJECT = "chaos.inject"

# Zero-touch provisioning
ZTP_REQUEST = "ztp.request"
ZTP_COMPLETED = "ztp.completed"
ZTP_FAILED = "ztp.failed"

ALL_TOPICS = [
    TELEMETRY, CONFIG_CHANGE, TOPOLOGY_SNAPSHOT, ANOMALY_DETECTED, ANOMALY_CLEARED,
    INCIDENT_CORRELATED, REMEDIATION_PENDING, APPROVAL_GRANTED, REMEDIATION_EXECUTED,
    REMEDIATION_ESCALATED, REMEDIATION_VERIFIED, REMEDIATION_FAILED, INCIDENT_SUMMARY,
    NETWORK_COMMAND, NETWORK_COMMAND_RESULT, CHAOS_INJECT, ZTP_REQUEST, ZTP_COMPLETED, ZTP_FAILED,
]


def make_event(topic: str, source: str, ts: float, **data) -> dict:
    return {"id": uuid.uuid4().hex[:12], "type": topic, "ts": ts, "source": source, "data": data}

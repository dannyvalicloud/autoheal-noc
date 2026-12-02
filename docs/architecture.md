# Architecture

## Principles

1. **Everything is an event.** Services never call each other. They publish facts to Kafka
   topics and react to facts. New consumers (analytics, a data lake, a ticketing bridge) can be
   added without touching existing services.
2. **Same contract, swappable internals.** The simulator can be replaced by real collectors,
   the rule classifier by a model, the template copilot by an LLM. Topics and payloads stay.
3. **Humans set policy; machines execute it.** Runbooks and guardrails live in
   `config/policy.yaml`, reviewed like code.
4. **Verify, don't assume.** A fix is only "done" when customer-facing elements are healthy
   again. Otherwise it escalates.

## Event envelope

```json
{"id": "a1b2c3d4e5f6", "type": "incident.correlated", "ts": 1733112000.0, "source": "correlator",
 "data": {"incident_id": "INC-10421", "fault_type": "bad_config", "root": "AGG-N", "...": "..."}}
```

Messages are keyed by element id (or incident id), so all events for one element land on the
same partition, in order, and on the same consumer replica.

## Topics

| Topic | Producer | Consumers | Notes |
|---|---|---|---|
| telemetry.raw | simulator | detector | High volume; 6 partitions keyed by element |
| config.change | simulator (or change system) | correlator | Used to link outages to recent changes |
| anomaly.detected / cleared | detector | correlator, verifier, api | State changes only, not every sample |
| incident.correlated | correlator | remediator, verifier, copilot, api | One per real problem |
| remediation.pending_approval | remediator | api, copilot | Human-in-the-loop |
| approval.granted | api | remediator | Includes approver for audit |
| network.command / .result | remediator, ztp / simulator | simulator / verifier, ztp | Southbound actions |
| remediation.executed / verified / failed / escalated | remediator, verifier | copilot, api, correlator | Closes the loop, carries MTTR |
| incident.summary | copilot | api | GenAI ticket text |
| ztp.request / completed / failed | api / ztp | ztp / api | Site turn-up |

## Scaling and state

* **detector** is per-element state only, so it scales horizontally: Kafka gives each replica a
  set of partitions, and keying by element keeps each element on one replica.
* **correlator** holds a time window across elements. Run one replica per region (shard by
  region topic or key), or move its state to a shared store.
* **remediator** is a single writer for network changes by design (no two fixes racing).
* **api** builds a read model from events. In production, persist it (Postgres) or rebuild it
  from a compacted topic on start.

## Guardrails

| Guardrail | Effect |
|---|---|
| Risk level | `high` actions (core failover) always wait for approval |
| Blast radius | more affected elements than the limit → approval |
| Circuit breaker | more auto actions per hour than the limit → escalate, stop automating |
| Dry run | propose only, never execute (safe first rollout) |
| Verify timeout | no recovery in time → escalate to on-call |

## Known simplifications

* Topology is static plus ZTP additions; production would read it from inventory/CMDB.
* Cross-topic ordering is not guaranteed in Kafka. The services tolerate small reordering, but a
  production build would add idempotency keys and an incident state machine with persistence.
* The read model is in memory.

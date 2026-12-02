# ADR 0001: Event-driven services on Kafka

**Status:** Accepted

## Context
Network operations data is high volume (telemetry from thousands of elements), arrives from many
systems, and is consumed by many tools (NOC views, analytics, automation, reporting). Point-to-point
integrations between those tools are brittle and hard to audit.

## Decision
All services communicate only through Kafka topics with a shared JSON envelope. Services own no
synchronous dependencies on each other. Messages are keyed by element or incident id.

## Consequences
* New consumers can be added without changing producers (analytics, data lake, ticketing).
* The event log is the audit trail and the source for MTTR and ROI reporting.
* Services scale independently; a slow consumer does not block producers.
* Trade-offs: eventual consistency, no cross-topic ordering, and the need for idempotent handlers
  and schema governance (a schema registry with Avro or Protobuf is the next step).

## Alternatives considered
* REST between services: simpler at first, but tight coupling and no replay.
* A workflow engine (Temporal, Argo Workflows) for remediation: good fit for long multi-step
  runbooks, and can sit behind the remediator later without changing the event contract.

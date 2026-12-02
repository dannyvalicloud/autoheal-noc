# Roadmap: from manual NOC to autonomous network

## Phase 1: Crawl (observe and correlate), months 0-6
* Stream telemetry, alarms and change records into Kafka from all domains (RAN, transport, core).
* Rules + ML anomaly detection; topology-based correlation.
* Humans still fix everything. The system tells them what and where.
* **Measure:** alarms per incident, time to detect, time to diagnose. Baseline MTTR by fault type.

## Phase 2: Walk (recommend and one-click fix), months 6-12
* Runbooks as code for the top 10 fault types by volume.
* Remediator proposes the fix; engineer approves in one click (ChatOps or portal).
* Dry-run mode in production to prove accuracy before enabling execution.
* Zero-touch provisioning for new sites.
* **Measure:** recommendation accuracy, approval rate, MTTR for approved fixes, ZTP turn-up time.

## Phase 3: Run (closed loop with guardrails), months 12-24
* Low-risk, high-confidence fixes run automatically; high-risk ones keep human approval.
* Circuit breakers, blast-radius limits, full audit log, automatic rollback of failed fixes.
* GenAI copilot drafts tickets, post-incident reviews and change summaries.
* Predictive maintenance: act before customers notice (fiber degradation, hardware failure).
* **Measure:** % incidents auto-resolved, MTTR, truck rolls avoided, OpEx saved, change failure rate.

## How the value is reported
* MTTR by fault type: before vs after (from `remediation.verified` events).
* Engineer hours freed = (baseline MTTR − automated MTTR) × engineers per incident × incidents.
* Truck rolls avoided × cost per roll.
* Alarm noise reduction = raw alarms / incidents.
* Every figure is computed from the event log, so finance can audit it.

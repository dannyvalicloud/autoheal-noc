# AutoHeal NOC

**Closed-loop, event-driven network automation: detect → correlate → remediate → verify.**

AutoHeal NOC is a working reference platform for turning manual network operations into
self-healing systems. A simulated 5G network (2 cores, 4 aggregation routers, 20+ cell sites)
streams telemetry into Kafka. Microservices detect anomalies with rules and ML, group the
alarm storm into one incident, find the root cause from topology, apply the fix from a policy
runbook (with human approval for high-risk actions), verify that service is restored, and
have a GenAI copilot write the incident ticket. Every step is a Kafka event, so the event
log doubles as the audit trail and the source of the MTTR and OpEx numbers.

```mermaid
flowchart LR
  SIM[simulator<br/>network + chaos] -- telemetry.raw --> DET[detector<br/>rules + Isolation Forest]
  SIM -- config.change --> COR
  DET -- anomaly.detected / cleared --> COR[correlator<br/>topology RCA]
  COR -- incident.correlated --> REM[remediator<br/>policy + guardrails]
  REM -- remediation.pending_approval --> API
  API -- approval.granted --> REM
  REM -- network.command --> SIM
  REM -- remediation.executed --> VER[verifier]
  DET -- anomaly.cleared --> VER
  VER -- remediation.verified / failed --> COP[copilot<br/>GenAI summary]
  COP -- incident.summary --> API[api<br/>REST + KPIs + /metrics]
  API -- ztp.request --> ZTP[ztp<br/>day-0 config]
  ZTP -- network.command add_site --> SIM
```

## What each part demonstrates

| Requirement | Where it lives |
|---|---|
| Event-driven architecture on Kafka | `autoheal/bus.py`, `autoheal/events.py`, `docker-compose.yml` |
| Microservices | `autoheal/services/*` (one process / pod each) |
| ML anomaly detection | `services/detector.py` (rules + Isolation Forest) |
| Alarm correlation and root cause | `services/correlator.py` |
| Closed-loop autonomous recovery | `services/remediator.py` + `services/verifier.py` |
| Guardrails (approval, blast radius, circuit breaker, dry run) | `config/policy.yaml` |
| Generative AI | `services/copilot.py` (LLM incident summaries, template fallback) |
| Zero-touch provisioning | `services/ztp.py` + `config/templates/site_day0.cfg` |
| Financial benefit (MTTR, OpEx, truck rolls) | `services/state.py` → `/kpis`, `/roi`, `/metrics` |
| Kubernetes platform | `k8s/` (restricted pod security, NetworkPolicy, probes) |
| Engineering and security standards | `.github/workflows/ci.yml`, `docs/standards.md` |

## Quick start

### Option 1: no Docker, no Kafka (fastest)

```bash
make install            # creates .venv
source .venv/bin/activate
make test               # 16 tests run the full closed loop in ~10 s
make run                # every service in one process; API on http://localhost:8080/docs
```

### Option 2: real Kafka with Docker Compose

```bash
make up                 # Redpanda (Kafka API) + Console + all 8 services
open http://localhost:8080/docs     # API (Swagger)
open http://localhost:8081          # watch the Kafka topics live
make demo               # scripted walkthrough (waits ~75 s for ML warm-up)
make down
```

### Option 3: Kubernetes (kind or any cluster)

```bash
make kind-up            # local cluster + image
make k8s-deploy
kubectl -n autoheal get pods
kubectl -n autoheal port-forward svc/api 8080:8080
```

Optional: set `ANTHROPIC_API_KEY` (env var or the `autoheal-secrets` Kubernetes secret) and the
copilot writes summaries with an LLM. Without it, it uses a template and everything still works.

## Try it

```bash
curl -X POST localhost:8080/chaos/bad_config          # auto-rollback
curl -X POST localhost:8080/chaos/fiber_cut           # auto-reroute
curl -X POST localhost:8080/chaos/core_pod_crash      # waits for approval
curl localhost:8080/incidents?status=awaiting_approval
curl -X POST localhost:8080/incidents/INC-10421/approve -H 'content-type: application/json' -d '{"approver":"me"}'
curl -X POST localhost:8080/ztp -H 'content-type: application/json' -d '{"serial":"SN-7Q2W9E4R"}'
curl localhost:8080/kpis
curl "localhost:8080/roi?incidents_per_month=900&auto_share=0.55"
```

Faults: `fiber_cut`, `cpu_spike`, `bad_config`, `core_pod_crash`, `ru_freeze`. Each accepts an
optional JSON body `{"target": "...", "params": {...}}`.

## Repo layout

```
autoheal/
  events.py           topic names + event envelope
  bus.py              KafkaBus (production) and MemoryBus (tests, local)
  topology.py         core -> aggregation -> site graph
  policy.py           loads config/policy.yaml
  runner.py           runs one service, or all of them
  api.py              FastAPI app
  services/           simulator, detector, correlator, remediator, verifier, copilot, ztp, state
config/
  policy.yaml         runbooks and guardrails (policy as code)
  templates/          ZTP day-0 config template
k8s/                  namespace, Redpanda, topic job, deployments, API, network policies
tests/                end-to-end closed-loop tests on a simulated clock
docs/                 architecture, roadmap, standards, ADRs
```

## Extending it

* **Real telemetry**: replace `simulator.py` with collectors that publish the same
  `telemetry.raw` shape (gNMI streaming, PM counters, syslog). Nothing downstream changes.
* **Real actions**: map `network.command` actions to NETCONF/RESTCONF, an SDN controller,
  the O-RAN O1 interface or the Kubernetes API.
* **New fault type**: add a rule in `correlator.classify`, a runbook in `policy.yaml`, a test.
* **Better RCA**: swap the rule classifier for a trained model or an LLM; the event contract stays.

## Status

A starter platform and demo. The simulator, ML thresholds and dollar figures are illustrative.
See `docs/roadmap.md` for the path to production.

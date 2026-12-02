# Engineering, software and security standards

## Code
* Python 3.11+, typed, linted with ruff in CI. PRs need review and a green build.
* Every new fault type ships with a runbook in `policy.yaml` and an end-to-end test.
* Services are stateless where possible; state is rebuilt from Kafka.

## Testing
* The full closed loop runs in-process on a simulated clock (`tests/`), so every PR exercises
  detect → correlate → remediate → verify without infrastructure.
* Guardrails (approval, dry run, circuit breaker) have their own tests.
* Before enabling a runbook in production: dry-run mode for a set period, with accuracy reviewed.

## Automation safety
* Policy as code: runbooks and guardrails are versioned and reviewed.
* High-risk actions require human approval, recorded with the approver's identity.
* Every automated decision is an event: a complete, replayable audit trail.
* Circuit breaker stops automation if it starts acting too often.
* Failed verification escalates to a human; automation never retries blindly.

## Security
* Containers run as non-root with a read-only root filesystem, all capabilities dropped,
  seccomp RuntimeDefault, and the namespace enforces the `restricted` Pod Security Standard.
* Default-deny NetworkPolicies; only Kafka and the API accept traffic.
* No service account tokens mounted into pods that do not need the Kubernetes API.
* Secrets (LLM API key, device credentials) come from Kubernetes Secrets or a vault, never the repo.
* CI audits Python dependencies for known vulnerabilities (pip-audit), builds and smoke-tests the image, and validates manifests (kubeconform).
* Production additions: Kafka TLS + SASL/mTLS with per-service ACLs, signed images (cosign)
  with admission policy, SBOMs, OIDC SSO and RBAC on the API.
* ZTP accepts only devices in approved inventory; production uses device certificates (secure ZTP).
* The LLM only writes text. It cannot trigger actions.

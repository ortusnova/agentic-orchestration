## ADDED Requirements

### Requirement: Universal durable wrapper routes to capability-matched sandboxed workers

Hatchet SHALL enforce priority queues, cron schedules, concurrency limits, dynamic rate limits, hard timeouts, durable human-approval waits, and worker-label routing (`deploy_env`, `nested`, GPU, CPU/RAM/disk), dispatching execution over Pomerium mTLS onto `worker-daemon` + `smolvm` + `cp-egress` → unmodified `nono` + `acp-broker` workers.

`worker-daemon` SHALL run the worker over Hatchet v1 gRPC on HTTP/2 with the control plane's client certificate and trust store, carrying `Authorization: Bearer <token>` on every RPC from `config.Hatchet.TokenFile` and never from the configuration document or a guest.

#### Scenario: Nested-KVM engineering step routes strictly to capable prod workers

- **WHEN** a Hatchet workflow step declares `deploy_env=prod` and `nested=true`
- **THEN** Hatchet schedules it exclusively onto a matching mTLS-authenticated prod worker without leaking credentials into the `smolvm` microVM; a worker whose labels do not match refuses the step, reports it failed with `should_not_retry`, and never runs it.

#### Scenario: A worker without Hatchet configured polls Sortie only

- **WHEN** a worker-daemon's configuration names no `hatchet` block
- **THEN** the daemon starts no Hatchet worker and polls Sortie exactly as before.

#### Scenario: A quota stop or a human wait is parked, not retried

- **WHEN** a step fails with `deliverable.ErrQuotaStopped` or `deliverable.ErrHumanWait`
- **THEN** the worker reports the failure with its kind (`quota_stopped`, `human_wait`) and `should_not_retry` set.

### Requirement: Domain-specific delivery is isolated inside Deliverable Adapters

Work-type-specific workspace prep, verification gates, and shipping actions SHALL live behind a Deliverable Adapter contract, starting with an `engineering` adapter covering Git bundles, signed `plan-decisions-in-git` story checks, PRs, CI checks, criteria review, click/live-proofs, and merge gates.

#### Scenario: Engineering deliverable runs end-to-end through Hatchet

- **WHEN** an approved engineering workstream enters Hatchet
- **THEN** the `engineering` deliverable adapter completes build, criteria review, CI/proof verification, and PR delivery through the steps `prepare_workspace`, `execute_session`, `verify_gate` and `ship_deliverable`, without adding Git/PR logic to Hatchet core.

#### Scenario: An unapproved story never reaches a workspace

- **WHEN** a story's `plan-decisions-in-git` decision is a draft, withdrawn or unsigned
- **THEN** `prepare_workspace` refuses it with `deliverable.ErrNotAuthorized` and no workspace is seeded.

# Hatchet worker mode

A worker-daemon may run beside Sortie polling as a Hatchet v0.123.4 worker
(openspec `hatchet-durable-deliverable-layer`, designs D1–D3). The mode is
on only when the configuration names a `hatchet` block; without one the
daemon polls Sortie exactly as before, and no Hatchet worker runs.

## Configuration

```json
{
  "worker_id": "taichi-prod",
  "deploy_env": "prod",
  "control_plane": {
    "url": "https://pomerium.example",
    "tls": {"cert_file": "/etc/worker-daemon/worker.crt",
            "key_file": "/etc/worker-daemon/worker.key",
            "ca_file": "/etc/worker-daemon/pomerium-ca.crt",
            "server_name": "pomerium.example"}
  },
  "hatchet": {
    "url": "https://hatchet.example",
    "token_file": "/run/worker/hatchet-token",
    "tenant_id": "tenant-prod",
    "sticky": true
  }
}
```

- `hatchet.url` defaults to `control_plane.url`: both are Pomerium's
  downstream_mtls endpoint.
- `hatchet.token_file` is the Hatchet tenant token for this worker's
  `deploy_env`. It is read for every RPC and carried as
  `Authorization: Bearer …`; it is never in the configuration document,
  never logged, and never written into a machine, so no `smolvm` guest can
  read it.
- The worker dials over HTTP/2 with the control plane's client certificate
  and trust store (`cp.TLSConfig`), and fails to register when the engine
  answers with another tenant.
- When the file `/run/worker/hatchet-token` exists and no `hatchet` block is
  configured, the daemon enables the worker with that file, so a host that
  mounts only a token needs no other change. `hatchet.url` then follows the
  control plane.

## What a worker does

1. **Register** with `Dispatcher/Register`: its actions, run slots, and
   its labels — `deploy_env`, `worker_id`, `os`, `arch`, `nested`, `gpu`,
   `cpu`, `mem_gib`, `disk_gib`, `sticky`, and `hatchet.extra_labels`
   (which may not override a capability label).
2. **Listen** on `Dispatcher/ListenV2` (or `Listen`), receiving
   `START_STEP_RUN` assignments.
3. **Verify** every assignment against its labels before running it.
   A step's `deploy_env` must equal the worker's: a dev worker never runs
   a prod step, and a prod worker never runs an unlabeled or dev step. A
   refused step is reported failed with `should_not_retry`, never run.
4. **Report** `STEP_EVENT_TYPE_STARTED`, then `COMPLETED` with the step's
   JSON output, or `FAILED` with a `kind`:
   `not_authorized`, `quota_stopped`, `human_wait`, `refused`, `fail`,
   `cancel` or `retry`. Every kind but `retry` sets `should_not_retry`:
   a quota stop, a human wait and a refusal are not retried in place.
5. **Heartbeat** on `Dispatcher/Heartbeat` every four seconds. Each beat
   re-reads the host and refreshes the labels that move: the free
   `cpu`, `mem_gib` and `disk_gib` (honoring proportional-plus-floor
   reserves and non-sandbox host CPU via `hostinfo.Snapshot.Headroom`),
   the PSI figures `psi_cpu_avg10`, `psi_mem_avg10` and `psi_io_avg10`,
   the `pressure` level, the `pressure_gate_open` gate and its typed
   `deferral_reason` (`psi_cpu`, `psi_mem`, `psi_io`, `swap_in`). A host
   at or above `hatchet.PSICritical` percent pressure (or an explicit
   `config.pressure.high_pct` / `swap_in_pages_per_sec` watermark) closes
   its gate; a high-pressure host keeps it open and placement steers
   away from it. Labels never read at startup stay what they are: only
   headroom and pressure move.
6. **Deregister** with `Dispatcher/Unsubscribe` on shutdown, after the
   steps in flight finish.

The worker's own Pomerium connection also serves the engine's other v1
services: `WorkflowService`, `EventsService`, `v1.AdminService` and
`v1.V1Dispatcher` (`internal/hatchet.Services`).

## Placement: capability predicates and resource axes

A step's requirements strictly separate **capability predicates** —
`deploy_env`, `nested`, `gpu`, `gpu_vram_gib`, `gpu_arch`, `os`, `arch`,
`backend`/`gvisor`, and `required_labels` — from three independent
**resource axes**, each a `{min, max}` bound: `min_cpu`/`max_cpu`,
`min_mem_gib`/`max_mem_gib` and `min_disk_gib`/`max_disk_gib`. The flat
`min_cpu`, `min_mem_gib` and `min_disk_gib` of protocol 1 still read; an
axis may also be `{"min": 2, "max": 12}`.

Placement is two-phase and deterministic (`internal/hatchet/placement.go`):

- **Phase 1** (`FilterEligible` / `FilterHostEligible`, which `Match` and
  `VerifyAssignment` use) hard-filters every host by all capability
  predicates, by an open pressure gate (failing closed on corrupt or
  non-finite metrics), by free run slots, and by all three min axes. A
  host with abundant headroom but no `nested` or GPU capability is
  excluded with a structured `Refusal` (`capability`, `pressure` or
  `resource`, and the failing code).
- **Phase 2** (`ScoreCandidate`, then `SelectWorker`) ranks the eligible
  hosts: steering away from high-pressure hosts (`>= PSIHigh`), then
  preferring hosts whose scarce capabilities it does not need — a Talos
  `gVisor` host over a non-nested KVM host or nested/GPU workstation,
  keeping those for the steps that need them — then the lowest live PSI,
  the step's preferred worker, more free slots, and more headroom. The
  order is total: the same hosts and step always give the same decision.

A step that finds its host under pressure returns `hatchet.YieldFor(reason,
worker, snapshotRef)`, which wraps `ErrPressureYield` and carries
`ResumeSnapshotRef`. Hatchet reports it with kind `pressure_yield` and
`should_not_retry`, so the step is rescheduled on another host and resumed
from that snapshot rather than retried in place.

Every attempt logs `ResourceTelemetry` — `requested`, `max`, `allocated`
and `peak` (`peak_cpu`, `peak_mem_gib`, `peak_disk_gib`) — under flat
OpenObserve attributes, and reports `allocated` and `peak` on protocol 1's
`Report`. `workbench resource-telemetry` calibrates `{min, max}` bounds
from those records.


## The engineering deliverable

The four Hatchet actions are the engineering adapter's lifecycle steps:

| Action | Adapter call |
| --- | --- |
| `engineering:prepare_workspace` | `PrepareWorkspace` — RBAC approval attestation check, Git bundle seed or snapshot restore |
| `engineering:execute_session` | `ExecuteSession` — commit the sandbox's work, read its `.sortie/status` |
| `engineering:verify_gate` | `VerifyGate` — CI, criteria, click-proofs, human review |
| `engineering:ship_deliverable` | `ShipDeliverable` — push, open the PR, merge when the rules allow |

A step's action payload is either the durable wrapper's envelope
(`{"deploy_env":"prod","input":{…}}`) or a bare input whose fields are at the
top (`{"deploy_env":"prod","story_id":…}`). The wrapper threads an earlier
step's output into the next step's payload as `workspace`, `session` and
`gate`; a bare payload carries them beside the input.

The engineering runtime's services are:

- `engineering.ApprovalAttestation` — the authenticated IdP RBAC approval
  attestation carried in the Hatchet step input dispatched by `ao-control`
  (workers never clone a spec store or verify SSH commit signatures locally).
- `engineering.GitWorkspaces` — the seed bundle, the branch checkout and
  the result bundle, with snapshots restored across workers.
- `engineering.SandboxExecutor` — commits the agent's turn and reads its
  stop word; it runs no command that could hold a credential.
- `engineering.CIGate` — `gh pr checks`, `gh pr view` and the reviewer's
  `git notes` for criteria and click proofs.
- `engineering.GitHubSCM` — the GitHub REST API with the host's token,
  read directly from `/etc/worker-daemon/github-token` (never copied into
  `state_dir` or a machine).

## The release-steward workflow

`internal/releasesteward` implements the generic `release-steward` Hatchet
workflow (zero hardcoded repository names; driven by deployment config and
the `factory-state` and `openobserve-ro` MCPs):

| Action | Responsibility |
| --- | --- |
| `release-steward:collect_and_verify` | Reacts to `pr.merged` events and batch windows (with `urgent` fast-path for `ops-repair`), verifies signed `zot` image digests and required `dev`/`ENV=vm` checks |
| `release-steward:stage_promotion` | Opens or updates a single batched fleet promotion PR pinning exact digests with a Markdown proof bundle and captured prior rollback digests |
| `release-steward:human_approval_gate` | Pauses on the human Flux approval gate (`ErrorKindHumanWait`, never auto-merging metal prod in v1); preserves the disabled-by-default `CanaryAutoPromote` extension point (`g4-low-risk-canary-prod-autopromote`) |
| `release-steward:soak_watch` | Polls `openobserve-ro` error-rate, pod-crashloop/readiness, and active-alert queries over the soak window; opens a clean rollback PR restoring exact prior digests with correlated logs/traces and emits an urgent operator escalation on regression |

## Tests

`make -C worker-daemon test` runs the worker against an in-process mTLS
Hatchet engine (`internal/hatchet/mockengine_test.go` and
`internal/daemon/hatchetengine_test.go`) that requires the Pomerium client
certificate and the bearer token on every RPC. They cover registration and
label advertising, deploy_env isolation refusals, the four-step engineering
run through the concrete `engineering.Adapter` (signed plan store, Git
bundle workspace and sandbox executor), the worker's real dial path
(`cp.TLSConfig` plus the token file), the quota and human-wait stop mapping,
and Sortie-only startup when the configuration omits Hatchet.

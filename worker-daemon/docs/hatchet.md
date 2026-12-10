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
5. **Heartbeat** on `Dispatcher/Heartbeat` every four seconds.
6. **Deregister** with `Dispatcher/Unsubscribe` on shutdown, after the
   steps in flight finish.

The worker's own Pomerium connection also serves the engine's other v1
services: `WorkflowService`, `EventsService`, `v1.AdminService` and
`v1.V1Dispatcher` (`internal/hatchet.Services`).

## The engineering deliverable

The four Hatchet actions are the engineering adapter's lifecycle steps:

| Action | Adapter call |
| --- | --- |
| `engineering:prepare_workspace` | `PrepareWorkspace` — signed plan check, Git bundle seed or snapshot restore |
| `engineering:execute_session` | `ExecuteSession` — commit the sandbox's work, read its `.sortie/status` |
| `engineering:verify_gate` | `VerifyGate` — CI, criteria, click-proofs, human review |
| `engineering:ship_deliverable` | `ShipDeliverable` — push, open the PR, merge when the rules allow |

A step's action payload is either the durable wrapper's envelope
(`{"deploy_env":"prod","input":{…}}`) or a bare input whose fields are at the
top (`{"deploy_env":"prod","story_id":…}`). The wrapper threads an earlier
step's output into the next step's payload as `workspace`, `session` and
`gate`; a bare payload carries them beside the input.

The engineering runtime's services are:

- `engineering.PlanStore` — the signed `plan-decisions-in-git` checkout;
  a decision's signer is whoever signed its commit, as the host verifies
  it with `PlanStore.Signer`.
- `engineering.GitWorkspaces` — the seed bundle, the branch checkout and
  the result bundle, with snapshots restored across workers.
- `engineering.SandboxExecutor` — commits the agent's turn and reads its
  stop word; it runs no command that could hold a credential.
- `engineering.CIGate` — `gh pr checks`, `gh pr view` and the reviewer's
  `git notes` for criteria and click proofs.
- `engineering.GitHubSCM` — the GitHub REST API with the host's token,
  read from `/etc/worker-daemon/github-token` (copied beside the state
  directory, never into a machine).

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

# Hatchet Worker Mode

Hatchet is the single durable orchestrator for `agentic-orchestration`.
`worker-daemon` registers directly with Hatchet's v1 gRPC engine to execute
Deliverable Adapters (`engineering`, `ci-rehearsal`, `ops`, `support`,
`content`), interactive session leases, and folded steward workflows
(`ops-triage`, `ops-repair`, `release-steward`, `spec-steward`,
`planner-steward`).

## Configuration

```json
{
  "worker_id": "worker-01",
  "deploy_env": "prod",
  "control_plane": {
    "url": "https://cp.example.org:8443",
    "tls": {
      "cert_file": "/etc/worker-daemon/worker.crt",
      "key_file": "/etc/worker-daemon/worker.key",
      "ca_file": "/etc/worker-daemon/ca.crt",
      "server_name": "cp.example.org"
    }
  },
  "hatchet": {
    "url": "https://hatchet.example.org:8443",
    "token_file": "/run/worker/hatchet-token",
    "tenant_id": "00000000-0000-0000-0000-000000000000",
    "sticky": true,
    "gpu": "none",
    "bundles_url": "https://cp.example.org:8443/api/v1/bundles",
    "egress_url": "https://cp.example.org:8443",
    "control_token_file": "/run/worker/control-token"
  }
}
```

- `hatchet.url` defaults to `control_plane.url` (for remote workers reaching
  both through Pomerium `downstream_mtls`).
- `hatchet.token_file` holds the Hatchet tenant token for this worker's
  `deploy_env`. It is read per RPC and sent as `Authorization: Bearer ...`,
  never embedded in `config.json`, never logged, and never mounted into a
  sandbox.
- If `/run/worker/hatchet-token` exists and no explicit `hatchet` block is set,
  `worker-daemon` automatically enables Hatchet worker mode with that token.
- The worker dials over HTTP/2 using `control_plane.tls` and refuses to
  register if the engine reports a different tenant ID.
- Steward workflows can be enabled alongside execution via
  `hatchet.steward_workflows_config`, `hatchet.release_steward_config`,
  `hatchet.steward_workclasses_config`, `hatchet.steward_roles`,
  `hatchet.steward_dry_run`, and `hatchet.steward_register_workflows` (or via
  CLI flags `-workflows`, `-release-steward`, `-workclasses`, `-steward-roles`,
  `-dry-run`, `-register-workflows`).

## Lifecycle & Scalar Capability Labels

1. **Register** (`Dispatcher/Register`): advertises registered actions, run
   slots, and scalar Hatchet v1 gRPC worker labels:
   - **Static capability predicates:** `deploy_env`, `worker_id`, `os`, `arch`,
     `backend` (`smolvm` or `gvisor`), `kvm`, `nested`, `gpu`, `gpu_arch`,
     `sticky`, and `hatchet.extra_labels` (cannot override reserved capability
     keys).
   - **Installed packs:** each installed `smolvm` pack is normalized to a
     lowercase ASCII snake_case slug and advertised as
     `pack_<slug>="true"` (e.g., `sandbox.smolmachine` ->
     `pack_sandbox_smolmachine="true"`).
   - **Warm baselines:** each cached `fast-vm-sandboxes` warm baseline is
     advertised as `baseline_<slug>="<storage_compat_hash>"` (or `"present"`
     when unhashed; e.g., `ci-master` -> `baseline_ci_master`) and refreshed on
     every heartbeat.
   - **Scaled fixed-point numeric labels (`NumericLabelScale = 100`):**
     fractional values (`gpu_vram_gib`, `psi_cpu_avg10`, `psi_mem_avg10`,
     `psi_io_avg10`) are encoded as Hatchet v1 `IntValue` scalars in hundredths
     (e.g., `24.0 GiB` -> `2400`, `12.34%` PSI -> `1234`, fail-closed
     `MaxScaledPSI = 10000`) so server-side `>=` / `<=` `DesiredWorkerLabels`
     comparators evaluate numerically.
   - **Live headroom & pressure:** `cpu`, `mem_gib`, `disk_gib`, `pressure`
     (`ok`, `high`, `critical`), `pressure_gate_open`, and typed
     `deferral_reason` (`psi_cpu`, `psi_mem`, `psi_io`, `swap_in`).
2. **Listen** (`Dispatcher/ListenV2` or `Listen`): receives `START_STEP_RUN`
   assignments.
3. **Verify**: checks `deploy_env` and capability labels before executing. Any
   mismatch fails closed with `should_not_retry`.
4. **Report**: sends `STEP_EVENT_TYPE_STARTED`, then `COMPLETED` with JSON
   output, or `FAILED` with typed error kind (`not_authorized`,
   `quota_stopped`, `human_wait`, `pressure_yield`, `refused`, `fail`, `cancel`,
   or `retry`). Every kind except `retry` sets `should_not_retry`.
5. **Heartbeat** (`Dispatcher/Heartbeat` every 4s): re-samples host headroom,
   warm baselines (`baseline_*`), and PSI figures, closing `pressure_gate_open`
   when `pressure.high_pct` or `swap_in_pages_per_sec` is exceeded.
6. **Deregister** (`Dispatcher/Unsubscribe`): drains in-flight steps on
   `SIGINT`/`SIGTERM`.

## Placement: Capability Predicates & Resource Axes

Placement (`internal/hatchet/placement.go`) strictly separates **capability
predicates** (`deploy_env`, `nested`, `gpu`, `gpu_vram_gib`, `gpu_arch`, `os`,
`arch`, `backend`/`gvisor`, `pack_*`, `baseline_*`, `required_labels`) from
three `{min, max}` **resource axes** (`cpu`, `mem_gib`, `disk_gib`):

- **Phase 1 (`FilterEligible` / `FilterHostEligible`):** hard-filters workers by
  all capability predicates, open `pressure_gate_open` (fail-closed on corrupt
  or non-finite PSI), free slots, and minimum resource axes, returning
  structured `Refusal` codes (`capability`, `pressure`, `resource`).
- **Phase 2 (`ScoreCandidate` / `SelectWorker`):** deterministically ranks
  eligible workers — steering away from high-PSI hosts, conserving scarce
  `nested`/GPU hosts by preferring lightweight `gVisor` / non-nested hosts when
  those capabilities are unneeded, then preferring lower PSI, preferred worker,
  more free slots, and higher headroom.

A step encountering sustained host pressure returns `hatchet.YieldFor(...)`
wrapping `ErrPressureYield` and a `ResumeSnapshotRef`, reported as
`pressure_yield` (`should_not_retry`) so Hatchet reschedules and resumes from
the snapshot on another eligible worker.

## Deliverable Adapters & Workflows

### Engineering Deliverable (`internal/deliverable/engineering`)

| Action | Responsibility |
|---|---|
| `engineering:prepare_workspace` | Verifies the IdP RBAC `ApprovalAttestation` dispatched by `ao-control` (workers never clone spec stores or verify SSH commit signatures locally), seeds the Git bundle, or restores a snapshot. |
| `engineering:execute_session` | Runs the sandboxed coding agent (or centralized ACP gateway session with fallback) and commits results / reads `.sortie/status`. |
| `engineering:verify_gate` | Verifies CI checks, acceptance criteria, click-proofs, and review gates. |
| `engineering:ship_deliverable` | Pushes branches, opens/updates PRs, and merges when policy and forge rules allow. |

### Warm-VM CI Rehearsal (`internal/deliverable/cirehearsal`)

| Action | Responsibility |
|---|---|
| `ci-rehearsal:run_rehearsal` | Triggered by `ao-control`'s `POST /api/v1/ci/rehearse` or outbound GitHub App PR poller with exact scalar `DesiredWorkerLabels` (`deploy_env`, `nested=true`, `pack_<slug>=true`, `baseline_<slug>`). Executes PR warm-VM verification inside an isolated CoW `smolvm` sandbox with zero production credentials. |

### Folded Steward Workflows (`internal/steward`, `internal/releasesteward`)

`worker-daemon` hosts the autonomous steward workflows (evaluating `pkg/workclass`
policies and `mandatoryProtectedPaths` fail-closed):

- `ops-triage`, `ops-repair`, `spec-steward`, `planner-steward`
- `release-steward` (generic, zero hardcoded repo names):
  - `release-steward:collect_and_verify` — collects `pr.merged` events (with `urgent` fast-path for `ops-repair`), verifies signed `zot` image digests and required `dev`/`ENV=vm` checks.
  - `release-steward:stage_promotion` — opens/updates a batched fleet promotion PR pinning exact digests with proof bundle and rollback digests.
  - `release-steward:human_approval_gate` — pauses on human approval (`ErrorKindHumanWait`; never auto-merges metal prod).
  - `release-steward:soak_watch` — polls `openobserve-ro` error rates, pod readiness/crashloops, and active alerts over the soak window; opens a rollback PR and escalates on regression.

## Tests

```sh
make -C worker-daemon test
```

Runs the full Hatchet test suite against an in-process mTLS mock engine
(`internal/hatchet/mockengine_test.go`, `internal/daemon/hatchetengine_test.go`),
covering scalar label encoding (`pack_*`, `baseline_*`, scaled GPU/PSI),
`deploy_env` isolation, two-phase placement, `engineering` + `ci-rehearsal` +
`steward` + `release-steward` workflows, ACP gateway tunneling, and PSI
hysteresis yielding.

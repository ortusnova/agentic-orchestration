# Hatchet gRPC-over-mTLS worker runtime and the engineering Deliverable Adapter

## Why

worker-daemon's `internal/hatchet` was a JSON-over-HTTP stub that could
advertise labels but never ran a step, and the Deliverable Adapter contract
(`internal/deliverable`, `internal/deliverable/engineering`) had no concrete
services behind it. Gate 3 (task 4.1) needs a worker that registers with a
live `hatchet-engine:v0.123.4` through Pomerium downstream_mtls, runs the
engineering adapter's four lifecycle steps, and never leaks a credential
into a `smolvm` guest.

## What changes

- `internal/hatchetprotocol` carries the engine's v0.123.4 protobuf API
  (`Dispatcher`, `EventsService`, `WorkflowService`, `v1.AdminService`,
  `v1.V1Dispatcher`), generated from the protos in
  `third_party/hatchet/v0.123.4`, so the worker depends on no engine module.
- `internal/hatchet` dials over gRPC with the control plane's client
  certificate and trust store, and sends `Authorization: Bearer …` read from
  `config.Hatchet.TokenFile` on every RPC. It registers its actions, slots
  and capability/sticky labels, listens on `ListenV2` (falling back to
  `Listen`), heartbeats, reports each step's start and outcome, verifies
  every assignment's `deploy_env` before running it, maps the deliverable
  sentinels (`ErrNotAuthorized`, `ErrQuotaStopped`, `ErrHumanWait`, a
  refusal) to non-retried failures, and deregisters on shutdown.
- `deliverable/engineering` gains the concrete runtime: `PlanStore` (signed
  plan-decisions-in-git), `GitWorkspaces` (bundle seed, snapshot restore,
  result export), `SandboxExecutor` (commit and status of the sandboxed
  turn), `CIGate` (checks, criteria, click proofs, human approval) and
  `GitHubSCM` (push, PR, merge).
- `daemon.NewHatchetRuntime` binds the engineering adapter to the four
  steps `prepare_workspace`, `execute_session`, `verify_gate` and
  `ship_deliverable`; the daemon starts the worker beside Sortie polling
  only when the configuration names a `hatchet` block.

## Impact

Worker configuration (`hatchet` already parses; it now starts a worker),
worker-daemon's Go dependencies (`google.golang.org/grpc` and
`google.golang.org/protobuf`), and the operator guide
(`docs/hatchet.md`). Sortie polling is unchanged when Hatchet is unset.

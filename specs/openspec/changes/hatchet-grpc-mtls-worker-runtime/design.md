# Design: the Hatchet worker runtime and the engineering adapter runtime

## Context

`worker-daemon/internal/hatchet` advertised labels over a JSON-over-HTTP
stub; `worker-daemon/internal/deliverable` defined the Adapter contract but
bound no concrete service. Gate 3 (task 4.1) needs a worker that runs the
engineering lifecycle against `hatchet-engine:v0.123.4` through Pomerium
downstream_mtls.

## D1 — The engine's API is worker-daemon's own

The engine's Go SDK lives in the `github.com/hatchet-dev/hatchet` module,
which the environment cannot fetch and whose `pkg/client` is deprecated.
The v1 protos are a stable wire contract, so:

- `third_party/hatchet/v0.123.4/` holds the engine's `api-contracts` protos
  verbatim (MIT), with a NOTICE naming the tag.
- `internal/hatchetprotocol/` holds generated messages and gRPC stubs for
  `Dispatcher`, `EventsService`, `WorkflowService`, `v1.AdminService` and
  `v1.V1Dispatcher`. Only the Dispatcher's oneof wrappers are rewritten to
  anonymous structs; the rest is the upstream generator's output.
- `internal/hatchetprotocol/api_test.go` fails to compile if a service or
  message drifts from the engine.

Dependencies are `google.golang.org/grpc` and `google.golang.org/protobuf`
only.

## D2 — The worker lifecycle

`hatchet.Worker` owns the connection:

1. `Connect` dials the Pomerium URL with `cp.TLSConfig` (the worker's client
   certificate and Pomerium's CA), a `BearerCredentials` per-RPC credential
   reading `config.Hatchet.TokenFile` on every call, keepalives, and the
   URL's host as the gRPC authority unless TLS names a server.
2. `Run` registers (`Dispatcher/Register`) with its actions, slots and
   labels, retrying reachability failures with backoff and giving up on a
   refusal; then it starts the listener (`ListenV2`, or `Listen` when the
   engine answers `Unimplemented`) and the heartbeat loop.
3. Every assignment is decoded (the durable wrapper's envelope, or a bare
   payload), verified with `VerifyAssignment` — strict `deploy_env`,
   nested, GPU, CPU/RAM/disk, sticky and extra labels — and only then run.
   A refusal is reported `FAILED` with `should_not_retry`.
4. A step reports `STARTED`, then `COMPLETED` with its JSON output or
   `FAILED` with `{error, kind, retryable}`. `Classify` maps
   `ErrNotAuthorized`, `ErrQuotaStopped`, `ErrHumanWait`, `ErrStepRefused`
   and `ErrGateFailed` to non-retried kinds; anything else is retried. The
   payload is redacted of bearer tokens before it reaches the engine.
5. On cancellation the listener stops, the steps in flight finish, and the
   worker deregisters (`Dispatcher/Unsubscribe`).

The worker's connection also serves `WorkflowService`, `EventsService`,
`v1.AdminService` and `v1.V1Dispatcher` through `hatchet.Services`.

## D3 — The engineering deliverable runtime

`deliverable/engineering` implements its five interfaces over the host:

- `PlanStore` reads `decisions/<story>/decision.json` from the signed
  plan-decisions-in-git checkout. The file's own `signed_by` is ignored;
  the signer is whoever signed the decision's commit, as `PlanStore.Signer`
  verifies it, so custody is the Git history.
- `GitWorkspaces` fetches the workstream's seed bundle (or a resume
  snapshot), checks out the story's branch, and exports the branch's
  bundle for delivery.
- `SandboxExecutor` commits the agent's sandboxed turn and reads
  `.sortie/status`; a quota or runaway stop becomes `quota_exceeded` or
  `runaway_loop`. It runs no command of its own, so the Hatchet token and
  every provider credential stay outside the machine.
- `CIGate` runs `gh pr checks`, `gh pr view` and reads the reviewers'
  `sortie-criteria` and `sortie-click-proofs` notes on the story, on the
  host, with the host's credential.
- `GitHubSCM` pushes the branch and opens or merges the pull request over
  the GitHub REST API with the host's token, read from a file at each call.

`daemon.NewHatchetRuntime` registers the adapter and binds its four steps
to `engineering:prepare_workspace`, `engineering:execute_session`,
`engineering:verify_gate` and `engineering:ship_deliverable`. The daemon
starts the worker beside Sortie polling only when `config.Hatchet` is set;
`HatchetConfigured` enables it from `/run/worker/hatchet-token` when a host
prepared one, so Sortie polling is untouched otherwise.

## Risks

- A step's payload shape is the wrapper's; both the envelope and a bare
  input are read, and the tests cover both.
- The human-wait sentinel is split: the durable wrapper's `Run` returns
  `ErrHumanWait`, and `Classify` maps it for a step run outside that
  wrapper (the worker treats a `NeedsHuman` gate output as a wait as well).

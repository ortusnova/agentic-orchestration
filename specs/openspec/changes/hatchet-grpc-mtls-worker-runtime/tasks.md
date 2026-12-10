## 1. Hatchet v1 gRPC client

- [x] 1.1 Vendor the engine's v0.123.4 protos and compile worker-daemon's own messages and stubs (`internal/hatchetprotocol`).
- [x] 1.2 Dial through Pomerium downstream_mtls with `cp.TLSConfig`, carrying the bearer token from `config.Hatchet.TokenFile` on every RPC.
- [x] 1.3 Preserve `BuildLabels`, `Match` and `VerifyAssignment`, and advertise the labels at registration.

## 2. Worker lifecycle

- [x] 2.1 Register, list on `ListenV2`/`Listen`, heartbeat, report start/completed/failed, deregister on context cancellation.
- [x] 2.2 Refuse a step whose `deploy_env` or capabilities do not match the worker, without retrying it here.
- [x] 2.3 Map `ErrNotAuthorized`, `ErrQuotaStopped` and `ErrHumanWait` to non-retried failures with a redacted payload.

## 3. Engineering deliverable runtime

- [x] 3.1 `PlanStore`: signed plan-decisions-in-git with a pluggable commit signer.
- [x] 3.2 `GitWorkspaces`: seed from a bundle, restore a snapshot, export the result.
- [x] 3.3 `SandboxExecutor`: commit the agent's turn and read its stop word, holding no credential.
- [x] 3.4 `CIGate` and `GitHubSCM`: checks, criteria, click proofs, human approval; push, PR, merge.
- [x] 3.5 `daemon.NewHatchetRuntime` binds the adapter's four steps to the worker, and the daemon starts it beside Sortie polling.

## 4. Verification

- [x] 4.1 In-process mTLS mock engine: client certificate + bearer, labels, deploy_env refusal, end-to-end four steps, quota/human-wait mapping.
- [x] 4.2 Sortie-only startup when the configuration omits Hatchet.
- [x] 4.3 `make -C worker-daemon test` (with `-race`) and `make -C worker-daemon lint` pass.

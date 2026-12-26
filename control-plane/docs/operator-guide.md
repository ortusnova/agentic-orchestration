# Control Plane Operator Guide

`ao-control` is the unified modular-monolith Go control plane for
`agentic-orchestration`. It runs either as a single process (`--role=all`, the
default for single-box and local deployments) or split across isolated
containers/Deployments (`--role=control`, `--role=egress`, `--role=acp`) with
zero shared memory between the control API, sandbox egress gate, and ACP
provider gateway.

## Roles and Listeners

Select the active role with `-role` (or `AO_ROLE`; unknown values fail closed):

| Role | Default Listener (Flag / Env) | Responsibilities | Credentials Held |
|---|---|---|---|
| `all` *(default)* | `:8793`, `:7691`, `:7692` | Single-box modular monolith wiring `control`, `egress`, and `acp` in-process with graceful shutdown. Generates an ephemeral internal control token when none is supplied so internal routes stay fail-closed. | Combined set for local/single-box installs |
| `control` | `:8793` (`-control-listen` / `AO_CONTROL_LISTEN`) | Stateless HA control API, embedded pruned Svelte SPA (`internal/web_ui`), CNPG PostgreSQL / SQLite work & approval ledger, 4 coexisting auth modes + RBAC, `pkg/workclass` policy, `pkg/openspec` `PlanSyncer`, `/api/v1/tokens/*`, `/api/v1/bundles/*` & `/api/v1/checkpoints/*`, `/api/v1/ci/rehearse`, `/api/v1/dispatcher/*`, `/v1/events/intake`, `/mcp/ro/*` (`romcp`), `/mcp/remote`, `/mcp/workstream`, optional steward spawn MCP, and interactive sessions + WebSocket ACP. Talks to split egress/ACP over HTTP (`-egress-url`, `-acp-url`). | DB, Hatchet, IdP/OIDC, forge/GitHub App, optional OpenObserve/K8s/zot read-only creds |
| `egress` | `:7691` (`-egress-listen` / `AO_EGRESS_LISTEN`) | Pure sandbox egress allowlist, TLS-MITM LLM metering, OpenAI-compatible LLM gateway (`/v1/llm/*`), quota/runaway circuit breakers, OTLP telemetry, and per-attempt GitHub `nono` subprocesses (`-forge-nono`). Introspects attempt tokens against `-control-plane`. | Only `nono` proxy password (`-nono-pass` / `-nono-pass-file`) and internal control token — **zero DB, Hatchet, or K8s credentials** |
| `acp` | `:7692` (`-acp-listen` / `AO_ACP_LISTEN`) | Isolated ACP provider gateway (`-acp-gateway-config`), reverse sandbox tunnel termination (`/v1/sandbox/tunnel`, `/v1/sandbox/register`), provider quota/failover breaker, and per-user OpenBao credential custody (`-openbao-*`). Supports `SIGHUP` policy reload. | Internal control token + OpenBao token — **zero DB, Hatchet, or K8s credentials** |

Every role exposes `GET /healthz`; `control` and `egress` also expose `GET /readyz`.

## Running `ao-control`

### Build locally

```sh
make -C control-plane build    # writes control-plane/bin/ao-control and control-plane/bin/ao
```

### Key Control-Plane Configuration (`--role=control` / `--role=all`)

- **Database & Planning:**
  - `-database-url` (`AO_DATABASE_URL` / `DATABASE_URL`): CNPG PostgreSQL (`postgresql://...`) or `sqlite:///` URL. Embedded migrations run automatically on startup.
  - `-sqlite-path` (`AO_SQLITE_PATH`): SQLite file path fallback when `-database-url` is empty (empty defaults to `:memory:`).
  - `-spec-store` (`AO_SPEC_STORE`) and `-plan-sync-interval` (default `30s`): optional local OpenSpec store synced in-process via `pkg/openspec`.
  - `-workclass-config` (`AO_WORKCLASS_CONFIG`): optional declarative JSON WorkClass deployment overlay evaluated fail-closed on top of the 9 embedded `pkg/workclass` presets.
- **Authentication & RBAC (4 coexisting modes):**
  1. **Authentik / reverse-proxy forward-auth:** `-trust-proxy-headers`, `-trusted-proxy-cidrs`, `-proxy-auth-enable`, `-proxy-approver-groups`, `-proxy-planner-groups`, `-proxy-operator-groups`, `-proxy-default-role`.
  2. **OIDC (PKCE browser login, JWKS, RFC 8628 Device Flow for `ao login`):** `-oidc-issuer`, `-oidc-client-id`, `-oidc-client-secret`, `-oidc-redirect-url`, `-oidc-device-client-id`, `-oidc-roles-claim`, `-oidc-approver-groups`, `-oidc-planner-groups`, `-oidc-operator-groups`, `-oidc-allowed-audiences`.
  3. **Local dev password login:** `-local-auth-enable`, `-local-password-hash`, `-local-username` (default `operator`).
  4. **Static Bearer operator token:** `-operator-token` / `-operator-token-file`. Defaults strictly to least-privilege `operator` role unless explicitly granted additional canonical roles via `-operator-token-roles` (`AO_OPERATOR_TOKEN_ROLES`, values: `operator`, `planner`, `approver`).
  - Multi-tenancy & onboarding: `-multi-tenant` (`AO_MULTI_TENANT`), `-default-tenant-id` (`AO_DEFAULT_TENANT_ID`), `-platform-admin-groups` (`AO_PLATFORM_ADMIN_GROUPS` — IdP groups authorized to provision new tenants via `POST /api/v1/tenants` and `POST /api/v1/onboarding/bootstrap`).
  - Session signing & safety: `-session-secret` / `-session-secret-file`, `-cookie-secure`, `-allowed-origins`, `-require-mfa` (require MFA `amr` claim on approver actions), `-require-reason-on-reject`.
- **Hatchet, Dispatcher & CI Rehearsal:**
  - `-hatchet-url` (`CP_HATCHET_URL` / `HATCHET_URL`), `-hatchet-grpc-url` (`CP_HATCHET_GRPC_URL`), `-hatchet-tenant` (`CP_HATCHET_TENANT` / `HATCHET_TENANT`), `-hatchet-token` / `-hatchet-token-file`.
  - `-dispatcher-enable` (`AO_DISPATCHER_ENABLE`) and `-dispatcher-interval` (default `15s`): mounts `/api/v1/dispatcher/tick` and `/api/v1/dispatcher/stories/*`.
  - `-ci-rehearsal-enable` (`AO_CI_REHEARSAL_ENABLE`), `-ci-rehearsal-repos`, `-ci-rehearsal-interval` (default `20s`), and GitHub App credentials (`-github-app-id`, `-github-app-installation-id`, `-github-app-key-file`): enables `POST /api/v1/ci/rehearse` and outbound PR rehearsal polling, and also powers on-demand scoped forge token minting on `/api/v1/tokens/forge-token`.
- **Internal Tokens, Bundles & Files Policy:**
  - `-control-token` (`AO_CONTROL_TOKEN`) or `-control-token-file` (`CP_CONTROL_TOKEN_FILE` / `CONTROL_TOKEN_FILE`): authenticates internal `/api/v1/tokens/{mint,revoke,introspect,forge-token}` and split-role calls.
  - `-bundles-dir` (`AO_BUNDLES_DIR`) or S3/MinIO (`-bundles-s3-endpoint`, `-bundles-s3-bucket`, `-bundles-s3-region`, `-bundles-s3-access-key`, `-bundles-s3-secret-key`): backs `/api/v1/bundles/*` and `/api/v1/checkpoints/*`.
  - `-files-policy` (`AO_FILES_POLICY`) and `-files-signing-secret` (`AO_FILES_SIGNING_SECRET`): validates WebDAV `files://` bindings and signs capability grants.
- **Read-Only MCP (`romcp`) & Event Intake:**
  - `-readonly-mcp-enable` (`CP_READONLY_MCP_ENABLE`) / `-readonly-mcp-config`: mounts `/mcp/ro/{openobserve-ro,cluster-ro,factory-state}` (plus short aliases `/mcp/ro/openobserve` and `/mcp/ro/cluster`) strictly on `control` / `all` roles, configured with `-openobserve-*`, `-k8s-*`, and `-zot-*` flags.
  - `-event-intake-enable` (`CP_EVENT_INTAKE_ENABLE`), `-event-intake-token-file`, `-event-intake-cooldown` (default `5m`), and optional mTLS flags (`-event-intake-allow-mtls`, `-event-intake-require-mtls`, `-event-intake-mtls-identities`): mounts `POST /v1/events/intake`.
  - `-workstream-spawn-mcp-path` and `-workstream-spawn-allowed-flows`: optionally mounts the steward `spawn_workstream` MCP endpoint.
- **Observability & Escalations:**
  - `-otlp-endpoint` (`OTLP_ENDPOINT`), `-deploy-env` (`DEPLOY_ENV`, default `dev`), `-escalation-webhook-url`, `-escalation-ntfy-url`, `-escalation-token`.

### Built-in Health Probe (`ao-control probe`)

`ao-control` includes a built-in HTTP/TCP health probe subcommand (replacing the
retired `cp-probe` binary) for container readiness/liveness checks in minimal
images with no shell or `curl`:

```sh
ao-control probe -url http://127.0.0.1:8793/readyz -timeout 5s
ao-control probe -tcp 127.0.0.1:7691
ao-control probe -url http://127.0.0.1:7692/v1/acp/status -bearer-file /run/secrets/control-token -print
```

Positional `URL` or `tcp://HOST:PORT` arguments are also accepted. Probes dial
directly and ignore `HTTP_PROXY`/`HTTPS_PROXY`.

## The `ao` Operator CLI

`control-plane/cmd/ao` builds a standalone pure-Go operator CLI (`bin/ao`) that
talks strictly to `ao-control`'s authenticated HTTP, SSE, WebSocket, and MCP
APIs:

```sh
ao --url https://ao.example.org login               # OIDC Device Flow (RFC 8628) or PKCE
ao doctor                                            # verify auth, onboarding, OTLP relay, local proxy, MCP, and sessions
ao tenant list / ao tenant create / ao tenant members # manage tenants and user RBAC memberships
ao onboard status / ao onboard bootstrap --file ...  # inspect readiness or declaratively bootstrap a tenant
ao telemetry-proxy --listen 127.0.0.1:4318           # loopback OTLP/HTTP proxy forwarding local harness telemetry to ao-control
ao launch --mode direct|delegated|sandbox -- <cmd>   # start a local harness or remote AO sandbox session
ao goal list                                         # manage goals (list, add, pause, resume, reprioritize)
ao inbox                                             # unified ranked human-attention & backlog inbox
ao spec-prs                                          # list open spec-store PRs
ao usage                                             # LLM billing modes, token totals, spend, quotas (alias: quotas)
ao approve <id> / ao reject <id>                     # RBAC-audited HITL gate or story approval/rejection
ao attach <id>                                       # attach interactively to a live SSE stream
ao session list                                      # interactive sandboxes (create, list, get, checkpoint, stop, delete, grant, attach, models)
ao auth status                                       # personal LLM provider custody via OpenBao (connect, revoke, status)
ao acp-proxy                                         # stdio-to-WebSocket ACP shim for editors
ao mcp-serve                                         # stdio JSON-RPC 2.0 MCP bridge forwarding to /mcp/remote (list_providers, dispatch_task with provider/model/acp_policy, task_status, task_events, cancel_task, list_tasks)
```

Global flags: `--url` (`AO_URL`, `AO_CONTROL_PLANE_URL`), `--token` (`AO_TOKEN`,
`AO_API_TOKEN`), `--token-file` (`AO_API_TOKEN_FILE`), `--credentials-file`
(default `~/.config/ao/credentials.json`), `--cookie` (`AO_SESSION_COOKIE`),
`--header`, `--timeout`, `--project` (`AO_PROJECT`), and `--json`.

## Which Host Goes Where (Sandbox Egress)

Sandboxes hold zero raw credentials. Every outbound destination follows one of
three paths:

| Hosts | Where declared | How a job reaches them |
|---|---|---|
| Direct hosts | Harness defaults plus the repository's `.sandbox/egress.yaml` on its default branch | Directly from the sandbox under `worker-daemon`'s strict `smolvm` `--allow-host-pattern` + `--deny-cidr` filter; never through `nono`. |
| Credentialed LLM hosts | `control-plane/nono/egress-profile.json` (e.g., `api.anthropic.com`) and `-llm-gateway-config` | Through `ao-control --role=egress` (`:7691`) and unmodified upstream `nono` (`-nono`, default `nono:7690`), which replaces the sandbox placeholder with the real credential at the final hop. |
| GitHub (`github.com`, `api.github.com`) | Scoped GitHub App installation grants hydrated on demand from `/api/v1/tokens/forge-token` | Through `ao-control --role=egress` to a per-attempt `nono` subprocess (`-forge-nono`). The shared `nono` profile allows neither `github.com` nor `api.github.com`. |

Refusals are logged where they occur: direct-network refusals are recorded by
`worker-daemon` in `state_dir/refusals/<job>/<attempt>.json`, while egress-gate
and `nono` refusals are logged by `ao-control --role=egress` with worker, job,
attempt, and target host.

## The OpenAI-Compatible LLM Gateway

In addition to TLS-MITM metering (`-llm-hosts`), `ao-control --role=egress`
serves a declarative LLM gateway configured by `-llm-gateway-config` (see
`control-plane/egress/llm-gateway.json` and `control-plane/egress/pricing.json`):

| Path | Serves |
|---|---|
| `POST /v1/llm/chat/completions` | OpenAI chat completions API (streaming and non-streaming) |
| `POST /v1/llm/responses` | OpenAI responses API (streaming and non-streaming) |
| `GET /v1/llm/models` | Configured logical aliases only |
| `POST /v1/llm/model/{alias}/converse` & `/converse-stream` | Bedrock Converse passthrough (also `/v1/llm/bedrock/model/...`) |
| `GET /v1/usage` | Authenticated usage and quota snapshot |
| `POST /v1/budget-override` | Authenticated quota/runaway override |

Requests are authenticated by worker identity header (`-identity-header`,
default `X-Sortie-Worker-Identity`) and an attempt token introspected against
`/api/v1/tokens/introspect` (or cluster-internal token via
`-llm-gateway-internal-token-file`, or verified interactive session token when
`-allow-session-tokens` / `CP_ALLOW_SESSION_TOKENS` is enabled).

```json
{
  "backends": {
    "cloud": {"base_url": "https://api.anthropic.com/v1", "transport": "nono",
              "headers": {"x-api-key": "cp-egress-placeholder"}, "timeout": "30s"},
    "local-gpu": {"base_url": "http://llm-host.internal:8000/v1", "transport": "direct", "allow_http": true},
    "system": {"base_url": "https://api.openai.com/v1", "transport": "nono",
               "headers": {"Authorization": "Bearer cp-egress-placeholder"}}
  },
  "aliases": {
    "build": [{"backend": "cloud", "model": "claude-sonnet-4"},
              {"backend": "local-gpu", "model": "qwen3-coder"}],
    "local": [{"backend": "local-gpu", "model": "qwen3-coder"}]
  },
  "system": {"model": "gpt-4.1"}
}
```

### Outward Providers, Capabilities, Quotas, and Failover

- **Logical aliases only:** Callers name an alias, never a raw upstream model
  ID; unconfigured aliases fail closed `400` (`model_not_found`) before dialing.
  A `system` backend plus top-level `"system": {"model": ...}` acts as the
  vendor-neutral default fallback target.
- **Independent provider axes:**
  - `protocol`: `openai-chat` (default), `openai-responses`, `anthropic-messages`,
    `bedrock-converse`, `gemini-generate`, `acp-bridge`.
  - `transport` (or `auth`): `nono` (default), `direct`, `aws-sigv4`,
    `oauth-refresh`, `nono-oauth`, `acp-endpoint`.
  - `billing_mode`: `metered` (default), `local`, `subscription`.
  - `capabilities`: `supports_streaming`, `supports_stream_options`,
    `supports_responses_api`, `supports_client_tools`,
    `supports_usage_reporting`. Incompatible targets are skipped before dialing
    (`400 unsupported_capability` if none match).
- **Ordered failover & circuit breakers:** Pre-stream transport errors,
  timeouts, `5xx`, or upstream `429` fail over to the next compatible target
  (`llm.gateway.fallback_count`). Three consecutive failures open a target's
  circuit; `auth_config_error` opens it immediately. Client `4xx` and gate quota
  `429` responses never fail over.
- **Quotas & runaway protection:** Hard/soft USD and token ceilings can be
  enforced per job (`-llm-job-*`), workstream (`-llm-workstream-*`), principal
  (`-llm-principal-*`), and session (`-llm-session-*`), alongside
  `-llm-max-rpm` and `-llm-max-identical-loops`. Breaches return HTTP `429` with
  `X-Egress-Stop-Reason: quota_exceeded` or `runaway_loop` until cleared via
  `POST /v1/budget-override`. Persistent state is stored in `-llm-state-file`.
- **Telemetry:** Every request exports OTLP metrics and `gen_ai.*` spans (see
  [docs/telemetry.md](../../docs/telemetry.md)) without logging backend URLs or
  credentials.

## Per-Attempt GitHub Tokens (`nono` Subprocesses)

Unmodified upstream `nono` enforces unambiguous per-host credential routes and
caches `file://` secrets at process start, while `cmd://` credential capture
with `cache_ttl_secs: 0` invokes the capture command per request with
`NONO_CACHE_SCOPE` populated from `cache_path_regex` (extracting owner from
`/repos/<owner>/...`, `/orgs/<owner>/...`, or `/<owner>/...`).

When configured with `-forge-nono`, `-forge-ca-cert`, `-forge-ca-key`, and
`-forge-dir`, `ao-control --role=egress` runs a scoped `nono` subprocess per
registered attempt for `github.com` and `api.github.com` only, using:

```text
ao-control forge-credential <attempt-dir> bearer|basic
```

as the `cmd://` capture helper. The helper reads the attempt's hydrated GitHub
App token for `NONO_CACHE_SCOPE` (or the attempt's sole owner for paths without
an owner such as `/graphql` or `/user`) and writes it to stdout so tokens refresh
atomically without restarting `nono`. Attempt directories (including `nono`'s
`XDG_STATE_HOME` trust bundle) are removed when the attempt finishes.

## The 5 Lean OCI Images & Digest Pinning

`control-plane/images/` defines the five production container images, all built
from the repository root context (`context: .`), running non-root (`10001:10001`
for control/worker/context services, `1000:1000` for `ao-sandbox`),
`PodSecurity: restricted`, `readOnlyRootFilesystem`-ready:

| Image (`localhost/ortus-nova/<name>:<TAG>`) | Dockerfile | Contents | Ports |
|---|---|---|---|
| `ao-control` | `images/ao-control.Dockerfile` | Static `ao-control` with embedded pruned Svelte SPA, `ca-certificates`, `git`, unmodified `nono` | `8793`, `7691` |
| `ao-acp` | `images/ao-acp.Dockerfile` | Static `ao-control` (`CMD ["--role=acp"]`) + pinned Node.js + `@earendil-works/pi-coding-agent` | `7692` |
| `worker-daemon` | `images/worker-daemon.Dockerfile` | Static `worker-daemon`, `ca-certificates`, `git` | — |
| `org-context` | `images/org-context.Dockerfile` | Static Go `org-context` MCP service (`pgvector` + FTS), `ca-certificates`, `git` | `8090` |
| `ao-sandbox` | `images/ao-sandbox.Dockerfile` | gVisor sandbox runtime image (`acp-broker`, `sandboxmcp`, developer toolchain) | — |

Build and verify pins:

```sh
make -C control-plane images          # builds all 5 images with podman (alias: lean-images)
make -C control-plane pins            # verifies every FROM base image has a @sha256 digest
control-plane/pin-images.sh           # resolves and updates digests via skopeo after tag bumps
make -C control-plane check-latest    # checks pinned nono version against GitHub releases
```

## Verification

```sh
make -C control-plane test       # full unit + integration test suite with -race
make -C control-plane live-test  # end-to-end all-role, split-role, egress-isolation, ACP-isolation, and RBAC tests
make -C control-plane lint       # golangci-lint and shellcheck
```

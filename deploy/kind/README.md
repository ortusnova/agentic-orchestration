# Local `kind` Multi-Tenant Split-Role Development Stack

Self-contained, offline-by-default local Kubernetes (`kind`) environment for developing, interactively testing, and running portable E2E suites against the full multi-tenant split-role `agentic-orchestration` platform with **zero** KVM, cloud accounts, GitHub tokens, or LLM API keys.

## Host Requirements

- **Memory:** **16 GiB RAM recommended** (8 GiB bare minimum headless with `HATCHET_UI_REPLICAS=0 WARM_POOL_REPLICAS=1`).
- **Tools:** `kind`, `kubectl`, `go`, `openssl`, `python3`, and either **Docker** or **rootless Podman** (`CONTAINER_ENGINE` is auto-detected; `KIND_EXPERIMENTAL_PROVIDER=podman` is exported automatically on Podman).

## Quickstart & Onboarding

```bash
make dev-up      # first run: wizard (harnesses, org, admin Dex user) -> stack -> ao login -> ao provider setup -> ao doctor
make dev-setup   # re-run onboarding anytime
make dev-status  # pods, *.localhost URLs, active AO_CONFIG hint
```

Headless/CI (skip wizard): `DEV_NON_INTERACTIVE=1 make dev-up`.

### Dual Config (Remote + Local Dev)

If `~/.config/ao/config.yml` points to a remote control plane, `make dev-up` / `make dev-setup` defaults to creating `~/.config/ao/config.dev.yml` (pinned to `credentials.dev.json`) without touching your remote config or credentials.

```bash
export AO_CONFIG=~/.config/ao/config.dev.yml   # target local kind in your shell
AO_CONFIG=~/.config/ao/config.dev.yml make dev-setup  # bootstrap dual-config directly
```

### Browser UI & `*.localhost` DNS

Open `http://ao.localhost:8793` (not `127.0.0.1:8793` — OIDC redirect is bound to `ao.localhost`). If your OS lacks RFC 6761 `*.localhost` resolution, add to `/etc/hosts`:

```text
127.0.0.1 ao.localhost dex.localhost hatchet.localhost org-context.localhost
```

## Day-to-Day Commands

| Command | Description |
| --- | --- |
| `make dev-up` | Create/converge the clean `ao-dev` `kind` cluster (no fake E2E fixtures), build/load local images + `control-plane/bin/ao`, bootstrap dev CA + Hatchet + your local org/admin user, and run first-time onboarding. |
| `make dev-setup` | Re-run the interactive onboarding wizard (`config.yml` or dual `config.dev.yml`, Dex admin user, `ao login`, `ao provider setup`, `ao doctor`). |
| `make dev-reload COMPONENT=<name>` | Rebuild and reload a single component (`ao-control`, `ao-egress`, `ao-acp`, `worker-daemon`, `ao-sandbox`, `org-context`, `nono`, `config`) while preserving Postgres and Hatchet state. |
| `make dev-reset` | Interactively reset local AO config/credentials and/or in-cluster Postgres/OpenBao DBs (prompts `[y/N]` for each). |
| `make dev-status` | Show pod status, `*.localhost` URLs, active `AO_CONFIG` hint, local Dex admin account, and CLI quickstart commands. |
| `make dev-logs [COMPONENT=<name>]` | Tail logs for a specific component (or recent logs across `ao-dev`). |
| `make dev-down` | Stop the `ao-dev` `kind` node container(s) without deleting the cluster (state preserved for next `make dev-up`). |
| `make dev-destroy` | Delete the `ao-dev` `kind` cluster cleanly. |
| `make e2e` | Temporarily apply the `deploy/kind/overlays/e2e/` test fixture overlay (`fake-llm`, `fake-git`), run the full portable E2E suite with `--enforce-ratchet`, and restore the clean dev stack. |

Optional environment knobs:

- `CONTAINER_ENGINE=podman|docker` — override container engine auto-detection.
- `WARM_POOL_REPLICAS=1` — tune `SandboxWarmPool/ao-sandbox-warm` size (default `1`).
- `HATCHET_UI_REPLICAS=0` — disable `hatchet-frontend` in headless/CI runs (default `1`).
- `AO_DEV_E2E_FIXTURES=1` — opt-in to deploy the E2E `fake-llm`/`fake-git` overlay directly on `make dev-up` (used by CI).
- `CLUSTER_NAME=ao-dev` — override `kind` cluster name.

## Local Ports (`127.0.0.1` Only)

All `kind` `extraPortMappings` bind strictly to loopback `127.0.0.1`:

- `http://ao.localhost:8793` -> `ao-control` (embedded Svelte UI, Control API, `WS /api/v1/acp`)
- `http://dex.localhost:5556/dex` -> Dex OIDC provider (PostgreSQL-backed)
- `http://hatchet.localhost:8088` -> Hatchet dashboard (with `/api/*` proxied to `hatchet-api`)
- `http://org-context.localhost:8092` -> `org-context` multi-tenant MCP service (`/mcp/org-context`)
- *(E2E overlay only)* `http://fake-llm.localhost:8090` & `http://fake-git.localhost:8091`

## Optional Real-Provider Override (`.env.local`)

Copy `deploy/kind/.env.local.example` to `deploy/kind/.env.local` (gitignored), set your OpenAI-compatible or Anthropic-compatible API key, and run:

```bash
make dev-reload COMPONENT=config
```

`dev.sh` updates `nono`'s `allow_domain` + `custom_credentials`, writes the provider key strictly into `Secret/nono-provider-env` in namespace `ao-dev`, and updates `ao-egress`'s `gateway-config.json` while keeping `org-context` embeddings on `fake-llm` unless an embedding provider is also configured. `.env.local` is never mounted into `ao-sandbox` and never logged.

## Topology & Security Boundaries

- **`ao-dev` namespace (`PodSecurity: restricted`):**
  - `postgres` (`pgvector/pgvector:0.8.0-pg17`, non-root UID `999`) initializes dedicated non-superuser `NOBYPASSRLS` runtime roles (`ao_app` for `ao_control` and `orgctx_app` for `org_context`) so PostgreSQL `FORCE ROW LEVEL SECURITY` is genuinely enforced on every query.
  - `openbao` (`2.2.0`, digest-pinned, non-root) provides isolated per-user provider credential custody strictly to `ao-acp`.
  - `dex` (`v2.45.1`), `hatchet-engine` + `hatchet-api` + `hatchet-frontend` (`v0.124.6`), `fake-llm` (TLS `:8443` + HTTP `:8090`), `fake-git` (`:8091` + TLS `:8444`).
  - Unmodified upstream `nono` (`v0.84.0`, digest-pinned, trusting the combined system + disposable dev CA bundle).
  - Always-multi-tenant split-role `ao-egress` (`--role=egress`), `ao-acp` (`--role=acp`, zero DB credentials; isolated OpenBao custody vault access), `ao-control` (`--role=control`, least-privilege `ao-cluster-ro` RBAC without Secrets), and `org-context` (`--multi-tenant`).
- **`agent-sandbox-system` namespace (`PodSecurity: restricted`):** official `kubernetes-sigs/agent-sandbox` controller (`v1.0.13`).
- **`agent-sandboxes` namespace (`PodSecurity: restricted`):**
  - `SandboxTemplate/ao-sandbox-dev` (`readOnlyRootFilesystem: true`, UID/GID `1000`, `drop: [ALL]`, `automountServiceAccountToken: false`, `RuntimeDefault` seccomp, `NO_PROXY` limited strictly to loopback + `ao-egress`/`ao-acp`).
  - `NetworkPolicy/sandbox-strict-egress` declares strict sandbox egress to DNS (`:53`), `ao-egress` (`:7691`), and `ao-acp` (`:7692`), blocking direct connections to `nono`, `postgres`, `openbao`, `hatchet-engine`, `fake-llm`, and `ao-control` on NetworkPolicy-capable CNIs (Calico/Cilium) and serving as the declarative contract on stock `kind` (`kindnet`).
  - `SandboxWarmPool/ao-sandbox-warm` and unified `worker-daemon` holding zero master `control-token` (only least-privilege `worker-token`, tenant-pinned `worker-operator-token`, and minted tenant-scoped `steward-token`).

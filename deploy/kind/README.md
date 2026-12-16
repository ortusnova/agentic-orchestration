# Local `kind` Split-Role Development Stack

Self-contained, offline-by-default local Kubernetes (`kind`) environment for developing, interactively testing, and running portable E2E suites against the full split-role `agentic-orchestration` platform with **zero** KVM, cloud accounts, GitHub tokens, or LLM API keys.

## Host Requirements

- **Memory:** **16 GiB RAM recommended** (8 GiB bare minimum headless with `HATCHET_UI_REPLICAS=0 WARM_POOL_REPLICAS=1`).
- **Tools:** `kind`, `kubectl`, `go`, `openssl`, `python3`, and either **Docker** or **rootless Podman** (`CONTAINER_ENGINE` is auto-detected; `KIND_EXPERIMENTAL_PROVIDER=podman` is exported automatically on Podman).

## Quickstart

```bash
# Build all local images + control-plane/bin/ao, create the kind cluster,
# generate a disposable dev CA, bootstrap Hatchet zero-touch, and start the stack:
make dev-up

# Inspect pods, clickable *.localhost URLs, Dex persona logins, and CLI hints:
make dev-status
```

### Interactive UI & CLI Login

1. **Browser SSO (PKCE via Dex):** Open `http://ao.localhost:8793` and sign in with one of the seeded Dex personas (all share password `dev-password`):
   - `approver@example.local` (`[ao-operators, ao-planners, ao-approvers]`)
   - `planner@example.local` (`[ao-operators, ao-planners]`)
   - `operator@example.local` (`[ao-operators]`)
2. **Terminal CLI (RFC 8628 Device Flow):**
   ```bash
   export PATH="$PWD/control-plane/bin:$PATH"
   export AO_URL="http://ao.localhost:8793"
   ao login
   ```

> **Note on `*.localhost` resolution:** Modern Linux (`systemd-resolved`), macOS, and WSL2 resolve `*.localhost` to `127.0.0.1` per RFC 6761 automatically. **Do not** browse to `http://127.0.0.1:8793` for OIDC login because `--oidc-redirect-url` is bound to `http://ao.localhost:8793/api/auth/callback` (a host mismatch causes a `workbench_login` cookie mismatch). On environments without RFC 6761 wildcard resolution, add this line to `/etc/hosts`:
>
> ```text
> 127.0.0.1 ao.localhost dex.localhost hatchet.localhost fake-llm.localhost fake-git.localhost
> ```

## Day-to-Day Commands

| Command | Description |
| --- | --- |
| `make dev-up` | Create/converge the `ao-dev` `kind` cluster, build/load local images + `control-plane/bin/ao`, bootstrap dev CA + Hatchet, and wait for Ready. |
| `make dev-reload COMPONENT=<name>` | Rebuild and reload a single component (`ao-control`, `ao-egress`, `ao-acp`, `worker-daemon`, `ao-sandbox`, `org-context`, `fake-llm`, `fake-git`, `nono`, `config`) while preserving Postgres and Hatchet state. |
| `make dev-reset` | Reset `fake-llm` and `fake-git` fixture state and restart `ao-control` without recreating the cluster. |
| `make dev-status` | Show pod status, `*.localhost` URLs, Dex persona credentials, and CLI quickstart commands. |
| `make dev-logs [COMPONENT=<name>]` | Tail logs for a specific component (or recent logs across `ao-dev`). |
| `make dev-down` | Delete the `ao-dev` `kind` cluster cleanly. |

Optional environment knobs:

- `CONTAINER_ENGINE=podman|docker` — override container engine auto-detection.
- `WARM_POOL_REPLICAS=1` — tune `SandboxWarmPool/ao-sandbox-warm` size (default `1`).
- `HATCHET_UI_REPLICAS=0` — disable `hatchet-frontend` in headless/CI runs (default `1`).
- `CLUSTER_NAME=ao-dev` — override `kind` cluster name.

## Local Ports (`127.0.0.1` Only)

All `kind` `extraPortMappings` bind strictly to loopback `127.0.0.1`:

- `http://ao.localhost:8793` -> `ao-control` (embedded Svelte UI, Control API, `WS /api/v1/acp`)
- `http://dex.localhost:5556/dex` -> Dex OIDC provider (`storage: memory`)
- `http://hatchet.localhost:8088` -> Hatchet dashboard (with `/api/*` proxied to `hatchet-api`)
- `http://fake-llm.localhost:8090` -> `fake-llm` admin inspection (`/__admin/requests`)
- `http://fake-git.localhost:8091` -> `fake-git` smart-HTTP and GitHub-compatible REST API

## Optional Real-Provider Override (`.env.local`)

Copy `deploy/kind/.env.local.example` to `deploy/kind/.env.local` (gitignored), set your OpenAI-compatible or Anthropic-compatible API key, and run:

```bash
make dev-reload COMPONENT=config
```

`dev.sh` updates `nono`'s `allow_domain` + `custom_credentials`, writes the provider key strictly into `Secret/nono-provider-env` in namespace `ao-dev`, and updates `ao-egress`'s `gateway-config.json` while keeping `org-context` embeddings on `fake-llm` unless an embedding provider is also configured. `.env.local` is never mounted into `ao-sandbox` and never logged.

## Topology & Security Boundaries

- **`ao-dev` namespace:** `postgres` (`pgvector/pgvector:0.8.0-pg17`), `dex` (`v2.45.1`), `hatchet-engine` + `hatchet-api` + `hatchet-frontend` (`v0.124.6`), `fake-llm` (TLS `:8443` + HTTP `:8090`), `fake-git` (`:8091` + TLS `:8444`), unmodified `nono` (`v0.83.0` trusting the combined system + disposable dev CA bundle via `SSL_CERT_FILE` and `/etc/ssl/certs/ca-certificates.crt`), `ao-egress` (`--role=egress`), `ao-acp` (`--role=acp`), `ao-control` (`--role=control`, least-privilege `ao-cluster-ro` RBAC without Secrets), and `org-context`.
- **`agent-sandbox-system` namespace:** official `kubernetes-sigs/agent-sandbox` controller (`v1.0.13`).
- **`agent-sandboxes` namespace (`PodSecurity: restricted`):** `SandboxTemplate/ao-sandbox-dev` (`readOnlyRootFilesystem: true`, UID/GID `1000`, `drop: [ALL]`, `automountServiceAccountToken: false`, `RuntimeDefault` seccomp, writable `/workspace` + `/tmp`, local `runc`), `SandboxWarmPool/ao-sandbox-warm`, and unified `worker-daemon` (`k8s-sandbox` + stewards with `ops-triage`/`planner-steward`/`spec-steward` live and `ops-repair`/`release-steward` `dry_run: true`).

# Customer & User Onboarding Guide

`agentic-orchestration` is API-first: every customer (tenant) and user onboarding operation runs through the same authenticated HTTP REST API on `ao-control` (`--role=control` or `--role=all`), consumed identically by UI workflows, automation scripts, and the `ao` CLI.

---

## Concepts & Trust Boundaries

| Level | Who Runs It | Authorization Required | What It Provisions |
|---|---|---|---|
| **Platform Admin** | Platform operator / automation | `approver` role **and** membership in `-platform-admin-groups` (`AO_PLATFORM_ADMIN_GROUPS`) | New customer tenants (`POST /api/v1/tenants`), cross-tenant bootstrap (`POST /api/v1/onboarding/bootstrap`), initial tenant admins |
| **Tenant Admin** | Customer `approver` | `approver` role scoped to their active verified tenant | User RBAC memberships (`operator`/`planner`/`approver`), WorkClass overlays, spend/token quotas, provider routes, repo bindings |
| **Developer / User** | Any onboarded user | `operator` role (or higher) | `ao login` (OIDC Device Flow / PKCE), personal LLM provider custody (`ao auth connect`), local `ao telemetry-proxy`, harness MCP/ACP setup, `ao doctor` |

> **Fail-closed default:** In `--multi-tenant` mode, leaving `-platform-admin-groups` unset denies cross-tenant tenant creation for everyone. Set `-platform-admin-groups=<idp-admin-group>` on `ao-control` to authorize platform administrators.

---

## 1. Onboard a New Customer (Tenant)

### Option A: Single-Command Declarative Bootstrap (Recommended)

Write a YAML or JSON manifest (version-controlled in your deployment/estate repo — zero secrets inside):

```yaml
# customer-acme.yaml
tenant:
  id: acme
  slug: acme
  name: Acme Engineering
  status: active

memberships:
  - issuer: https://auth.example.com
    subject: "user-subject-id-from-idp"
    roles: [operator, planner, approver]

projects:
  - slug: core
    name: Core Platform
    default_branch: main

repositories:
  - project_slug: core
    forge_kind: github
    slug: acme/backend
    default_branch: main
  - project_slug: core
    forge_kind: github
    slug: acme/infrastructure
    default_branch: main

quotas:
  - scope: tenant
    period: monthly
    limit_usd: 250.0
    limit_tokens: 50000000

provider_routes:
  - alias: build
    provider: deepinfra
    model: deepseek-ai/DeepSeek-V4.1-Flash-1017
    billing_mode: metered
    priority: 10
```

Apply idempotently (safe to re-run whenever repos, memberships, or quotas change):

```bash
ao onboard bootstrap --file customer-acme.yaml
```

This invokes `POST /api/v1/onboarding/bootstrap` atomically:
1. Upserts the tenant and user memberships in the system store.
2. In one tenant-scoped transaction (`FORCE ROW LEVEL SECURITY`), idempotently creates or updates projects, repositories, validated WorkClass overlays, quota windows, and provider routes.
3. Returns the live readiness checklist (`status.ready`, per-step status, and counts).

### Option B: Granular Step-by-Step CLI / HTTP API

Every step is also available individually via `ao` or direct REST calls:

| Step | `ao` CLI Command | HTTP API Endpoint |
|---|---|---|
| List accessible tenants | `ao tenant list` | `GET /api/v1/tenants` |
| Create/update tenant | `ao tenant create --id acme --name "Acme Engineering"` | `POST /api/v1/tenants` |
| Add user membership | `ao tenant members add acme --issuer https://auth.example.com --subject <sub> --roles operator,planner,approver` | `POST /api/v1/tenants/{id}/memberships` |
| List memberships | `ao tenant members list acme` | `GET /api/v1/tenants/{id}/memberships` |
| Remove membership | `ao tenant members remove acme --issuer https://auth.example.com --subject <sub>` | `DELETE /api/v1/tenants/{id}/memberships` |
| Manage projects / repos / flows / workclasses / quotas | `ao catalog <resource> <list\|get\|create\|set\|update\|delete>` | `/api/v1/catalog/*`, `/api/v1/flows`, `/api/v1/metering/quotas` |
| Check tenant onboarding readiness | `ao onboard status` | `GET /api/v1/onboarding/status` |

---

## 2. Onboard a Developer / User Workstation

Once a user's IdP identity has an active tenant membership (or IdP group mapping), onboarding their workstation takes five declarative steps:

### Step 1: Declare `~/.config/ao/config.yml` (Single Source of Truth)

Create `$XDG_CONFIG_HOME/ao/config.yml` (default `~/.config/ao/config.yml`, overridable via `--config` or `AO_CONFIG`) with your installation's non-secret coordinates:

```yaml
control_plane_url: https://ao.example.com
tenant: default
telemetry:
  listen: 127.0.0.1:4318
  execution_mode: direct
```

Every `ao` command (`login`, `doctor`, `telemetry-proxy`, `mcp-serve`, `acp-proxy`, `launch`, `session`, `onboard`, `tenant`, `catalog`, etc.) reads this file automatically with strict precedence: CLI flag > environment variable > `config.yml` > `credentials.json` > built-in defaults. Inspect the effective config at any time with `ao config path` and `ao config show`.

### Step 2: Sign in with OIDC Device Flow (or PKCE)

```bash
ao login
```

`ao login` reads `control_plane_url` from `~/.config/ao/config.yml`, discovers OIDC endpoints from `GET /api/auth/mode`, authenticates via RFC 8628 Device Flow (or `--flow pkce`), and persists `0600` credentials (including `refresh_token`) to `~/.config/ao/credentials.json`. All subsequent `ao` commands automatically refresh expired tokens transparently.

### Step 3: (Optional) Connect Personal LLM Provider Custody

For interactive sessions using a user's own LLM provider subscription or key stored in OpenBao:

```bash
ao auth connect anthropic --credential-file ~/.secrets/anthropic.key
ao auth status
```

### Step 4: Start Always-On Local Telemetry Proxy

Run `ao telemetry-proxy` on loopback (`127.0.0.1:4318`) so **all** localhost harnesses emit OTLP traces, metrics, and logs into your control-plane observability backend without storing raw collector credentials on disk:

```bash
ao telemetry-proxy
```

See [Local Harness Integration & 3-Mode Workflow](local-harnesses.md) for systemd user service setup and per-harness configuration (`claude`, `codex`, `opencode`, `pi`, `agy`).

### Step 5: Verify Everything End-to-End (`ao doctor`)

```bash
ao doctor
# Machine-readable output for scripts and agents:
ao --json doctor
```

`ao doctor` verifies all seven layers in one command:
1. `control_plane` — `GET /api/auth/mode` reachability & OIDC config.
2. `identity` — `GET /api/me` verified principal, tenant ID, and RBAC roles.
3. `onboarding` — `GET /api/v1/onboarding/status` tenant readiness & catalog counts.
4. `telemetry_relay` — live probe to `POST /api/v1/telemetry/otlp/v1/traces` (`relayed=true`).
5. `local_telemetry_proxy` — `GET http://127.0.0.1:4318/healthz` queue/forward stats.
6. `remote_mcp` — live JSON-RPC `tools/list` against `POST /mcp/remote`.
7. `interactive_sessions` — `GET /api/v1/sessions` and `GET /api/v1/models`.

---

## 3. Agent Onboarding Runbook (Machine-Readable Contract)

Coding and operations agents automating onboarding MUST follow this deterministic sequence:

1. **Discover auth & verify identity:**
   ```bash
   ao --json login --status
   ao --json doctor --no-telemetry-probe
   ```
   If `identity` fails, stop and ask the human operator to run `ao --url <control-plane-url> login` (never fabricate tokens or bypass OIDC).
2. **Inspect current tenant state:**
   ```bash
   ao --json onboard status
   ```
3. **Apply declarative customer manifest (idempotent):**
   ```bash
   ao --json onboard bootstrap --file <manifest.yaml>
   ```
   Confirm `status.ready == true` and all expected `projects_count` / `repositories_count` match.
4. **Verify full operational path (auth + OTLP + MCP + sessions):**
   ```bash
   ao --json doctor --require-proxy
   ```
   Confirm top-level `ok == true` before starting autonomous workstreams or delegating tasks.

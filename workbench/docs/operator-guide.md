# Workbench SPA Operator & Developer Guide

The `workbench/` directory is the frontend-only Svelte 5 + TypeScript SPA
served by `ao-control` (`--role=control` or `--role=all`, default `:8793`).
There is no separate Python backend process, Huly dependency, or Sortie process:
`ao-control` serves both `/api/*` and the embedded SPA fallback at `/`.

## Architecture

- **Backend:** `ao-control` ([control-plane operator guide](../../control-plane/docs/operator-guide.md))
  provides authentication (`/api/auth/*`, `/api/me`, `/api/login`, `/api/logout`),
  project/story/goal/inbox/approval APIs backed by CNPG PostgreSQL (or SQLite in
  dev), live SSE updates, interactive sessions/ACP-over-WebSocket, and Hatchet
  dispatch.
- **Spec & DAG parsing:** `pkg/openspec` (`openspec-plan validate` / `graph`)
  validates optional Git-versioned OpenSpec plans (`plan.yaml`,
  `breakdown.yaml`, `goals.yaml`) in pure Go; `ao-control`'s in-process
  `PlanSyncer` (`-spec-store`, `-plan-sync-interval`) keeps the work ledger in
  sync.
- **Approvals & RBAC:** Human approvals and HITL gate decisions are authorized
  strictly by `ao-control` RBAC roles (`operator`, `planner`, `approver`) from
  the configured IdP (Authentik forward-auth, OIDC PKCE/JWKS, local dev
  password, or scoped Bearer token) with optional `-require-mfa`, recorded in
  the append-only Postgres audit log.
- **CLI companion:** Operators can perform the same workflows from the terminal
  using the pure-Go `ao` CLI (`control-plane/cmd/ao`: `ao login`, `ao inbox`,
  `ao goal`, `ao approve`, `ao reject`, `ao session`, `ao usage`, `ao attach`).

## Prerequisites

- Node.js (see `.nvmrc` at repository root) and `npm`.
- Go (to run `ao-control` locally when developing against a live API).

## Build, Test, and Type-Check

From the `workbench/` directory (or via `make -C workbench ...` from repo root):

```sh
make -C workbench lint       # svelte-check --tsconfig ./tsconfig.json --fail-on-warnings
make -C workbench test       # npx vitest run
make -C workbench frontend   # npm ci && npx vite build -> workbench/frontend/dist/
```

## Local Development Against `ao-control`

1. Build and start `ao-control` (default control listener `:8793`):

   ```sh
   make -C control-plane build
   ./control-plane/bin/ao-control \
     -role=control \
     -control-listen=127.0.0.1:8793 \
     -sqlite-path=/tmp/ao-dev.db \
     -local-auth-enable \
     -local-password-hash="<scrypt hash>" \
     -session-secret="$(openssl rand -hex 32)"
   ```

   See [control-plane/docs/operator-guide.md](../../control-plane/docs/operator-guide.md)
   for Authentik forward-auth, OIDC, Hatchet, `-spec-store`, and
   `-workclass-config` flags.

2. Start Vite in hot-reload mode pointing at `ao-control`:

   ```sh
   cd workbench/frontend
   npm ci
   WORKBENCH_BACKEND=http://127.0.0.1:8793 npm run dev
   ```

   `vite.config.ts` proxies `/api` requests to `WORKBENCH_BACKEND`.

## Production Embedding

`control-plane/images/ao-control.Dockerfile` runs the Vite production build in a
multi-stage container build and copies `workbench/frontend/dist/` into
`control-plane/internal/web_ui/dist/` before compiling the static `ao-control`
binary. No Node.js runtime ships in the final `ao-control` container image.

## Validating an OpenSpec Store Locally

Use the pure-Go `openspec-plan` CLI (also invoked by root `make specs`):

```sh
(cd pkg/openspec && GOWORK=off go run ./cmd/openspec-plan validate --store /path/to/store)
(cd pkg/openspec && GOWORK=off go run ./cmd/openspec-plan graph --store /path/to/store)
```

# Workbench UI

Frontend-only Svelte 5 + TypeScript single-page application (SPA) for viewing
project dependency graphs (DAGs), monitoring workers and runs, answering
escalations, and performing RBAC-authenticated story and HITL gate approvals.

The legacy Python `workbench` FastAPI backend and Python `planlib` package are
retired:

- The backend API, RBAC auth, CNPG PostgreSQL / SQLite work ledger, SSE event
  streams, and Hatchet dispatch live in `ao-control`
  ([`control-plane/`](../control-plane/README.md)).
- Pure-Go OpenSpec plan validation and DAG building live in
  [`pkg/openspec/`](../pkg/openspec/) (`openspec-plan validate` / `graph`).
- The compiled production bundle (`frontend/dist/`) is embedded directly into
  the `ao-control` binary (`control-plane/internal/web_ui`) during container
  builds (`control-plane/images/ao-control.Dockerfile`).

See the [operator guide](docs/operator-guide.md) for local development, Vite
proxying against `ao-control`, and building the embedded bundle.

## Develop

```sh
make test       # run Vitest unit tests (cd frontend && npx vitest run)
make lint       # run svelte-check with --fail-on-warnings
make frontend   # build frontend/dist/ via Vite
```

For hot-reload development against a running `ao-control` server on `:8793`:

```sh
cd frontend
npm ci
WORKBENCH_BACKEND=http://127.0.0.1:8793 npm run dev
```

## License

AGPL-3.0-or-later, as the rest of this repository. See [../LICENSE](../LICENSE).
`ao-control` serves `/api/about` with source link metadata rendered in the UI.

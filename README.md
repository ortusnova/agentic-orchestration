# Agentic Orchestration

A deployment-agnostic platform for running autonomous coding agents,
infrastructure stewards, and interactive sandbox sessions under one lean Go
control plane (`ao-control`), Hatchet durable orchestration, and a single
capability-advertising worker daemon (`worker-daemon`).

See [PRODUCT.md](PRODUCT.md) for the executive product overview, component and
domain glossary, the **12 Design Invariants**, and the **Agent & Architect
Review Checklist**.

## Quickstart

Boot the self-contained local multi-tenant split-role stack in `kind` (works
offline out of the box with local Dex OIDC SSO, PostgreSQL + `pgvector`,
OpenBao, Hatchet, `nono`, `ao-control`/`ao-egress`/`ao-acp`, `org-context`,
`worker-daemon`, `ao-sandbox`, `fake-llm`, and `fake-git` — zero cloud accounts
or API keys required):

**Prerequisites:** `go` (see `go.work`), `kind`, `kubectl`, `openssl`,
`python3`, and either **Docker** or **rootless Podman** (auto-detected).
16 GiB RAM recommended (8 GiB minimum headless with
`HATCHET_UI_REPLICAS=0 WARM_POOL_REPLICAS=1`).

```sh
git clone https://github.com/ortusnova/agentic-orchestration.git
cd agentic-orchestration

make dev-up      # build images + ao CLI, create kind cluster, bootstrap stack
make dev-status  # show pod status, *.localhost URLs, and seeded Dex personas
```

- **Web UI:** Open `http://ao.localhost:8793` and sign in via Dex (e.g.,
  `approver@example.local` / `dev-password`).
- **Operator CLI (`ao`):**
  ```sh
  export PATH="$PWD/control-plane/bin:$PATH"
  export AO_URL="http://ao.localhost:8793"
  ao login
  ao doctor
  ```
- **Use real LLM providers (optional):** Copy
  [deploy/kind/.env.local.example](deploy/kind/.env.local.example) to
  `deploy/kind/.env.local`, set your OpenAI- or Anthropic-compatible API key
  (injected strictly by `nono`, never mounted into sandboxes), and run
  `make dev-reload COMPONENT=config`.
- **Day-to-day commands:** `make dev-reload COMPONENT=<name>`,
  `make dev-logs COMPONENT=<name>`, `make dev-reset`, `make e2e`, and
  `make dev-down`.

See [deploy/kind/README.md](deploy/kind/README.md) for the full local stack
guide, [docs/local-harnesses.md](docs/local-harnesses.md) to connect local
coding harnesses (`claude`, `codex`, `opencode`, `pi`, `agy`) to AO sandboxes
and model providers, and [deploy/self-hosted/README.md](deploy/self-hosted/README.md)
for the single-box Compose kit.

## Architecture

- **One orchestrator:** Hatchet (all autonomous engineering stories, stewards,
  interactive leases, and warm-VM `ci-rehearsal` runs).
- **One lean Go control plane (`ao-control`):** Modular monolith supporting
  `--role=all` (single-box default) or zero-shared-memory split isolation
  (`--role=control` on `:8793`, `--role=egress` on `:7691`, `--role=acp` on
  `:7692`), with an embedded pruned Svelte SPA, CNPG PostgreSQL / SQLite ledger,
  IdP RBAC approvals, read-only MCP (`romcp`), event intake, Hatchet
  dispatcher, interactive sessions/WebSocket ACP, and LLM metering/gateway
  chained in front of unmodified upstream `nono`.
- **One unified worker binary (`worker-daemon`):** Runs across any worker
  inventory (bare-metal/VM `smolvm` hosts and in-cluster `k8s-sandbox` gVisor
  pools), advertising scalar Hatchet v1 capability labels (`pack_*`,
  `baseline_*`, GPU, PSI headroom) and executing both sandbox deliverables
  (`engineering`, `ci-rehearsal`, `ops`, `support`, `content`) and folded
  steward workflows (`-workflows` mode).
- **One pure-Go operator CLI (`ao`):** Authenticates via OIDC Device Flow /
  PKCE or tokens and drives goals, inbox, approvals, usage/quotas, interactive
  sessions, `acp-proxy`, and `mcp-serve`.

## Components

| Directory | What it is | Language |
|---|---|---|
| `control-plane/` | `ao-control` unified control plane (`--role=all\|control\|egress\|acp` and built-in `ao-control probe`), `ao` operator CLI, `nono` egress profile, and the 5 lean production Dockerfiles (`ao-control`, `ao-acp`, `ao-sandbox`, `worker-daemon`, `org-context`). | Go |
| `worker-daemon/` | Unified capability-advertising worker daemon (`cmd/worker-daemon`): connects to Hatchet, boots `smolvm` or `k8s-sandbox` sandboxes, runs Deliverable Adapters and `ci-rehearsal`, and hosts steward workflows. Linux and macOS. | Go |
| `pkg/workclass/` | Canonical pure-Go WorkClass policy library: unified `workclasses.json` schema, 10 embedded presets, fail-closed overlay loader, and case-insensitive union `mandatoryProtectedPaths` enforcement. | Go |
| `pkg/openspec/` | Pure-Go OpenSpec YAML/schema/markdown validator, DAG builder, and `openspec-plan` CLI (zero Node.js or SSH-walk crypto). | Go |
| `workbench/` | Frontend-only Svelte 5 + TypeScript SPA (`workbench/frontend/`), compiled and embedded directly into `ao-control` (`control-plane/internal/web_ui`). | TypeScript, Svelte |
| `acp-broker/` | Tiny static in-sandbox binary multiplexing an Agent Client Protocol (ACP) agent's stdio for autonomous drivers and human viewers/steering. | Go |
| `smol-builder/` | Build-time CLI turning a project's `smol-builder.toml` stack into reproducible `smolvm` `.smolmachine` packs. | Go |
| `org-context/` | Optional, pluggable MCP knowledge retrieval service (CNPG `pgvector` + full-text search) with zero core coupling. | Go |
| `deploy/` | Environment schema validator (`envfile/`), egress/nono policy tests (`workflow/`), `smolvm` pack builders, and the disposable `ENV=vm` rehearsal helper (`deploy/ci/warm-vm-rehearsal.sh`). | Go, Shell |
| `specs/` | Local OpenSpec store for component specifications. | Markdown |
| `docs/` | System-wide architecture index and telemetry contract. | Markdown |

See [docs/](docs/README.md) for how the parts fit and links to every operator guide.

## Sandbox Egress & Credentials

Sandboxes hold zero raw credentials:

- **Direct hosts** declared in a repository's `.sandbox/egress.yaml` (and harness
  defaults) are enforced fail-closed by `worker-daemon` via `smolvm`
  `--allow-host-pattern` and `--deny-cidr` rules.
- **Credentialed LLM and forge hosts** route through `ao-control --role=egress`
  (`:7691`), which enforces attempt-token introspection, LLM token/USD quotas,
  runaway circuit breakers, and OTLP metering before forwarding to unmodified
  upstream `nono` (`ghcr.io/nolabs-ai/nono`) for final-hop secret injection.

See [control-plane/docs/operator-guide.md](control-plane/docs/operator-guide.md)
and [worker-daemon/docs/operator-guide.md](worker-daemon/docs/operator-guide.md#the-machines-network).

## Develop

```sh
git clone https://github.com/ortusnova/agentic-orchestration.git
make test                      # run every component's and deploy kit's tests
make lint                      # linters, license checks, placeholder guard, and OpenSpec validation
make check-latest              # check Go dependencies and pinned nono against latest releases (network)
make dist                      # release archives for acp-broker, smol-builder, worker-daemon, ao, ao-control
make -C control-plane build    # build bin/ao-control and bin/ao for this host
make -C control-plane images   # build the 5 lean production images with podman
make -C control-plane live-test # run ao-control end-to-end integration tests
```

Verification also enforces architecture guardrails (for `agentic-orchestration`'s own codebase; `ao` itself remains AEL-agnostic for target repositories) and deployment-agnostic hygiene:

```sh
make ael-check          # ael check --strict + ael vet --fail-on all + diff-coverage ratchet
make ael-check-arch     # architect opt-in when editing .ael/ on a Stage 1 Architecture PR
make ael-hooks          # install local AEL git pre-commit hook
python3 .github/scripts/check-no-personal-hostnames.py
```

Requirements: Go (see `go.work`), Node.js/npm (for `workbench/frontend`),
`golangci-lint` and `shellcheck` (for `make lint`), the pinned `ortusnova/ael@ortusnova`
CLI (`ael`, for `make ael-check` / `make lint`), and rootless `podman` (for
`make -C control-plane images`).

## License

Everything in this repository is licensed under the GNU Affero General Public
License, version 3 or later (`AGPL-3.0-or-later`). See [LICENSE](LICENSE).

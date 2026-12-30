# Agentic Orchestration

A deployment-agnostic platform for running autonomous coding agents,
infrastructure stewards, and interactive sandbox sessions under one lean Go
control plane (`ao-control`), Hatchet durable orchestration, and a single
capability-advertising worker daemon (`worker-daemon`).

See [PRODUCT.md](PRODUCT.md) for the executive product overview, component and
domain glossary, the **12 Design Invariants**, and the **Agent & Architect
Review Checklist**.

## Quickstart

Boot the full local multi-tenant split-role stack (`ao-control`, `ao-egress`,
`ao-acp`, `nono`, OpenBao, Hatchet, PostgreSQL + `pgvector`, Dex OIDC,
`worker-daemon`, and `ao-sandbox`), configure your LLM providers, and run
sandboxed sessions from your coding harness.

**Prerequisites:** `go` (see `go.work`), `kind`, `kubectl`, `openssl`,
`python3`, and **Docker** or **rootless Podman** (auto-detected). 16 GiB RAM
recommended (8 GiB minimum with `HATCHET_UI_REPLICAS=0 WARM_POOL_REPLICAS=1`).

### 1. Start the local stack & onboard

```sh
git clone https://github.com/ortusnova/agentic-orchestration.git
cd agentic-orchestration

make dev-up
```

On first interactive run, `make dev-up` runs a short onboarding wizard that:
- detects installed local harnesses (pre-checking `pi`) and installs their AO
  integration,
- onboards your company/organization and first admin user (email, username, and
  bcrypt-hashed password for local Dex OIDC), writing `~/.config/ao/config.yml`,
- links `ao` into your `$PATH`, boots the stack, signs you in with `ao login`
  (Web UI at `http://ao.localhost:8793`), and launches `ao provider setup` +
  `ao doctor` + `ao session models`.

Subsequent `make dev-up` runs skip the wizard and bring up the `kind` stack
directly. Re-run setup anytime with `make dev-setup` (or pass
`DEV_NON_INTERACTIVE=1` for headless/CI runs).

**Dual config (keep an existing remote `~/.config/ao/config.yml`):** `make dev-up` / `make dev-setup` defaults to writing `~/.config/ao/config.dev.yml` (with its own `credentials.dev.json`) when `~/.config/ao/config.yml` points elsewhere. Target local dev in your shell with:

```sh
export AO_CONFIG=~/.config/ao/config.dev.yml
```

### 2. Configure LLM / ACP providers

Provider onboarding lives in the `ao` CLI and reads the live list of
implemented providers directly from `ao-control` (`GET /api/v1/providers/supported`
— currently **DeepInfra**, **Custom OpenAI-Compatible (Local or Remote)**, and
**Antigravity (`agy`)** per-user or tenant-shared subscriptions):

```sh
ao provider list     # show implemented providers advertised by ao-control
ao provider setup    # interactive provider & route onboarding (API keys, local URLs, or subscriptions)
ao session models    # confirm active providers & logical model aliases
```

### 3. Run sandboxed sessions from your harness (e.g., `pi`)

Harnesses run in one of two modes: **`ao`** (sandboxed — AO is the only way
the harness reaches models, workspace execution, and subagents via `ao mcp-serve`)
or **`direct`** (local execution with OTLP telemetry forwarded to AO).

- **Launch your harness in `ao` mode:** `make dev-up` / `make dev-setup`
  configures your selected harnesses (installing
  [acp-broker/examples/pi/ao-mode.ts](acp-broker/examples/pi/ao-mode.ts) to
  `~/.pi/agent/extensions/ao-mode.ts` for `pi`). Inside `pi`, use `/ao` to
  toggle between **`ao`** (sandboxed, restricting `/model` strictly to models
  advertised by `GET /api/v1/models` and blocking local tools) and **`direct`**
  mode, or launch directly from your shell:
  ```sh
  ao launch --mode ao -- pi                 # start pi in ao mode (/ao toggles live)
  ao launch --mode ao --model build         # attach directly to an AO sandbox (SSE)
  ao launch --mode ao --model build --acp   # stdio ACP <-> WS /api/v1/acp
  ```

Day-to-day commands: `make dev-reload COMPONENT=<name>`,
`make dev-logs COMPONENT=<name>`, `make dev-reset`, `make e2e`,
`make dev-down` (stop cluster), and `make dev-destroy` (delete cluster).

See [deploy/kind/README.md](deploy/kind/README.md) for local stack details,
[docs/local-harnesses.md](docs/local-harnesses.md) for wiring other local
harnesses (`claude`, `codex`, `opencode`, `agy`) and `ao telemetry-proxy`, and
[deploy/self-hosted/README.md](deploy/self-hosted/README.md) for single-box
Compose deployment.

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

# AGENTS.md

Instructions for coding agents working in `agentic-orchestration`.

## Repository Boundaries

Follow the canonical four-repository boundary contract in `ortus-nova-specs/BOUNDARIES.md` (openspec `factory-repo-boundaries`):

- **This repository owns:** The lean Go execution and security plane — `ao-control` (modular-monolith control plane with `--role=all|control|egress|acp`, RBAC/Postgres ledger, `romcp`, embedded Svelte UI, `/v1/events/intake`, `ci-rehearsal`, Hatchet dispatcher, interactive sessions/WS ACP, `/api/v1/tokens/*`, `/api/v1/bundles/*`, and egress gate + LLM metering/quota proxy chained in front of unmodified upstream `nono`), the `ao` Go operator CLI, the unified `worker-daemon` (execution + folded stewards + `ci-rehearsal`), shared pure-Go libraries (`pkg/workclass`, `pkg/openspec`), `acp-broker`, `smol-builder`, the frontend-only `workbench/` Svelte SPA, optional `org-context` MCP service, the 4 lean OCI image Dockerfiles (`control-plane/images/`), Postgres-backed runtime state, and the disposable `dev` kit (`deploy/environments/dev.yml`).
- **Out of scope here:** Cluster IaC / Talos / OpenWrt (`homelab`), private prod manifests / ESO / CNPG CRDs / `environments/{vm,metal}.yml` (`homelab-estate`), and cross-repo OpenSpec plans (`ortus-nova-specs`).
- **Do not fork `nolabs-ai/nono`:** Keep `ghcr.io/nolabs-ai/nono` unmodified behind `ao-control --role=egress` as the isolated secret-injection vault; implement LLM TLS-MITM metering, quotas, circuit-breakers, and OTLP telemetry in `control-plane/internal/egress/`.
- **Retired components (do not reintroduce):**
  - **Sortie (`sortie/`):** Retired and deleted; Hatchet is the single durable orchestrator.
  - **Python `workbench` backend & Python `planlib`:** Retired; `workbench/` is frontend-only (`workbench/frontend/`, embedded into `ao-control` via `control-plane/internal/web_ui`), and `pkg/openspec` + `pkg/workclass` are the canonical pure-Go libraries.
  - **Huly & SSH-walk Git decision custody:** Retired from production. User identity, RBAC roles (`operator`, `planner`, `approver`), workstreams, and append-only approval audit logs live in `ao-control` backed by the IdP and CNPG PostgreSQL, while code, `.ael/`, `pkg/workclass/`, and prod pins remain protected by Git forge branch rulesets and `CODEOWNERS`.
- **Cross-repo specs live in `ortus-nova-specs`:** Do not create competing cross-repo specs in `specs/openspec/changes/`.

## Verification

```bash
make test
make lint
make -C control-plane test
ael --no-daemon check --strict --depth
python3 .github/scripts/check-no-personal-hostnames.py
```

## Architecture Guardrails (AEL)

This repository enforces internal component/module boundaries, locked public signatures, locked security/safety verifiers, and rejected architectural alternatives using **AEL** (`.ael/`):

- **Before editing any file**, inspect its architectural contract: `ael --no-daemon contract <path>` (or `ael --no-daemon map` for the full subsystem map).
- **Before committing**, run `ael --no-daemon check --strict --depth` and `python3 .github/scripts/check-no-personal-hostnames.py`.
- **`.ael/` and `.ael/ael.lock` are architect-owned (read-only for routine PRs):** Never modify `.ael/`, weaken `forbids`, edit locked verifiers, or pass `--yes` to bypass `model/readonly-spec` unless the story explicitly requires an architect-reviewed `.ael/` update.
- **Enforced architectural invariants (see `.ael/system.k` `Decision`s):**
  - **One orchestrator:** Hatchet (`sortie/` is retired and deleted).
  - **One unified worker binary (`worker-daemon`):** Single-worker-per-host invariant across any deployment inventory (`cmd/steward-worker` is folded into `worker-daemon`, supporting both `-config` execution and `-workflows` steward modes; advertises scalar Hatchet v1 labels `pack_*`, `baseline_*`, GPU, and PSI headroom; never add standalone self-hosted GitHub Actions runners or hardcode hostnames).
  - **One lean Go control plane (`ao-control`) + `ao` CLI:** Unites control API, RBAC/Postgres ledger, `romcp`, `acp-gateway`, embedded Svelte UI, and pure `egress` (with `--role=all|control|egress|acp` isolation and built-in `ao-control probe`), backed by canonical pure-Go `pkg/workclass` (9 embedded presets + fail-closed case-insensitive union `mandatoryProtectedPaths`) and `pkg/openspec`.
  - **Optional edge services:** `org-context` (and any future chat channel adapters) stay cleanly decoupled with zero core dependency.
  - **Deployment-agnostic public repo:** Zero personal hostnames, private domains, or fixed machine inventories (`LEGACY_MAX_HITS = {}` enforced by `.github/scripts/check-no-personal-hostnames.py`).

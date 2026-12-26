# AGENTS.md

Instructions for coding agents working in `agentic-orchestration`.

## Product Constitution & Design Invariants

Read [`PRODUCT.md`](PRODUCT.md) before designing, implementing, or reviewing changes. It is the canonical product overview, component/domain glossary, and architectural constitution for `agentic-orchestration`.

- Every design doc, RFC, OpenSpec proposal, refactor, and pull request MUST uphold all **12 Design Invariants** in [`PRODUCT.md` §4](PRODUCT.md#4-major-design-invariants-architecture--review-constitution) and pass the **Agent & Architect Review Checklist** in [`PRODUCT.md` §5](PRODUCT.md#5-agent--architect-review-checklist).
- **Write-to-Effect / No Dead-End Control Tables:** Only mark a persisted control-plane catalog, routing, credential, quota, or policy entity (`provider_routes`, `user_provider_connections`, `workclasses`, `quotas`, `flows`, etc.) as complete when both the typed whole-program Go AST dead-end detector (`make arch-test`, `control-plane/internal/archtest/arch_test.go`) confirms a live non-CRUD runtime consumer **and** a behavioral two-tenant Godog feature scenario (`control-plane/features/*.feature`, `make features`) proves that mutating it through the Control API changes live execution (`cp_egress`, `acp_gateway`, `workstream`, `ForgeSync`, `worker-daemon`) and stays isolated across tenants (never CRUD-read-back-only checks; both architecture tests and feature specs are `CODEOWNERS`-gated and BLAKE3-pinned in `.ael/ael.pins`).
- **Injectable Core Services, In-Process Admin & Always Multi-Tenant:** Domain business logic belongs in DI-injectable core services (`control-plane/internal/api/service`, forbidding `net/http` and `api_http`) shared by thin HTTP controllers (`control-plane/internal/api/http`) and dedicated in-process server admin commands (`control-plane/internal/admin` for `ao-control install`, forbidding `net/http` and `api_http`). The platform is always multi-tenant (no `MultiTenant` mode toggle or `if !MultiTenant` static fallbacks); the sole immutable `is_platform_admin = TRUE` superadmin platform tenant is created pre-HTTP via `ao-control install` (never seeded in migrations); and the remote `ao` CLI reads defaults from `$XDG_CONFIG_HOME/ao/config.yml`.
- Both coding and review agents must check changes against those 12 invariants (framework-first extensibility, clean decoupled interfaces, DRY/injectable core services/single configuration plane, always multi-tenant & self-hostable neutrality, compute vs. domain separation, zero-credential sandboxes & Credential Proxy egress, separated Identity & Credential Provider, defense-in-depth multi-tenant isolation across persistence and dataplane, fail-closed policy & write-to-effect wiring & custody split, single durable orchestrator & capability placement, lean modular-monolith role isolation, and headless API-first / provider & tool agnosticism / correlated observability) before proposing or approving work.

## Repository Boundaries

Follow the canonical four-repository boundary contract in `ortus-nova-specs/BOUNDARIES.md` (openspec `factory-repo-boundaries`):

- **This repository owns:** The lean Go execution and security plane — `ao-control` (modular-monolith control plane with `--role=all|control|egress|acp`, RBAC/Postgres ledger, `romcp`, embedded Svelte UI, `/v1/events/intake`, `ci-rehearsal`, Hatchet dispatcher, interactive sessions/WS ACP, `/api/v1/tokens/*`, `/api/v1/bundles/*`, and egress gate + LLM metering/quota proxy chained in front of unmodified upstream `nono`), the `ao` Go operator CLI, the unified `worker-daemon` (execution + folded stewards + `ci-rehearsal`), shared pure-Go libraries (`pkg/workclass`, `pkg/openspec`), `acp-broker`, `smol-builder`, the frontend-only `workbench/` Svelte SPA, optional `org-context` MCP service, the 5 lean OCI image Dockerfiles (`control-plane/images/`), Postgres-backed runtime state, and the disposable `dev` kit (`deploy/environments/dev.yml`).
- **Out of scope here:** Cluster IaC / OS provisioning, private deployment/estate manifests (ESO, CNPG CRDs, production overlays), and cross-repo OpenSpec plans (`ortus-nova-specs`).
- **Do not fork `nolabs-ai/nono`:** Keep `ghcr.io/nolabs-ai/nono` unmodified behind `ao-control --role=egress` as the isolated secret-injection vault; implement LLM TLS-MITM metering, quotas, circuit-breakers, and OTLP telemetry in `control-plane/internal/egress/`.
- **Retired components (do not reintroduce):**
  - **Sortie (`sortie/`):** Retired and deleted; Hatchet is the single durable orchestrator.
  - **Python `workbench` backend & Python `planlib`:** Retired; `workbench/` is frontend-only (`workbench/frontend/`, embedded into `ao-control` via `control-plane/internal/web_ui`), and `pkg/openspec` + `pkg/workclass` are the canonical pure-Go libraries.
  - **Huly & SSH-walk Git decision custody:** Retired from production. User identity, RBAC roles (`operator`, `planner`, `approver`), workstreams, and append-only approval audit logs live in `ao-control` backed by the IdP and CNPG PostgreSQL, while code, `.ael/`, `pkg/workclass/`, and prod pins remain protected by Git forge branch rulesets and `CODEOWNERS`.
- **Cross-repo specs live in `ortus-nova-specs`:** Do not create competing cross-repo specs in `specs/openspec/changes/`.

## Verification

```bash
make test
make lint                          # includes make arch-test + make ael-check (set AEL_ALLOW_SPEC_EDIT=1 on Stage 1 .ael/ PRs)
make -C control-plane test
make ael-check                     # ael check --strict + ael vet --fail-on all + diff-coverage ratchet
make arch-test                     # Typed Go AST architecture tests (dead-end resources, boundaries, HTTP route auth)
make features                      # Godog executable behavioral specs against real control-plane + ao CLI
python3 .github/scripts/check-no-personal-hostnames.py
```

## Architecture Guardrails (AEL)

This repository enforces internal component/module boundaries, pinned public signatures, pinned security/safety verifiers, tracked non-AST assets (`[ael] track_assets`), and rejected architectural alternatives using **`ortusnova/ael@ortusnova`** (`.ael/` and `.ael/ael.pins`; see `.github/workflows/architecture.yml` for the pinned release version and SHA256).

> **Strict boundary:** AEL guards developing **`agentic-orchestration` itself**. The `ao` platform (`pkg/workclass`, `worker-daemon`, `ao-control`, `ao` CLI, and `worker-daemon.Dockerfile`) MUST remain 100% generic and AEL-agnostic — never add `ael` binaries, `.ael/kcl.mod` checks, or AEL-specific parsing to `ao` runtime code.

- **Two-speed workflow:**
  - **Routine PRs (no `.ael/` changes):** Run `make ael-check` (executes `ael --no-daemon check --strict --base "$base"` **without** `--allow-spec-edit`, `ael --no-daemon vet --git-window 0 --limit 0 --fail-on all`, and `check-ael-diff-coverage.py --include-worktree`). Never modify `.ael/`, weaken `forbids`, edit pinned verifiers, or pass `--allow-spec-edit` on routine work.
  - **Stage 1 Architecture PRs (`.ael/` or `.ael/ael.pins` changes):** Architect-owned and `CODEOWNERS`-gated. Update `.ael/`, run `ael --no-daemon pin` when intentionally updating pinned signatures/verifiers, verify with `make ael-check-arch` (or `AEL_ALLOW_SPEC_EDIT=1 make lint`), and check `ael --no-daemon diff --base origin/main --fail-on-breaking`. Intentional structural weakenings require both `CODEOWNERS` review and a human maintainer applying the `arch-approved` PR label.
- **Before editing any file**, inspect its architectural contract: `ael --no-daemon contract <path>` (or `ael --no-daemon map` for the full subsystem map). Optionally install the local pre-commit hook via `make ael-hooks`.
- **Enforced architectural invariants (see `.ael/system.k` `Decision`s):**
  - **One orchestrator:** Hatchet (`sortie/` is retired and deleted).
  - **One unified worker binary (`worker-daemon`):** Single-worker-per-host invariant across any deployment inventory (`cmd/steward-worker` is folded into `worker-daemon`, supporting both `-config` execution and `-workflows` steward modes; advertises scalar Hatchet v1 labels `pack_*`, `baseline_*`, GPU, and PSI headroom; never add standalone self-hosted GitHub Actions runners or hardcode hostnames).
  - **One lean Go control plane (`ao-control`) + `ao` CLI:** Unites control API, RBAC/Postgres ledger, `romcp`, `acp-gateway`, embedded Svelte UI, and pure `egress` (with `--role=all|control|egress|acp` isolation and built-in `ao-control probe`), backed by canonical pure-Go `pkg/workclass` (10 embedded presets + fail-closed case-insensitive union `mandatoryProtectedPaths`) and `pkg/openspec`.
  - **Optional edge services:** `org-context` (and any future chat channel adapters) stay cleanly decoupled with zero core dependency.
  - **Deployment-agnostic public repo:** Zero personal hostnames, private domains, or fixed machine inventories (`LEGACY_MAX_HITS = {}` enforced by `.github/scripts/check-no-personal-hostnames.py`).

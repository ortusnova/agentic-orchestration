# AGENTS.md

Instructions for coding agents working in `agentic-orchestration`.

## Product Constitution & Design Invariants

Read [`PRODUCT.md`](PRODUCT.md) before designing, implementing, or reviewing changes. It is the canonical product overview, component/domain glossary, and architectural constitution for `agentic-orchestration`.

- Every design doc, RFC, OpenSpec proposal, refactor, and pull request MUST uphold all **13 Design Invariants** in [`PRODUCT.md` §4](PRODUCT.md#4-major-design-invariants-architecture--review-constitution) and pass the **Agent & Architect Review Checklist** in [`PRODUCT.md` §5](PRODUCT.md#5-agent--architect-review-checklist).
- **Write-to-Effect / No Dead-End Control Tables:** Only mark a persisted control-plane catalog, routing, credential, quota, or policy entity (`provider_routes`, `user_provider_connections`, `workclasses`, `quotas`, `flows`, etc.) as complete when both the typed whole-program Go AST dead-end detector (`make arch-test`, `control-plane/internal/archtest/arch_test.go`) confirms a live non-CRUD runtime consumer **and** a behavioral two-tenant Godog feature scenario (`control-plane/features/*.feature`, `make features`) proves that mutating it through the Control API changes live execution (`cp_egress`, `acp_gateway`, `workstream`, `ForgeSync`, `worker-daemon`) and stays isolated across tenants (never CRUD-read-back-only checks; both architecture tests and feature specs are `CODEOWNERS`-gated and BLAKE3-pinned in `.ael/ael.pins`).
- **Injectable Core Services, In-Process Admin & Always Multi-Tenant:** Domain business logic belongs in DI-injectable core services (`control-plane/internal/api/service`, forbidding `net/http` and `api_http`) shared by thin HTTP controllers (`control-plane/internal/api/http`) and dedicated in-process server admin commands (`control-plane/internal/admin` for `ao-control install`, forbidding `net/http` and `api_http`). The platform is always multi-tenant (no `MultiTenant` mode toggle or `if !MultiTenant` static fallbacks); the sole immutable `is_platform_admin = TRUE` superadmin platform tenant is created pre-HTTP via `ao-control install` (never seeded in migrations); and the remote `ao` CLI reads defaults from `$XDG_CONFIG_HOME/ao/config.yml`.
- Both coding and review agents must check changes against those 13 invariants (framework-first extensibility, clean decoupled interfaces, DRY/injectable core services/single configuration plane, always multi-tenant & self-hostable neutrality, compute vs. domain separation, zero-credential sandboxes & Credential Proxy egress, separated Identity & Credential Provider, defense-in-depth multi-tenant isolation across persistence and dataplane, fail-closed policy & write-to-effect wiring & custody split, single durable orchestrator & capability placement, lean modular-monolith role isolation, headless API-first / provider & tool agnosticism / correlated observability, and unified supply-chain pinning & fast parallel verification) before proposing or approving work.
- **Adversarial Review Counterpart:** Reviewing agents MUST execute the rubric in [`docs/REVIEW_BASELINE.md`](docs/REVIEW_BASELINE.md) (`CODEOWNERS`-protected) and inspect `make review-metrics` in addition to CI checks.
- **Canonical Go Architecture Conventions:** Read [`docs/go-architecture-conventions.md`](docs/go-architecture-conventions.md) for why we use shared pure-stdlib `domain` entities with enforced `Validate() error`, hand-written UoW `Store` (no `sqlc`), explicit parameter DI (no `wire`/`fx`), and `tools/archlint` (`go/analysis` + `-fix`).

## Coding Agent Golden Paths

Never invent a parallel pattern when one of these canonical paths applies:

| Task | Golden Path (Do This) | Never Do This |
|---|---|---|
| **New feature or HTTP endpoint** | Put domain logic and persistence orchestration in `control-plane/internal/api/service` (DI-injectable, zero `net/http`, zero `api_http`). Expose a thin controller in `control-plane/internal/api/http` wrapped in verified auth + CSRF middleware (`Authenticator.Protect(...)` / typed tenant router), bounded JSON decoding returning `413` on overflow, and the single domain error mapper. Put pre-HTTP server admin commands in `control-plane/internal/admin` calling `api/service` directly. | Direct `store.Read`/`store.WithTx` or business rules in `api/http`; unauthenticated or CSRF-exempt mutating cookie routes; returning raw `err.Error()` on HTTP `500`; importing `net/http` from `api/service` or `internal/admin`. |
| **Outbound HTTP call** | Use `pkg/httpx.NewOutboundClient` (post-DNS `DialContext` IP filtering blocking loopback/RFC1918/link-local/metadata unless explicitly allowlisted, explicit `CheckRedirect` policy, TLS `MinVersion >= 1.2`, and explicit timeouts) and `pkg/httpx.NewServer` (mandatory `ReadHeaderTimeout`, `IdleTimeout`, `MaxHeaderBytes`). | `http.DefaultClient`, `http.DefaultTransport`, `http.Get`/`http.Post`, bare `&http.Client{}`, `&http.Server{}` without `ReadHeaderTimeout`, IP-literal-only SSRF checks vulnerable to DNS rebinding, or default redirect following on credentialed requests. |
| **Secrets, tokens, API keys, passwords** | Store in `pkg/secret.Secret` (self-redacting `slog.LogValuer`/`Stringer`/`Marshaler` with explicit `.Expose()`) and scrub upstream errors through `pkg/secret.Redactor`. Keep raw credentials strictly behind Control Plane Egress → unmodified `nono`. | Bare `string` credential fields, logging raw tokens/headers/upstream error bodies, or passing raw secrets into Workers or Sandboxes. |
| **New domain entity** | Add a single canonical struct in `control-plane/internal/api/domain` (stdlib-only, typed IDs) implementing a fail-closed `Validate() error` method (`make arch-lint` flags missing `Validate()` and can stub it via `-fix`). Only add a separate wire struct in `api/http` when the HTTP shape intentionally differs. | Duplicating every entity into 3× DB/domain/wire DTOs, adding `sqlc`/`wire`/`genregistry` codegen, or importing non-stdlib packages in `api/domain`. |
| **New DB table or SQL migration** | Add paired Postgres + SQLite migrations with `tenant_id NOT NULL`, composite `(tenant_id, ...)` PK/FKs, `ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` (verified under a `NOSUPERUSER NOBYPASSRLS` role), and `BEFORE UPDATE`/`BEFORE DELETE`/`BEFORE TRUNCATE` triggers for append-only tables. Wire a live non-CRUD runtime consumer and a two-tenant Godog scenario (`control-plane/features/*.feature`) proving Write-to-Effect. | Dead-end CRUD tables with no runtime consumer, missing RLS or `BEFORE TRUNCATE`, `SECURITY DEFINER` cross-tenant existence oracles, or CRUD-read-back-only "proofs". |
| **Multi-tenant caches, locks, breakers & config** | Key every map, cache, pool, semaphore, OAuth/SigV4 cache, and circuit breaker by `tenantID` (plus `principal` for `personal` scope). Release mutexes before DB/network I/O. Keep one always-multi-tenant DB-backed config path. | `MultiTenant`/`RequireTenant`/`DefaultTenantID` toggles, `if !MultiTenant` fallbacks, global cross-tenant breakers/semaphores, or holding a global mutex across tenant network I/O. |
| **Operational thresholds, cutoffs & limits** | Expose every operational size cap, timeout, routing cutoff, or capacity limit through declarative config (`config.yml`, server flags/env vars, or tenant policy) with a named `Default*` constant used **only** as the config/flag fallback default. Advertise shared client/server limits from the server as the single source of truth. | Hardcoding unconfigurable magic cutoffs/limits, passing `DefaultMax*` constants directly into runtime function calls instead of wiring config, or silently duplicating limits across client and server. |
| **Third-party images, binaries & tool versions** | Declare every third-party OCI image (`image`, `tag`, `sha256` digest), downloaded binary (`version`, per-arch `sha256`/`sha512`), toolchain, and CI tool **once** in root [`versions.yaml`](versions.yaml) (managed by [`renovate.json`](renovate.json)), propagate via `make deps-sync`, and verify via `make deps-check`. Read pins from shell scripts with `python3 .github/scripts/deps.py get/install`. | Creating per-tool `*-version.sh` scripts, using floating container tags (`:latest`, `:pg17`), hand-duplicating versions/digests across Dockerfiles/manifests/workflows, or adding bespoke `curl`/`sed` freshness checkers. |
| **Async / background goroutines** | Bind every goroutine to a parent shutdown `context.Context`, track it with `errgroup.Group` or `sync.WaitGroup`, and include panic recovery and bounded drain on shutdown. | Untracked `go func()` inside HTTP handlers, `context.WithoutCancel`, or unbounded lock/map growth without eviction. |
| **Lint & test hygiene** | Fix root causes cleanly. If a `//nolint` is genuinely unavoidable, specify the exact linter and rule ID (e.g., `//nolint:gosec // G204: ...`) with a concise justification. | Blanket `//nolint`, `_ =` swallowing meaningful errors, weakening `.golangci.yml`/`arch_test.go`, or un-gated `t.Skip` hiding missing DB/integration tests. |

## Repository Boundaries

Follow the canonical four-repository boundary contract in `ortus-nova-specs/BOUNDARIES.md` (openspec `factory-repo-boundaries`):

- **This repository owns:** The lean Go execution and security plane — `ao-control` (modular-monolith control plane with `--role=all|control|egress|acp`, RBAC/Postgres ledger, `romcp`, embedded Svelte UI, `/v1/events/intake`, `ci-rehearsal`, Hatchet dispatcher, interactive sessions/WS ACP, `/api/v1/tokens/*`, `/api/v1/bundles/*`, and egress gate + LLM metering/quota proxy chained in front of unmodified upstream `nono`), the `ao` Go operator CLI, the unified `worker-daemon` (execution + folded stewards + `ci-rehearsal`), shared pure-Go libraries (`pkg/workclass`, `pkg/openspec`), `acp-broker`, `smol-builder`, the frontend-only `workbench/` Svelte SPA, optional `org-context` MCP service, the 5 lean OCI image Dockerfiles (`control-plane/images/`), Postgres-backed runtime state, and the disposable `dev` kit (`deploy/environments/dev.yml`).
- **Out of scope here:** Cluster IaC / OS provisioning, private deployment/estate manifests (ESO, CNPG CRDs, production overlays), and cross-repo OpenSpec plans (`ortus-nova-specs`).
- **Do not fork `nolabs-ai/nono`:** Keep `ghcr.io/nolabs-ai/nono` unmodified behind `ao-control --role=egress` as the isolated secret-injection vault; implement LLM TLS-MITM metering, quotas, circuit-breakers, and OTLP telemetry in `control-plane/internal/egress/`.
- **Retired components (do not reintroduce):**
  - **Retired legacy orchestrator:** Retired and deleted; Hatchet is the single durable orchestrator.
  - **Python `workbench` backend & Python `planlib`:** Retired; `workbench/` is frontend-only (`workbench/frontend/`, embedded into `ao-control` via `control-plane/internal/web_ui`), and `pkg/openspec` + `pkg/workclass` are the canonical pure-Go libraries.
  - **Huly & SSH-walk Git decision custody:** Retired from production. User identity, RBAC roles (`operator`, `planner`, `approver`), workstreams, and append-only approval audit logs live in `ao-control` backed by the IdP and CNPG PostgreSQL, while code, `.ael/`, `pkg/workclass/`, and prod pins remain protected by Git forge branch rulesets and `CODEOWNERS`.
- **Cross-repo specs live in `ortus-nova-specs`:** Do not create competing cross-repo specs in `specs/openspec/changes/`.

## Verification

```bash
make test
make lint                          # includes make deps-check + make arch-lint + make arch-test + make ael-check (set AEL_ALLOW_SPEC_EDIT=1 on Stage 1 .ael/ PRs)
make deps-check                    # fail-closed verification that all Dockerfiles, manifests, workflows & scripts match /versions.yaml
make deps-sync                     # deterministically sync all third-party pins from /versions.yaml into every consumer file
make -C control-plane test
make ael-check                     # ael check --strict + ael vet --fail-on all + diff-coverage ratchet (fails closed without git base)
make arch-lint                     # Cross-module go/analysis analyzers with golden-path diagnostics & -fix support (tools/archlint)
make arch-test                     # Typed Go AST architecture tests (dead-end resources, boundaries, HTTP route auth)
make features                      # Godog executable behavioral specs against real control-plane + ao CLI
make review-metrics                # Deterministic JSON guardrail & anti-bypass scorecard for reviewing agents
python3 .github/scripts/check-no-personal-hostnames.py
actionlint                         # Validate all .github/workflows/*.yml files
```

### Mandatory Local PostgreSQL & FORCE RLS Verification (`AO_REQUIRE_POSTGRES_TESTS=1`)

Never treat a skipped Postgres test as green. Whenever you touch `control-plane/internal/api/store/`, migrations, RLS policies, `org-context/`, or tenant isolation, run tests against a real PostgreSQL instance under a `NOSUPERUSER NOBYPASSRLS` role with `AO_REQUIRE_POSTGRES_TESTS=1` (so any skip fails closed):

```bash
# Example ephemeral local PostgreSQL instance (zero host state left behind)
PGDATA="$(mktemp -d)"
trap 'pg_ctl -D "$PGDATA" -m immediate stop >/dev/null 2>&1 || true; rm -rf "$PGDATA"' EXIT
initdb -D "$PGDATA" -U postgres --auth=trust >/dev/null
pg_ctl -D "$PGDATA" -o "-k $PGDATA -h 127.0.0.1 -p 55432" -l "$PGDATA/pg.log" start
psql "postgres://postgres@127.0.0.1:55432/postgres?sslmode=disable" -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE ao_app LOGIN PASSWORD 'ao_test_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
CREATE DATABASE ao_control OWNER ao_app;
SQL
psql "postgres://postgres@127.0.0.1:55432/ao_control?sslmode=disable" -v ON_ERROR_STOP=1 \
  -c "GRANT ALL ON SCHEMA public TO ao_app;"

AO_REQUIRE_POSTGRES_TESTS=1 \
AO_TEST_POSTGRES_URL="postgres://ao_app:ao_test_pass@127.0.0.1:55432/ao_control?sslmode=disable" \
AO_TEST_POSTGRES_ADMIN_URL="postgres://postgres@127.0.0.1:55432/postgres?sslmode=disable" \
  go -C control-plane test -race -count=1 ./internal/api/store/...
```

## Architecture Guardrails (AEL)

This repository enforces internal component/module boundaries, pinned public signatures, pinned security/safety verifiers, tracked non-AST assets (`[ael] track_assets`), and rejected architectural alternatives using **`ortusnova/ael@ortusnova`** (`.ael/` and `.ael/ael.pins`; see `.github/workflows/architecture.yml` for the pinned release version and SHA256).

> **Strict boundary:** AEL guards developing **`agentic-orchestration` itself**. The `ao` platform (`pkg/workclass`, `worker-daemon`, `ao-control`, `ao` CLI, and `worker-daemon.Dockerfile`) MUST remain 100% generic and AEL-agnostic — never add `ael` binaries, `.ael/kcl.mod` checks, or AEL-specific parsing to `ao` runtime code.

- **Two-speed workflow:**
  - **Routine PRs (no `.ael/` changes):** Run `make ael-check` (executes `ael --no-daemon check --strict --base "$base"` **without** `--allow-spec-edit`, `ael --no-daemon vet --git-window 0 --limit 0 --fail-on all`, and `check-ael-diff-coverage.py --include-worktree`). Never modify `.ael/`, weaken `forbids`, edit pinned verifiers, or pass `--allow-spec-edit` on routine work.
  - **Stage 1 Architecture PRs (`.ael/` or `.ael/ael.pins` changes):** Architect-owned and `CODEOWNERS`-gated. Update `.ael/`, run `ael --no-daemon pin` when intentionally updating pinned signatures/verifiers, verify with `make ael-check-arch` (or `AEL_ALLOW_SPEC_EDIT=1 make lint`), and check `ael --no-daemon diff --base origin/main --fail-on-breaking`. Intentional structural weakenings require both `CODEOWNERS` review and a human maintainer applying the `arch-approved` PR label.
- **Before editing any file**, inspect its architectural contract: `ael --no-daemon contract <path>` (or `ael --no-daemon map` for the full subsystem map). Optionally install the local pre-commit hook via `make ael-hooks`.
- **Enforced architectural invariants (see `.ael/system.k` `Decision`s):**
  - **One orchestrator:** Hatchet (the legacy orchestrator is retired and deleted).
  - **One unified worker binary (`worker-daemon`):** Single-worker-per-host invariant across any deployment inventory (`cmd/steward-worker` is folded into `worker-daemon`, supporting both `-config` execution and `-workflows` steward modes; advertises scalar Hatchet v1 labels `pack_*`, `baseline_*`, GPU, and PSI headroom; never add standalone self-hosted GitHub Actions runners or hardcode hostnames).
  - **One lean Go control plane (`ao-control`) + `ao` CLI:** Unites control API, RBAC/Postgres ledger, `romcp`, `acp-gateway`, embedded Svelte UI, and pure `egress` (with `--role=all|control|egress|acp` isolation and built-in `ao-control probe`), backed by canonical pure-Go `pkg/workclass` (10 embedded presets + fail-closed case-insensitive union `mandatoryProtectedPaths`) and `pkg/openspec`.
  - **Optional edge services:** `org-context` (and any future chat channel adapters) stay cleanly decoupled with zero core dependency.
  - **Deployment-agnostic public repo:** Zero personal hostnames, private domains, or fixed machine inventories (`LEGACY_MAX_HITS = {}` enforced by `.github/scripts/check-no-personal-hostnames.py`).

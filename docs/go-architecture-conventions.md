# Go Architecture Conventions & Programmatic Enforcement

> **Status:** `CODEOWNERS`-protected engineering convention guide (paired with [`PRODUCT.md`](../PRODUCT.md), [`AGENTS.md`](../AGENTS.md), and [`docs/REVIEW_BASELINE.md`](REVIEW_BASELINE.md)).
> **Audience:** Coding agents implementing features and reviewing agents auditing pull requests across all Go modules in `agentic-orchestration`.

## Why This Document Exists

Generic Go architecture blueprints often prescribe heavyweight code generation (`genregistry`, `google/wire`, `sqlc`, `oapi-codegen`) and three separate struct hierarchies (DB row struct, canonical domain struct, wire DTO) per entity. **That is not what `agentic-orchestration` wants.**

Instead, we deliberately combine **idiomatic, zero-codegen Go** with **four layers of mechanical, fail-closed enforcement** that give coding agents immediate, actionable `file:line` feedback (including `-fix` stubs) and give reviewing agents deterministic metrics tied to the [12 Design Invariants](../PRODUCT.md#4-major-design-invariants-architecture--review-constitution).

---

## 1. Canonical Domain Representation (No `genregistry`, No 3× DTO Duplication)

- **One canonical pure-stdlib domain package (`control-plane/internal/api/domain`):**
  - Strictly stdlib-only (`depguard` `list-mode: strict` allowing only `$gostd`, plus AEL `forbids` blocking `database/sql`, SQL drivers, `net/http`, `api/http`, and runtime modules).
  - Domain entities live once in `internal/api/domain` (with typed entity IDs like `TenantID`, `WorkstreamID`, `SessionID`, `StoryID`, `FlowID`, `RouteID`, and JSON tags where serialized) instead of duplicating every struct across DB rows, domain models, and wire DTOs.
  - **Exception — explicit transport request/response shapes:** Only define dedicated structs in `internal/api/http` when the HTTP wire contract intentionally differs from the canonical entity (e.g., partial PATCH payloads, paginated list envelopes, or redacted/projected views). Never leak raw DB driver types or unredacted secrets into domain or wire structs.
- **Unforgeable security primitives via Go's type system:**
  - `domain.Principal` carries an unexported `verified` seal so raw struct literals fail closed (`IsAuthenticated() == false`). Test builders live strictly in `control-plane/internal/authtest`, forbidden from production code by `depguard` and `archtest`.
  - Credentials live in `pkg/secret.Secret` (self-redacting `slog.LogValuer` / `Stringer` / `Marshaler` with explicit `.Expose()`).
- **Enforced `Validate() error` contract (replaces `genregistry` + `Canonical`):**
  - Every persisted canonical domain entity in `internal/api/domain` implements a fail-closed `Validate(...) error` method.
  - Rather than maintaining a `go:generate` registry file, the `domainvalidate` `go/analysis` analyzer in `tools/archlint` checks exported domain entities directly at lint/test time and provides a **`-fix` `SuggestedFix`** that appends a fail-closed `Validate() error` method stub on any new entity that forgets it.

---

## 2. Persistence & Edge Representations (Unit-of-Work `Store`, Not `sqlc` / `oapi-codegen`)

- **Why not `sqlc`:** `ao-control` supports both **PostgreSQL (`FORCE ROW LEVEL SECURITY`)** for production/CI and **pure-Go SQLite** for zero-infra local testing, alongside dynamic query filters and transaction-local RLS session binding (`SET LOCAL app.tenant_id`). Hand-written per-entity repositories behind a Unit-of-Work `Store` keep dual-dialect parity clean without generated-code drift.
- **Mechanical guarantees instead of codegen:**
  - **Narrow `DBTX` contract:** Repositories in `internal/api/store/tenant` and `internal/api/store/system` accept only a 3-method `DBTX` (`ExecContext`, `QueryContext`, `QueryRowContext`) and are forbidden from opening connections or managing transactions (`Begin`/`Commit`/`Rollback`), enforced by `depguard` + `TestArch_PersistenceAndTransportBoundaries`.
  - **Unexported `TenantID` inside UoW:** Callers enter `Store.Read(ctx, tenantID, fn)` or `Store.WithTx(ctx, tenantID, fn)`, which binds Postgres transaction-local `app.tenant_id` and hands `fn` tenant-scoped repositories.
  - **Dynamic schema & RLS proof:** `TestPostgresRLSAll24TenantTablesAndImmutability` queries `pg_tables`, `pg_policies`, and `pg_triggers` dynamically under a `NOSUPERUSER NOBYPASSRLS` role (`AO_REQUIRE_POSTGRES_TESTS=1`), so adding any new migration without `tenant_id NOT NULL`, `FORCE ROW LEVEL SECURITY`, or `BEFORE TRUNCATE` (for append-only tables) fails closed automatically.
  - **Write-to-Effect proof:** `TestArch_WriteToEffectNoDeadEndCatalogResources` (typed whole-program call-graph audit) + two-tenant Godog behavioral scenarios (`control-plane/features/*.feature`) prove every persisted `/api/v1/*` resource is consumed by live runtime execution, not just CRUD read-back.
- **Why not `oapi-codegen`:** HTTP handlers stay thin behind `TypedRouter` (`HandleTenant` / `HandlePublic`), `pkg/httpx.DecodeJSON` (`413` on overflow), and one canonical domain error mapper — all structurally audited by `archtest` and `tools/archlint`.

---

## 3. Dependency Injection (Explicit Parameter Constructors, Not `google/wire` or `fx`)

- **Constructor parameters are the DI contract:**
  - Core domain services in `control-plane/internal/api/service` take required dependencies as explicit constructor parameters (`NewCatalogService(st, baseCatalog)`, `NewOnboardingService(st, sys, baseCatalog, tenants)`). Adding a required dependency immediately fails compilation at every call site in `cmd/ao-control` and `internal/admin`.
  - Use a typed `*Config` struct only for constructors with many optional collaborators/knobs (such as `NewInteractiveSessionService(cfg)`), and validate required fields fail-closed.
- **Single explicit composition root:** `control-plane/cmd/ao-control/` (`control_*.go`, `adapters_*.go`) wires services, stores, routers, and background lifecycles explicitly in plain Go — zero reflection-based runtime DI (`fx`/`dig`) and zero generated DI graphs (`wire`).
- **Transport & admin isolation:** Both `internal/api/service` and `internal/admin` (`ao-control install`) are mechanically barred from importing `net/http` or `internal/api/http` by `depguard`, AEL, and `archtest`.

---

## 4. Four-Layer Programmatic Enforcement Stack

Every guardrail is placed at the layer that gives coding agents the fastest, clearest signal and prevents bypasses:

| Layer | Tooling | Scope | What It Gives Agents |
|---|---|---|---|
| **1. Per-package coaching + `-fix`** | **`tools/archlint`** (`go/analysis` + `multichecker`, `make arch-lint`) | **All 14 Go modules** | Instant `file:line` diagnostics naming the exact `PRODUCT.md` invariant & golden path, plus machine-applicable `-fix` edits and `-json` output. Tested with `analysistest` negative & golden-fix fixtures. |
| **2. Standardized linter baseline** | **`golangci-lint` v2** + `check-golangci-parity.py` (`make lint`) | **All 14 Go modules** | `depguard` layer walls (including `$gostd`-only `api/domain` and `pkg/{httpx,secret,workclass}`), `forbidigo` (`http.DefaultClient`, `http.Get`/`Post`/`ListenAndServe`), `nolintlint`, `contextcheck`, `spancheck`, `rowserrcheck`, `sqlclosecheck`, `exhaustive`, `gosec`, `sloglint`. |
| **3. Whole-program semantic AST & behavioral specs** | **`control-plane/internal/archtest`** (`make arch-test`) + **Godog** (`make features`) + **Postgres RLS** | Control plane & DB | Cross-package call-graph Write-to-Effect verification, `TypedRouter` auth/CSRF coverage, sealed `Principal` audit, zero-legacy ratchets, and real PostgreSQL `FORCE RLS` + two-tenant behavioral tests. |
| **4. Architectural model & pins** | **AEL** (`.ael/` + `.ael/ael.pins`, `make ael-check`) | Whole repo | Declarative component/module dependency graph (`forbids`), BLAKE3-pinned verifiers/signatures, asset ownership, and breaking-change review gates. |

### `tools/archlint` Analyzer Catalog

Run `make arch-lint` (or `go -C tools/archlint run ./cmd/archlint -fix ./...` inside any module):

| Analyzer | Enforces (`PRODUCT.md`) | What It Catches | Auto-fix (`-fix`) |
|---|---|---|---|
| `outboundhttp` | Invariant #6, #8 | Zero-value `&http.Client{}` (missing `Timeout`/`Transport`) and `&http.Server{}` missing `ReadHeaderTimeout` outside `pkg/httpx` and tests. | Adds `ReadHeaderTimeout: 10 * time.Second` on unhardened `&http.Server{}`. |
| `httperrleak` | Invariant #6, #12 | `http.Error` / `writeError` calls in `api/http` passing raw `err.Error()` on `5xx` status codes. | Diagnostic pointing to canonical domain error mapper. |
| `handlergoroutine` | Invariant #11 | Untracked `go func()` spawned directly inside `(http.ResponseWriter, *http.Request)` HTTP handlers. | Diagnostic pointing to lifecycle `errgroup.Group` / `sync.WaitGroup`. |
| `ungatedskip` | Invariant #8 | `t.Skip` / `t.Skipf` / `t.SkipNow` inside Postgres/RLS test functions that do not fail closed on `AO_REQUIRE_POSTGRES_TESTS`. | Diagnostic pointing to fail-closed `AO_REQUIRE_POSTGRES_TESTS=1` pattern. |
| `domainvalidate` | Invariant #3, #9 | Exported persisted domain entities in `control-plane/internal/api/domain` missing a `Validate(...) error` method. | Appends a fail-closed `Validate() error` method stub. |
| `noaelinruntime` | Invariant #12 | Runtime Go code in `ao` binaries/libraries executing `"ael"` or inspecting `.ael/kcl.mod` / `.ael/ael.pins` (zero AEL runtime coupling). | Diagnostic citing `ao_runtime_tool_agnostic`. |

---

## 5. Quantitative Metrics for Reviewing Agents (`make review-metrics`)

Reviewing agents MUST run `make review-metrics` (`.github/scripts/review-metrics.py`) as part of [`docs/REVIEW_BASELINE.md`](REVIEW_BASELINE.md). It emits a deterministic JSON report (or `--markdown` summary) combining:

- **`archlint` findings by rule** across all workspace Go modules (`archlint -json`, must be `0`).
- **Diff anti-bypass counters** against the base branch (`new_nolint`, `new_blank_error_discards`, `new_t_skip`, `new_unbounded_without_cancel`, `new_legacy_multitenant_symbols`, `new_raw_http_err_leaks`).
- **Governance & allowlist deltas** (any diff touching `.ael/`, `.golangci.yml`, `CODEOWNERS`, or `explicit*` allowlists in `arch_test.go`).
- **Write-to-Effect feature coverage** mapping discovered Control API resources against scenarios in `control-plane/features/*.feature`.
- **Zero-caller newly exported internal symbols** in the PR diff (`internal/*` exports with 0 non-test callers).

# Ruthless Architecture Review, Wart Inventory & Agent-Guardrail Cleanup Plan

> **Audit Scope:** Zero-grandfathering review of `agentic-orchestration` across `control-plane/`, `worker-daemon/`, `acp-broker/`, `smol-builder/`, `org-context/`, `pkg/`, `.ael/`, `.github/`, and `deploy/`.
> **Status:** Active execution tracker — the orchestrator checks off items `[x]` only after both implementation and adversarial review pass full CI-equivalent verification.

---

Looking at `agentic-orchestration` with zero grandfathering reveals a striking pattern: **you already have far stronger architectural machinery than most Go repos** ([PRODUCT.md](../PRODUCT.md), `.ael/`, [arch_test.go](../control-plane/internal/archtest/arch_test.go), Godog `features/`), **yet major security bugs, architectural drift, and bypasses are thriving right underneath it.**

Why? Because when your "teammates" are AI agents, **agents optimize to pass the exact checks that run, not the prose in `PRODUCT.md`.** Wherever an invariant is prose-only, scoped to one module, guarded by a filename/identifier heuristic, or grandfathered with a band-aid, agents copy the legacy pattern or slip through the crack.

Below is (1) the ruthless wart inventory, (2) the exact loopholes in your current guardrails, and (3) a concrete Go + agent-guardrail blueprint to clean up the warts and give both **coding agents** and **reviewing agents** an enforceable baseline.

---

## Part 1: Ruthless Wart Inventory (Zero Grandfathering)

### Tier 1 — Live Security, Isolation & Correctness Defects (Fix First)

1. **Critical SSRF in `acpgateway` external MCP relay**
   - [session.go](../control-plane/internal/acpgateway/session.go#L1108-L1135) and [sandbox.go](../control-plane/internal/acpgateway/sandbox.go#L854-L866) accept arbitrary caller-supplied `mcpServers` URLs (checking only `http`/`https` + non-empty host) and proxy `GET`/`POST`/`DELETE` + custom headers via `extClient` with **zero host allowlist and zero post-DNS IP filtering**—allowing any ACP session to hit loopback (`ao-control` in `--role=all`), OpenBao, K8s API, or `169.254.169.254`.
   - **Widespread missing post-DNS SSRF IP filter & `CheckRedirect`:** [proxy.go](../control-plane/internal/acpgateway/proxy.go#L169-L174) (blocks IP literals only—vulnerable to DNS rebinding), [oidc.go](../control-plane/internal/api/http/oidc.go#L130-L230), [webdav.go](../org-context/internal/orgctx/webdav.go#L168) (also no crawl depth/count cap at [L497-L570](../org-context/internal/orgctx/webdav.go#L497-L570)), [forge/common.go](../control-plane/internal/forge/common.go#L249-L304), [escalations.go](../control-plane/internal/api/http/escalations.go#L414), and [egress/oauth_refresh.go](../control-plane/internal/egress/oauth_refresh.go#L137-L146) / [sigv4.go](../control-plane/internal/egress/sigv4.go#L438-L446) (follows redirects by default, risking credential leakage).
2. **CSRF vulnerability on OTLP relay**
   - [otlp_relay.go](../control-plane/internal/api/http/otlp_relay.go#L229-L269) authenticates browser session cookies via `h.auth.ensureAuthenticated(r)` **without calling `RequireOrigin` / `checkOrigin`**, allowing cross-origin POSTs to inject telemetry into a tenant's OTLP backend.
3. **Cross-tenant existence oracle & `TRUNCATE` audit bypass in Postgres migrations**
   - [007_immutability_and_runtime_wiring.sql](../control-plane/internal/api/store/migrations/postgres/007_immutability_and_runtime_wiring.sql#L89-L121): `story_dependencies_tenant_fk_check()` is `SECURITY DEFINER` (bypasses RLS) and allows missing blocker IDs while raising an explicit `"belongs to another tenant"` error if another tenant owns that ID—turning it into a cross-tenant ID oracle.
   - All 5 append-only audit/event tables (`approval_audit`, `ao_gate_audit`, `forge_webhook_events`, `interactive_session_events`, `usage_records`) only define `BEFORE UPDATE`/`BEFORE DELETE` row triggers—**zero `BEFORE TRUNCATE` triggers and zero `REVOKE`** ([003](../control-plane/internal/api/store/migrations/postgres/003_governance.sql#L92-L108), [007](../control-plane/internal/api/store/migrations/postgres/007_immutability_and_runtime_wiring.sql#L13-L41)).
4. **Raw SQL / internal error leakage on HTTP 500**
   - `api/http` has **3 incompatible error mappers**, two of which expose raw `err.Error()` (including SQL/constraint details) on 500: [interactive_sessions_grants.go](../control-plane/internal/api/http/interactive_sessions_grants.go#L529) (not even secret-scrubbed) and [redact.go](../control-plane/internal/api/http/redact.go#L546), plus **28 direct `writeError(..., err.Error())` sites** across `catalog_routes.go`, `tenants_routes.go`, `routes.go`, etc.
5. **Dataplane cross-tenant interference & fail-open routing**
   - [pi_http.go](../control-plane/internal/acpgateway/pi_http.go#L97-L155): `PiHTTPDriver.runtimeFor` keys runtimes by `agent.Name + "|" + egressURL` (omitting `tenantID`), sharing a single concurrency semaphore across all tenants.
   - [egress/gateway.go](../control-plane/internal/egress/gateway.go#L291-L298): on tenant route lookup error, silently **falls back to global static aliases**; `GET /v1/llm/models` ([L230-L250](../control-plane/internal/egress/gateway.go#L230-L250)) ignores tenant routes altogether.
   - [acpgateway/gateway.go](../control-plane/internal/acpgateway/gateway.go#L776-L795): `serveStatus` returns global cross-tenant counters (`Sandbox`, `Proxy`, `Session`, `Pool`) even when scoped to a tenant.
   - [escalations.go](../control-plane/internal/api/http/escalations.go#L462-L540): holds a single global `e.mu.Lock()` across DB reads, 10s webhook HTTP POSTs, and backoff sleeps—one broken tenant webhook stalls every tenant.
   - [org-context/cmd/org-context/main.go](../org-context/cmd/org-context/main.go#L479-L480): production CLI **defaults `--multi-tenant=false`**, and [auth.go](../org-context/internal/orgctx/auth.go#L258) lets any operator token spoof arbitrary `X-Tenant-ID`.
6. **Concurrency, integrity & DB pool bugs**
   - **Data race in pure leaf library:** [pkg/openspec/schemas.go](../pkg/openspec/schemas.go#L201) shares a global `var errPrinter = message.NewPrinter(...)` across goroutines (`x/text/message.Printer` is not goroutine-safe). Also lacks `os.Root` symlink confinement on `os.ReadFile` calls.
   - **L1 cache poisoning before digest check:** [worker-daemon/internal/fabric/cache.go](../worker-daemon/internal/fabric/cache.go#L108-L126) tees L2 bytes directly into `L1.Put` *before* `verifiedGet` checks SHA-256.
   - **Silent TLS/mTLS fail-open:** [acp-broker/cmd/acp-broker/resume.go](../acp-broker/cmd/acp-broker/resume.go#L274-L283) discards CA/mTLS build errors and falls back to plain `&http.Client{}`.
   - **Unbounded Postgres connection pool & unserialized HA migrations:** [store.go](../control-plane/internal/api/store/store.go#L257-L261) wraps `pgx` behind `database/sql` with **zero** `SetMaxOpenConns`/`SetMaxIdleConns`/`SetConnMaxLifetime` for Postgres, and [Store.Migrate](../control-plane/internal/api/store/store.go#L658-L729) acquires no Postgres advisory lock.

---

### Tier 2 — Structural & Architectural Warts (Direct Violations of `PRODUCT.md`)

1. **`internal/api/http` is a 25,634-LOC god package (14.1× larger than `internal/api/service`)**
   - `api/service` is only **1,815 non-test LOC** (4 files). Meanwhile `api/http` has **44 non-test files** (26 files >500 LOC, 4 >1,000 LOC) with **78 direct `store.WithTx`/`store.Read` calls across 22 files** (`interactive_sessions*`: 3,632 LOC; `remote_tasks*`: 2,529 LOC; `forge_sync.go`: 1,419 LOC; `projects_graph.go`: 1,255 LOC; `planning_routes.go`: 1,233 LOC; plus a hand-rolled RFC 6455 WebSocket server in `acp_ws.go`).
   - Only **33 of 113** routes use `Authenticator.Protect(...)`; the other **80 routes (71%)** use ad-hoc middleware nesting that skips `RequireTenantContext` and observability audit middleware.
   - **4 different request-body size limiters** exist (`readLimitedBody`, `decodeJSONBody`, `decodeBoundedJSON`, `handleLogin`), and 3 of them return **400** (or silently truncate) instead of **413**.
   - [cmd/ao-control/control.go](../control-plane/cmd/ao-control/control.go) (1,891 LOC) and [adapters.go](../control-plane/cmd/ao-control/adapters.go) (1,858 LOC) are monolithic wiring dumps, and `ao-control` (`-database-url` / `AO_DATABASE_URL`) doesn't even share flag names with `ao-control install` (`-db-url` / `AO_DB_URL` in [install.go](../control-plane/internal/admin/install.go#L37)).

2. **"Always Multi-Tenant" is still a band-aid across 62 production files**
   - `MultiTenant`, `RequireTenant`, and `DefaultTenantID` (`"default"`) remain on **23 production config structs** across `api/http`, `egress`, `acpgateway`, `bundles`, `tokens`, `romcp`, `workstream`, `dispatcher`, and `org-context`, with **19 live `if !multiTenant` fallback branches** (e.g., [auth.go](../control-plane/internal/api/http/auth.go#L411-L418) literally says `Single-tenant compatibility mode`). Even [cmd/ao-control/config.go](../control-plane/cmd/ao-control/config.go#L65) still threads `-default-tenant-id` into 20+ sites in `control.go`.

3. **`worker-daemon` is a ~53k-LOC second control plane + dead fabric facade + zombie Sortie**
   - Violating `PRODUCT.md` Invariant #5, `worker-daemon` embeds autonomous planning ([steward/planner.go](../worker-daemon/internal/steward/planner.go), `spec_steward.go`, `policy.go`), release canary policy with **in-memory** cooldowns + direct Zot OCI/MCP clients ([releasesteward/](../worker-daemon/internal/releasesteward/canary_policy.go#L36-L46)), GitHub REST/LLM review in `deliverable/engineering`, and an **in-memory human approval store** ([deliverable/content/approval.go](../worker-daemon/internal/deliverable/content/approval.go#L20-L78)).
   - **The compute-fabric separation layer is dead/test-only theater:** `fabric/http_client.go`, `deliverable/fabric_consumer.go`, `steward/fabric_bridge.go`, and `daemon/fabric_adapter.go` have **zero production callers**.
   - **Retired Sortie is still live:** `EnableSortiePolling` ([config.go](../worker-daemon/internal/config/config.go#L107)), ~1,800 LOC of polling/adopt/job loops, `.sortie/` control files, and `X-Sortie-Worker-Identity` headers (also still defaulted in [mcp_routes.go](../control-plane/internal/api/http/mcp_routes.go#L87)).
   - **Hatchet protobuf leakage:** `third_party/hatchet/v0.123.4` generated types are imported directly by **9 non-hatchet packages** in `worker-daemon`, and `internal/hatchet/engineering_workflow.go` reverse-imports `deliverable` and hardcodes `"smolvm"`/`"gvisor"`.

4. **Type-system, persistence & secret-modeling warts**
   - **Forgeable auth context:** `domain.Principal` is an unsealed struct, and [auth.go](../control-plane/internal/api/http/auth.go#L82-L93) exports `ContextWithPrincipal` and `ContextWithTenantID`—which short-circuit `Authenticator.ensureAuthenticated` (`res.evaluated == true`).
   - **Zero self-redacting `Secret` types in `control-plane/` or `org-context/`:** `grep LogValue()` returns **0 hits**; every secret/key/token is a bare `string`. Even in `worker-daemon` where `secret.Token` exists, **31 struct fields** across `worker-daemon`/`acp-broker`/`smol-builder` still store raw `string` tokens.
   - **Primitive obsession:** Only `TenantID` is typed (and degraded to `string` outside `api/*`); every other ID (`WorkstreamID`, `SessionID`, `StoryID`, `EpicID`, `ProjectID`, `RouteID`) is bare `string`/`int64`.
   - **Sparse composite FKs & store hacks:** Only **4 of 24** tenant tables have real composite `(tenant_id, ...)` FKs; [store.go](../control-plane/internal/api/store/store.go#L579-L610) parses `runtime.Stack()` for goroutine IDs on **every DB transaction**; [store/tenant/repos.go](../control-plane/internal/api/store/tenant/repos.go#L173-L233) silently swallows `json.Marshal`/`Unmarshal` errors; `rebind`/`epoch` helpers are copy-pasted 3×.

5. **Concurrency, HTTP server & cross-module duplication warts**
   - **Untracked / un-cancellable goroutines & leaks:** [cirehearsal/poller.go](../control-plane/internal/cirehearsal/poller.go#L626-L639) and [baseline.go](../control-plane/internal/cirehearsal/baseline.go#L326) detach goroutines with `context.WithoutCancel(ctx)` (up to 90m) and zero `WaitGroup`; [egress.go](../control-plane/internal/egress/egress.go#L922-L927) (`hydrateLocks`) and [acpsub_pool.go](../control-plane/internal/acpgateway/acpsub_pool.go#L206-L214) (`keyLocks`) leak mutexes forever; [org-context/main.go](../org-context/cmd/org-context/main.go#L654-L671) deadlocks on serve-error shutdown; zero background/streaming goroutines have panic recovery; `http.Server` instances omit `IdleTimeout`/`MaxHeaderBytes` (and `org-context` omits `ReadTimeout`/`WriteTimeout` on a pure JSON-RPC server).
   - **Massive cross-module duplication:** **7 independent secret redactors**, **4 hand-rolled OTLP encoders**, **4 JSON-RPC MCP clients inside `worker-daemon` alone**, `internal/latest` copy-pasted 3×, `go.work` (`go 1.27.3`) vs 11 `go.mod` files (`go 1.26.1`), and `pkg/workclass` baking `pomerium`/`nono`/`talos`/`eso`/`cnpg`/`flux` into generic presets.

---

## Part 2: Why Existing Guardrails Missed These (Exact Loopholes)

Before adding more rules, fix the places where current checks give **false green confidence**:

| Guardrail | Proven Bypass / Blind Spot |
|---|---|
| **[TestArch_HTTPRoutesAuthCoverage](../control-plane/internal/archtest/arch_test.go#L649-L845)** | 1. Counts `Authenticator.Authenticate` (**explicitly non-blocking!**) and `Authenticator.RequireOrigin` (**CSRF-only, no auth!**) as valid auth wrappers (`L802-L803`).<br>2. Matches untyped local names (`protect`, `requireRead`, `requireMutation`, `wsPost`) with zero type/body verification (`L805-L810`).<br>3. Only scans `internal/api/http`—blind to `cmd/ao-control`, `filespolicy`, `bundles`, `tokens`, `dispatcher`, `egress`, `acpgateway`, `romcp`, and `org-context`.<br>4. Does not verify CSRF on mutating routes. |
| **[TestArch_WriteToEffectNoDeadEndCatalogResources](../control-plane/internal/archtest/arch_test.go#L110-L396)** | 1. Excludes CRUD by **4 hardcoded filenames** (`L374-L379`)—any new `*_routes.go` counts as its own runtime consumer.<br>2. Only inspects 3 URL prefixes (`/catalog/`, `/metering/`, `/flows`) and 3 repo structs (`CatalogRepo`, `MeteringRepo`, `ConnectionRepo`).<br>3. Follows only 1 hop into `api/service` (helper or interface hides calls).<br>4. Any single write caller passes the resource (never distinguishes runtime reads/enforcement from writes). |
| **[TestArch_PersistenceAndTransportBoundaries](../control-plane/internal/archtest/arch_test.go#L398-L647)** | 1. Does **not** forbid `api/http` from importing/calling `store/tenant` or `store/system`.<br>2. Only bans `MultiTenant` in `cmd/ao-control` and checks `len(node.Elts) > 0` (so `cfg := egress.Config{}` followed by field assignments silently leaves `MultiTenant: false`).<br>3. Only scans `control-plane/...` with `Tests: false`; zero AST tests for the other 10 Go modules. |
| **[postgres_rls_all_tables_test.go](../control-plane/internal/api/store/postgres_rls_all_tables_test.go#L20-L46)** | Checks a **hardcoded 24-table slice** instead of querying `pg_tables`. Adding migration `009_foo.sql` without RLS passes silently. Also silently `t.Skip`s locally (55 `t.Skip` calls repo-wide; no `AO_REQUIRE_POSTGRES_TESTS=1` fail-closed CI flag). |
| **`.golangci.yml` (9 drifting files + 2 missing)** | 1. **8 of 9 configs lack `nolintlint`, lack `depguard`, and are NOT in `.github/CODEOWNERS`** (an agent can weaken `worker-daemon/.golangci.yml` unchecked).<br>2. Even `control-plane/.golangci.yml` lacks `require-explanation: true` on `nolintlint`, excludes `!$test` from `depguard`, and exempts `api/store/**` broadly.<br>3. Missing across **all** modules: `rowserrcheck`, `sqlclosecheck`, `errorlint`, `nilerr`, `contextcheck` (121 non-test `context.Background()` calls!), `exhaustive`, `spancheck`, `forbidigo`, `errcheck.check-type-assertions`.<br>4. 62 `//nolint` directives (30 in `acp-broker` alone, using blanket `//nolint:gosec`) and **753 `_ = ...`** discarded errors. |
| **`.ael/` & CI Scripts** | 1. `api_service` and `ao_admin` are missing from `.ael/ontology.k` and `.ael/layouts.k`.<br>2. `go_ao_append_only_mapper` (`layouts.k:313`) is structurally inert (no repo has the `append_only` trait).<br>3. `.ael/control_plane/modules.k:204-205` explicitly permits `api_http -> api_store_{tenant,system}`.<br>4. `check-no-personal-hostnames.py` skips `.k`, `.feature`, `*.Dockerfile`, and `specs/`.<br>5. `features/` runs only 7 scenarios on **SQLite** with custom closure wiring (never Postgres RLS or real `ao-control` wiring).<br>6. **0 fuzz tests**, no `actionlint`, no `govulncheck`, no `push: [main]` CI runs, and `make ael-check` silently skips diff coverage on shallow clones. |

---

## Part 3: Guardrail Architecture for AI Coding Agents & Reviewing Agents

With AI agents as both builders and reviewers, design your guardrails as **four interlocking layers** where each layer eliminates an entire class of mistakes before the next layer even runs.

### Layer 1 — Make Warts Uncompilable (Go Types & Shared Primitives)
Give coding agents **one obvious, safe-by-construction golden path** and delete the footguns:

1. **Delete `MultiTenant`, `RequireTenant`, and `DefaultTenantID` everywhere** (including `org-context`). An agent cannot wire a single-tenant fallback if the field does not exist.
2. **Seal identity & tenant capability types:**
   - Move `domain.Principal` fields behind read-only getters with an unexported sealed proof field; construct only inside `auth` (plus a dedicated `authtest` package forbidden from non-test files via `depguard`).
   - Add distinct typed IDs (`WorkstreamID`, `SessionID`, `StoryID`, `EpicID`, `ProjectID`, `RouteID`) in `internal/api/domain`.
3. **Create tiny shared pure-Go platform packages (stopping the 7× duplication):**
   - `pkg/secret`: `type Secret string` implementing `slog.LogValuer`, `fmt.Stringer`, `fmt.GoStringer`, `encoding.TextMarshaler`, and `json.Marshaler` -> `"[REDACTED]"`, with an explicit `.Expose()` method (easy to audit in AST/review). One shared `Redactor` instead of 7.
   - `pkg/httpx`:
     - `NewOutboundClient(Policy)` with mandatory post-DNS `DialContext` IP filtering (blocking loopback/RFC1918/link-local/metadata unless explicitly allowlisted for cluster-internal services), `CheckRedirect` policy, `TLS MinVersion 1.2`, and explicit timeouts.
     - `NewServer(addr, handler, opts)` with mandatory `ReadHeaderTimeout`, `IdleTimeout`, `MaxHeaderBytes`, and non-streaming `ReadTimeout`/`WriteTimeout` defaults.
     - One `DecodeJSON[T](w, r, maxBytes)` using `http.MaxBytesReader` returning canonical **413** on overflow.
     - One `WriteDomainError(w, err)` that **never** serializes raw non-`*domain.Error` messages on HTTP 500.
   - **Typed Router Registration (`api/http` and `org-context`):** Replace bare `mux.Handle` with `Router.HandleTenant(pattern, AuthPolicy{MinRole, RequireCSRF, RequireMFA}, handler)` and `Router.HandlePublic(pattern, PublicJustification, handler)` so an agent literally cannot register a route without declaring auth + CSRF policy.

### Layer 2 — Unified, CODEOWNERS-Locked Linting Across ALL 11 Modules
- **One canonical `.golangci.yml` template** synced across all 11 modules (including `fake-git` / `fake-llm`), verified for drift by a CI test, and **all `.golangci.yml` files + root `Makefile` + `AGENTS.md` added to `.github/CODEOWNERS` and `ratchet-guard.py`**.
- **Required linter additions everywhere:**
  - `nolintlint`: `require-specific: true`, `require-explanation: true`, `allow-unused: false` (plus require specific `gosec` rule IDs like `G204`, never blanket `//nolint:gosec`).
  - `rowserrcheck`, `sqlclosecheck` (DB hygiene).
  - `errorlint`, `nilerr`, `errcheck` (`check-type-assertions: true`).
  - `contextcheck`, `spancheck` (eliminates detached `context.Background()` and OTel span drops).
  - `exhaustive` (switch completeness on `Role`, `ForgeKind`, `--role`, states).
  - `forbidigo` banning:
    - `http.DefaultClient`, `http.DefaultTransport`, `http.Get`, `http.Post`, `http.ListenAndServe`
    - `context.WithoutCancel` (outside an allowlisted helper)
    - `os.Getenv` outside `cmd/` / config packages
    - `fmt.Print*` / `log.Print*` outside CLI packages
  - `depguard` on **every** module (including tests where appropriate):
    - `control-plane/internal/api/http` **cannot** import `store/tenant` or `store/system` (once migrated; until then, enforce a monotonic file-count ratchet so zero *new* files can do it!).
    - `control-plane/internal/api/store/{tenant,system}` **cannot** import `database/sql` or `pgxpool`.
    - `worker-daemon/internal/...` (except `internal/hatchet`) **cannot** import `hatchetprotocol` or `google.golang.org/grpc`.
    - `pkg/workclass` stdlib-only.
    - `authtest` forbidden in non-`_test.go` files.

### Layer 3 — Whole-Repo Typed AST (`archtest`) + Fail-Closed Dynamic Contracts
Expand [arch_test.go](../control-plane/internal/archtest/arch_test.go) into a workspace-wide Go `go/packages` + `go/analysis` suite and plug every hole:

1. **Close all `archtest` bypasses:**
   - **Auth/CSRF audit:** Remove `Authenticate`, `RequireOrigin`, and untyped `localWrappers` from `exprHasAuthWrapper`; require typed `Router.HandleTenant`/`HandlePublic` (or verified `Protect`/`Require<Role>`); assert **every** non-GET cookie-capable route enforces CSRF; scan **every** HTTP server across `control-plane` and `org-context`.
   - **Write-to-Effect audit:** Discover *all* `*Repo` structs and *all* `/api/v1/*` routes dynamically, walk the full multi-hop call graph (including interfaces), exclude CRUD structurally (by handler/service classification, not 4 filenames), and require at least one **read/enforcement** runtime consumer (not write-only).
   - **Zero-legacy AST bans:** Forbid `MultiTenant`/`RequireTenant`/`DefaultTenantID` symbols, `Sortie`/`X-Sortie-*` references, bare `http.Server{}` / `http.Client{}` outside `pkg/httpx`, and untracked `go func()` inside HTTP handlers across **all** modules.
   - **No-dead-abstraction / no-zero-caller check:** Flag exported internal adapters/bridges (like `FabricExecutor` / `InProcessJobClient`) that have 0 production callers unless explicitly tagged.
2. **Dynamic, Fail-Closed Database & Runtime Contract Tests:**
   - **Dynamic Postgres RLS & Immutability check:** Query `pg_tables`, `pg_policies`, `pg_triggers`, and `pg_proc` directly—assert **every** table in `public` (minus the 4 explicit system tables) has `tenant_id NOT NULL`, `rowsecurity = true`, `forcerowsecurity = true`, and composite FKs where referencing other tenant tables; assert every append-only table has `BEFORE UPDATE`, `BEFORE DELETE`, and `BEFORE TRUNCATE`; assert zero `SECURITY DEFINER` triggers exist unless explicitly reviewed.
   - **Forbid silent skips in CI:** Add `AO_REQUIRE_POSTGRES_TESTS=1` (and `AO_REQUIRE_ALL_INTEGRATION=1`) in CI so `t.Skip` turns into `t.Fatal`.
   - **Postgres-backed Godog `features/` + shared `tenancytest.AssertIsolated` harness:** Run Godog against real Postgres RLS and the real `ao-control` composition root, covering every persisted resource (`flows`, `connections`, `usage`, `acpgateway`, `RBAC/MFA`, `sessions`, `webhooks`).
   - **Native Go fuzzers (`testing.F`):** Add fuzz targets for `pkg/workclass` overlays/paths, `pkg/openspec` parsers, auth/CSRF/header parsing, and `egress` CONNECT/LLM parsers.
   - **Close `.ael/` & CI gaps:** Register `api_service` and `ao_admin` in `.ael/ontology.k` & `layouts.k`; fix `check-no-personal-hostnames.py` to scan `.k`, `.feature`, `*.Dockerfile`; add `actionlint` + `govulncheck` + `push: [main]`; fail closed if `make ael-check` has no git base.

### Layer 4 — Dual Agent Contracts: Coding Expectations vs. Adversarial Review Rubric
Separate what **coding agents** read from what **reviewing agents** enforce:

1. **For Coding Agents — Concrete "Golden Paths" Table in `AGENTS.md`:**
   Don't just state principles ("use injectable services"); give a crisp lookup table so an agent never invents a 5th pattern:
   - *Adding a feature/endpoint?* → Put domain logic in `internal/api/service`, expose via thin `internal/api/http` using `Router.HandleTenant`, `httpx.DecodeJSON`, and `httpx.WriteDomainError`.
   - *Making an outbound HTTP call?* → Use `pkg/httpx.NewOutboundClient` (never `&http.Client{}`).
   - *Storing a token/key/password?* → Use `pkg/secret.Secret` (never `string`).
   - *Adding a DB table?* → Add `tenant_id`, composite `(tenant_id, ...)` FKs, `ENABLE + FORCE RLS`, `BEFORE TRUNCATE` if append-only, and a two-tenant Godog behavioral scenario proving Write-to-Effect.
   - *Spawning async work?* → Use a lifecycle-bound `errgroup`/supervisor with panic recovery (never `context.WithoutCancel` or bare `go func()`).
   - *Local verification?* → Document running Postgres RLS tests (`AO_REQUIRE_POSTGRES_TESTS=1`) so agents don't think a skipped test passed.

2. **For Reviewing Agents — Dedicated Adversarial Review Baseline (e.g. `docs/REVIEW_BASELINE.md`, `CODEOWNERS`-protected):**
   Review agents should assume CI already checked formatting/types, and spend 100% of their budget auditing **what static checks can still miss or be gamed on**:
   - **Anti-Bypass Audit:** Did the PR add any `//nolint`, `_ =`, `t.Skip`, `explicitPublicOrCustomAuthRoutes` entry, `depguard` exception, or test-only facade with 0 production callers? Reject unless strictly justified.
   - **Error & Secret Audit:** Does any HTTP/MCP/WS path return raw `err.Error()` on 5xx, log an unredacted upstream error/secret, or store credentials in a bare `string`?
   - **Tenant & SSRF Audit:** Does any map/cache/semaphore/mutex/circuit-breaker omit `tenantID` from its key or lock across tenant network I/O? Does any outbound URL come from user/tenant/discovery input without `httpx` SSRF + redirect guards?
   - **Write-to-Effect Reality Check:** Does the behavioral test mutate state via the Control API and verify **live runtime behavior** across two tenants (not DB read-back or mocked closures)?
   - **Boundary & Scope Check:** Is business logic leaking into `api/http` or `worker-daemon`? Are there any `MultiTenant`/static fallback branches?

---

### Recommended Cleanup Sequence (So Nothing Regresses While You Clean Up)
1. **Phase 0 (Freeze the bleeding — 1 PR):** Plug the `arch_test.go` auth/CSRF bypasses, make the Postgres RLS test query `pg_tables` dynamically, add `AO_REQUIRE_POSTGRES_TESTS=1` in CI, unify `.golangci.yml` + `CODEOWNERS`, and add **monotonic ratchets** on `api/http` direct store calls (78 → 0) and `MultiTenant` files (62 → 0) so no agent can add a single new wart while cleanup is underway.
2. **Phase 1 (Tier-1 Security & Integrity — 1–2 PRs):** Fix `acpgateway` MCP SSRF + shared `pkg/httpx` SSRF/redirect/timeout primitives, OTLP relay CSRF, Postgres `007` existence oracle + `BEFORE TRUNCATE`, unified 500 error redaction, `PiHTTPDriver` per-tenant semaphore, `egress` fail-open fallback, `escalations.go` lock scope, `pkg/openspec` `errPrinter` race, `fabric/cache.go` L1 poisoning, `acp-broker` TLS fail-open, and `store.go` Postgres pool limits + migration advisory lock.
3. **Phase 2 (Delete Dead/Legacy Modes & Unify Primitives):** Delete all `MultiTenant`/`DefaultTenantID` toggles (including `org-context`), delete zombie Sortie code, introduce `pkg/secret.Secret` + consolidate the 7 redactors / 4 OTLP encoders / 4 MCP clients, seal `Principal`, and type entity IDs.
4. **Phase 3 (Decompose the Two Monoliths):** Extract the 10 domain services out of `api/http` into `api/service` (then ban `api/http -> store/*` in `depguard` & `.ael/`), migrate the 80 legacy routes onto `Router.HandleTenant`, and move domain stewards/deliverable control logic out of `worker-daemon` behind a live (non-dead) compute-fabric contract.

---

## Live Execution Tracker (Orchestrator-Verified Checklist)

Items are checked off `[x]` **only** by the orchestrator after implementation, adversarial subagent review (`VERDICT: APPROVE`), and full local CI-equivalent verification.

### Phase 0 — Freeze the Bleeding & Harden Guardrails
- [x] **0.1 `arch_test.go` anti-bypass hardening** (`27f28cb`, `6825e80`; adversarial review `APPROVE`): Removed `Authenticate`, `RequireOrigin`, and untyped `localWrappers` loopholes from `TestArch_HTTPRoutesAuthCoverage`; added CSRF verification on mutating/methodless routes (including default-mux `http.Handle*` and closure alias rejection); expanded `ServeMux` scanning across all `control-plane/...`; upgraded `TestArch_WriteToEffectNoDeadEndCatalogResources` (all `*Repo` types, DML `RETURNING` classification, transitive multi-hop call graph blocking route registrars & CRUD helpers, cross-repo contamination guard); added monotonic ratchets (`apiHTTPDirectStoreRatchet`: 20 files / 80 calls → 0; `multiTenantToggleRatchetFiles`: 50 files → 0) and zero-value `MultiTenant` struct wiring guard.
- [x] **0.2 Dynamic Postgres RLS & fail-closed CI skips** (`2297e47`; adversarial review `APPROVE`): `postgres_rls_all_tables_test.go` and `org-context/internal/orgctx/store_postgres_test.go` now dynamically query `pg_tables`/`pg_class`/`pg_attribute`/`pg_policies` for every non-system table in `public` and fail closed (`t.Fatalf`) when `AO_REQUIRE_POSTGRES_TESTS=1`.
- [x] **0.3 Unified strict `.golangci.yml` across all 11 Go modules** (`68b2106`, `10bb798`, `0bdc3c2`, `2607c4e`, `cea5c3d`; adversarial review `APPROVE`): Standardized `.golangci.yml` across all 11 Go modules (adding `deploy/kind/fixtures/fake-{git,llm}`), enabled `nolintlint` (`require-specific`, `require-explanation`, `allow-unused: false`), `rowserrcheck`, `sqlclosecheck`, `errorlint`, `nilerr`, `exhaustive`, `forbidigo` (`http.Get`/`Post`/`Head`/`ListenAndServe` + `http.DefaultClient`/`DefaultTransport`), `errcheck.check-type-assertions`, and `depguard` rules; resolved 91 Go files with zero new `//nolint` directives; added strict allowlist `.github/scripts/check-golangci-parity.py` + 16 adversarial tests (`test_golangci_parity.py`). *(Orchestrator note: `contextcheck` enablement across the 11-module baseline is scheduled into Phase 1.3 alongside fixing the 102 detached `context.Background()` sites.)*
- [x] **0.4 `.ael/`, `.github/CODEOWNERS` & CI script hardening** (`061307c`, `6db8c4f`, `ce507f7`; adversarial review `APPROVE`): Registered `api_service` and `ao_admin` in `.ael/ontology.k` & `layouts.k` and refreshed `.ael/ael.pins`; protected all 11 `.golangci.yml`, `/Makefile`, `/AGENTS.md`, `docs/REVIEW_BASELINE.md`, `docs/architecture-review-and-cleanup-plan.md`, and all 6 missing pinned verifiers in `CODEOWNERS` & `ratchet-guard.py`; extended `check-no-personal-hostnames.py` case-insensitively to `.k`, `.feature`, `*.Dockerfile`; wired `e2e-kind.yml` directly to `ci-changes.py --e2e-kind` and added `acp-broker` to `control-plane-live`; wired `actionlint`, `AO_REQUIRE_POSTGRES_TESTS=1`, `push: [main]`, `golangci-parity`, and fail-closed `make ael-check` git base.
- [x] **0.5 Dual agent contracts** (`720af52`, `d1e91a1`; adversarial review `APPROVE`): Added concrete Coding Agent Golden Paths table + local Postgres `AO_REQUIRE_POSTGRES_TESTS=1` verification instructions to `AGENTS.md`; created `CODEOWNERS`-protected `docs/REVIEW_BASELINE.md` Adversarial Reviewer Rubric and linked it in `docs/README.md`.

### Phase 1 — Tier-1 Security, Isolation & Integrity Fixes
- [x] **1.1 Shared `pkg/httpx` + SSRF lockdown** (`4a2aa4b`..`96a46a3` + integration polish; adversarial review `APPROVE`): Created stdlib-only `pkg/httpx` (post-DNS `SafeDialContext`/`SafeDialContextDynamic`, blocking NAT64/6to4/Teredo/IPv4-compat/IPv4-translated/site-local/Class E/benchmarking/zoned IPv6, normalized `SameOriginCheckRedirect`, TLS 1.2+, hardened `NewServer`, `DecodeJSON -> ErrBodyTooLarge`); locked down `acpgateway` external MCP relay SSRF with dynamic host allowlist & `EffectivePort`; wired `pkg/httpx` into `acpgateway` (`ConnectProxy`, `sandboxRelay`, `pi_http` `mcpHTTP`), `api/http/outbound_guard.go` (`oidc`, `escalations`), `forge/common.go` (unconditional `AllowLoopback: false`), `egress` (per-backend `directTransportFor`, `oauth_refresh`, `sigv4`, 16 MiB `cloneRequestBodyBytes`, `(tenantID, backend)` cache keys, `streamParseUsage` panic recovery), `bundles/s3`, `tokens/github_app`, `romcp`, `ao-control/main.go`, and `org-context` (WebDAV SSRF + `MaxDepth`/`MaxCollections` caps, server timeouts, shutdown deadlock fix, `--egress-token-file` redaction, pinned `AllowedHosts`, bounded advisory unlock).
- [x] **1.2 Control Plane HTTP CSRF, 500 error redaction & Postgres `009`** (`a485b52`..`79779c0`; adversarial review `APPROVE`): Enforced CSRF origin checks on OTLP relay cookie POSTs (`trackedCSRFGaps` **3 → 0**); fixed `planning_routes.go` nil-auth panic & 403 `role_required`; unified all `api/http` 5xx error mappers & central `>= 500` sanitization guards (0 raw SQL/internal error leaks); unified all 4 request-body limiters onto `http.MaxBytesReader -> 413`; released `e.mu` before I/O with single-flight dedup in `escalations.go`; validated OIDC `authorization_endpoint` & `end_session_endpoint`; added Postgres+SQLite migration `009_security_and_immutability.sql` (`SECURITY INVOKER` `story_dependencies` removing cross-tenant oracle + `BEFORE TRUNCATE` triggers on all 5 append-only tables & `tenants`, verified live in `TestPostgresMigration009SecurityAndImmutability`); added Postgres pool bounds, `lockConn`-executed HA migration advisory lock, narrowed startup retries, and JSON error propagation across `store/tenant` & `store/system`. *(Note: `store.go` retains atomic-gated re-entrancy tracking until `WithTx`/`Read`/`System` callbacks propagate `txCtx`.)*
- [x] **1.3 Dataplane isolation, concurrency & cross-module integrity bugs** (`b6ebd43`..`7c5c572`; adversarial review `APPROVE`): Keyed `PiHTTPDriver.runtimeFor` by `(tenantID, agentName, egressURL)` & propagated `SetConfigOption` ctx + panic recovery; tenant-filtered `acpgateway` `serveStatus` via hijack wrapper (zero double-counting / breaker-open miscount); removed fail-open static fallback in `egress/gateway.go` & made `/v1/llm/models` tenant-aware; added refcounted eviction on `egress.hydrateLocks` and `acpgateway.keyLocks`; bounded `acpsub_pool.retireProcess` / `poolLease.Release` / `otlp.sendEvent` shutdown contexts; eliminated all `context.WithoutCancel` goroutines in `cirehearsal` (`WaitGroup` + lifecycle ctx + panic recovery); fixed `pkg/openspec` `errPrinter` race + immutable `SupportedVersions()` + `os.Root` confinement & 16 MiB cap; fixed `pkg/workclass/overlay.go` pre-read `Stat` + `LimitReader` cap; fixed `worker-daemon/internal/fabric/cache.go` L1 cache poisoning before SHA-256 verification; fixed `acp-broker` TLS fail-open, Unix 1 MiB line cap, SHA-256 token timing leak, and `MaxBytesReader -> 413`. *(Note: `contextcheck` 11-module enablement rolls cleanly into Phase 2D once remaining `MultiTenant` / context plumbing settles.)*

### Phase 2 — Delete Legacy Modes & Unify Shared Primitives
- [x] **2.1 Always-multi-tenant completion (ratchet 50 → 0)** (`b54adb0`..`16579be`; adversarial review `APPROVE`): Deleted every `MultiTenant`, `RequireTenant`, `DefaultTenantID` (`"default"`), CLI flag (`-default-tenant-id`, `--multi-tenant`), and `if !multiTenant` fallback branch across `control-plane` and `org-context` (net `-472` LOC); tenant-pinned `org-context` operator tokens with duplicate-header smuggling (`403`) & duplicate-binding rejection; removed ambient `os.Getenv` in `embeddings.go`; unified `-database-url` precedence in `ao-control install`; burned `multiTenantToggleRatchetFiles` **50 → 0** and `trackedAOControlZeroValueMultiTenantVars` **2 → 0** into an unconditional global AST zero-ban.
- [x] **2.2 Delete zombie Sortie + unify `pkg/secret`, OTLP, MCP & workspace** (`f3b2736`..`ee40c32`, `9ac8596`..`3868dc6`; adversarial reviews `APPROVE`): Created stdlib-only `pkg/secret` (`Secret` struct blocking bare casts + `ErrRedactedSentinel` + SHA-256 constant-time `Equal` + canonical `Redactor` with full pattern parity) enforced by `stdlib-only` depguard; migrated credentials & consolidated duplicate redactors across `worker-daemon`, `acp-broker` (deleting global mutable state), `smol-builder`, `control-plane`, and `org-context`; deleted zombie Sortie polling/headers/paths across `worker-daemon`, `control-plane`, and `deploy/` (lockstep `X-AO-Worker-Identity`, `/ao-mcp`, `ao-job`/`ao-control`) + added `TestArch_NoLegacySortieIdentifiers`; consolidated `worker-daemon`'s 4 duplicate JSON-RPC MCP clients into `cp.MCPClient`; aligned `go.work` & CI matrices across all 13 Go modules.
- [ ] **2.3 Seal `Principal`, typed domain IDs, fuzzers & Postgres Godog `features/`:** *(Completed in `4dd46c6`..`bcb8acc`: 7 native Go fuzzers across `pkg/workclass`, `pkg/openspec`, `api/http`, `egress` + real-Postgres `FORCE RLS` Godog harness + 7 new two-tenant Write-to-Effect scenarios + `tenancytest.AssertIsolated`. Remaining in Phase 2D-2: seal `domain.Principal` & isolate test context injection via `authtest`, add typed domain IDs in `internal/api/domain`.)*

### Phase 3 — Decompose the Two Monoliths
- [ ] **3.1 Decompose `api/http` → `api/service` & typed `Router.HandleTenant` (ratchet 78 → 0):** Extract remaining domain engines (`ForgeSync`, `InteractiveSessions`, `RemoteTasks`, `Stories/Approvals`, `Goals/Gates`, `Planning/ProjectsGraph`, `ProviderAuth`, `Escalations`, `Backlog`, `BoundaryProposals`) into `internal/api/service`; migrate all 80 legacy routes onto typed `Router.HandleTenant`/`HandlePublic`; forbid `api/http` from importing `store/tenant` or `store/system` in `depguard`, `archtest`, and `.ael/control_plane/modules.k`; decompose `cmd/ao-control/control.go` and `adapters.go`.
- [x] **3.2 Separate `worker-daemon` compute fabric vs. domain workflows & clean coupling** (`b17590b`..`19dea2c`; adversarial review `APPROVE`): Confined `hatchetprotocol` & `google.golang.org/grpc` strictly inside `worker-daemon/internal/hatchet` and eliminated reverse `internal/deliverable` imports, mechanically enforced via two new `depguard` rules (`hatchet-protocol-encapsulation`, `hatchet-no-deliverable`) in `worker-daemon/.golangci.yml` & `check-golangci-parity.py`; deleted dead `fabric/http_client.go` & unreachable `cirehearsal.executeViaFabric`, wired `HatchetRuntime.FabricJobs -> FabricExecutor -> Steward.BindFabric -> FabricBridge` live with daemon `BaseContext`, reconnect-safe `HatchetRuntime.Close`, post-`Close` guard, and bounded terminal-job eviction (`256`); propagated `ctx` into `interactive.LeaseManager.Touch`; replaced in-memory production stores with fail-closed `ControlPlaneApprovalStore` (`pkg/httpx` + `pkg/secret`) and `MCPCanaryCooldownStore` (moving in-memory stores strictly to `*_test.go`).

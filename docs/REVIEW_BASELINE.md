# Adversarial Reviewing Agent Baseline

> **Status:** `CODEOWNERS`-protected review constitution (paired with [`AGENTS.md`](../AGENTS.md) and [`PRODUCT.md`](../PRODUCT.md)).
> **Mission:** Assume CI already checked formatting and basic compilation. Spend 100% of review effort hunting **what static checks can still miss, be bypassed on, or silently grandfather**.

## Verdict Protocol

Every review MUST conclude with an explicit verdict:

- **`VERDICT: APPROVE`** — Zero unresolved defects across all 6 audit sections below AND all relevant adversarial verification commands passed with zero skips.
- **`VERDICT: REQUEST_CHANGES`** — Any security defect, multi-tenant isolation gap, guardrail bypass, dead-end control table, or unverified claim. Cite exact `file:line`, concrete exploit/failure path, and required fix.

---

## 1. Anti-Bypass Audit (Hunt Guardrail Evasion First)

Inspect the full `git diff` for attempts to silence or circumvent enforcement rather than fixing root causes:

- **`//nolint` directives:** Reject any blanket `//nolint` or unspecific `//nolint:gosec` (must cite exact linter + rule ID, e.g. `G204`, plus a concrete justification). Verify the suppressed finding is genuinely safe and cannot be fixed cleanly instead.
- **Discarded errors (`_ = ...`):** Reject any new `_ =` discarding meaningful errors (writes, `Close()` on writable files/txs, `json.Marshal`/`Unmarshal`, SQL/store ops, auth/token revocation, TLS/mTLS setup).
- **Silent skips (`t.Skip`, `t.Skipf`, `t.SkipNow`):** Reject any new `t.Skip` on DB, RLS, or integration tests unless it fails closed (`t.Fatal`) when `AO_REQUIRE_POSTGRES_TESTS=1`. Confirm Postgres tests actually executed (`RUN` + `PASS`, not `SKIP`).
- **Allowlist & rule weakening:** Scrutinize every edit to:
  - `explicitPublicOrCustomAuthRoutes` or auth/CSRF allowlists in `control-plane/internal/archtest/arch_test.go`
  - `depguard`, `forbidigo`, `nolintlint`, or `exclusions` in any `.golangci.yml`
  - `.ael/` `forbids`, `onto.Rule`, `onto.Layout`, or `.ael/ael.pins`
  - `SKIP_FILES` / `LEGACY_MAX_HITS` in `.github/scripts/check-no-personal-hostnames.py`
  - `.github/CODEOWNERS` or `.github/scripts/ratchet-guard.py`
- **Zero-caller / dead facades:** Reject new exported internal adapters, bridges, or interfaces (e.g., compute-fabric wrappers) that have **0 production callers** and exist only in unit tests.

---

## 2. Error & Secret Audit

- **No raw internal errors on HTTP 5xx / MCP / WS:** Verify zero handlers return raw `err.Error()`, SQL/driver errors, constraint names, or unredacted upstream response bodies on HTTP `500` (or `502`/`503`). All HTTP errors must pass through the single canonical domain error mapper.
- **Self-redacting credential types:** Verify tokens, API keys, passwords, webhook secrets, and signing keys use `pkg/secret.Secret` (once available) rather than bare `string` fields. Audit every `.Expose()` call site.
- **No secret leakage in logs, URLs, or redirects:** Check `slog.*`, `fmt.Errorf`, query strings, OTLP span attributes, and outbound HTTP `CheckRedirect` handlers so credentials never leak into telemetry, logs, or redirected hosts.
- **Zero-credential sandboxes & workers:** Confirm zero raw forge/LLM/API secrets or DB credentials enter Sandbox environments, Worker configs, or image layers.
- **Public-repo & placeholder hygiene:** Confirm zero personal hostnames, private domains, usernames, `/home/...` paths, or `smolvm` credential-placeholder prefixes appear in tracked files.

---

## 3. Tenant Isolation & SSRF Audit

- **Per-tenant (and per-user) dataplane keying:** Audit every `map`, cache, connection pool, concurrency semaphore, lock map, OAuth/SigV4 credential cache, status endpoint, and health circuit breaker:
  - Does the key include `tenantID` (and `principal` for `personal`-scoped connections)?
  - Does any error path fall back to a global static alias/credential instead of failing closed?
  - Does any shared mutex get held across DB queries, HTTP calls, or sleeps (cross-tenant head-of-line blocking)?
  - Are per-key lock maps bounded/evicted so tenant/session churn cannot leak memory indefinitely?
- **Inbound auth, RBAC, MFA & CSRF:**
  - Is every non-public HTTP route wrapped in verified auth + tenant context enforcement (never relying on non-blocking `Authenticate` or CSRF-only `RequireOrigin` alone)?
  - Does every mutating cookie-capable route enforce CSRF/Origin checks (including OTLP/telemetry relays and WS upgrades)?
  - Does any handler trust caller-supplied `tenant_id` or `X-Tenant-ID` without verified membership/token binding?
  - Is `domain.Principal` unforgeable outside auth (no production imports of test auth helpers)?
- **Outbound SSRF & HTTP hardening:**
  - Does every outbound HTTP call—especially URLs influenced by caller input, tenant config, OIDC discovery, WebDAV, webhooks, forge APIs, or MCP servers—use `pkg/httpx.NewOutboundClient` (or equivalent post-DNS `DialContext` IP filtering blocking loopback/RFC1918/link-local/metadata, explicit `CheckRedirect`, TLS `MinVersion >= 1.2`, and explicit timeouts)?
  - Reject IP-literal-only URL checks (vulnerable to DNS rebinding).
  - Check HTTP servers for `ReadHeaderTimeout`, `IdleTimeout`, `MaxHeaderBytes`, and bounded request bodies returning `413` on overflow.
- **PostgreSQL RLS & immutability:**
  - Every new tenant table has `tenant_id NOT NULL`, composite `(tenant_id, ...)` PK/FKs, `ENABLE ROW LEVEL SECURITY`, and `FORCE ROW LEVEL SECURITY` tested under a `NOSUPERUSER NOBYPASSRLS` role.
  - Every append-only audit/event table enforces `BEFORE UPDATE`, `BEFORE DELETE`, and `BEFORE TRUNCATE` triggers.
  - Reject `SECURITY DEFINER` functions/triggers that leak cross-tenant row existence via distinct error messages.

---

## 4. Write-to-Effect Reality Check

For every persisted catalog, routing, credential, quota, flow, or policy entity added or modified:

1. **Trace the live dataplane consumer:** Identify the concrete non-CRUD runtime caller (`cp_egress`, `acp_gateway`, `workstream`, `ForgeSync`, `dispatcher`, `worker-daemon`) that reads and enforces the persisted table during live execution.
2. **Audit the behavioral proof:** Verify a two-tenant behavioral test (`control-plane/features/*.feature` or live integration test) mutates the resource through the Control API and asserts that **live runtime execution changes** for Tenant A while Tenant B remains completely unaffected.
3. **Reject fake proofs:** Reject tests that only assert DB/API CRUD read-back, single-tenant mocks, or custom test-only closures that bypass real composition wiring.

---

## 5. Boundary & Scope Check

- **Injectable core services vs. transport vs. admin:**
  - Domain business logic belongs in `control-plane/internal/api/service` (zero `net/http`, zero `api_http`, zero SQL drivers).
  - `control-plane/internal/api/http` stays thin (zero new direct `store.Read`/`store.WithTx` calls; ratchet must only move down).
  - `control-plane/internal/admin` (`ao-control install`) calls `api/service` in-process (zero `net/http`, zero `api_http`).
- **Always-multi-tenant & self-hostable neutrality:**
  - Reject any new `MultiTenant`, `RequireTenant`, or `DefaultTenantID` field/flag or `if !MultiTenant` branch.
  - Reject any cluster-specific topology assumption, hardcoded worker hostname, or external estate-repo coupling.
- **No hardcoded operational cutoffs or unsynced client/server limits:**
  - Reject any new size cap, routing threshold, timeout, or capacity cutoff hardcoded as an unconfigurable magic constant instead of wired to declarative config (`config.yml`, CLI/server flags, env vars, or tenant policy) with `Default*` used solely as the fallback default.
  - Reject silently duplicated limits between CLI and server without server-advertised capability discovery.
- **Unified third-party supply-chain pinning (`versions.yaml`, Invariant #13):**
  - Reject any unpinned/floating external container image tag (`:latest`, `:pg17`, etc.) in Dockerfiles, Kubernetes manifests, or GitHub workflows.
  - Reject any per-tool `*-version.sh` script, hand-duplicated image/binary pin outside `/versions.yaml`, or drift caught by `make deps-check`.
- **Compute vs. domain separation & retired components:**
  - Reject domain workflow state, approval custody, or direct DB/vault access inside `worker-daemon`.
  - Reject any reintroduced retired legacy orchestrator polling/headers/config or AEL-specific parsing inside `ao` runtime binaries (`ao-control`, `ao`, `worker-daemon`, `pkg/workclass`, `acp-broker`).
- **Modular-monolith role isolation & lifecycle hygiene:**
  - `cp_egress` and `acp_gateway` never import SQL persistence, `api_http`, `web_ui`, or Hatchet.
  - Reject untracked `go func()` in handlers and `context.WithoutCancel` detached goroutines; require lifecycle-bound cancellation, `WaitGroup`/`errgroup`, and panic recovery.
  - Reject cross-package leakage of generated Hatchet protobufs outside `worker-daemon/internal/hatchet`.

---

## 6. Exact Adversarial Verification Commands

Run these directly against the branch under review before issuing `VERDICT: APPROVE`:

### Quantitative Reviewer Scorecard & Diff Anti-Bypass Scan

```bash
# Run the deterministic reviewer metrics scorecard (combines archlint -json,
# diff anti-bypass counters, governance/allowlist deltas, feature coverage,
# and newly exported zero-caller internal symbols):
make review-metrics
```

### Full CI-Equivalent Verification

```bash
# 1. Go unit + race tests across every touched module (with real Postgres when DB/store/RLS touched)
AO_REQUIRE_POSTGRES_TESTS=1 go -C control-plane test -race -count=1 ./...
# (Set AO_TEST_POSTGRES_URL & AO_TEST_POSTGRES_ADMIN_URL to a real NOSUPERUSER NOBYPASSRLS Postgres instance;
#  see AGENTS.md "Mandatory Local PostgreSQL & FORCE RLS Verification" for the ephemeral initdb/pg_ctl snippet.)

# 2. Linters across touched Go modules (never run `golangci-lint` at repo root — it skips sub-modules)
make lint
# Or per-module:
# make -C control-plane lint LINTER=golangci-lint
# make -C worker-daemon lint LINTER=golangci-lint

# 3. Cross-module go/analysis analyzers, typed Go AST architecture rules & Godog behavioral specs
make arch-lint
make arch-test
make features

# 4. AEL boundaries, vet, and diff-coverage ratchet
#    Routine PRs MUST pass WITHOUT AEL_ALLOW_SPEC_EDIT=1:
make ael-check
#    Stage 1 .ael/ Architecture PRs only:
#    AEL_ALLOW_SPEC_EDIT=1 make ael-check && ael --no-daemon diff --base origin/main --fail-on-breaking

# 5. Repository hygiene, unified dependency pins, CI scripts & GitHub Actions workflow validation
make deps-check no-placeholder no-personal-hostnames
python3 .github/scripts/test_deps.py
python3 .github/scripts/test_ci_changes.py
python3 .github/scripts/test_ratchet_guard.py
python3 .github/scripts/test_ael_gates.py
actionlint
```

# Design: Multi-Tenant Store & Unit-of-Work Persistence

## Context

`ao-control` persists runtime state in CNPG PostgreSQL (production) and pure-Go SQLite (tests/local dev) via `control-plane/internal/api/store`. Today, `Store` owns `*sql.DB`, exposes `Store.DB()` to `ao-control` and `internal/tokens`, and each method manages its own transaction, preventing cross-repository atomic writes and lacking tenant isolation.

## Goals / Non-Goals

- **Goals:**
  - Single transaction boundary (`Store.WithTx`) with per-entity repositories sharing a `DBTX` (`*sql.DB` or `*sql.Tx`), and zero `*sql.DB` exposure outside `api_store_*` (`Store.DB()` removed; replaced by `Ping`, `TryAdvisoryLock`, and `SystemRepos`).
  - Strict, fail-closed multi-tenant isolation across Go's type system, SQL queries (`WHERE tenant_id = ?`), composite `(tenant_id, id)` PKs/FKs, `tenant_id`-scoped unique constraints, and PostgreSQL `FORCE ROW LEVEL SECURITY` (`USING` + `WITH CHECK` under a `NOBYPASSRLS` role).
  - Unmodified compatibility for existing single-tenant deployments and the E2E suite (`e2e/flows.yaml`) via a seeded `default` tenant and explicit single-tenant binding config, without weakening multi-tenant fail-closed guarantees.
  - Clean AEL state ownership (`api_store_tenant` owns `tenant_ledger`, `api_store_system` owns `system_registry`) with strict `arch/state-access` (`owner_only`).
- **Non-Goals:**
  - Physical database-per-tenant or schema-per-tenant sharding (incompatible with SQLite parity and unnecessary with composite FKs + RLS).
  - SQLAlchemy/Doctrine-style dirty-checking Identity Map or lazy loading (Go idioms favor explicit `Update`/`Create` calls inside `WithTx`).
  - Backwards-compatibility shims for old un-scoped `Store.*` methods.

## Architecture

### 1. Unit-of-Work & Repository Structure

- `DBTX` interface: `ExecContext`, `QueryContext`, `QueryRowContext`.
- `Store` exposes **no** `DB()` accessor and **no** un-scoped entity methods—only:
  - `System(ctx, func(SystemRepos) error) error` (transactional, rollback on error, rollback + re-panic on panic)
  - `Read(ctx, tenantID domain.TenantID, func(Repos) error) error` (always opens a `sql.Tx`—read-only on Postgres—so `set_config('app.tenant_id', $1, true)` is transaction-local and pool-safe; rollback on error or panic + re-panic)
  - `WithTx(ctx, tenantID domain.TenantID, func(Repos) error) error` (read-write tx, auto-commit on `nil`, rollback on error, rollback + re-panic on panic)
  - `Ping(ctx) error` and `TryAdvisoryLock(ctx, key int64) (release func(), acquired bool, err error)` for health checks and HA poll locking.
- **Non-reentrancy guard:** Because SQLite uses `SetMaxOpenConns(1)`, `System`, `Read`, and `WithTx` tag `ctx` with an active-tx marker and fail fast with an error on nested/re-entrant calls instead of deadlocking.
- `Repos` (value struct) holds `WorkRepo`, `ApprovalRepo`, `ExecutionRepo`, `ForgeRepo`, `SessionRepo`, and `ConnectionRepo`, each constructed with unexported `(dbtx, tenantID, dialect, nowFn)`.
- `PlanSyncer` lives in `store/tenant/` (owned by `api_store_tenant`, which declares `uses(openspec)`) and accepts a narrow `TenantTxRunner` interface (`Read`, `WithTx`) rather than `*store.Store` to avoid Go import cycles.
- Repositories never call `BeginTx`, `Commit`, or `Rollback`.

### 2. Table Classification & Schema Constraints

- **Global / System (`SystemRepos` via `api_store_system`):**
  - `schema_migrations`
  - `tenants` (`id TEXT PRIMARY KEY`, `slug TEXT UNIQUE`, `name`, `status`, `created_at`; `005_multi_tenant.sql` seeds `'default'`)
  - `tenant_memberships` (`issuer`, `subject`, `tenant_id REFERENCES tenants(id)`, `roles_json`, `PRIMARY KEY (issuer, subject, tenant_id)`)
  - `control_tokens` (global lookup by `token_hash`, carries `tenant_id NOT NULL CHECK (tenant_id <> '') REFERENCES tenants(id)` for tenant-scoped `Grant` and tenant-scoped `RevokeByJob` / `RevokeByJobAttempt` / `RevokeBySession`)
- **Per-Tenant (`Repos` via `api_store_tenant`, `tenant_id NOT NULL CHECK (tenant_id <> '')` + composite `(tenant_id, id)` keys + Postgres RLS):**
  - `WorkRepo`: `epics` (`UNIQUE (tenant_id, project, change_name)`), `stories` (`stories_project_plan_key_uidx` prefixed with `tenant_id`), `story_dependencies` (`PRIMARY KEY (tenant_id, blocker_id, blocked_id, kind)` + composite FKs to `stories`)
  - `ApprovalRepo`: `approval_audit` (preserving `no_update`/`no_delete` triggers), `hitl_approvals`, `ao_gate_audit`
  - `ExecutionRepo`: `ao_goals`, `workstreams`, `deliveries` (`UNIQUE (tenant_id, plan_key, repository, pr_number)`), `attention_items`
  - `ForgeRepo`: `forge_sync_state` (`PRIMARY KEY (tenant_id, forge_kind, repository)`), `forge_webhook_events` (`PRIMARY KEY (tenant_id, forge_kind, delivery_id)`)
  - `SessionRepo`: `interactive_sessions`, `interactive_session_grants` (composite FK `(tenant_id, session_id)`), `interactive_session_events` (composite FK `(tenant_id, session_id)`)
  - `ConnectionRepo`: `user_provider_connections` (`PRIMARY KEY (tenant_id, principal, provider)`)
- **Postgres RLS Policy Template:**
  - `ALTER TABLE <tbl> ENABLE ROW LEVEL SECURITY; ALTER TABLE <tbl> FORCE ROW LEVEL SECURITY;`
  - Policy using both `USING` and `WITH CHECK`:
    `tenant_id = NULLIF(current_setting('app.tenant_id', true), '')`
  - Runtime DB role MUST be non-superuser and `NOBYPASSRLS`.
- **Postgres & SQLite Migration Strategy (`005_multi_tenant.sql`):**
  - Backfills existing `001`–`004` rows to `'default'`. On Postgres, `ALTER TABLE approval_audit DISABLE TRIGGER approval_audit_no_update` before backfilling and `ENABLE TRIGGER approval_audit_no_update` immediately after.
  - On SQLite, rebuilds tenant-owned tables to replace single-column PKs/FKs with composite `(tenant_id, ...)` PKs/FKs while preserving/recreating all triggers (`approval_audit_no_update`, `approval_audit_no_delete`) and indexes.

### 3. Auth, Non-HTTP Entrypoints & E2E Compatibility

- `domain.Principal` gains `TenantID domain.TenantID` (serialized and verified inside HMAC-SHA256 session cookies). In multi-tenant mode, cookie-authenticated requests (except `local_scrypt`) re-verify `(Issuer, Subject, TenantID)` and roles against `tenant_memberships` via `Store.System` so revoked memberships take effect immediately.
- `resolve_tenant_context` resolves `TenantID` exclusively from verified OIDC/Authentik claims, `tenant_memberships`, or introspected `control_tokens`—never from unverified request parameters. If a user holds multiple `tenant_memberships`, a requested tenant selector is accepted only if present in their verified memberships.
- **Multi-tenant vs Single-tenant/E2E mode:**
  - Controlled explicitly by `--multi-tenant` (default `false` for backwards compatibility with existing single-tenant deployments and the unmodified E2E suite) and `--default-tenant-id` (default `'default'`).
  - When `--multi-tenant=true`, empty `Principal.TenantID` fails closed (`401`/`403`) on all tenant-scoped routes with zero fallback.
  - When `--multi-tenant=false`, static bearer tokens (`--control-token`, `--operator-token`, `--approver-token`, `--event-intake-token`), local scrypt users, and legacy OIDC issuers without a `tenant_id` claim bind explicitly to `DefaultTenantID` (`'default'`).
- **Non-HTTP entrypoints & internal MCPs:**
  - `/api/v1/tokens/*` is a privileged control-plane-internal surface; `MintRequest` and `RevokeRequest` carry `TenantID` (required in multi-tenant mode), and `tokens.Grant` carries `TenantID`.
  - `romcp` (`TokenGrant`, `Identity`, `PlanningStateProvider`) and `workstream` (`TokenGrant`, `CallerIdentity`, `PendingApprovalStore.List(ctx)` / `Get(ctx, id)`, `storeApprovalAdapter`) propagate `TenantID` from token introspection into `ctx` (`domain.Principal`). Un-scoped `romcp` `InternalTokens` are rejected in multi-tenant mode unless paired with a verified tenant context. `/v1/events/intake` and `acp_gateway` resolve `TenantID` from token introspection (or `DefaultTenantID` in single-tenant mode).
  - `ForgeSyncService` resolves `tenant_id` from verified per-tenant `(tenant_id, forge_kind, repository, webhook_secret)` configuration (never from unverified payload fields or a single global secret in multi-tenant mode).
  - `IdleSessionReaper`, `ForgeSyncService.RunPollLoop`, and `PlanSyncer` scope each unit of work to an explicit `TenantID` (iterating tenants via `Store.System` or configured tenant binding).

### 4. AEL Boundary Enforcement

- Package layout: `control-plane/internal/api/store/tenant/` (`api_store_tenant`), `control-plane/internal/api/store/system/` (`api_store_system`), and root `control-plane/internal/api/store/` wiring `Store`.
- `api_store_tenant` owns `State("tenant_ledger")` (`access = "owner_only"`).
- `api_store_system` owns `State("system_registry")` (`access = "owner_only"`).
- `api_http`, `api_domain`, and `attempt_tokens` (`control-plane/internal/tokens/`) forbid `cnpg` (`database/sql`, `pgx`).
- `api_domain` forbids `api_store_tenant` and `api_store_system`.
- `ael.Invariant("tenant_data_isolation")` is preserved by `api_http.resolve_tenant_context` and `api_store_tenant.with_tx`, bound to cross-tenant isolation tests.

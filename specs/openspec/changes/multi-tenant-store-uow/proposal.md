# Change: Multi-Tenant Store & Unit-of-Work Persistence Layer

## Why

The control-plane persistence layer (`control-plane/internal/api/store`) currently holds a concrete `*sql.DB` on `Store`, exposes `Store.DB()` to callers (including `control-plane/internal/tokens/`), scatters `s.db.BeginTx` calls inside individual store methods, and has no company/tenant isolation boundary. Callers in `api_http` cannot compose multi-repository writes into a single atomic transaction, and serving multiple companies from one deployment is not isolated at the type, SQL, or Postgres RLS layers.

Additionally, `work_and_approval_ledger` is currently modeled on `ao_control` while `api_store` writes to it, requiring a non-standard ancestor bypass in `arch/state-access` instead of clean repository state ownership.

## What Changes

- **Unit-of-Work `Store` + `DBTX` + per-entity repositories:** Replace direct `Store` entity methods, `Store.DB()`, and in-method `BeginTx` calls with:
  - `DBTX` interface (`ExecContext`, `QueryContext`, `QueryRowContext`) satisfied by `*sql.DB` and `*sql.Tx`.
  - `Store.System(ctx, func(SystemRepos) error)` for global/system tables (including `tenants`, `tenant_memberships`, and `control_tokens`), `Store.Read(ctx, tenantID, func(Repos) error)`, and `Store.WithTx(ctx, tenantID, func(Repos) error)` for all tenant-scoped reads and atomic multi-repo writes—each with non-reentrancy guards (preventing SQLite `SetMaxOpenConns(1)` deadlocks) and panic-safe rollback+re-panic.
  - `Store.Ping(ctx)` and `Store.TryAdvisoryLock(ctx, key)` so no caller ever touches `*sql.DB`.
  - Per-entity/aggregate repositories (`WorkRepo`, `ApprovalRepo`, `ExecutionRepo`, `ForgeRepo`, `SessionRepo`, `ConnectionRepo`) holding unexported `(dbtx DBTX, tenantID domain.TenantID)`, plus `PlanSyncer` in `store/tenant/` using a narrow `TenantTxRunner` interface to avoid Go/AEL import cycles.
- **Multi-tenant schema & defense-in-depth isolation:**
  - Add global `tenants` and `tenant_memberships` (`PRIMARY KEY (issuer, subject, tenant_id)`) tables; add `tenant_id NOT NULL` to `control_tokens` (global lookup by `token_hash`, tenant-bound `Grant`, `MintRequest`/`RevokeRequest` validation, and tenant-scoped revocation).
  - Add mandatory `tenant_id NOT NULL CHECK (tenant_id <> '')`, composite `(tenant_id, id)` primary/foreign keys, and `tenant_id`-prefixed unique indexes to all 16 tenant-owned tables (`005_multi_tenant.sql` for Postgres and SQLite, disabling/re-enabling `approval_audit` immutability triggers during Postgres backfill and preserving triggers on SQLite table rebuilds).
  - Enable `FORCE ROW LEVEL SECURITY` on all tenant-owned Postgres tables with both `USING` and `WITH CHECK` policies bound to `NULLIF(current_setting('app.tenant_id', true), '')`, enforced against a non-superuser `NOBYPASSRLS` runtime role.
- **Auth, token, MCP & E2E tenant binding:**
  - Add `TenantID domain.TenantID` to `domain.Principal` (including signed session cookies, re-verified against `tenant_memberships` in multi-tenant mode) and `tokens.Grant` / `romcp` / `workstream` introspect identities and `PendingApprovalStore`.
  - Auth middleware resolves `TenantID` exclusively from verified OIDC/Authentik claims, `tenant_memberships`, or introspected `control_tokens`, failing closed (`401`/`403`) in multi-tenant mode (`--multi-tenant=true`) when empty. Single-tenant mode (`--multi-tenant=false`, default for existing deployments and the unmodified E2E suite) binds static bearer tokens and legacy IdP principals to `DefaultTenantID` (`'default'`).
- **AEL architecture enforcement (Stage 1):**
  - Split `api_store` into `api_store_tenant` (`store/tenant`, owns `tenant_ledger`, `access = "owner_only"`) and `api_store_system` (`store/system`, owns `system_registry`, `access = "owner_only"`), with root `store` wiring both, enforcing strict `arch/state-access`, `forbids` on `cnpg` (including `attempt_tokens` / `internal/tokens`), and a bound `tenant_data_isolation` invariant.

## Impact

- Affected specs: `control-plane-store` (new capability spec).
- Affected code (Stage 2): `control-plane/internal/api/domain/`, `control-plane/internal/api/store/` (`store/`, `store/tenant/`, `store/system/`), `control-plane/internal/api/http/`, `control-plane/internal/tokens/`, `control-plane/cmd/ao-control/`.
- Affected `.ael/`: `system.k` and `control_plane/modules.k` (breaking architecture change; requires `CODEOWNERS` review + `ael-breaking-approved` label).

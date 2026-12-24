## ADDED Requirements

### Requirement: Unit-of-Work Store and Per-Entity Repositories

The control-plane persistence layer (`api_store_tenant` and `api_store_system`) SHALL separate connection pool management from query execution using a `DBTX` interface (`ExecContext`, `QueryContext`, `QueryRowContext`), a root `Store`, and focused per-entity/aggregate repositories.

`Store` SHALL expose no `*sql.DB` accessor (`DB()`) and no un-scoped entity query or mutation methods. All persistence operations SHALL enter through `Store.System`, `Store.Read`, or `Store.WithTx` (plus `Store.Ping` and `Store.TryAdvisoryLock` for health/locking). `Store.System`, `Store.Read`, and `Store.WithTx` SHALL enforce non-reentrancy (failing fast on nested calls to prevent SQLite `SetMaxOpenConns(1)` deadlocks) and roll back (re-panicking on panic) on any failure. Individual repository methods SHALL NOT call `BeginTx`, `Commit`, or `Rollback`.

#### Scenario: Atomic cross-repository write succeeds or rolls back together

- **WHEN** an `api_http` handler invokes `Store.WithTx(ctx, tenantID, fn)` and `fn` updates a story via `Repos.Work` and appends an audit record via `Repos.Approvals`
- **THEN** both writes execute on the same `*sql.Tx` and commit atomically if `fn` returns `nil`, or roll back completely if `fn` returns an error or panics (re-panicking after rollback).

#### Scenario: Non-store components cannot bypass Store boundaries

- **WHEN** `api_http`, `api_domain`, or `attempt_tokens` (`control-plane/internal/tokens/`) attempts to import `database/sql`, `pgx`, or declare direct `reads`/`writes` on `tenant_ledger` or `system_registry`
- **THEN** `ael check` fails with `arch/forbidden-dep` or `arch/state-access`.

### Requirement: Multi-Tenant Data Isolation

All 16 tenant-owned tables (`epics`, `stories`, `story_dependencies`, `approval_audit`, `hitl_approvals`, `ao_gate_audit`, `ao_goals`, `workstreams`, `deliveries`, `attention_items`, `forge_sync_state`, `forge_webhook_events`, `interactive_sessions`, `interactive_session_grants`, `interactive_session_events`, and `user_provider_connections`) SHALL include a non-null `tenant_id CHECK (tenant_id <> '')` column, composite `(tenant_id, id)` primary and foreign keys, and `tenant_id`-prefixed unique indexes.

`Store.Read` and `Store.WithTx` SHALL require a non-empty `domain.TenantID`, bind it as an unexported field on `Repos`, include `tenant_id` predicates in every query, and on PostgreSQL always open a transaction (`ReadOnly: true` for `Store.Read`) executing `SELECT set_config('app.tenant_id', $1, true)` so `FORCE ROW LEVEL SECURITY` policies (`USING` and `WITH CHECK` against `NULLIF(current_setting('app.tenant_id', true), '')`, enforced on a `NOBYPASSRLS` runtime role) isolate tenant rows.

#### Scenario: Cross-tenant read or write is rejected

- **WHEN** Tenant A calls `Store.Read` or `Store.WithTx` referencing a `story_id` or `session_id` owned by Tenant B, or attempts an `INSERT` with Tenant B's `tenant_id`
- **THEN** the query returns no rows / not-found, cannot read, update, delete, or create foreign-key links to Tenant B's records, and Postgres RLS `WITH CHECK` rejects mismatched inserts under both SQLite and PostgreSQL (`NOBYPASSRLS`).

#### Scenario: Empty TenantID fails closed

- **WHEN** a caller invokes `Store.Read` or `Store.WithTx` with an empty `domain.TenantID`
- **THEN** `Store` returns a validation error immediately without opening a database transaction.

### Requirement: Global System Tables, Tenant-Scoped Tokens, and Verified Tenant Context

Global/internal tables (`schema_migrations`, `tenants`, `tenant_memberships` with `PRIMARY KEY (issuer, subject, tenant_id)`, and `control_tokens`) SHALL be accessed exclusively via `Store.System`. `control_tokens` SHALL store `tenant_id NOT NULL CHECK (tenant_id <> '')` alongside `token_hash` so token introspection resolves the owning `TenantID` and `RevokeByJob` / `RevokeByJobAttempt` / `RevokeBySession` require and filter by `tenant_id`.

Auth middleware SHALL resolve `Principal.TenantID` solely from verified authentication credentials (OIDC/Authentik claims, `tenant_memberships`, or introspected tokens) and reject tenant-scoped requests with `401`/`403` when `Principal.TenantID` is empty in multi-tenant mode. Single-tenant compatibility mode MAY bind static bearer tokens and legacy single-tenant IdP principals to a seeded `default` tenant so the existing E2E suite passes unmodified.

#### Scenario: Unverified request parameter cannot switch tenants

- **WHEN** an authenticated Tenant A principal sends a request containing a Tenant B identifier in a query parameter or request body
- **THEN** `Store.Read` and `Store.WithTx` still execute strictly under Tenant A's `Principal.TenantID` (or the handler rejects the mismatch with `403`).

#### Scenario: Cross-tenant token revocation is prevented

- **WHEN** Tenant A and Tenant B both have active `control_tokens` for `job = "story-1"` and Tenant A triggers `RevokeByJob(ctx, tenantA, "story-1")`
- **THEN** only Tenant A's token rows are deleted and Tenant B's active token remains valid on introspection.

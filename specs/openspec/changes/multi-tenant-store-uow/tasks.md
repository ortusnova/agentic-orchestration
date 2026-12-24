# Tasks: Multi-Tenant Store & Unit-of-Work Persistence

## Stage 1 — Spec & Architecture (This PR)

- [x] Review and harden OpenSpec change `multi-tenant-store-uow` (`proposal.md`, `design.md`, `specs/control-plane-store/spec.md`)
- [x] Update `.ael/system.k` and `.ael/control_plane/modules.k` with `api_store_tenant`, `api_store_system`, `tenant_data_isolation` invariant, `forbids` (including `attempt_tokens` on `cnpg`), and `State` ownership (plus `doc.go` package stubs for `store/tenant` and `store/system`)
- [ ] Verify with `AEL_ALLOW_SPEC_EDIT=1 make lint` and `ael --no-daemon diff --base origin/main --fail-on-breaking`
- [ ] Obtain `CODEOWNERS` review and `ael-breaking-approved` label

## Stage 2 — Implementation (Follow-up PR)

- [ ] Add `domain.TenantID`, `domain.Tenant`, `domain.TenantMembership`, and `Principal.TenantID` in `control-plane/internal/api/domain/`
- [ ] Add `005_multi_tenant.sql` migrations for both `postgres/` (`FORCE ROW LEVEL SECURITY` with `USING` + `WITH CHECK`, `CHECK (tenant_id <> '')`, seeded `'default'` tenant) and `sqlite/` (table rebuilds preserving triggers + composite unique indexes)
- [ ] Refactor `control-plane/internal/api/store/` into `store/` (`Store` with `System`, `Read`, `WithTx`, `Ping`, `TryAdvisoryLock`, non-reentrancy guard, no `DB()`), `store/system/` (`SystemRepos` including `control_tokens`), and `store/tenant/` (`Repos`: `WorkRepo`, `ApprovalRepo`, `ExecutionRepo`, `ForgeRepo`, `SessionRepo`, `ConnectionRepo`, and `PlanSyncer` via `TenantTxRunner`)
- [ ] Migrate `control-plane/internal/tokens/` (`SQLStore` -> `SystemRepos`) and add `TenantID` to `tokens.Grant`, `MintRequest`, `RevokeRequest`, and revocation methods
- [ ] Update `api_http` auth middleware (`resolve_tenant_context`, cookie membership re-verification, `--multi-tenant` default `false` / `--default-tenant-id=default` for E2E compatibility), handlers, `romcp` (`TokenGrant`, `Identity`, `PlanningStateProvider` ctx), `workstream` (`PendingApprovalStore`, `storeApprovalAdapter`), `ForgeSyncService` (per-tenant webhook secret/repo config), `IdleSessionReaper`, and `cmd/ao-control`
- [ ] Add `TestCrossTenantIsolation` suite covering SQLite and PostgreSQL RLS (verified under a `NOBYPASSRLS` role) and update `impl.Bind(ref.invariant("tenant_data_isolation"))` in `.ael/system.k` (with `AEL_ALLOW_SPEC_EDIT=1` if binding `.ael/system.k`)
- [ ] Verify with `make lint`, full control-plane test suite, and unmodified E2E suite (`e2e/flows.yaml`)

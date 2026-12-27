-- Versioned CNPG PostgreSQL migration 009: eliminate cross-tenant existence
-- oracle in story_dependencies_tenant_fk_check() (switch SECURITY DEFINER ->
-- SECURITY INVOKER and remove cross-tenant probing) and add BEFORE TRUNCATE
-- statement triggers across all 5 append-only audit/event tables and tenants.

-- ============================================================================
-- 1. Remove SECURITY DEFINER cross-tenant existence oracle on story_dependencies
-- ============================================================================
-- Forward references to not-yet-created blocker_id values are permitted on
-- native story creation. Checking tenant_id <> NEW.tenant_id under SECURITY
-- DEFINER allowed a tenant to distinguish "ID does not exist" from "ID belongs
-- to another tenant". Under FORCE ROW LEVEL SECURITY + tenant_id joins, an
-- unresolved blocker_id in tenant B can never resolve to tenant A's rows, so
-- enforcing same-tenant blocked_id under SECURITY INVOKER closes the oracle
-- without breaking forward references.

CREATE OR REPLACE FUNCTION story_dependencies_tenant_fk_check() RETURNS trigger
SECURITY INVOKER SET search_path = public, pg_temp AS $$
BEGIN
  IF NEW.blocker_id = '' OR NEW.blocked_id = '' OR NEW.blocker_id = NEW.blocked_id THEN
    RAISE EXCEPTION 'story_dependencies invalid edge (% -> %)', NEW.blocker_id, NEW.blocked_id
      USING ERRCODE = 'check_violation';
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM stories WHERE tenant_id = NEW.tenant_id AND id = NEW.blocked_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.blocked_id
  ) THEN
    RAISE EXCEPTION 'story_dependencies composite tenant FK violation: blocked (%, %) not found', NEW.tenant_id, NEW.blocked_id
      USING ERRCODE = 'foreign_key_violation';
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS story_dependencies_tenant_fk ON story_dependencies;
CREATE TRIGGER story_dependencies_tenant_fk
  AFTER INSERT OR UPDATE ON story_dependencies
  FOR EACH ROW EXECUTE FUNCTION story_dependencies_tenant_fk_check();

-- ============================================================================
-- 2. BEFORE TRUNCATE statement triggers on all 5 append-only tables & tenants
-- ============================================================================
-- PostgreSQL TRUNCATE bypasses BEFORE DELETE row triggers; statement-level
-- BEFORE TRUNCATE triggers close that audit/custody bypass completely.

DO $$
DECLARE
  tbl TEXT;
BEGIN
  FOREACH tbl IN ARRAY ARRAY[
    'approval_audit',
    'ao_gate_audit',
    'forge_webhook_events',
    'interactive_session_events',
    'usage_records'
  ]
  LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', tbl || '_no_truncate', tbl);
    EXECUTE format(
      'CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION ao_append_only_immutable()',
      tbl || '_no_truncate', tbl
    );
  END LOOP;
END
$$;

CREATE OR REPLACE FUNCTION tenants_no_truncate_guard() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION 'tenants cannot be truncated'
    USING ERRCODE = 'check_violation';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS tenants_no_truncate ON tenants;
CREATE TRIGGER tenants_no_truncate
  BEFORE TRUNCATE ON tenants
  FOR EACH STATEMENT EXECUTE FUNCTION tenants_no_truncate_guard();

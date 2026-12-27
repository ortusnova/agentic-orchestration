-- Versioned CNPG PostgreSQL migration 008: immutable sole superadmin platform
-- tenant enforcement (decision.pre_http_superadmin_tenant_install).
--
-- Guarantees at the database layer:
--   1. At most one tenant may have is_platform_admin = TRUE (partial unique index).
--   2. Once created, is_platform_admin is immutable (cannot be promoted or demoted).
--   3. The superadmin platform tenant cannot be suspended or deleted.

ALTER TABLE tenants
  ADD COLUMN IF NOT EXISTS is_platform_admin BOOLEAN NOT NULL DEFAULT FALSE;

CREATE UNIQUE INDEX IF NOT EXISTS tenants_single_platform_admin_idx
  ON tenants (is_platform_admin)
  WHERE is_platform_admin = TRUE;

CREATE OR REPLACE FUNCTION tenants_platform_admin_guard() RETURNS trigger AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    IF OLD.is_platform_admin THEN
      RAISE EXCEPTION 'superadmin platform tenant % cannot be deleted', OLD.id
        USING ERRCODE = 'check_violation';
    END IF;
    RETURN OLD;
  END IF;

  IF TG_OP = 'UPDATE' THEN
    IF OLD.is_platform_admin IS DISTINCT FROM NEW.is_platform_admin THEN
      RAISE EXCEPTION 'tenants.is_platform_admin is immutable for tenant %', OLD.id
        USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.is_platform_admin AND NEW.status <> 'active' THEN
      RAISE EXCEPTION 'superadmin platform tenant % cannot be suspended', OLD.id
        USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
  END IF;

  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS tenants_platform_admin_no_update ON tenants;
CREATE TRIGGER tenants_platform_admin_no_update
  BEFORE UPDATE ON tenants
  FOR EACH ROW EXECUTE FUNCTION tenants_platform_admin_guard();

DROP TRIGGER IF EXISTS tenants_platform_admin_no_delete ON tenants;
CREATE TRIGGER tenants_platform_admin_no_delete
  BEFORE DELETE ON tenants
  FOR EACH ROW EXECUTE FUNCTION tenants_platform_admin_guard();

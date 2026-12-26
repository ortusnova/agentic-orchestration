-- Versioned SQLite fallback migration 008: immutable sole superadmin platform
-- tenant enforcement (mirrors postgres/008_platform_admin_tenant.sql).

ALTER TABLE tenants
  ADD COLUMN is_platform_admin INTEGER NOT NULL DEFAULT 0 CHECK (is_platform_admin IN (0, 1));

CREATE UNIQUE INDEX IF NOT EXISTS tenants_single_platform_admin_idx
  ON tenants (is_platform_admin)
  WHERE is_platform_admin = 1;

CREATE TRIGGER IF NOT EXISTS tenants_platform_admin_no_update_flag
  BEFORE UPDATE ON tenants
  WHEN OLD.is_platform_admin <> NEW.is_platform_admin
BEGIN
  SELECT RAISE(ABORT, 'tenants.is_platform_admin is immutable');
END;

CREATE TRIGGER IF NOT EXISTS tenants_platform_admin_no_suspend
  BEFORE UPDATE ON tenants
  WHEN OLD.is_platform_admin = 1 AND NEW.status <> 'active'
BEGIN
  SELECT RAISE(ABORT, 'superadmin platform tenant cannot be suspended');
END;

CREATE TRIGGER IF NOT EXISTS tenants_platform_admin_no_delete
  BEFORE DELETE ON tenants
  WHEN OLD.is_platform_admin = 1
BEGIN
  SELECT RAISE(ABORT, 'superadmin platform tenant cannot be deleted');
END;

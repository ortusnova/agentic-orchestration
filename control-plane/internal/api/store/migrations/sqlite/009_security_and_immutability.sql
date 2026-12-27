-- Versioned SQLite fallback migration 009: eliminate cross-tenant existence
-- oracle in story_dependencies triggers (mirrors
-- migrations/postgres/009_security_and_immutability.sql and maintains exact
-- migration version parity with PostgreSQL; SQLite has no TRUNCATE statement
-- and already enforces BEFORE DELETE immutability triggers from 003/007/008).

DROP TRIGGER IF EXISTS story_dependencies_tenant_fk_ins;
CREATE TRIGGER story_dependencies_tenant_fk_ins
  BEFORE INSERT ON story_dependencies
BEGIN
  SELECT RAISE(ABORT, 'story_dependencies invalid edge')
  WHERE NEW.blocker_id = '' OR NEW.blocked_id = '' OR NEW.blocker_id = NEW.blocked_id;
  SELECT RAISE(ABORT, 'story_dependencies composite tenant FK violation: blocked not found')
  WHERE NOT EXISTS (
    SELECT 1 FROM stories WHERE tenant_id = NEW.tenant_id AND id = NEW.blocked_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.blocked_id
  );
END;

DROP TRIGGER IF EXISTS story_dependencies_tenant_fk_upd;
CREATE TRIGGER story_dependencies_tenant_fk_upd
  BEFORE UPDATE ON story_dependencies
BEGIN
  SELECT RAISE(ABORT, 'story_dependencies invalid edge')
  WHERE NEW.blocker_id = '' OR NEW.blocked_id = '' OR NEW.blocker_id = NEW.blocked_id;
  SELECT RAISE(ABORT, 'story_dependencies composite tenant FK violation: blocked not found')
  WHERE NOT EXISTS (
    SELECT 1 FROM stories WHERE tenant_id = NEW.tenant_id AND id = NEW.blocked_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.blocked_id
  );
END;

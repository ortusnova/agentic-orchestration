-- Versioned CNPG PostgreSQL migration 007: append-only immutability triggers
-- across all remaining audit/event/metering tables, composite tenant
-- referential integrity on stories/story_dependencies/hitl_approvals,
-- soft-delete tombstone on interactive_sessions (preserving immutable
-- interactive_session_events), workstream flow/parent/stage/goal/story
-- columns, and new execution_attempts + provider_routes tables with
-- PostgreSQL FORCE ROW LEVEL SECURITY.

-- ============================================================================
-- 1. Immutability Triggers on Append-Only Tables (Invariant 9)
-- ============================================================================

CREATE OR REPLACE FUNCTION ao_append_only_immutable() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION '% is append-only and cannot be modified or deleted', TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;

DO $$
DECLARE
  tbl TEXT;
BEGIN
  FOREACH tbl IN ARRAY ARRAY[
    'ao_gate_audit',
    'forge_webhook_events',
    'interactive_session_events',
    'usage_records'
  ]
  LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', tbl || '_no_update', tbl);
    EXECUTE format(
      'CREATE TRIGGER %I BEFORE UPDATE ON %I FOR EACH ROW EXECUTE FUNCTION ao_append_only_immutable()',
      tbl || '_no_update', tbl
    );
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I', tbl || '_no_delete', tbl);
    EXECUTE format(
      'CREATE TRIGGER %I BEFORE DELETE ON %I FOR EACH ROW EXECUTE FUNCTION ao_append_only_immutable()',
      tbl || '_no_delete', tbl
    );
  END LOOP;
END
$$;

-- Soft-delete tombstone on interactive_sessions so session deletion never
-- destroys immutable interactive_session_events rows.
ALTER TABLE interactive_sessions
  ADD COLUMN IF NOT EXISTS deleted_at DOUBLE PRECISION;

ALTER TABLE interactive_session_events
  DROP CONSTRAINT IF EXISTS interactive_session_events_tenant_session_fkey;
ALTER TABLE interactive_session_events
  ADD CONSTRAINT interactive_session_events_tenant_session_fkey
  FOREIGN KEY (tenant_id, session_id) REFERENCES interactive_sessions (tenant_id, id) ON DELETE RESTRICT;

-- ============================================================================
-- 2. Composite (tenant_id, ...) Integrity on stories, story_dependencies,
--    and hitl_approvals
-- ============================================================================

-- hitl_approvals.approval_audit_id (nullable when pending; composite FK enforced when non-null)
ALTER TABLE hitl_approvals
  DROP CONSTRAINT IF EXISTS hitl_approvals_tenant_audit_fkey;
ALTER TABLE hitl_approvals
  ADD CONSTRAINT hitl_approvals_tenant_audit_fkey
  FOREIGN KEY (tenant_id, approval_audit_id) REFERENCES approval_audit (tenant_id, id);

-- stories.epic_id (empty string allowed for standalone native stories;
-- non-empty epic_id must reference an epic in the same tenant)
CREATE OR REPLACE FUNCTION stories_tenant_epic_fk_check() RETURNS trigger AS $$
BEGIN
  IF NEW.epic_id <> '' THEN
    IF NOT EXISTS (
      SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.epic_id
    ) THEN
      RAISE EXCEPTION 'stories composite tenant FK violation: epic (%, %) not found', NEW.tenant_id, NEW.epic_id
        USING ERRCODE = 'foreign_key_violation';
    END IF;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS stories_tenant_epic_fk ON stories;
CREATE TRIGGER stories_tenant_epic_fk
  AFTER INSERT OR UPDATE ON stories
  FOR EACH ROW EXECUTE FUNCTION stories_tenant_epic_fk_check();

-- story_dependencies: blocked_id must belong to NEW.tenant_id (stories or
-- epics), must not self-reference, and blocker_id must not reference another
-- tenant's story/epic without belonging to NEW.tenant_id (allowing forward
-- references on native story creation while blocking cross-tenant links).
CREATE OR REPLACE FUNCTION story_dependencies_tenant_fk_check() RETURNS trigger
SECURITY DEFINER SET search_path = public, pg_temp AS $$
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
  IF NOT EXISTS (
    SELECT 1 FROM stories WHERE tenant_id = NEW.tenant_id AND id = NEW.blocker_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.blocker_id
  ) AND EXISTS (
    SELECT 1 FROM stories WHERE tenant_id <> NEW.tenant_id AND id = NEW.blocker_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id <> NEW.tenant_id AND id = NEW.blocker_id
  ) THEN
    RAISE EXCEPTION 'story_dependencies cross-tenant blocker violation: blocker % belongs to another tenant', NEW.blocker_id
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
-- 3. Workstream Runtime Wiring Columns
-- ============================================================================

ALTER TABLE workstreams
  ADD COLUMN IF NOT EXISTS flow_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN IF NOT EXISTS parent_workstream_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN IF NOT EXISTS current_stage TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN IF NOT EXISTS goal_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN IF NOT EXISTS story_id TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS workstreams_flow_idx
  ON workstreams (tenant_id, flow_id) WHERE flow_id <> '';
CREATE INDEX IF NOT EXISTS workstreams_parent_idx
  ON workstreams (tenant_id, parent_workstream_id) WHERE parent_workstream_id <> '';
CREATE INDEX IF NOT EXISTS workstreams_goal_idx
  ON workstreams (tenant_id, goal_id) WHERE goal_id <> '';
CREATE INDEX IF NOT EXISTS workstreams_story_idx
  ON workstreams (tenant_id, story_id) WHERE story_id <> '';

-- ============================================================================
-- 4. New Tenant Tables: execution_attempts & provider_routes
-- ============================================================================

CREATE TABLE IF NOT EXISTS execution_attempts (
  tenant_id       TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id              TEXT NOT NULL CHECK (id <> ''),
  workstream_id   TEXT NOT NULL DEFAULT '',
  story_id        TEXT NOT NULL DEFAULT '',
  session_id      TEXT NOT NULL DEFAULT '',
  attempt_number  INTEGER NOT NULL DEFAULT 1 CHECK (attempt_number >= 1),
  workflow_run_id TEXT NOT NULL DEFAULT '',
  worker_id       TEXT NOT NULL DEFAULT '',
  sandbox_runtime TEXT NOT NULL DEFAULT '',
  workclass       TEXT NOT NULL DEFAULT '',
  status          TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  error_message   TEXT NOT NULL DEFAULT '',
  metadata_json   JSONB NOT NULL DEFAULT '{}'::jsonb,
  started_at      DOUBLE PRECISION NOT NULL,
  completed_at    DOUBLE PRECISION,
  updated_at      DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id)
);

CREATE INDEX IF NOT EXISTS execution_attempts_workstream_idx
  ON execution_attempts (tenant_id, workstream_id, attempt_number ASC) WHERE workstream_id <> '';
CREATE INDEX IF NOT EXISTS execution_attempts_story_idx
  ON execution_attempts (tenant_id, story_id, attempt_number ASC) WHERE story_id <> '';
CREATE INDEX IF NOT EXISTS execution_attempts_status_idx
  ON execution_attempts (tenant_id, status, started_at DESC);

CREATE TABLE IF NOT EXISTS provider_routes (
  tenant_id      TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id             TEXT NOT NULL CHECK (id <> ''),
  alias          TEXT NOT NULL CHECK (alias <> ''),
  provider       TEXT NOT NULL CHECK (provider <> ''),
  model          TEXT NOT NULL CHECK (model <> ''),
  billing_mode   TEXT NOT NULL DEFAULT 'api' CHECK (billing_mode IN ('api', 'metered', 'subscription', 'local')),
  priority       INTEGER NOT NULL DEFAULT 100 CHECK (priority >= 0),
  enabled        INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
  fallback_alias TEXT NOT NULL DEFAULT '',
  metadata_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at     DOUBLE PRECISION NOT NULL,
  updated_at     DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, alias, provider, model)
);

CREATE INDEX IF NOT EXISTS provider_routes_alias_idx
  ON provider_routes (tenant_id, alias, enabled, priority ASC);

-- ============================================================================
-- 5. PostgreSQL FORCE ROW LEVEL SECURITY on New Tenant Tables
-- ============================================================================

DO $$
DECLARE
  tbl TEXT;
BEGIN
  FOREACH tbl IN ARRAY ARRAY[
    'execution_attempts',
    'provider_routes'
  ]
  LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', tbl);
    EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', tbl);
    EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', tbl);
    EXECUTE format(
      'CREATE POLICY tenant_isolation ON %I USING (tenant_id = NULLIF(current_setting(''app.tenant_id'', true), '''')) WITH CHECK (tenant_id = NULLIF(current_setting(''app.tenant_id'', true), ''''))',
      tbl
    );
  END LOOP;
END
$$;

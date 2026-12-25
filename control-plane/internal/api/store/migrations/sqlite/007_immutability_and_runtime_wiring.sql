-- Versioned SQLite fallback migration 007: append-only immutability triggers
-- across all remaining audit/event/metering tables, composite tenant
-- referential integrity triggers on stories/story_dependencies/hitl_approvals,
-- soft-delete tombstone on interactive_sessions, workstream flow/parent/stage/
-- goal/story columns, and new execution_attempts + provider_routes tables.
-- Mirrors migrations/postgres/007_immutability_and_runtime_wiring.sql.

-- ============================================================================
-- 1. Immutability Triggers on Append-Only Tables (Invariant 9)
-- ============================================================================

CREATE TRIGGER IF NOT EXISTS ao_gate_audit_no_update
  BEFORE UPDATE ON ao_gate_audit
BEGIN
  SELECT RAISE(ABORT, 'ao_gate_audit is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS ao_gate_audit_no_delete
  BEFORE DELETE ON ao_gate_audit
BEGIN
  SELECT RAISE(ABORT, 'ao_gate_audit is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS forge_webhook_events_no_update
  BEFORE UPDATE ON forge_webhook_events
BEGIN
  SELECT RAISE(ABORT, 'forge_webhook_events is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS forge_webhook_events_no_delete
  BEFORE DELETE ON forge_webhook_events
BEGIN
  SELECT RAISE(ABORT, 'forge_webhook_events is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS interactive_session_events_no_update
  BEFORE UPDATE ON interactive_session_events
BEGIN
  SELECT RAISE(ABORT, 'interactive_session_events is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS interactive_session_events_no_delete
  BEFORE DELETE ON interactive_session_events
BEGIN
  SELECT RAISE(ABORT, 'interactive_session_events is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS usage_records_no_update
  BEFORE UPDATE ON usage_records
BEGIN
  SELECT RAISE(ABORT, 'usage_records is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS usage_records_no_delete
  BEFORE DELETE ON usage_records
BEGIN
  SELECT RAISE(ABORT, 'usage_records is append-only and cannot be modified or deleted');
END;

-- Soft-delete tombstone on interactive_sessions so session deletion preserves
-- immutable interactive_session_events rows.
ALTER TABLE interactive_sessions
  ADD COLUMN deleted_at REAL;

-- ============================================================================
-- 2. Composite (tenant_id, ...) Integrity on stories, story_dependencies,
--    and hitl_approvals
-- ============================================================================

CREATE TRIGGER IF NOT EXISTS hitl_approvals_tenant_audit_fk_ins
  BEFORE INSERT ON hitl_approvals
  WHEN NEW.approval_audit_id IS NOT NULL
BEGIN
  SELECT RAISE(ABORT, 'hitl_approvals composite tenant FK violation: approval_audit not found')
  WHERE NOT EXISTS (
    SELECT 1 FROM approval_audit WHERE tenant_id = NEW.tenant_id AND id = NEW.approval_audit_id
  );
END;

CREATE TRIGGER IF NOT EXISTS hitl_approvals_tenant_audit_fk_upd
  BEFORE UPDATE ON hitl_approvals
  WHEN NEW.approval_audit_id IS NOT NULL
BEGIN
  SELECT RAISE(ABORT, 'hitl_approvals composite tenant FK violation: approval_audit not found')
  WHERE NOT EXISTS (
    SELECT 1 FROM approval_audit WHERE tenant_id = NEW.tenant_id AND id = NEW.approval_audit_id
  );
END;

CREATE TRIGGER IF NOT EXISTS stories_tenant_epic_fk_ins
  BEFORE INSERT ON stories
  WHEN NEW.epic_id <> ''
BEGIN
  SELECT RAISE(ABORT, 'stories composite tenant FK violation: epic not found')
  WHERE NOT EXISTS (
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.epic_id
  );
END;

CREATE TRIGGER IF NOT EXISTS stories_tenant_epic_fk_upd
  BEFORE UPDATE ON stories
  WHEN NEW.epic_id <> ''
BEGIN
  SELECT RAISE(ABORT, 'stories composite tenant FK violation: epic not found')
  WHERE NOT EXISTS (
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.epic_id
  );
END;

CREATE TRIGGER IF NOT EXISTS story_dependencies_tenant_fk_ins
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
  SELECT RAISE(ABORT, 'story_dependencies cross-tenant blocker violation')
  WHERE NOT EXISTS (
    SELECT 1 FROM stories WHERE tenant_id = NEW.tenant_id AND id = NEW.blocker_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.blocker_id
  ) AND EXISTS (
    SELECT 1 FROM stories WHERE tenant_id <> NEW.tenant_id AND id = NEW.blocker_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id <> NEW.tenant_id AND id = NEW.blocker_id
  );
END;

CREATE TRIGGER IF NOT EXISTS story_dependencies_tenant_fk_upd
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
  SELECT RAISE(ABORT, 'story_dependencies cross-tenant blocker violation')
  WHERE NOT EXISTS (
    SELECT 1 FROM stories WHERE tenant_id = NEW.tenant_id AND id = NEW.blocker_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id = NEW.tenant_id AND id = NEW.blocker_id
  ) AND EXISTS (
    SELECT 1 FROM stories WHERE tenant_id <> NEW.tenant_id AND id = NEW.blocker_id
    UNION ALL
    SELECT 1 FROM epics WHERE tenant_id <> NEW.tenant_id AND id = NEW.blocker_id
  );
END;

-- ============================================================================
-- 3. Workstream Runtime Wiring Columns
-- ============================================================================

ALTER TABLE workstreams
  ADD COLUMN flow_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN parent_workstream_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN current_stage TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN goal_id TEXT NOT NULL DEFAULT '';
ALTER TABLE workstreams
  ADD COLUMN story_id TEXT NOT NULL DEFAULT '';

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
  metadata_json   TEXT NOT NULL DEFAULT '{}',
  started_at      REAL NOT NULL,
  completed_at    REAL,
  updated_at      REAL NOT NULL,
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
  metadata_json  TEXT NOT NULL DEFAULT '{}',
  created_at     REAL NOT NULL,
  updated_at     REAL NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, alias, provider, model)
);

CREATE INDEX IF NOT EXISTS provider_routes_alias_idx
  ON provider_routes (tenant_id, alias, enabled, priority ASC);

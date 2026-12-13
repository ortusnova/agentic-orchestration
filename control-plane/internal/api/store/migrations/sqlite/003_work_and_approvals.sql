-- Versioned SQLite fallback migration 003: work ledger, RBAC append-only
-- approval audit, durable HITL approvals, and retirement of legacy
-- attention_signed_git_readonly per decision.rbac_and_postgres_approval_custody.

-- SQLite does not support ALTER TABLE ... DROP CONSTRAINT; rebuild attention_items
-- in place without CONSTRAINT attention_signed_git_readonly while preserving rows.
CREATE TABLE attention_items_v3 (
  id                TEXT PRIMARY KEY,
  kind              TEXT NOT NULL,
  category          TEXT NOT NULL DEFAULT 'runtime' CHECK (category IN ('runtime', 'backlog')),
  source            TEXT NOT NULL DEFAULT '',
  severity          TEXT NOT NULL DEFAULT 'medium' CHECK (severity IN ('critical', 'high', 'medium', 'low')),
  title             TEXT NOT NULL,
  summary           TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected', 'resolved')),
  decision_mode     TEXT NOT NULL DEFAULT 'runtime_hitl' CHECK (decision_mode IN ('runtime_hitl', 'signed_git', 'informational')),
  decision_command  TEXT NOT NULL DEFAULT '',
  workstream_id     TEXT NOT NULL DEFAULT '',
  gate_id           TEXT NOT NULL DEFAULT '',
  project           TEXT NOT NULL DEFAULT '',
  environment       TEXT NOT NULL DEFAULT '',
  url               TEXT NOT NULL DEFAULT '',
  dedup_key         TEXT NOT NULL DEFAULT '',
  metadata_json     TEXT NOT NULL DEFAULT '{}',
  created_at        REAL NOT NULL,
  updated_at        REAL NOT NULL,
  resolved_at       REAL,
  resolved_by       TEXT NOT NULL DEFAULT '',
  resolution        TEXT NOT NULL DEFAULT '',
  resolution_reason TEXT NOT NULL DEFAULT ''
);

INSERT INTO attention_items_v3 (
  id, kind, category, source, severity, title, summary, status, decision_mode,
  decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
  metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
)
SELECT
  id, kind, category, source, severity, title, summary, status, decision_mode,
  decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
  metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
FROM attention_items;

DROP TABLE attention_items;
ALTER TABLE attention_items_v3 RENAME TO attention_items;

CREATE INDEX IF NOT EXISTS attention_items_status_idx ON attention_items (status);
CREATE INDEX IF NOT EXISTS attention_items_kind_idx ON attention_items (kind);
CREATE INDEX IF NOT EXISTS attention_items_gate_id_idx ON attention_items (gate_id);
CREATE INDEX IF NOT EXISTS attention_items_project_status_idx ON attention_items (project, status);
CREATE INDEX IF NOT EXISTS attention_items_category_status_idx ON attention_items (category, status);

CREATE TABLE IF NOT EXISTS epics (
  id                TEXT PRIMARY KEY,
  project           TEXT NOT NULL DEFAULT '',
  change_name       TEXT NOT NULL,
  title             TEXT NOT NULL,
  body              TEXT NOT NULL DEFAULT '',
  source            TEXT NOT NULL DEFAULT 'openspec' CHECK (source IN ('openspec', 'native')),
  has_spec          INTEGER NOT NULL DEFAULT 0 CHECK (has_spec IN (0, 1)),
  depth             INTEGER NOT NULL DEFAULT 0,
  source_digest     TEXT NOT NULL DEFAULT '',
  metadata_json     TEXT NOT NULL DEFAULT '{}',
  created_at        REAL NOT NULL,
  updated_at        REAL NOT NULL,
  UNIQUE (project, change_name)
);

CREATE INDEX IF NOT EXISTS epics_project_idx ON epics (project, depth ASC, change_name ASC);

CREATE TABLE IF NOT EXISTS stories (
  id                       TEXT PRIMARY KEY,
  plan_key                 TEXT NOT NULL DEFAULT '',
  epic_id                  TEXT NOT NULL DEFAULT '',
  project                  TEXT NOT NULL DEFAULT '',
  change_name              TEXT NOT NULL DEFAULT '',
  story_key                TEXT NOT NULL DEFAULT '',
  title                    TEXT NOT NULL,
  body                     TEXT NOT NULL DEFAULT '',
  deliverable_kind         TEXT NOT NULL DEFAULT 'story',
  source                   TEXT NOT NULL DEFAULT 'openspec' CHECK (source IN ('openspec', 'native')),
  status                   TEXT NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'approved', 'queued', 'running', 'delivered', 'rejected', 'canceled')),
  repository               TEXT NOT NULL DEFAULT '',
  review_mode              TEXT NOT NULL DEFAULT 'human',
  depth                    INTEGER NOT NULL DEFAULT 0,
  has_spec                 INTEGER NOT NULL DEFAULT 0 CHECK (has_spec IN (0, 1)),
  covers_json              TEXT NOT NULL DEFAULT '[]',
  acceptance_criteria_json TEXT NOT NULL DEFAULT '[]',
  story_digest             TEXT NOT NULL DEFAULT '',
  approved_digest          TEXT NOT NULL DEFAULT '',
  needs_reapproval         INTEGER NOT NULL DEFAULT 0 CHECK (needs_reapproval IN (0, 1)),
  supersedes               TEXT NOT NULL DEFAULT '',
  delivered_by_json        TEXT NOT NULL DEFAULT '[]',
  metadata_json            TEXT NOT NULL DEFAULT '{}',
  created_by               TEXT NOT NULL DEFAULT '',
  created_at               REAL NOT NULL,
  updated_at               REAL NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS stories_project_plan_key_uidx
  ON stories (project, plan_key) WHERE plan_key <> '';
CREATE INDEX IF NOT EXISTS stories_project_status_idx ON stories (project, status);
CREATE INDEX IF NOT EXISTS stories_epic_idx ON stories (epic_id);
CREATE INDEX IF NOT EXISTS stories_change_idx ON stories (project, change_name);

CREATE TABLE IF NOT EXISTS story_dependencies (
  blocker_id        TEXT NOT NULL,
  blocked_id        TEXT NOT NULL,
  kind              TEXT NOT NULL DEFAULT 'blocks' CHECK (kind IN ('blocks', 'epic_blocks')),
  created_at        REAL NOT NULL,
  PRIMARY KEY (blocker_id, blocked_id, kind)
);

CREATE INDEX IF NOT EXISTS story_dependencies_blocked_idx ON story_dependencies (blocked_id);
CREATE INDEX IF NOT EXISTS story_dependencies_blocker_idx ON story_dependencies (blocker_id);

CREATE TABLE IF NOT EXISTS approval_audit (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  story_id          TEXT NOT NULL DEFAULT '',
  gate_id           TEXT NOT NULL DEFAULT '',
  principal         TEXT NOT NULL,
  principal_key     TEXT NOT NULL DEFAULT '',
  principal_name    TEXT NOT NULL DEFAULT '',
  roles_json        TEXT NOT NULL DEFAULT '[]',
  auth_method       TEXT NOT NULL,
  amr_json          TEXT NOT NULL DEFAULT '[]',
  decision          TEXT NOT NULL CHECK (decision IN ('approve', 'reject', 'cancel')),
  reason            TEXT NOT NULL DEFAULT '',
  story_digest      TEXT NOT NULL DEFAULT '',
  created_at        REAL NOT NULL,
  CHECK (story_id <> '' OR gate_id <> '')
);

CREATE INDEX IF NOT EXISTS approval_audit_story_idx ON approval_audit (story_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_gate_idx ON approval_audit (gate_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_principal_idx ON approval_audit (principal, created_at DESC);

CREATE TRIGGER IF NOT EXISTS approval_audit_no_update
  BEFORE UPDATE ON approval_audit
BEGIN
  SELECT RAISE(ABORT, 'approval_audit is append-only and cannot be modified or deleted');
END;

CREATE TRIGGER IF NOT EXISTS approval_audit_no_delete
  BEFORE DELETE ON approval_audit
BEGIN
  SELECT RAISE(ABORT, 'approval_audit is append-only and cannot be modified or deleted');
END;

CREATE TABLE IF NOT EXISTS hitl_approvals (
  id                   TEXT PRIMARY KEY,
  status               TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected')),
  requested_workclass  TEXT NOT NULL,
  caller_workclass     TEXT NOT NULL DEFAULT '',
  caller_worker        TEXT NOT NULL DEFAULT '',
  caller_job           TEXT NOT NULL DEFAULT '',
  parent_workstream_id TEXT NOT NULL DEFAULT '',
  child_spawn_depth    INTEGER NOT NULL DEFAULT 0,
  repository           TEXT NOT NULL DEFAULT '',
  title                TEXT NOT NULL DEFAULT '',
  description          TEXT NOT NULL DEFAULT '',
  target_paths_json    TEXT NOT NULL DEFAULT '[]',
  denial_reason        TEXT NOT NULL DEFAULT '',
  message              TEXT NOT NULL DEFAULT '',
  violations_json      TEXT NOT NULL DEFAULT '[]',
  correlation_json     TEXT NOT NULL DEFAULT '{}',
  resolved_by          TEXT NOT NULL DEFAULT '',
  resolution           TEXT NOT NULL DEFAULT '',
  resolution_reason    TEXT NOT NULL DEFAULT '',
  approval_audit_id    INTEGER,
  created_at           REAL NOT NULL,
  updated_at           REAL NOT NULL,
  resolved_at          REAL
);

CREATE INDEX IF NOT EXISTS hitl_approvals_status_idx ON hitl_approvals (status, created_at ASC);
CREATE INDEX IF NOT EXISTS hitl_approvals_parent_ws_idx ON hitl_approvals (parent_workstream_id);

-- Versioned CNPG PostgreSQL migration 003: work ledger, RBAC append-only
-- approval audit, durable HITL approvals, and retirement of legacy
-- attention_signed_git_readonly per decision.rbac_and_postgres_approval_custody.

ALTER TABLE attention_items DROP CONSTRAINT IF EXISTS attention_signed_git_readonly;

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
  metadata_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at        DOUBLE PRECISION NOT NULL,
  updated_at        DOUBLE PRECISION NOT NULL,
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
  covers_json              JSONB NOT NULL DEFAULT '[]'::jsonb,
  acceptance_criteria_json JSONB NOT NULL DEFAULT '[]'::jsonb,
  story_digest             TEXT NOT NULL DEFAULT '',
  approved_digest          TEXT NOT NULL DEFAULT '',
  needs_reapproval         INTEGER NOT NULL DEFAULT 0 CHECK (needs_reapproval IN (0, 1)),
  supersedes               TEXT NOT NULL DEFAULT '',
  delivered_by_json        JSONB NOT NULL DEFAULT '[]'::jsonb,
  metadata_json            JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_by               TEXT NOT NULL DEFAULT '',
  created_at               DOUBLE PRECISION NOT NULL,
  updated_at               DOUBLE PRECISION NOT NULL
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
  created_at        DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (blocker_id, blocked_id, kind)
);

CREATE INDEX IF NOT EXISTS story_dependencies_blocked_idx ON story_dependencies (blocked_id);
CREATE INDEX IF NOT EXISTS story_dependencies_blocker_idx ON story_dependencies (blocker_id);

CREATE TABLE IF NOT EXISTS approval_audit (
  id                BIGSERIAL PRIMARY KEY,
  story_id          TEXT NOT NULL DEFAULT '',
  gate_id           TEXT NOT NULL DEFAULT '',
  principal         TEXT NOT NULL,
  principal_key     TEXT NOT NULL DEFAULT '',
  principal_name    TEXT NOT NULL DEFAULT '',
  roles_json        JSONB NOT NULL DEFAULT '[]'::jsonb,
  auth_method       TEXT NOT NULL,
  amr_json          JSONB NOT NULL DEFAULT '[]'::jsonb,
  decision          TEXT NOT NULL CHECK (decision IN ('approve', 'reject', 'cancel')),
  reason            TEXT NOT NULL DEFAULT '',
  story_digest      TEXT NOT NULL DEFAULT '',
  created_at        DOUBLE PRECISION NOT NULL,
  CHECK (story_id <> '' OR gate_id <> '')
);

CREATE INDEX IF NOT EXISTS approval_audit_story_idx ON approval_audit (story_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_gate_idx ON approval_audit (gate_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_principal_idx ON approval_audit (principal, created_at DESC);

CREATE OR REPLACE FUNCTION approval_audit_immutable() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION 'approval_audit is append-only and cannot be modified or deleted';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS approval_audit_no_update ON approval_audit;
CREATE TRIGGER approval_audit_no_update
  BEFORE UPDATE ON approval_audit
  FOR EACH ROW EXECUTE FUNCTION approval_audit_immutable();

DROP TRIGGER IF EXISTS approval_audit_no_delete ON approval_audit;
CREATE TRIGGER approval_audit_no_delete
  BEFORE DELETE ON approval_audit
  FOR EACH ROW EXECUTE FUNCTION approval_audit_immutable();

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
  target_paths_json    JSONB NOT NULL DEFAULT '[]'::jsonb,
  denial_reason        TEXT NOT NULL DEFAULT '',
  message              TEXT NOT NULL DEFAULT '',
  violations_json      JSONB NOT NULL DEFAULT '[]'::jsonb,
  correlation_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
  resolved_by          TEXT NOT NULL DEFAULT '',
  resolution           TEXT NOT NULL DEFAULT '',
  resolution_reason    TEXT NOT NULL DEFAULT '',
  approval_audit_id    BIGINT,
  created_at           DOUBLE PRECISION NOT NULL,
  updated_at           DOUBLE PRECISION NOT NULL,
  resolved_at          DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS hitl_approvals_status_idx ON hitl_approvals (status, created_at ASC);
CREATE INDEX IF NOT EXISTS hitl_approvals_parent_ws_idx ON hitl_approvals (parent_workstream_id);

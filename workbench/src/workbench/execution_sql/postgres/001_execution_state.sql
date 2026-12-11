-- Versioned CNPG PostgreSQL migration 001: execution & delivery state store.
-- Tables: deliveries, attention_items, workstreams, forge_sync_state,
-- forge_webhook_events, ao_goals, ao_gate_audit.
-- Authoritative story approvals remain signed Git commits (plan-decisions-in-git);
-- attention_items enforces via CHECK constraint that decision_mode='signed_git'
-- rows can never be forged as approved or rejected in Postgres.

CREATE TABLE IF NOT EXISTS deliveries (
  id                BIGSERIAL PRIMARY KEY,
  project           TEXT NOT NULL DEFAULT '',
  plan_key          TEXT NOT NULL,
  change_name       TEXT NOT NULL,
  story_id          TEXT NOT NULL,
  forge_kind        TEXT NOT NULL DEFAULT 'github' CHECK (forge_kind IN ('github', 'forgejo')),
  repository        TEXT NOT NULL,
  pr_number         INTEGER NOT NULL CHECK (pr_number > 0),
  pr_ref            TEXT NOT NULL,
  pr_url            TEXT NOT NULL DEFAULT '',
  pr_title          TEXT NOT NULL DEFAULT '',
  head_branch       TEXT NOT NULL DEFAULT '',
  merge_commit_sha  TEXT NOT NULL DEFAULT '',
  attribution       TEXT NOT NULL CHECK (attribution IN ('branch', 'trailer', 'delivered_by')),
  source            TEXT NOT NULL CHECK (source IN ('webhook', 'poll')),
  delivery_id       TEXT NOT NULL DEFAULT '',
  merged_at         TEXT NOT NULL DEFAULT '',
  recorded_at       DOUBLE PRECISION NOT NULL,
  metadata_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
  UNIQUE (plan_key, repository, pr_number)
);

CREATE INDEX IF NOT EXISTS deliveries_plan_key_idx ON deliveries (plan_key);
CREATE INDEX IF NOT EXISTS deliveries_repo_pr_idx ON deliveries (repository, pr_number);
CREATE INDEX IF NOT EXISTS deliveries_project_idx ON deliveries (project, recorded_at DESC);

CREATE TABLE IF NOT EXISTS attention_items (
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
  metadata_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at        DOUBLE PRECISION NOT NULL,
  updated_at        DOUBLE PRECISION NOT NULL,
  resolved_at       DOUBLE PRECISION,
  resolved_by       TEXT NOT NULL DEFAULT '',
  resolution        TEXT NOT NULL DEFAULT '',
  resolution_reason TEXT NOT NULL DEFAULT '',
  CONSTRAINT attention_signed_git_readonly CHECK (NOT (decision_mode = 'signed_git' AND status IN ('approved', 'rejected')))
);

CREATE INDEX IF NOT EXISTS attention_items_status_idx ON attention_items (status);
CREATE INDEX IF NOT EXISTS attention_items_kind_idx ON attention_items (kind);
CREATE INDEX IF NOT EXISTS attention_items_gate_id_idx ON attention_items (gate_id);
CREATE INDEX IF NOT EXISTS attention_items_project_status_idx ON attention_items (project, status);
CREATE INDEX IF NOT EXISTS attention_items_category_status_idx ON attention_items (category, status);

CREATE TABLE IF NOT EXISTS workstreams (
  id                TEXT PRIMARY KEY,
  project           TEXT NOT NULL DEFAULT '',
  plan_key          TEXT NOT NULL DEFAULT '',
  kind              TEXT NOT NULL DEFAULT 'engineering',
  status            TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'waiting_hitl', 'completed', 'failed', 'cancelled')),
  repository        TEXT NOT NULL DEFAULT '',
  branch            TEXT NOT NULL DEFAULT '',
  pr_ref            TEXT NOT NULL DEFAULT '',
  worker_host       TEXT NOT NULL DEFAULT '',
  session_id        TEXT NOT NULL DEFAULT '',
  metadata_json     JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at        DOUBLE PRECISION NOT NULL,
  updated_at        DOUBLE PRECISION NOT NULL,
  completed_at      DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS workstreams_project_status_idx ON workstreams (project, status);
CREATE INDEX IF NOT EXISTS workstreams_plan_key_idx ON workstreams (plan_key);

CREATE TABLE IF NOT EXISTS forge_sync_state (
  forge_kind        TEXT NOT NULL CHECK (forge_kind IN ('github', 'forgejo')),
  repository        TEXT NOT NULL,
  cursor_updated_at TEXT NOT NULL DEFAULT '',
  last_pr_number    INTEGER NOT NULL DEFAULT 0,
  last_delivery_id  TEXT NOT NULL DEFAULT '',
  last_webhook_at   DOUBLE PRECISION,
  last_poll_at      DOUBLE PRECISION,
  last_error        TEXT NOT NULL DEFAULT '',
  synced_count      INTEGER NOT NULL DEFAULT 0,
  updated_at        DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (forge_kind, repository)
);

CREATE TABLE IF NOT EXISTS forge_webhook_events (
  forge_kind        TEXT NOT NULL CHECK (forge_kind IN ('github', 'forgejo')),
  delivery_id       TEXT NOT NULL,
  event_type        TEXT NOT NULL DEFAULT '',
  repository        TEXT NOT NULL DEFAULT '',
  payload_sha256    TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'processed',
  received_at       DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (forge_kind, delivery_id)
);

CREATE TABLE IF NOT EXISTS ao_goals (
  id                TEXT PRIMARY KEY,
  title             TEXT NOT NULL,
  description       TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'completed', 'cancelled')),
  priority          INTEGER NOT NULL DEFAULT 50,
  project           TEXT NOT NULL DEFAULT '',
  tags_json         JSONB NOT NULL DEFAULT '[]'::jsonb,
  created_by        TEXT NOT NULL DEFAULT '',
  created_at        DOUBLE PRECISION NOT NULL,
  updated_at        DOUBLE PRECISION NOT NULL,
  status_reason     TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ao_gate_audit (
  id                BIGSERIAL PRIMARY KEY,
  gate_id           TEXT NOT NULL,
  decision          TEXT NOT NULL CHECK (decision IN ('approve', 'reject')),
  actor_key         TEXT NOT NULL,
  actor_name        TEXT NOT NULL,
  reason            TEXT NOT NULL DEFAULT '',
  comment           TEXT NOT NULL DEFAULT '',
  created_at        DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS ao_gate_audit_gate_idx ON ao_gate_audit (gate_id);

-- Versioned SQLite fallback migration 005: multi-tenant isolation, global
-- tenant registry, tenant-bound control tokens, and composite (tenant_id, ...)
-- primary/foreign keys and unique indexes across all 16 tenant-owned tables.
-- Mirrors migrations/postgres/005_multi_tenant.sql for single-box dev & tests.

-- ============================================================================
-- 1. Global System Registry Tables (`Store.System`)
-- ============================================================================

CREATE TABLE IF NOT EXISTS tenants (
  id         TEXT PRIMARY KEY CHECK (id <> ''),
  slug       TEXT NOT NULL UNIQUE CHECK (slug <> ''),
  name       TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  created_at REAL NOT NULL
);

-- Backfill a legacy 'default' tenant ONLY when upgrading a pre-005 database
-- that already contains rows; fresh installations start with zero tenants and
-- provision the immutable platform admin tenant pre-HTTP via `ao-control install`.
INSERT OR IGNORE INTO tenants (id, slug, name, status, created_at)
SELECT 'default', 'default', 'Default Tenant', 'active', unixepoch('subsec')
WHERE EXISTS (
  SELECT 1 FROM control_tokens
  UNION ALL SELECT 1 FROM deliveries
  UNION ALL SELECT 1 FROM attention_items
  UNION ALL SELECT 1 FROM epics
  UNION ALL SELECT 1 FROM stories
  UNION ALL SELECT 1 FROM interactive_sessions
  UNION ALL SELECT 1 FROM workstreams
);

CREATE TABLE IF NOT EXISTS tenant_memberships (
  issuer     TEXT NOT NULL CHECK (issuer <> ''),
  subject    TEXT NOT NULL CHECK (subject <> ''),
  tenant_id  TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id) ON DELETE CASCADE,
  roles_json TEXT NOT NULL DEFAULT '[]',
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL,
  PRIMARY KEY (issuer, subject, tenant_id)
);

CREATE INDEX IF NOT EXISTS tenant_memberships_tenant_idx
  ON tenant_memberships (tenant_id, issuer, subject);

-- Rebuild control_tokens with tenant_id NOT NULL CHECK (tenant_id <> '').
CREATE TABLE control_tokens_v5 (
  token_hash    TEXT PRIMARY KEY,
  tenant_id     TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  job           TEXT NOT NULL DEFAULT '',
  attempt       INTEGER NOT NULL DEFAULT 0,
  session_id    TEXT NOT NULL DEFAULT '',
  grant_json    TEXT NOT NULL,
  created_at_ns INTEGER NOT NULL,
  expires_at_ns INTEGER NOT NULL DEFAULT 0
);

INSERT INTO control_tokens_v5 (token_hash, tenant_id, job, attempt, session_id, grant_json, created_at_ns, expires_at_ns)
SELECT token_hash, 'default', job, attempt, session_id, grant_json, created_at_ns, expires_at_ns
FROM control_tokens;

DROP TABLE control_tokens;
ALTER TABLE control_tokens_v5 RENAME TO control_tokens;

CREATE INDEX IF NOT EXISTS control_tokens_tenant_job_attempt_idx
  ON control_tokens (tenant_id, job, attempt) WHERE job <> '';
CREATE INDEX IF NOT EXISTS control_tokens_tenant_session_idx
  ON control_tokens (tenant_id, session_id) WHERE session_id <> '';
CREATE INDEX IF NOT EXISTS control_tokens_expires_idx
  ON control_tokens (expires_at_ns) WHERE expires_at_ns > 0;

-- ============================================================================
-- 2. Per-Tenant Tables: Rebuild with tenant_id, Composite Keys & Unique Indexes
-- ============================================================================

-- 2.1 deliveries
CREATE TABLE deliveries_v5 (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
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
  recorded_at       REAL NOT NULL,
  metadata_json     TEXT NOT NULL DEFAULT '{}',
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, plan_key, repository, pr_number)
);

INSERT INTO deliveries_v5 (
  id, tenant_id, project, plan_key, change_name, story_id, forge_kind, repository,
  pr_number, pr_ref, pr_url, pr_title, head_branch, merge_commit_sha, attribution,
  source, delivery_id, merged_at, recorded_at, metadata_json
)
SELECT
  id, 'default', project, plan_key, change_name, story_id, forge_kind, repository,
  pr_number, pr_ref, pr_url, pr_title, head_branch, merge_commit_sha, attribution,
  source, delivery_id, merged_at, recorded_at, metadata_json
FROM deliveries;

DROP TABLE deliveries;
ALTER TABLE deliveries_v5 RENAME TO deliveries;

CREATE INDEX IF NOT EXISTS deliveries_plan_key_idx ON deliveries (tenant_id, plan_key);
CREATE INDEX IF NOT EXISTS deliveries_repo_pr_idx ON deliveries (tenant_id, repository, pr_number);
CREATE INDEX IF NOT EXISTS deliveries_project_idx ON deliveries (tenant_id, project, recorded_at DESC);

-- 2.2 attention_items
CREATE TABLE attention_items_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                TEXT NOT NULL,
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
  resolution_reason TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (tenant_id, id)
);

INSERT INTO attention_items_v5 (
  tenant_id, id, kind, category, source, severity, title, summary, status, decision_mode,
  decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
  metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
)
SELECT
  'default', id, kind, category, source, severity, title, summary, status, decision_mode,
  decision_command, workstream_id, gate_id, project, environment, url, dedup_key,
  metadata_json, created_at, updated_at, resolved_at, resolved_by, resolution, resolution_reason
FROM attention_items;

DROP TABLE attention_items;
ALTER TABLE attention_items_v5 RENAME TO attention_items;

CREATE INDEX IF NOT EXISTS attention_items_status_idx ON attention_items (tenant_id, status);
CREATE INDEX IF NOT EXISTS attention_items_kind_idx ON attention_items (tenant_id, kind);
CREATE INDEX IF NOT EXISTS attention_items_gate_id_idx ON attention_items (tenant_id, gate_id);
CREATE INDEX IF NOT EXISTS attention_items_project_status_idx ON attention_items (tenant_id, project, status);
CREATE INDEX IF NOT EXISTS attention_items_category_status_idx ON attention_items (tenant_id, category, status);

-- 2.3 workstreams
CREATE TABLE workstreams_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                TEXT NOT NULL,
  project           TEXT NOT NULL DEFAULT '',
  plan_key          TEXT NOT NULL DEFAULT '',
  kind              TEXT NOT NULL DEFAULT 'engineering',
  status            TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'waiting_hitl', 'completed', 'failed', 'cancelled')),
  repository        TEXT NOT NULL DEFAULT '',
  branch            TEXT NOT NULL DEFAULT '',
  pr_ref            TEXT NOT NULL DEFAULT '',
  worker_host       TEXT NOT NULL DEFAULT '',
  session_id        TEXT NOT NULL DEFAULT '',
  metadata_json     TEXT NOT NULL DEFAULT '{}',
  created_at        REAL NOT NULL,
  updated_at        REAL NOT NULL,
  completed_at      REAL,
  PRIMARY KEY (tenant_id, id)
);

INSERT INTO workstreams_v5 (
  tenant_id, id, project, plan_key, kind, status, repository, branch, pr_ref,
  worker_host, session_id, metadata_json, created_at, updated_at, completed_at
)
SELECT
  'default', id, project, plan_key, kind, status, repository, branch, pr_ref,
  worker_host, session_id, metadata_json, created_at, updated_at, completed_at
FROM workstreams;

DROP TABLE workstreams;
ALTER TABLE workstreams_v5 RENAME TO workstreams;

CREATE INDEX IF NOT EXISTS workstreams_project_status_idx ON workstreams (tenant_id, project, status);
CREATE INDEX IF NOT EXISTS workstreams_plan_key_idx ON workstreams (tenant_id, plan_key);

-- 2.4 forge_sync_state
CREATE TABLE forge_sync_state_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  forge_kind        TEXT NOT NULL CHECK (forge_kind IN ('github', 'forgejo')),
  repository        TEXT NOT NULL,
  cursor_updated_at TEXT NOT NULL DEFAULT '',
  last_pr_number    INTEGER NOT NULL DEFAULT 0,
  last_delivery_id  TEXT NOT NULL DEFAULT '',
  last_webhook_at   REAL,
  last_poll_at      REAL,
  last_error        TEXT NOT NULL DEFAULT '',
  synced_count      INTEGER NOT NULL DEFAULT 0,
  updated_at        REAL NOT NULL,
  PRIMARY KEY (tenant_id, forge_kind, repository)
);

INSERT INTO forge_sync_state_v5 (
  tenant_id, forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
  last_webhook_at, last_poll_at, last_error, synced_count, updated_at
)
SELECT
  'default', forge_kind, repository, cursor_updated_at, last_pr_number, last_delivery_id,
  last_webhook_at, last_poll_at, last_error, synced_count, updated_at
FROM forge_sync_state;

DROP TABLE forge_sync_state;
ALTER TABLE forge_sync_state_v5 RENAME TO forge_sync_state;

-- 2.5 forge_webhook_events
CREATE TABLE forge_webhook_events_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  forge_kind        TEXT NOT NULL CHECK (forge_kind IN ('github', 'forgejo')),
  delivery_id       TEXT NOT NULL,
  event_type        TEXT NOT NULL DEFAULT '',
  repository        TEXT NOT NULL DEFAULT '',
  payload_sha256    TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'processed',
  received_at       REAL NOT NULL,
  PRIMARY KEY (tenant_id, forge_kind, delivery_id)
);

INSERT INTO forge_webhook_events_v5 (
  tenant_id, forge_kind, delivery_id, event_type, repository, payload_sha256, status, received_at
)
SELECT
  'default', forge_kind, delivery_id, event_type, repository, payload_sha256, status, received_at
FROM forge_webhook_events;

DROP TABLE forge_webhook_events;
ALTER TABLE forge_webhook_events_v5 RENAME TO forge_webhook_events;

-- 2.6 ao_goals
CREATE TABLE ao_goals_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                TEXT NOT NULL,
  title             TEXT NOT NULL,
  description       TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'completed', 'cancelled')),
  priority          INTEGER NOT NULL DEFAULT 50,
  project           TEXT NOT NULL DEFAULT '',
  tags_json         TEXT NOT NULL DEFAULT '[]',
  created_by        TEXT NOT NULL DEFAULT '',
  created_at        REAL NOT NULL,
  updated_at        REAL NOT NULL,
  status_reason     TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (tenant_id, id)
);

INSERT INTO ao_goals_v5 (
  tenant_id, id, title, description, status, priority, project, tags_json,
  created_by, created_at, updated_at, status_reason
)
SELECT
  'default', id, title, description, status, priority, project, tags_json,
  created_by, created_at, updated_at, status_reason
FROM ao_goals;

DROP TABLE ao_goals;
ALTER TABLE ao_goals_v5 RENAME TO ao_goals;

-- 2.7 ao_gate_audit
CREATE TABLE ao_gate_audit_v5 (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  gate_id           TEXT NOT NULL,
  decision          TEXT NOT NULL CHECK (decision IN ('approve', 'reject')),
  actor_key         TEXT NOT NULL,
  actor_name        TEXT NOT NULL,
  reason            TEXT NOT NULL DEFAULT '',
  comment           TEXT NOT NULL DEFAULT '',
  created_at        REAL NOT NULL,
  UNIQUE (tenant_id, id)
);

INSERT INTO ao_gate_audit_v5 (
  id, tenant_id, gate_id, decision, actor_key, actor_name, reason, comment, created_at
)
SELECT
  id, 'default', gate_id, decision, actor_key, actor_name, reason, comment, created_at
FROM ao_gate_audit;

DROP TABLE ao_gate_audit;
ALTER TABLE ao_gate_audit_v5 RENAME TO ao_gate_audit;

CREATE INDEX IF NOT EXISTS ao_gate_audit_gate_idx ON ao_gate_audit (tenant_id, gate_id);

-- 2.8 interactive_sessions + 2.9 interactive_session_grants + 2.10 interactive_session_events
-- Stage child rows into temp tables before dropping child tables so foreign_keys=ON
-- permits dropping and rebuilding the parent interactive_sessions table inside this tx.
CREATE TEMP TABLE _mig005_grants AS
SELECT id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
FROM interactive_session_grants;

CREATE TEMP TABLE _mig005_events AS
SELECT seq, session_id, event_type, payload_json, created_at
FROM interactive_session_events;

DROP TABLE interactive_session_grants;
DROP TABLE interactive_session_events;

CREATE TABLE interactive_sessions_v5 (
  tenant_id               TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                      TEXT NOT NULL,
  owner_principal         TEXT NOT NULL,
  owner_key               TEXT NOT NULL,
  owner_groups_json       TEXT NOT NULL DEFAULT '[]',
  profile                 TEXT NOT NULL,
  workclass               TEXT NOT NULL DEFAULT '',
  status                  TEXT NOT NULL DEFAULT 'creating' CHECK (status IN ('creating', 'running', 'hibernated', 'resuming', 'stopped', 'failed')),
  workspace_uri           TEXT NOT NULL,
  workspace_bindings_json TEXT NOT NULL DEFAULT '[]',
  model                   TEXT NOT NULL DEFAULT '',
  provider                TEXT NOT NULL DEFAULT '',
  nested                  INTEGER NOT NULL DEFAULT 0 CHECK (nested IN (0, 1)),
  backend                 TEXT NOT NULL DEFAULT 'gvisor',
  worker_id               TEXT NOT NULL DEFAULT '',
  hatchet_run_id          TEXT NOT NULL DEFAULT '',
  sandbox_id              TEXT NOT NULL DEFAULT '',
  broker_url              TEXT NOT NULL DEFAULT '',
  acp_session_id          TEXT NOT NULL DEFAULT '',
  checkpoint_ref          TEXT NOT NULL DEFAULT '',
  capability_grant_json   TEXT NOT NULL DEFAULT '{}',
  idle_timeout_seconds    INTEGER NOT NULL DEFAULT 900 CHECK (idle_timeout_seconds > 0),
  last_activity_at        REAL NOT NULL,
  hibernated_at           REAL,
  created_at              REAL NOT NULL,
  updated_at              REAL NOT NULL,
  stopped_at              REAL,
  metadata_json           TEXT NOT NULL DEFAULT '{}',
  PRIMARY KEY (tenant_id, id)
);

INSERT INTO interactive_sessions_v5 (
  tenant_id, id, owner_principal, owner_key, owner_groups_json, profile, workclass, status,
  workspace_uri, workspace_bindings_json, model, provider, nested, backend, worker_id,
  hatchet_run_id, sandbox_id, broker_url, acp_session_id, checkpoint_ref,
  capability_grant_json, idle_timeout_seconds, last_activity_at, hibernated_at,
  created_at, updated_at, stopped_at, metadata_json
)
SELECT
  'default', id, owner_principal, owner_key, owner_groups_json, profile, workclass, status,
  workspace_uri, workspace_bindings_json, model, provider, nested, backend, worker_id,
  hatchet_run_id, sandbox_id, broker_url, acp_session_id, checkpoint_ref,
  capability_grant_json, idle_timeout_seconds, last_activity_at, hibernated_at,
  created_at, updated_at, stopped_at, metadata_json
FROM interactive_sessions;

DROP TABLE interactive_sessions;
ALTER TABLE interactive_sessions_v5 RENAME TO interactive_sessions;

CREATE INDEX IF NOT EXISTS interactive_sessions_owner_status_idx
  ON interactive_sessions (tenant_id, owner_principal, status);
CREATE INDEX IF NOT EXISTS interactive_sessions_status_activity_idx
  ON interactive_sessions (tenant_id, status, last_activity_at);

CREATE TABLE interactive_session_grants (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                TEXT NOT NULL,
  session_id        TEXT NOT NULL,
  grant_kind        TEXT NOT NULL CHECK (grant_kind IN ('scope', 'path', 'permission')),
  target            TEXT NOT NULL,
  granted_by        TEXT NOT NULL,
  reason            TEXT NOT NULL DEFAULT '',
  expires_at        REAL NOT NULL,
  created_at        REAL NOT NULL,
  revoked_at        REAL,
  PRIMARY KEY (tenant_id, id),
  FOREIGN KEY (tenant_id, session_id) REFERENCES interactive_sessions (tenant_id, id) ON DELETE CASCADE
);

INSERT INTO interactive_session_grants (
  tenant_id, id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
)
SELECT
  'default', id, session_id, grant_kind, target, granted_by, reason, expires_at, created_at, revoked_at
FROM _mig005_grants;

DROP TABLE _mig005_grants;

CREATE INDEX IF NOT EXISTS interactive_session_grants_session_idx
  ON interactive_session_grants (tenant_id, session_id, created_at);

CREATE TABLE interactive_session_events (
  seq               INTEGER PRIMARY KEY AUTOINCREMENT,
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  session_id        TEXT NOT NULL,
  event_type        TEXT NOT NULL,
  payload_json      TEXT NOT NULL DEFAULT '{}',
  created_at        REAL NOT NULL,
  UNIQUE (tenant_id, seq),
  FOREIGN KEY (tenant_id, session_id) REFERENCES interactive_sessions (tenant_id, id) ON DELETE CASCADE
);

INSERT INTO interactive_session_events (
  seq, tenant_id, session_id, event_type, payload_json, created_at
)
SELECT
  seq, 'default', session_id, event_type, payload_json, created_at
FROM _mig005_events;

DROP TABLE _mig005_events;

CREATE INDEX IF NOT EXISTS interactive_session_events_session_seq_idx
  ON interactive_session_events (tenant_id, session_id, seq);

-- 2.11 user_provider_connections
CREATE TABLE user_provider_connections_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  principal         TEXT NOT NULL,
  provider          TEXT NOT NULL,
  account           TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'connected' CHECK (status IN ('connected', 'revoked')),
  opt_in_autonomous INTEGER NOT NULL DEFAULT 0 CHECK (opt_in_autonomous IN (0, 1)),
  scopes_json       TEXT NOT NULL DEFAULT '[]',
  connected_at      REAL NOT NULL,
  revoked_at        REAL,
  updated_at        REAL NOT NULL,
  metadata_json     TEXT NOT NULL DEFAULT '{}',
  PRIMARY KEY (tenant_id, principal, provider)
);

INSERT INTO user_provider_connections_v5 (
  tenant_id, principal, provider, account, status, opt_in_autonomous, scopes_json,
  connected_at, revoked_at, updated_at, metadata_json
)
SELECT
  'default', principal, provider, account, status, opt_in_autonomous, scopes_json,
  connected_at, revoked_at, updated_at, metadata_json
FROM user_provider_connections;

DROP TABLE user_provider_connections;
ALTER TABLE user_provider_connections_v5 RENAME TO user_provider_connections;

-- 2.12 epics
CREATE TABLE epics_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                TEXT NOT NULL,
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
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, project, change_name)
);

INSERT INTO epics_v5 (
  tenant_id, id, project, change_name, title, body, source, has_spec, depth,
  source_digest, metadata_json, created_at, updated_at
)
SELECT
  'default', id, project, change_name, title, body, source, has_spec, depth,
  source_digest, metadata_json, created_at, updated_at
FROM epics;

DROP TABLE epics;
ALTER TABLE epics_v5 RENAME TO epics;

CREATE INDEX IF NOT EXISTS epics_project_idx
  ON epics (tenant_id, project, depth ASC, change_name ASC);

-- 2.13 stories
CREATE TABLE stories_v5 (
  tenant_id                TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                       TEXT NOT NULL,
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
  updated_at               REAL NOT NULL,
  PRIMARY KEY (tenant_id, id)
);

INSERT INTO stories_v5 (
  tenant_id, id, plan_key, epic_id, project, change_name, story_key, title, body,
  deliverable_kind, source, status, repository, review_mode, depth, has_spec,
  covers_json, acceptance_criteria_json, story_digest, approved_digest,
  needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
  created_at, updated_at
)
SELECT
  'default', id, plan_key, epic_id, project, change_name, story_key, title, body,
  deliverable_kind, source, status, repository, review_mode, depth, has_spec,
  covers_json, acceptance_criteria_json, story_digest, approved_digest,
  needs_reapproval, supersedes, delivered_by_json, metadata_json, created_by,
  created_at, updated_at
FROM stories;

DROP TABLE stories;
ALTER TABLE stories_v5 RENAME TO stories;

CREATE UNIQUE INDEX IF NOT EXISTS stories_project_plan_key_uidx
  ON stories (tenant_id, project, plan_key) WHERE plan_key <> '';
CREATE INDEX IF NOT EXISTS stories_project_status_idx ON stories (tenant_id, project, status);
CREATE INDEX IF NOT EXISTS stories_epic_idx ON stories (tenant_id, epic_id);
CREATE INDEX IF NOT EXISTS stories_change_idx ON stories (tenant_id, project, change_name);

-- 2.14 story_dependencies
CREATE TABLE story_dependencies_v5 (
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  blocker_id        TEXT NOT NULL,
  blocked_id        TEXT NOT NULL,
  kind              TEXT NOT NULL DEFAULT 'blocks' CHECK (kind IN ('blocks', 'epic_blocks')),
  created_at        REAL NOT NULL,
  PRIMARY KEY (tenant_id, blocker_id, blocked_id, kind)
);

INSERT INTO story_dependencies_v5 (tenant_id, blocker_id, blocked_id, kind, created_at)
SELECT 'default', blocker_id, blocked_id, kind, created_at
FROM story_dependencies;

DROP TABLE story_dependencies;
ALTER TABLE story_dependencies_v5 RENAME TO story_dependencies;

CREATE INDEX IF NOT EXISTS story_dependencies_blocked_idx ON story_dependencies (tenant_id, blocked_id);
CREATE INDEX IF NOT EXISTS story_dependencies_blocker_idx ON story_dependencies (tenant_id, blocker_id);

-- 2.15 approval_audit (rebuild preserving append-only triggers)
CREATE TABLE approval_audit_v5 (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  tenant_id         TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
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
  UNIQUE (tenant_id, id),
  CHECK (story_id <> '' OR gate_id <> '')
);

INSERT INTO approval_audit_v5 (
  id, tenant_id, story_id, gate_id, principal, principal_key, principal_name,
  roles_json, auth_method, amr_json, decision, reason, story_digest, created_at
)
SELECT
  id, 'default', story_id, gate_id, principal, principal_key, principal_name,
  roles_json, auth_method, amr_json, decision, reason, story_digest, created_at
FROM approval_audit;

DROP TRIGGER IF EXISTS approval_audit_no_update;
DROP TRIGGER IF EXISTS approval_audit_no_delete;
DROP TABLE approval_audit;
ALTER TABLE approval_audit_v5 RENAME TO approval_audit;

CREATE INDEX IF NOT EXISTS approval_audit_story_idx ON approval_audit (tenant_id, story_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_gate_idx ON approval_audit (tenant_id, gate_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_principal_idx ON approval_audit (tenant_id, principal, created_at DESC);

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

-- 2.16 hitl_approvals
CREATE TABLE hitl_approvals_v5 (
  tenant_id            TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                   TEXT NOT NULL,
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
  resolved_at          REAL,
  PRIMARY KEY (tenant_id, id)
);

INSERT INTO hitl_approvals_v5 (
  tenant_id, id, status, requested_workclass, caller_workclass, caller_worker,
  caller_job, parent_workstream_id, child_spawn_depth, repository, title, description,
  target_paths_json, denial_reason, message, violations_json, correlation_json,
  resolved_by, resolution, resolution_reason, approval_audit_id, created_at,
  updated_at, resolved_at
)
SELECT
  'default', id, status, requested_workclass, caller_workclass, caller_worker,
  caller_job, parent_workstream_id, child_spawn_depth, repository, title, description,
  target_paths_json, denial_reason, message, violations_json, correlation_json,
  resolved_by, resolution, resolution_reason, approval_audit_id, created_at,
  updated_at, resolved_at
FROM hitl_approvals;

DROP TABLE hitl_approvals;
ALTER TABLE hitl_approvals_v5 RENAME TO hitl_approvals;

CREATE INDEX IF NOT EXISTS hitl_approvals_status_idx ON hitl_approvals (tenant_id, status, created_at ASC);
CREATE INDEX IF NOT EXISTS hitl_approvals_parent_ws_idx ON hitl_approvals (tenant_id, parent_workstream_id);

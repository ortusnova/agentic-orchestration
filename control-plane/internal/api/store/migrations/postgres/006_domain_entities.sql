-- Versioned CNPG PostgreSQL migration 006: first-class WorkstreamFlow,
-- unified Session (mode + workstream_id), DB-backed tenant catalog
-- (projects, repositories, workclasses), and metering/quota tables
-- (usage_records, quota_windows) with composite (tenant_id, id) keys and
-- PostgreSQL FORCE ROW LEVEL SECURITY on all 6 new tables.

-- ============================================================================
-- 1. Unified Session Columns on interactive_sessions
-- ============================================================================

ALTER TABLE interactive_sessions
  ADD COLUMN IF NOT EXISTS mode TEXT NOT NULL DEFAULT 'interactive'
  CHECK (mode IN ('interactive', 'autonomous', 'hybrid'));

ALTER TABLE interactive_sessions
  ADD COLUMN IF NOT EXISTS workstream_id TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS interactive_sessions_workstream_idx
  ON interactive_sessions (tenant_id, workstream_id) WHERE workstream_id <> '';

-- ============================================================================
-- 2. Tenant-Scoped Catalog & Workflow Template Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS workstream_flows (
  tenant_id          TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id                 TEXT NOT NULL CHECK (id <> ''),
  slug               TEXT NOT NULL CHECK (slug <> ''),
  name               TEXT NOT NULL CHECK (name <> ''),
  description        TEXT NOT NULL DEFAULT '',
  workclass          TEXT NOT NULL DEFAULT '',
  steps_json         JSONB NOT NULL DEFAULT '[]'::jsonb,
  gates_json         JSONB NOT NULL DEFAULT '[]'::jsonb,
  default_budget_usd DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (default_budget_usd >= 0),
  enabled            INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
  metadata_json      JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at         DOUBLE PRECISION NOT NULL,
  updated_at         DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, slug)
);

CREATE INDEX IF NOT EXISTS workstream_flows_enabled_idx
  ON workstream_flows (tenant_id, enabled, slug);

CREATE TABLE IF NOT EXISTS projects (
  tenant_id       TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id              TEXT NOT NULL CHECK (id <> ''),
  slug            TEXT NOT NULL CHECK (slug <> ''),
  name            TEXT NOT NULL CHECK (name <> ''),
  description     TEXT NOT NULL DEFAULT '',
  default_branch  TEXT NOT NULL DEFAULT '',
  spec_store_path TEXT NOT NULL DEFAULT '',
  metadata_json   JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at      DOUBLE PRECISION NOT NULL,
  updated_at      DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, slug)
);

CREATE INDEX IF NOT EXISTS projects_slug_idx
  ON projects (tenant_id, slug);

CREATE TABLE IF NOT EXISTS repositories (
  tenant_id      TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id             TEXT NOT NULL CHECK (id <> ''),
  project_id     TEXT NOT NULL CHECK (project_id <> ''),
  forge_kind     TEXT NOT NULL CHECK (forge_kind IN ('github', 'forgejo')),
  slug           TEXT NOT NULL CHECK (slug <> ''),
  default_branch TEXT NOT NULL DEFAULT '',
  metadata_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at     DOUBLE PRECISION NOT NULL,
  updated_at     DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, forge_kind, slug),
  FOREIGN KEY (tenant_id, project_id) REFERENCES projects (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS repositories_project_idx
  ON repositories (tenant_id, project_id, slug);

CREATE TABLE IF NOT EXISTS workclasses (
  tenant_id   TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id          TEXT NOT NULL CHECK (id <> ''),
  name        TEXT NOT NULL CHECK (name <> ''),
  description TEXT NOT NULL DEFAULT '',
  config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  enabled     INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
  created_at  DOUBLE PRECISION NOT NULL,
  updated_at  DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, name)
);

CREATE INDEX IF NOT EXISTS workclasses_enabled_idx
  ON workclasses (tenant_id, enabled, name);

-- ============================================================================
-- 3. Tenant-Scoped Metering & Quota Tables
-- ============================================================================

CREATE TABLE IF NOT EXISTS usage_records (
  tenant_id     TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id            TEXT NOT NULL CHECK (id <> ''),
  workstream_id TEXT NOT NULL DEFAULT '',
  session_id    TEXT NOT NULL DEFAULT '',
  provider      TEXT NOT NULL CHECK (provider <> ''),
  model         TEXT NOT NULL CHECK (model <> ''),
  billing_mode  TEXT NOT NULL CHECK (billing_mode IN ('api', 'metered', 'subscription', 'local')),
  input_tokens  BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
  output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
  cached_tokens BIGINT NOT NULL DEFAULT 0 CHECK (cached_tokens >= 0),
  cost_usd      DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (cost_usd >= 0),
  recorded_at   DOUBLE PRECISION NOT NULL,
  metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (tenant_id, id)
);

CREATE INDEX IF NOT EXISTS usage_records_recorded_idx
  ON usage_records (tenant_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS usage_records_workstream_idx
  ON usage_records (tenant_id, workstream_id, recorded_at DESC) WHERE workstream_id <> '';
CREATE INDEX IF NOT EXISTS usage_records_session_idx
  ON usage_records (tenant_id, session_id, recorded_at DESC) WHERE session_id <> '';

CREATE TABLE IF NOT EXISTS quota_windows (
  tenant_id    TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id),
  id           TEXT NOT NULL CHECK (id <> ''),
  scope        TEXT NOT NULL CHECK (scope IN ('tenant', 'project', 'workstream', 'session', 'user', 'provider')),
  scope_id     TEXT NOT NULL CHECK (scope_id <> ''),
  period       TEXT NOT NULL CHECK (period IN ('hourly', 'daily', 'weekly', 'monthly', 'rolling')),
  limit_usd    DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (limit_usd >= 0),
  spent_usd    DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (spent_usd >= 0),
  limit_tokens BIGINT NOT NULL DEFAULT 0 CHECK (limit_tokens >= 0),
  spent_tokens BIGINT NOT NULL DEFAULT 0 CHECK (spent_tokens >= 0),
  window_start DOUBLE PRECISION NOT NULL DEFAULT 0,
  window_end   DOUBLE PRECISION NOT NULL DEFAULT 0,
  updated_at   DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, scope, scope_id, period)
);

CREATE INDEX IF NOT EXISTS quota_windows_scope_idx
  ON quota_windows (tenant_id, scope, scope_id, period);

-- ============================================================================
-- 4. PostgreSQL FORCE ROW LEVEL SECURITY on All 6 New Tenant Tables
-- ============================================================================

DO $$
DECLARE
  tbl TEXT;
BEGIN
  FOREACH tbl IN ARRAY ARRAY[
    'workstream_flows',
    'projects',
    'repositories',
    'workclasses',
    'usage_records',
    'quota_windows'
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

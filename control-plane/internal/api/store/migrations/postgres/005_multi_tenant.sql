-- Versioned CNPG PostgreSQL migration 005: multi-tenant isolation, global
-- tenant registry, tenant-bound control tokens, composite (tenant_id, id)
-- primary/foreign keys, and PostgreSQL FORCE ROW LEVEL SECURITY across all
-- 16 tenant-owned tables.

-- ============================================================================
-- 1. Global System Registry Tables (`Store.System`)
-- ============================================================================

CREATE TABLE IF NOT EXISTS tenants (
  id         TEXT PRIMARY KEY CHECK (id <> ''),
  slug       TEXT NOT NULL UNIQUE CHECK (slug <> ''),
  name       TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  created_at DOUBLE PRECISION NOT NULL
);

-- Backfill a legacy 'default' tenant ONLY when upgrading a pre-005 database
-- that already contains rows; fresh installations start with zero tenants and
-- provision the immutable platform admin tenant pre-HTTP via `ao-control install`.
INSERT INTO tenants (id, slug, name, status, created_at)
SELECT 'default', 'default', 'Default Tenant', 'active', EXTRACT(EPOCH FROM NOW())
WHERE EXISTS (
  SELECT 1 FROM control_tokens
  UNION ALL SELECT 1 FROM deliveries
  UNION ALL SELECT 1 FROM attention_items
  UNION ALL SELECT 1 FROM epics
  UNION ALL SELECT 1 FROM stories
  UNION ALL SELECT 1 FROM interactive_sessions
  UNION ALL SELECT 1 FROM workstreams
)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS tenant_memberships (
  issuer     TEXT NOT NULL CHECK (issuer <> ''),
  subject    TEXT NOT NULL CHECK (subject <> ''),
  tenant_id  TEXT NOT NULL CHECK (tenant_id <> '') REFERENCES tenants (id) ON DELETE CASCADE,
  roles_json JSONB NOT NULL DEFAULT '[]'::jsonb,
  created_at DOUBLE PRECISION NOT NULL,
  updated_at DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (issuer, subject, tenant_id)
);

CREATE INDEX IF NOT EXISTS tenant_memberships_tenant_idx
  ON tenant_memberships (tenant_id, issuer, subject);

-- Add tenant_id to global control_tokens (global lookup by token_hash,
-- tenant-scoped lifecycle & revocation).
ALTER TABLE control_tokens
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE control_tokens ALTER COLUMN tenant_id DROP DEFAULT;

DROP INDEX IF EXISTS control_tokens_job_attempt_idx;
DROP INDEX IF EXISTS control_tokens_session_idx;
CREATE INDEX IF NOT EXISTS control_tokens_tenant_job_attempt_idx
  ON control_tokens (tenant_id, job, attempt) WHERE job <> '';
CREATE INDEX IF NOT EXISTS control_tokens_tenant_session_idx
  ON control_tokens (tenant_id, session_id) WHERE session_id <> '';

-- ============================================================================
-- 2. Per-Tenant Tables: Add tenant_id, Composite Keys & Unique Indexes
-- ============================================================================

-- 2.1 deliveries
ALTER TABLE deliveries
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE deliveries ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE deliveries DROP CONSTRAINT IF EXISTS deliveries_pkey;
ALTER TABLE deliveries DROP CONSTRAINT IF EXISTS deliveries_plan_key_repository_pr_number_key;
ALTER TABLE deliveries ADD PRIMARY KEY (tenant_id, id);
ALTER TABLE deliveries ADD CONSTRAINT deliveries_tenant_plan_repo_pr_key UNIQUE (tenant_id, plan_key, repository, pr_number);
DROP INDEX IF EXISTS deliveries_plan_key_idx;
DROP INDEX IF EXISTS deliveries_repo_pr_idx;
DROP INDEX IF EXISTS deliveries_project_idx;
CREATE INDEX IF NOT EXISTS deliveries_plan_key_idx ON deliveries (tenant_id, plan_key);
CREATE INDEX IF NOT EXISTS deliveries_repo_pr_idx ON deliveries (tenant_id, repository, pr_number);
CREATE INDEX IF NOT EXISTS deliveries_project_idx ON deliveries (tenant_id, project, recorded_at DESC);

-- 2.2 attention_items
ALTER TABLE attention_items
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE attention_items ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE attention_items DROP CONSTRAINT IF EXISTS attention_items_pkey;
ALTER TABLE attention_items ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS attention_items_status_idx;
DROP INDEX IF EXISTS attention_items_kind_idx;
DROP INDEX IF EXISTS attention_items_gate_id_idx;
DROP INDEX IF EXISTS attention_items_project_status_idx;
DROP INDEX IF EXISTS attention_items_category_status_idx;
CREATE INDEX IF NOT EXISTS attention_items_status_idx ON attention_items (tenant_id, status);
CREATE INDEX IF NOT EXISTS attention_items_kind_idx ON attention_items (tenant_id, kind);
CREATE INDEX IF NOT EXISTS attention_items_gate_id_idx ON attention_items (tenant_id, gate_id);
CREATE INDEX IF NOT EXISTS attention_items_project_status_idx ON attention_items (tenant_id, project, status);
CREATE INDEX IF NOT EXISTS attention_items_category_status_idx ON attention_items (tenant_id, category, status);

-- 2.3 workstreams
ALTER TABLE workstreams
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE workstreams ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE workstreams DROP CONSTRAINT IF EXISTS workstreams_pkey;
ALTER TABLE workstreams ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS workstreams_project_status_idx;
DROP INDEX IF EXISTS workstreams_plan_key_idx;
CREATE INDEX IF NOT EXISTS workstreams_project_status_idx ON workstreams (tenant_id, project, status);
CREATE INDEX IF NOT EXISTS workstreams_plan_key_idx ON workstreams (tenant_id, plan_key);

-- 2.4 forge_sync_state
ALTER TABLE forge_sync_state
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE forge_sync_state ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE forge_sync_state DROP CONSTRAINT IF EXISTS forge_sync_state_pkey;
ALTER TABLE forge_sync_state ADD PRIMARY KEY (tenant_id, forge_kind, repository);

-- 2.5 forge_webhook_events
ALTER TABLE forge_webhook_events
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE forge_webhook_events ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE forge_webhook_events DROP CONSTRAINT IF EXISTS forge_webhook_events_pkey;
ALTER TABLE forge_webhook_events ADD PRIMARY KEY (tenant_id, forge_kind, delivery_id);

-- 2.6 ao_goals
ALTER TABLE ao_goals
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE ao_goals ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE ao_goals DROP CONSTRAINT IF EXISTS ao_goals_pkey;
ALTER TABLE ao_goals ADD PRIMARY KEY (tenant_id, id);

-- 2.7 ao_gate_audit
ALTER TABLE ao_gate_audit
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE ao_gate_audit ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE ao_gate_audit DROP CONSTRAINT IF EXISTS ao_gate_audit_pkey;
ALTER TABLE ao_gate_audit ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS ao_gate_audit_gate_idx;
CREATE INDEX IF NOT EXISTS ao_gate_audit_gate_idx ON ao_gate_audit (tenant_id, gate_id);

-- 2.8 interactive_sessions + 2.9 interactive_session_grants + 2.10 interactive_session_events
ALTER TABLE interactive_session_grants DROP CONSTRAINT IF EXISTS interactive_session_grants_session_id_fkey;
ALTER TABLE interactive_session_events DROP CONSTRAINT IF EXISTS interactive_session_events_session_id_fkey;

ALTER TABLE interactive_sessions
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE interactive_sessions ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE interactive_sessions DROP CONSTRAINT IF EXISTS interactive_sessions_pkey;
ALTER TABLE interactive_sessions ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS interactive_sessions_owner_status_idx;
DROP INDEX IF EXISTS interactive_sessions_status_activity_idx;
CREATE INDEX IF NOT EXISTS interactive_sessions_owner_status_idx ON interactive_sessions (tenant_id, owner_principal, status);
CREATE INDEX IF NOT EXISTS interactive_sessions_status_activity_idx ON interactive_sessions (tenant_id, status, last_activity_at);

ALTER TABLE interactive_session_grants
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE interactive_session_grants ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE interactive_session_grants DROP CONSTRAINT IF EXISTS interactive_session_grants_pkey;
ALTER TABLE interactive_session_grants ADD PRIMARY KEY (tenant_id, id);
ALTER TABLE interactive_session_grants
  ADD CONSTRAINT interactive_session_grants_tenant_session_fkey
  FOREIGN KEY (tenant_id, session_id) REFERENCES interactive_sessions (tenant_id, id) ON DELETE CASCADE;
DROP INDEX IF EXISTS interactive_session_grants_session_idx;
CREATE INDEX IF NOT EXISTS interactive_session_grants_session_idx ON interactive_session_grants (tenant_id, session_id, created_at);

ALTER TABLE interactive_session_events
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE interactive_session_events ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE interactive_session_events DROP CONSTRAINT IF EXISTS interactive_session_events_pkey;
ALTER TABLE interactive_session_events ADD PRIMARY KEY (tenant_id, seq);
ALTER TABLE interactive_session_events
  ADD CONSTRAINT interactive_session_events_tenant_session_fkey
  FOREIGN KEY (tenant_id, session_id) REFERENCES interactive_sessions (tenant_id, id) ON DELETE CASCADE;
DROP INDEX IF EXISTS interactive_session_events_session_seq_idx;
CREATE INDEX IF NOT EXISTS interactive_session_events_session_seq_idx ON interactive_session_events (tenant_id, session_id, seq);

-- 2.11 user_provider_connections
ALTER TABLE user_provider_connections
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE user_provider_connections ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE user_provider_connections DROP CONSTRAINT IF EXISTS user_provider_connections_pkey;
ALTER TABLE user_provider_connections ADD PRIMARY KEY (tenant_id, principal, provider);

-- 2.12 epics
ALTER TABLE epics
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE epics ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE epics DROP CONSTRAINT IF EXISTS epics_pkey;
ALTER TABLE epics DROP CONSTRAINT IF EXISTS epics_project_change_name_key;
ALTER TABLE epics ADD PRIMARY KEY (tenant_id, id);
ALTER TABLE epics ADD CONSTRAINT epics_tenant_project_change_key UNIQUE (tenant_id, project, change_name);
DROP INDEX IF EXISTS epics_project_idx;
CREATE INDEX IF NOT EXISTS epics_project_idx ON epics (tenant_id, project, depth ASC, change_name ASC);

-- 2.13 stories
ALTER TABLE stories
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE stories ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE stories DROP CONSTRAINT IF EXISTS stories_pkey;
ALTER TABLE stories ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS stories_project_plan_key_uidx;
DROP INDEX IF EXISTS stories_project_status_idx;
DROP INDEX IF EXISTS stories_epic_idx;
DROP INDEX IF EXISTS stories_change_idx;
CREATE UNIQUE INDEX IF NOT EXISTS stories_project_plan_key_uidx
  ON stories (tenant_id, project, plan_key) WHERE plan_key <> '';
CREATE INDEX IF NOT EXISTS stories_project_status_idx ON stories (tenant_id, project, status);
CREATE INDEX IF NOT EXISTS stories_epic_idx ON stories (tenant_id, epic_id);
CREATE INDEX IF NOT EXISTS stories_change_idx ON stories (tenant_id, project, change_name);

-- 2.14 story_dependencies
ALTER TABLE story_dependencies
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE story_dependencies ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE story_dependencies DROP CONSTRAINT IF EXISTS story_dependencies_pkey;
ALTER TABLE story_dependencies ADD PRIMARY KEY (tenant_id, blocker_id, blocked_id, kind);
DROP INDEX IF EXISTS story_dependencies_blocked_idx;
DROP INDEX IF EXISTS story_dependencies_blocker_idx;
CREATE INDEX IF NOT EXISTS story_dependencies_blocked_idx ON story_dependencies (tenant_id, blocked_id);
CREATE INDEX IF NOT EXISTS story_dependencies_blocker_idx ON story_dependencies (tenant_id, blocker_id);

-- 2.15 approval_audit (temporarily disable no-update trigger during backfill)
ALTER TABLE approval_audit DISABLE TRIGGER approval_audit_no_update;
ALTER TABLE approval_audit
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE approval_audit ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE approval_audit ENABLE TRIGGER approval_audit_no_update;
ALTER TABLE approval_audit DROP CONSTRAINT IF EXISTS approval_audit_pkey;
ALTER TABLE approval_audit ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS approval_audit_story_idx;
DROP INDEX IF EXISTS approval_audit_gate_idx;
DROP INDEX IF EXISTS approval_audit_principal_idx;
CREATE INDEX IF NOT EXISTS approval_audit_story_idx ON approval_audit (tenant_id, story_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_gate_idx ON approval_audit (tenant_id, gate_id, id ASC);
CREATE INDEX IF NOT EXISTS approval_audit_principal_idx ON approval_audit (tenant_id, principal, created_at DESC);

-- 2.16 hitl_approvals
ALTER TABLE hitl_approvals
  ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'
  CHECK (tenant_id <> '') REFERENCES tenants (id);
ALTER TABLE hitl_approvals ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE hitl_approvals DROP CONSTRAINT IF EXISTS hitl_approvals_pkey;
ALTER TABLE hitl_approvals ADD PRIMARY KEY (tenant_id, id);
DROP INDEX IF EXISTS hitl_approvals_status_idx;
DROP INDEX IF EXISTS hitl_approvals_parent_ws_idx;
CREATE INDEX IF NOT EXISTS hitl_approvals_status_idx ON hitl_approvals (tenant_id, status, created_at ASC);
CREATE INDEX IF NOT EXISTS hitl_approvals_parent_ws_idx ON hitl_approvals (tenant_id, parent_workstream_id);

-- ============================================================================
-- 3. PostgreSQL FORCE ROW LEVEL SECURITY (Enforced on NOBYPASSRLS Runtime Role)
-- ============================================================================

DO $$
DECLARE
  tbl TEXT;
BEGIN
  FOREACH tbl IN ARRAY ARRAY[
    'deliveries',
    'attention_items',
    'workstreams',
    'forge_sync_state',
    'forge_webhook_events',
    'ao_goals',
    'ao_gate_audit',
    'interactive_sessions',
    'interactive_session_grants',
    'interactive_session_events',
    'user_provider_connections',
    'epics',
    'stories',
    'story_dependencies',
    'approval_audit',
    'hitl_approvals'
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

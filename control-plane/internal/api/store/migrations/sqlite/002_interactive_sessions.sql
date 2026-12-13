-- Versioned SQLite fallback migration 002: interactive sandbox sessions store.
-- Mirrors migrations/postgres/002_interactive_sessions.sql for single-box dev & tests.

CREATE TABLE IF NOT EXISTS interactive_sessions (
  id                      TEXT PRIMARY KEY,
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
  metadata_json           TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS interactive_sessions_owner_status_idx ON interactive_sessions (owner_principal, status);
CREATE INDEX IF NOT EXISTS interactive_sessions_status_activity_idx ON interactive_sessions (status, last_activity_at);

CREATE TABLE IF NOT EXISTS interactive_session_grants (
  id                TEXT PRIMARY KEY,
  session_id        TEXT NOT NULL REFERENCES interactive_sessions (id) ON DELETE CASCADE,
  grant_kind        TEXT NOT NULL CHECK (grant_kind IN ('scope', 'path', 'permission')),
  target            TEXT NOT NULL,
  granted_by        TEXT NOT NULL,
  reason            TEXT NOT NULL DEFAULT '',
  expires_at        REAL NOT NULL,
  created_at        REAL NOT NULL,
  revoked_at        REAL
);

CREATE INDEX IF NOT EXISTS interactive_session_grants_session_idx ON interactive_session_grants (session_id, created_at);

CREATE TABLE IF NOT EXISTS interactive_session_events (
  seq               INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id        TEXT NOT NULL REFERENCES interactive_sessions (id) ON DELETE CASCADE,
  event_type        TEXT NOT NULL,
  payload_json      TEXT NOT NULL DEFAULT '{}',
  created_at        REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS interactive_session_events_session_seq_idx ON interactive_session_events (session_id, seq);

CREATE TABLE IF NOT EXISTS user_provider_connections (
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
  PRIMARY KEY (principal, provider)
);

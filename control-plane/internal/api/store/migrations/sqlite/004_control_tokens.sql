-- Versioned SQLite fallback migration 004: shared control-plane token store.
-- Mirrors migrations/postgres/004_control_tokens.sql for single-box dev & tests.

CREATE TABLE IF NOT EXISTS control_tokens (
  token_hash    TEXT PRIMARY KEY,
  job           TEXT NOT NULL DEFAULT '',
  attempt       INTEGER NOT NULL DEFAULT 0,
  session_id    TEXT NOT NULL DEFAULT '',
  grant_json    TEXT NOT NULL,
  created_at_ns INTEGER NOT NULL,
  expires_at_ns INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS control_tokens_job_attempt_idx ON control_tokens (job, attempt) WHERE job <> '';
CREATE INDEX IF NOT EXISTS control_tokens_session_idx ON control_tokens (session_id) WHERE session_id <> '';
CREATE INDEX IF NOT EXISTS control_tokens_expires_idx ON control_tokens (expires_at_ns) WHERE expires_at_ns > 0;

-- Versioned CNPG PostgreSQL migration 004: HA shared control-plane token store.
-- Persists SHA-256 hashes of active attempt and interactive session tokens so
-- multi-replica `ao-control --role=control` deployments share mint/introspect/
-- revoke state across replicas and across pod restarts.

CREATE TABLE IF NOT EXISTS control_tokens (
  token_hash    TEXT PRIMARY KEY,
  job           TEXT NOT NULL DEFAULT '',
  attempt       BIGINT NOT NULL DEFAULT 0,
  session_id    TEXT NOT NULL DEFAULT '',
  grant_json    JSONB NOT NULL,
  created_at_ns BIGINT NOT NULL,
  expires_at_ns BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS control_tokens_job_attempt_idx ON control_tokens (job, attempt) WHERE job <> '';
CREATE INDEX IF NOT EXISTS control_tokens_session_idx ON control_tokens (session_id) WHERE session_id <> '';
CREATE INDEX IF NOT EXISTS control_tokens_expires_idx ON control_tokens (expires_at_ns) WHERE expires_at_ns > 0;

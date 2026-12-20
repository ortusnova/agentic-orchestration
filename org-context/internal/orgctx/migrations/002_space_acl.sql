-- 002_space_acl.sql: OpenCloud/WebDAV Space ACL metadata columns and indexes
-- for strict per-user principal and Authentik group filtering in CNPG pgvector + FTS.

ALTER TABLE context_sources
    ADD COLUMN IF NOT EXISTS space_id        TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS owner_principal TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS allowed_groups  TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];

ALTER TABLE context_documents
    ADD COLUMN IF NOT EXISTS space_id        TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS owner_principal TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS allowed_groups  TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];

ALTER TABLE context_chunks
    ADD COLUMN IF NOT EXISTS space_id        TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS owner_principal TEXT   NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS allowed_groups  TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];

ALTER TABLE context_sources
    DROP CONSTRAINT IF EXISTS context_sources_acl_scope_check,
    ADD CONSTRAINT context_sources_acl_scope_check CHECK (
        acl_scope IN ('public', 'operator-private')
        OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
        OR (acl_scope LIKE 'space:%' AND length(acl_scope) > 6)
    ),
    DROP CONSTRAINT IF EXISTS context_sources_space_acl_check,
    ADD CONSTRAINT context_sources_space_acl_check CHECK (
        space_id = ''
        OR owner_principal <> ''
        OR cardinality(allowed_groups) > 0
    );

ALTER TABLE context_documents
    DROP CONSTRAINT IF EXISTS context_documents_acl_scope_check,
    ADD CONSTRAINT context_documents_acl_scope_check CHECK (
        acl_scope IN ('public', 'operator-private')
        OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
        OR (acl_scope LIKE 'space:%' AND length(acl_scope) > 6)
    ),
    DROP CONSTRAINT IF EXISTS context_documents_space_acl_check,
    ADD CONSTRAINT context_documents_space_acl_check CHECK (
        space_id = ''
        OR owner_principal <> ''
        OR cardinality(allowed_groups) > 0
    );

ALTER TABLE context_chunks
    DROP CONSTRAINT IF EXISTS context_chunks_acl_scope_check,
    ADD CONSTRAINT context_chunks_acl_scope_check CHECK (
        acl_scope IN ('public', 'operator-private')
        OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
        OR (acl_scope LIKE 'space:%' AND length(acl_scope) > 6)
    ),
    DROP CONSTRAINT IF EXISTS context_chunks_space_acl_check,
    ADD CONSTRAINT context_chunks_space_acl_check CHECK (
        space_id = ''
        OR owner_principal <> ''
        OR cardinality(allowed_groups) > 0
    );

CREATE INDEX IF NOT EXISTS idx_context_chunks_space_id
    ON context_chunks (space_id);

CREATE INDEX IF NOT EXISTS idx_context_chunks_owner_principal
    ON context_chunks (owner_principal);

CREATE INDEX IF NOT EXISTS idx_context_chunks_allowed_groups_gin
    ON context_chunks USING gin (allowed_groups);

CREATE INDEX IF NOT EXISTS idx_context_documents_space_owner
    ON context_documents (space_id, owner_principal);

CREATE INDEX IF NOT EXISTS idx_context_sources_space_owner
    ON context_sources (space_id, owner_principal);

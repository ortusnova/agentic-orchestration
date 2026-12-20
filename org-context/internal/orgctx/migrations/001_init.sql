-- 001_init.sql: Initial CNPG PostgreSQL schema for org-context.
-- Provisioned with pgvector cosine HNSW index, stored English tsvector GIN
-- index, and fail-closed ACL scope constraints on every table.

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS org_context_migrations (
    version    TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    checksum   TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS context_sources (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    source_type TEXT NOT NULL,
    uri         TEXT NOT NULL DEFAULT '',
    acl_scope   TEXT NOT NULL
                CHECK (
                    acl_scope IN ('public', 'operator-private')
                    OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
                ),
    namespace   TEXT NOT NULL DEFAULT 'default'
                CHECK (length(trim(namespace)) > 0),
    metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS context_documents (
    id           TEXT PRIMARY KEY,
    source_id    TEXT NOT NULL REFERENCES context_sources(id) ON DELETE CASCADE,
    external_id  TEXT NOT NULL,
    title        TEXT NOT NULL DEFAULT '',
    uri          TEXT NOT NULL DEFAULT '',
    content_hash TEXT NOT NULL DEFAULT '',
    acl_scope    TEXT NOT NULL
                 CHECK (
                     acl_scope IN ('public', 'operator-private')
                     OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
                 ),
    namespace    TEXT NOT NULL DEFAULT 'default'
                 CHECK (length(trim(namespace)) > 0),
    metadata     JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_id, external_id)
);

CREATE TABLE IF NOT EXISTS context_chunks (
    id          TEXT PRIMARY KEY,
    document_id TEXT NOT NULL REFERENCES context_documents(id) ON DELETE CASCADE,
    source_id   TEXT NOT NULL REFERENCES context_sources(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0),
    content     TEXT NOT NULL,
    token_count INTEGER NOT NULL DEFAULT 0 CHECK (token_count >= 0),
    acl_scope   TEXT NOT NULL
                CHECK (
                    acl_scope IN ('public', 'operator-private')
                    OR (acl_scope LIKE 'workstream:%' AND length(acl_scope) > 11)
                ),
    namespace   TEXT NOT NULL DEFAULT 'default'
                CHECK (length(trim(namespace)) > 0),
    embedding   vector(1536),
    content_tsv tsvector GENERATED ALWAYS AS (
                    to_tsvector('english', coalesce(content, ''))
                ) STORED,
    metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (document_id, chunk_index)
);

-- Dense vector index (cosine distance) via pgvector HNSW.
CREATE INDEX IF NOT EXISTS idx_context_chunks_embedding_hnsw
    ON context_chunks USING hnsw (embedding vector_cosine_ops);

-- Sparse full-text search index via PostgreSQL GIN over stored tsvector.
CREATE INDEX IF NOT EXISTS idx_context_chunks_content_tsv
    ON context_chunks USING gin (content_tsv);

-- Fail-closed ACL and namespace filtering indexes.
CREATE INDEX IF NOT EXISTS idx_context_chunks_acl_scope
    ON context_chunks (acl_scope);

CREATE INDEX IF NOT EXISTS idx_context_chunks_acl_namespace
    ON context_chunks (acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_chunks_document_id
    ON context_chunks (document_id);

CREATE INDEX IF NOT EXISTS idx_context_chunks_source_id
    ON context_chunks (source_id);

CREATE INDEX IF NOT EXISTS idx_context_documents_source_id
    ON context_documents (source_id);

CREATE INDEX IF NOT EXISTS idx_context_documents_acl_namespace
    ON context_documents (acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_sources_acl_namespace
    ON context_sources (acl_scope, namespace);

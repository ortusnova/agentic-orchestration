-- 003_multi_tenant.sql: Defense-in-depth multi-tenant isolation for org-context.
-- Adds tenant_id to all context tables, upgrades primary/foreign/unique keys to
-- tenant-scoped composite keys, adds tenant-prefixed indexes, and enables
-- PostgreSQL FORCE ROW LEVEL SECURITY enforced under a NOBYPASSRLS role.

ALTER TABLE context_sources
    ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

ALTER TABLE context_documents
    ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

ALTER TABLE context_chunks
    ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

ALTER TABLE context_sources
    DROP CONSTRAINT IF EXISTS context_sources_tenant_id_check,
    ADD CONSTRAINT context_sources_tenant_id_check CHECK (length(trim(tenant_id)) > 0);

ALTER TABLE context_documents
    DROP CONSTRAINT IF EXISTS context_documents_tenant_id_check,
    ADD CONSTRAINT context_documents_tenant_id_check CHECK (length(trim(tenant_id)) > 0);

ALTER TABLE context_chunks
    DROP CONSTRAINT IF EXISTS context_chunks_tenant_id_check,
    ADD CONSTRAINT context_chunks_tenant_id_check CHECK (length(trim(tenant_id)) > 0);

-- Upgrade single-column keys and foreign keys to tenant-scoped composite keys.
ALTER TABLE context_chunks
    DROP CONSTRAINT IF EXISTS context_chunks_document_id_fkey,
    DROP CONSTRAINT IF EXISTS context_chunks_source_id_fkey,
    DROP CONSTRAINT IF EXISTS context_chunks_document_id_chunk_index_key,
    DROP CONSTRAINT IF EXISTS context_chunks_tenant_doc_fkey,
    DROP CONSTRAINT IF EXISTS context_chunks_tenant_source_fkey,
    DROP CONSTRAINT IF EXISTS context_chunks_tenant_doc_idx_key,
    DROP CONSTRAINT IF EXISTS context_chunks_pkey;

ALTER TABLE context_documents
    DROP CONSTRAINT IF EXISTS context_documents_source_id_fkey,
    DROP CONSTRAINT IF EXISTS context_documents_source_id_external_id_key,
    DROP CONSTRAINT IF EXISTS context_documents_tenant_source_fkey,
    DROP CONSTRAINT IF EXISTS context_documents_tenant_source_external_key,
    DROP CONSTRAINT IF EXISTS context_documents_pkey;

ALTER TABLE context_sources
    DROP CONSTRAINT IF EXISTS context_sources_pkey;

ALTER TABLE context_sources
    ADD CONSTRAINT context_sources_pkey PRIMARY KEY (tenant_id, id);

ALTER TABLE context_documents
    ADD CONSTRAINT context_documents_pkey PRIMARY KEY (tenant_id, id),
    ADD CONSTRAINT context_documents_tenant_source_external_key UNIQUE (tenant_id, source_id, external_id),
    ADD CONSTRAINT context_documents_tenant_source_fkey FOREIGN KEY (tenant_id, source_id)
        REFERENCES context_sources(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE context_chunks
    ADD CONSTRAINT context_chunks_pkey PRIMARY KEY (tenant_id, id),
    ADD CONSTRAINT context_chunks_tenant_doc_idx_key UNIQUE (tenant_id, document_id, chunk_index),
    ADD CONSTRAINT context_chunks_tenant_doc_fkey FOREIGN KEY (tenant_id, document_id)
        REFERENCES context_documents(tenant_id, id) ON DELETE CASCADE,
    ADD CONSTRAINT context_chunks_tenant_source_fkey FOREIGN KEY (tenant_id, source_id)
        REFERENCES context_sources(tenant_id, id) ON DELETE CASCADE;

-- Tenant-scoped composite indexes.
CREATE INDEX IF NOT EXISTS idx_context_sources_tenant_acl_namespace
    ON context_sources (tenant_id, acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_sources_tenant_space_owner
    ON context_sources (tenant_id, space_id, owner_principal);

CREATE INDEX IF NOT EXISTS idx_context_documents_tenant_source_id
    ON context_documents (tenant_id, source_id);

CREATE INDEX IF NOT EXISTS idx_context_documents_tenant_acl_namespace
    ON context_documents (tenant_id, acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_documents_tenant_space_owner
    ON context_documents (tenant_id, space_id, owner_principal);

CREATE INDEX IF NOT EXISTS idx_context_chunks_tenant_document_id
    ON context_chunks (tenant_id, document_id);

CREATE INDEX IF NOT EXISTS idx_context_chunks_tenant_source_id
    ON context_chunks (tenant_id, source_id);

CREATE INDEX IF NOT EXISTS idx_context_chunks_tenant_acl_namespace
    ON context_chunks (tenant_id, acl_scope, namespace);

CREATE INDEX IF NOT EXISTS idx_context_chunks_tenant_space_id
    ON context_chunks (tenant_id, space_id);

-- PostgreSQL FORCE ROW LEVEL SECURITY across all tenant-scoped context tables.
DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['context_sources', 'context_documents', 'context_chunks']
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

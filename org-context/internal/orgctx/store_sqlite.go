package orgctx

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // Pure-Go SQLite driver
)

// SQLiteContextStore implements ContextStore backed by modernc.org/sqlite with
// FTS5 full-text search and in-memory cosine similarity for local tests.
type SQLiteContextStore struct {
	db           *sql.DB
	embeddingDim int
	mu           sync.RWMutex
}

// NewSQLiteStore opens a pure-Go SQLite database at path (or ":memory:").
func NewSQLiteStore(ctx context.Context, path string, embeddingDim int) (*SQLiteContextStore, error) {
	if embeddingDim <= 0 {
		embeddingDim = DefaultEmbeddingDimension
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, &StoreError{Message: "open sqlite", Err: err}
	}
	// Single connection keeps :memory: databases consistent across concurrent goroutines.
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, `PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;`); err != nil {
		_ = db.Close()
		return nil, &StoreError{Message: "configure sqlite pragmas", Err: err}
	}
	return &SQLiteContextStore{db: db, embeddingDim: embeddingDim}, nil
}

func (s *SQLiteContextStore) Backend() string { return "sqlite" }

func (s *SQLiteContextStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS org_context_migrations (
	version    TEXT PRIMARY KEY,
	name       TEXT NOT NULL,
	checksum   TEXT NOT NULL,
	applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS context_sources (
	tenant_id       TEXT NOT NULL DEFAULT 'default',
	id              TEXT NOT NULL,
	name            TEXT NOT NULL,
	source_type     TEXT NOT NULL,
	uri             TEXT NOT NULL DEFAULT '',
	acl_scope       TEXT NOT NULL,
	namespace       TEXT NOT NULL DEFAULT 'default',
	space_id        TEXT NOT NULL DEFAULT '',
	owner_principal TEXT NOT NULL DEFAULT '',
	allowed_groups  TEXT NOT NULL DEFAULT '[]',
	metadata        TEXT NOT NULL DEFAULT '{}',
	created_at      TEXT NOT NULL,
	updated_at      TEXT NOT NULL,
	PRIMARY KEY (tenant_id, id)
);

CREATE TABLE IF NOT EXISTS context_documents (
	tenant_id       TEXT NOT NULL DEFAULT 'default',
	id              TEXT NOT NULL,
	source_id       TEXT NOT NULL,
	external_id     TEXT NOT NULL,
	title           TEXT NOT NULL DEFAULT '',
	uri             TEXT NOT NULL DEFAULT '',
	content_hash    TEXT NOT NULL DEFAULT '',
	acl_scope       TEXT NOT NULL,
	namespace       TEXT NOT NULL DEFAULT 'default',
	space_id        TEXT NOT NULL DEFAULT '',
	owner_principal TEXT NOT NULL DEFAULT '',
	allowed_groups  TEXT NOT NULL DEFAULT '[]',
	metadata        TEXT NOT NULL DEFAULT '{}',
	created_at      TEXT NOT NULL,
	updated_at      TEXT NOT NULL,
	PRIMARY KEY (tenant_id, id),
	FOREIGN KEY (tenant_id, source_id) REFERENCES context_sources(tenant_id, id) ON DELETE CASCADE,
	UNIQUE (tenant_id, source_id, external_id)
);

CREATE TABLE IF NOT EXISTS context_chunks (
	tenant_id       TEXT NOT NULL DEFAULT 'default',
	id              TEXT NOT NULL,
	document_id     TEXT NOT NULL,
	source_id       TEXT NOT NULL,
	chunk_index     INTEGER NOT NULL,
	content         TEXT NOT NULL,
	token_count     INTEGER NOT NULL DEFAULT 0,
	acl_scope       TEXT NOT NULL,
	namespace       TEXT NOT NULL DEFAULT 'default',
	space_id        TEXT NOT NULL DEFAULT '',
	owner_principal TEXT NOT NULL DEFAULT '',
	allowed_groups  TEXT NOT NULL DEFAULT '[]',
	embedding_json  TEXT,
	metadata        TEXT NOT NULL DEFAULT '{}',
	created_at      TEXT NOT NULL,
	updated_at      TEXT NOT NULL,
	PRIMARY KEY (tenant_id, id),
	FOREIGN KEY (tenant_id, document_id) REFERENCES context_documents(tenant_id, id) ON DELETE CASCADE,
	FOREIGN KEY (tenant_id, source_id) REFERENCES context_sources(tenant_id, id) ON DELETE CASCADE,
	UNIQUE (tenant_id, document_id, chunk_index)
);
`

const sqliteFTSSchema = `
CREATE VIRTUAL TABLE IF NOT EXISTS context_chunks_fts USING fts5(
	tenant_id UNINDEXED,
	chunk_id UNINDEXED,
	content,
	tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS context_chunks_ai AFTER INSERT ON context_chunks BEGIN
	INSERT INTO context_chunks_fts(tenant_id, chunk_id, content) VALUES (new.tenant_id, new.id, new.content);
END;

CREATE TRIGGER IF NOT EXISTS context_chunks_ad AFTER DELETE ON context_chunks BEGIN
	DELETE FROM context_chunks_fts WHERE tenant_id = old.tenant_id AND chunk_id = old.id;
END;

CREATE TRIGGER IF NOT EXISTS context_chunks_au AFTER UPDATE OF content ON context_chunks BEGIN
	DELETE FROM context_chunks_fts WHERE tenant_id = old.tenant_id AND chunk_id = old.id;
	INSERT INTO context_chunks_fts(tenant_id, chunk_id, content) VALUES (new.tenant_id, new.id, new.content);
END;
`

const sqliteTenantIndexes = `
CREATE INDEX IF NOT EXISTS idx_context_sources_tenant_acl_ns ON context_sources (tenant_id, acl_scope, namespace);
CREATE INDEX IF NOT EXISTS idx_context_documents_tenant_source ON context_documents (tenant_id, source_id);
CREATE INDEX IF NOT EXISTS idx_context_documents_tenant_acl_ns ON context_documents (tenant_id, acl_scope, namespace);
CREATE INDEX IF NOT EXISTS idx_context_chunks_tenant_doc ON context_chunks (tenant_id, document_id);
CREATE INDEX IF NOT EXISTS idx_context_chunks_tenant_source ON context_chunks (tenant_id, source_id);
`

func (s *SQLiteContextStore) tableInfoColumns(ctx context.Context, table string) (hasTenantCol, hasCompositePK bool, err error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return false, false, err
	}
	defer func() { _ = rows.Close() }()
	var tenantPK, idPK bool
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, false, err
		}
		if strings.EqualFold(name, "tenant_id") {
			hasTenantCol = true
			if pk > 0 {
				tenantPK = true
			}
		}
		if strings.EqualFold(name, "id") && pk > 0 {
			idPK = true
		}
	}
	return hasTenantCol, tenantPK && idPK, rows.Err()
}

func (s *SQLiteContextStore) rebuildLegacyTablesForMultiTenant(ctx context.Context, srcHasTenant, docHasTenant, chunkHasTenant bool) error {
	// PRAGMA foreign_keys must be toggled outside a transaction in SQLite.
	if _, err := s.db.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		return &StoreError{Message: "disable sqlite foreign_keys for legacy upgrade", Err: err}
	}
	defer func() {
		fkCtx, fkCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer fkCancel()
		_, _ = s.db.ExecContext(fkCtx, `PRAGMA foreign_keys = ON`)
	}()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return &StoreError{Message: "begin sqlite legacy upgrade tx", Err: err}
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		DROP TRIGGER IF EXISTS context_chunks_ai;
		DROP TRIGGER IF EXISTS context_chunks_ad;
		DROP TRIGGER IF EXISTS context_chunks_au;
		DROP TABLE IF EXISTS context_chunks_fts;
		ALTER TABLE context_chunks RENAME TO context_chunks_legacy;
		ALTER TABLE context_documents RENAME TO context_documents_legacy;
		ALTER TABLE context_sources RENAME TO context_sources_legacy;
	`); err != nil {
		return &StoreError{Message: "rename legacy sqlite tables", Err: err}
	}

	if _, err := tx.ExecContext(ctx, sqliteSchema); err != nil {
		return &StoreError{Message: "create multi-tenant sqlite tables", Err: err}
	}

	tenantExpr := func(hasCol bool) string {
		if hasCol {
			return `COALESCE(NULLIF(trim(tenant_id), ''), 'default')`
		}
		return `'default'`
	}

	copyStmts := []string{
		fmt.Sprintf(`
			INSERT INTO context_sources (tenant_id, id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at)
			SELECT %s, id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
			FROM context_sources_legacy
		`, tenantExpr(srcHasTenant)),
		fmt.Sprintf(`
			INSERT INTO context_documents (tenant_id, id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at)
			SELECT %s, id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
			FROM context_documents_legacy
		`, tenantExpr(docHasTenant)),
		fmt.Sprintf(`
			INSERT INTO context_chunks (tenant_id, id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding_json, metadata, created_at, updated_at)
			SELECT %s, id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding_json, metadata, created_at, updated_at
			FROM context_chunks_legacy
		`, tenantExpr(chunkHasTenant)),
	}
	for _, stmt := range copyStmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return &StoreError{Message: "copy legacy sqlite rows into multi-tenant schema", Err: err}
		}
	}

	if _, err := tx.ExecContext(ctx, `
		DROP TABLE context_chunks_legacy;
		DROP TABLE context_documents_legacy;
		DROP TABLE context_sources_legacy;
	`); err != nil {
		return &StoreError{Message: "drop legacy sqlite tables", Err: err}
	}

	if _, err := tx.ExecContext(ctx, sqliteFTSSchema); err != nil {
		return &StoreError{Message: "recreate sqlite fts schema", Err: err}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO context_chunks_fts(tenant_id, chunk_id, content) SELECT tenant_id, id, content FROM context_chunks`); err != nil {
		return &StoreError{Message: "repopulate sqlite fts table", Err: err}
	}

	if err := tx.Commit(); err != nil {
		return &StoreError{Message: "commit sqlite legacy upgrade", Err: err}
	}
	if _, err := s.db.ExecContext(ctx, `PRAGMA foreign_keys = ON`); err != nil {
		return &StoreError{Message: "re-enable sqlite foreign_keys", Err: err}
	}
	rows, err := s.db.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return &StoreError{Message: "check sqlite foreign keys after upgrade", Err: err}
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return &StoreError{Message: "sqlite foreign_key_check failed after multi-tenant upgrade"}
	}
	return rows.Err()
}

func (s *SQLiteContextStore) Migrate(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.ExecContext(ctx, sqliteSchema); err != nil {
		return nil, &StoreError{Message: "apply sqlite schema", Err: err}
	}

	// Safely rebuild any pre-003 SQLite tables lacking composite (tenant_id, id)
	// primary/foreign/unique keys inside a single transaction while preserving
	// all existing rows under the legacy 'default' tenant backfill.
	srcHasTenant, srcCompositePK, err := s.tableInfoColumns(ctx, "context_sources")
	if err != nil {
		return nil, &StoreError{Message: "inspect sqlite table context_sources", Err: err}
	}
	docHasTenant, docCompositePK, err := s.tableInfoColumns(ctx, "context_documents")
	if err != nil {
		return nil, &StoreError{Message: "inspect sqlite table context_documents", Err: err}
	}
	chunkHasTenant, chunkCompositePK, err := s.tableInfoColumns(ctx, "context_chunks")
	if err != nil {
		return nil, &StoreError{Message: "inspect sqlite table context_chunks", Err: err}
	}
	if !srcCompositePK || !docCompositePK || !chunkCompositePK {
		if err := s.rebuildLegacyTablesForMultiTenant(ctx, srcHasTenant, docHasTenant, chunkHasTenant); err != nil {
			return nil, err
		}
	} else {
		// Ensure FTS5 virtual table and triggers carry tenant_id.
		var ftsTableSQL sql.NullString
		err := s.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'context_chunks_fts'`).Scan(&ftsTableSQL)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, &StoreError{Message: "inspect sqlite fts table", Err: err}
		}
		if ftsTableSQL.Valid && !strings.Contains(strings.ToLower(ftsTableSQL.String), "tenant_id") {
			if _, err := s.db.ExecContext(ctx, `
				DROP TRIGGER IF EXISTS context_chunks_ai;
				DROP TRIGGER IF EXISTS context_chunks_ad;
				DROP TRIGGER IF EXISTS context_chunks_au;
				DROP TABLE IF EXISTS context_chunks_fts;
			`); err != nil {
				return nil, &StoreError{Message: "rebuild legacy sqlite fts table", Err: err}
			}
			if _, err := s.db.ExecContext(ctx, sqliteFTSSchema); err != nil {
				return nil, &StoreError{Message: "recreate sqlite fts schema", Err: err}
			}
			if _, err := s.db.ExecContext(ctx, `INSERT INTO context_chunks_fts(tenant_id, chunk_id, content) SELECT tenant_id, id, content FROM context_chunks`); err != nil {
				return nil, &StoreError{Message: "repopulate sqlite fts table", Err: err}
			}
		} else {
			if _, err := s.db.ExecContext(ctx, sqliteFTSSchema); err != nil {
				return nil, &StoreError{Message: "apply sqlite fts schema", Err: err}
			}
		}
	}

	if _, err := s.db.ExecContext(ctx, sqliteTenantIndexes); err != nil {
		return nil, &StoreError{Message: "apply sqlite tenant indexes", Err: err}
	}

	migrations, err := DiscoverMigrations(s.embeddingDim)
	if err != nil {
		return nil, err
	}
	var applied []string
	now := time.Now().UTC().Format(time.RFC3339)
	for _, m := range migrations {
		var existing string
		err := s.db.QueryRowContext(ctx, `SELECT checksum FROM org_context_migrations WHERE version = ?`, m.Version).Scan(&existing)
		if errors.Is(err, sql.ErrNoRows) {
			if _, ierr := s.db.ExecContext(ctx, `INSERT INTO org_context_migrations (version, name, checksum, applied_at) VALUES (?, ?, ?, ?)`, m.Version, m.Name, m.Checksum, now); ierr != nil {
				return nil, &StoreError{Message: "record sqlite migration", Err: ierr}
			}
			applied = append(applied, m.Version)
		} else if err != nil {
			return nil, &StoreError{Message: "query sqlite migration", Err: err}
		}
	}
	return applied, nil
}

func (s *SQLiteContextStore) AppliedMigrations(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `SELECT version FROM org_context_migrations ORDER BY version`)
	if err != nil {
		return nil, &StoreError{Message: "list sqlite migrations", Err: err}
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *SQLiteContextStore) UpsertSource(ctx context.Context, src ContextSource) error {
	tid, err := ValidateTenantID(src.TenantID)
	if err != nil {
		return err
	}
	normScope, sp, owner, groups, err := ValidateSpaceACL(src.ACLScope, src.SpaceID, src.OwnerPrincipal, src.AllowedGroups)
	if err != nil {
		return err
	}
	ns, err := ValidateNamespace(defaultStr(src.Namespace, DefaultNamespace))
	if err != nil {
		return err
	}
	metaJSON, err := marshalMetadata(src.Metadata)
	if err != nil {
		return err
	}
	groupsJSON, _ := json.Marshal(NonNilStrings(groups))
	now := time.Now().UTC().Format(time.RFC3339)

	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO context_sources (tenant_id, id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(tenant_id, id) DO UPDATE SET
			name = excluded.name,
			source_type = excluded.source_type,
			uri = excluded.uri,
			acl_scope = excluded.acl_scope,
			namespace = excluded.namespace,
			space_id = excluded.space_id,
			owner_principal = excluded.owner_principal,
			allowed_groups = excluded.allowed_groups,
			metadata = excluded.metadata,
			updated_at = excluded.updated_at
	`, tid, src.ID, src.Name, src.SourceType, src.URI, normScope, ns, sp, owner, string(groupsJSON), metaJSON, now, now)
	return err
}

func (s *SQLiteContextStore) GetSource(ctx context.Context, sourceID string, acl CallerACL) (*ContextSource, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	row := s.db.QueryRowContext(ctx, `
		SELECT tenant_id, id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_sources
		WHERE tenant_id = ? AND id = ?
	`, tid, sourceID)
	var src ContextSource
	var groupsRaw, metaRaw, createdRaw, updatedRaw string
	err = row.Scan(&src.TenantID, &src.ID, &src.Name, &src.SourceType, &src.URI, &src.ACLScope, &src.Namespace, &src.SpaceID, &src.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	src.AllowedGroups = unmarshalStringSlice(groupsRaw)
	src.Metadata = unmarshalMetadata([]byte(metaRaw))
	src.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
	src.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
	if !acl.AllowsRow(src.TenantID, src.ACLScope, src.Namespace, src.SpaceID, src.OwnerPrincipal, src.AllowedGroups) {
		return nil, nil
	}
	return &src, nil
}

func (s *SQLiteContextStore) ListSources(ctx context.Context, acl CallerACL, sourceType string, limit int) ([]ContextSource, int, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, 0, err
	}
	if limit <= 0 {
		limit = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT tenant_id, id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_sources
		WHERE tenant_id = ?
		ORDER BY id ASC
	`, tid)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	var matched []ContextSource
	for rows.Next() {
		var src ContextSource
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&src.TenantID, &src.ID, &src.Name, &src.SourceType, &src.URI, &src.ACLScope, &src.Namespace, &src.SpaceID, &src.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
			return nil, 0, err
		}
		src.AllowedGroups = unmarshalStringSlice(groupsRaw)
		src.Metadata = unmarshalMetadata([]byte(metaRaw))
		src.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		src.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if sourceType != "" && src.SourceType != sourceType {
			continue
		}
		if !acl.AllowsRow(src.TenantID, src.ACLScope, src.Namespace, src.SpaceID, src.OwnerPrincipal, src.AllowedGroups) {
			continue
		}
		matched = append(matched, src)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	total := len(matched)
	if len(matched) > limit {
		matched = matched[:limit]
	}
	return matched, total, nil
}

func (s *SQLiteContextStore) UpsertDocumentWithChunks(ctx context.Context, doc ContextDocument, chunks []ContextChunk) error {
	v, err := validateDocumentAndChunks(doc, chunks)
	if err != nil {
		return err
	}
	groupsJSON, _ := json.Marshal(NonNilStrings(v.groups))
	now := time.Now().UTC().Format(time.RFC3339)

	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO context_documents (tenant_id, id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(tenant_id, id) DO UPDATE SET
			source_id = excluded.source_id,
			external_id = excluded.external_id,
			title = excluded.title,
			uri = excluded.uri,
			content_hash = excluded.content_hash,
			acl_scope = excluded.acl_scope,
			namespace = excluded.namespace,
			space_id = excluded.space_id,
			owner_principal = excluded.owner_principal,
			allowed_groups = excluded.allowed_groups,
			metadata = excluded.metadata,
			updated_at = excluded.updated_at
	`, v.tenantID, doc.ID, doc.SourceID, doc.ExternalID, doc.Title, doc.URI, doc.ContentHash, v.scope, v.ns, v.spaceID, v.owner, string(groupsJSON), v.docMeta, now, now); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM context_chunks WHERE tenant_id = ? AND document_id = ?`, v.tenantID, doc.ID); err != nil {
		return err
	}

	for _, cw := range v.chunks {
		ch := cw.chunk
		cGroupsJSON, _ := json.Marshal(NonNilStrings(ch.AllowedGroups))
		var embJSON any
		if len(ch.Embedding) > 0 {
			b, _ := json.Marshal(ch.Embedding)
			embJSON = string(b)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO context_chunks (tenant_id, id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding_json, metadata, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, v.tenantID, ch.ID, doc.ID, doc.SourceID, ch.ChunkIndex, ch.Content, ch.TokenCount, ch.ACLScope, ch.Namespace, ch.SpaceID, ch.OwnerPrincipal, string(cGroupsJSON), embJSON, cw.meta, now, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteContextStore) GetDocument(ctx context.Context, docID string, acl CallerACL) (*ContextDocument, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	row := s.db.QueryRowContext(ctx, `
		SELECT tenant_id, id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents WHERE tenant_id = ? AND id = ?
	`, tid, docID)
	return scanSQLiteDoc(row, &acl)
}

func (s *SQLiteContextStore) GetDocumentByPath(ctx context.Context, sourceID, relPath string, acl CallerACL) (*ContextDocument, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	row := s.db.QueryRowContext(ctx, `
		SELECT tenant_id, id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents WHERE tenant_id = ? AND source_id = ? AND external_id = ?
	`, tid, sourceID, relPath)
	return scanSQLiteDoc(row, &acl)
}

func scanSQLiteDoc(row *sql.Row, acl *CallerACL) (*ContextDocument, error) {
	var doc ContextDocument
	var groupsRaw, metaRaw, createdRaw, updatedRaw string
	err := row.Scan(&doc.TenantID, &doc.ID, &doc.SourceID, &doc.ExternalID, &doc.Title, &doc.URI, &doc.ContentHash, &doc.ACLScope, &doc.Namespace, &doc.SpaceID, &doc.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	doc.AllowedGroups = unmarshalStringSlice(groupsRaw)
	doc.Metadata = unmarshalMetadata([]byte(metaRaw))
	doc.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
	doc.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
	if acl != nil && !acl.AllowsRow(doc.TenantID, doc.ACLScope, doc.Namespace, doc.SpaceID, doc.OwnerPrincipal, doc.AllowedGroups) {
		return nil, nil
	}
	return &doc, nil
}

func (s *SQLiteContextStore) GetDocumentChunks(ctx context.Context, docID string, acl CallerACL, maxChunks int) ([]ContextChunk, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, err
	}
	if maxChunks <= 0 {
		maxChunks = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.tenant_id, c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups, c.metadata, c.created_at, c.updated_at,
		       d.tenant_id, d.acl_scope, d.namespace, d.space_id, d.owner_principal, d.allowed_groups
		FROM context_chunks c
		JOIN context_documents d ON d.tenant_id = c.tenant_id AND d.id = c.document_id
		WHERE c.tenant_id = ? AND d.tenant_id = ? AND c.document_id = ?
		ORDER BY c.chunk_index ASC
	`, tid, tid, docID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ContextChunk
	for rows.Next() {
		var ch ContextChunk
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		var dTenant, dScope, dNS, dSpace, dOwner, dGroupsRaw string
		if err := rows.Scan(
			&ch.TenantID, &ch.ID, &ch.DocumentID, &ch.SourceID, &ch.ChunkIndex, &ch.Content, &ch.TokenCount,
			&ch.ACLScope, &ch.Namespace, &ch.SpaceID, &ch.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw,
			&dTenant, &dScope, &dNS, &dSpace, &dOwner, &dGroupsRaw,
		); err != nil {
			return nil, err
		}
		ch.AllowedGroups = unmarshalStringSlice(groupsRaw)
		ch.Metadata = unmarshalMetadata([]byte(metaRaw))
		ch.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		ch.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if !acl.AllowsRow(ch.TenantID, ch.ACLScope, ch.Namespace, ch.SpaceID, ch.OwnerPrincipal, ch.AllowedGroups) ||
			!acl.AllowsRow(dTenant, dScope, dNS, dSpace, dOwner, unmarshalStringSlice(dGroupsRaw)) {
			continue
		}
		out = append(out, ch)
		if len(out) >= maxChunks {
			break
		}
	}
	return out, rows.Err()
}

func (s *SQLiteContextStore) ListDocumentsForSource(ctx context.Context, tenantID, sourceID string) ([]ContextDocument, error) {
	tid, err := ValidateTenantID(tenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT tenant_id, id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents WHERE tenant_id = ? AND source_id = ? ORDER BY id ASC
	`, tid, sourceID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ContextDocument
	for rows.Next() {
		var doc ContextDocument
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&doc.TenantID, &doc.ID, &doc.SourceID, &doc.ExternalID, &doc.Title, &doc.URI, &doc.ContentHash, &doc.ACLScope, &doc.Namespace, &doc.SpaceID, &doc.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
			return nil, err
		}
		doc.AllowedGroups = unmarshalStringSlice(groupsRaw)
		doc.Metadata = unmarshalMetadata([]byte(metaRaw))
		doc.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		doc.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		out = append(out, doc)
	}
	return out, rows.Err()
}

func (s *SQLiteContextStore) GetChunksForDocumentUnscoped(ctx context.Context, tenantID, docID string) ([]ContextChunk, error) {
	tid, err := ValidateTenantID(tenantID)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT tenant_id, id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding_json, metadata, created_at, updated_at
		FROM context_chunks WHERE tenant_id = ? AND document_id = ? ORDER BY chunk_index ASC
	`, tid, docID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ContextChunk
	for rows.Next() {
		var ch ContextChunk
		var embRaw sql.NullString
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&ch.TenantID, &ch.ID, &ch.DocumentID, &ch.SourceID, &ch.ChunkIndex, &ch.Content, &ch.TokenCount, &ch.ACLScope, &ch.Namespace, &ch.SpaceID, &ch.OwnerPrincipal, &groupsRaw, &embRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
			return nil, err
		}
		ch.AllowedGroups = unmarshalStringSlice(groupsRaw)
		ch.Metadata = unmarshalMetadata([]byte(metaRaw))
		ch.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		ch.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if embRaw.Valid && strings.TrimSpace(embRaw.String) != "" {
			var vec []float64
			if json.Unmarshal([]byte(embRaw.String), &vec) == nil {
				ch.Embedding = vec
			}
		}
		out = append(out, ch)
	}
	return out, rows.Err()
}

func (s *SQLiteContextStore) DeleteDocument(ctx context.Context, tenantID, docID string) error {
	tid, err := ValidateTenantID(tenantID)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.ExecContext(ctx, `DELETE FROM context_documents WHERE tenant_id = ? AND id = ?`, tid, docID)
	return err
}

func (s *SQLiteContextStore) SyncSpaceACL(ctx context.Context, tenantID, spaceID, ownerPrincipal string, allowedGroups []string) error {
	tid, err := ValidateTenantID(tenantID)
	if err != nil {
		return err
	}
	_, sp, owner, groups, err := ValidateSpaceACL(SpacePrefix+spaceID, spaceID, ownerPrincipal, allowedGroups)
	if err != nil {
		return err
	}
	groupsJSON, _ := json.Marshal(NonNilStrings(groups))
	now := time.Now().UTC().Format(time.RFC3339)

	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, stmt := range []string{
		`UPDATE context_sources SET owner_principal = ?, allowed_groups = ?, updated_at = ? WHERE tenant_id = ? AND space_id = ?`,
		`UPDATE context_documents SET owner_principal = ?, allowed_groups = ?, updated_at = ? WHERE tenant_id = ? AND space_id = ?`,
		`UPDATE context_chunks SET owner_principal = ?, allowed_groups = ?, updated_at = ? WHERE tenant_id = ? AND space_id = ?`,
	} {
		if _, err := tx.ExecContext(ctx, stmt, owner, string(groupsJSON), now, tid, sp); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteContextStore) VectorSearch(ctx context.Context, embedding []float64, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, err
	}
	if len(embedding) == 0 || limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.tenant_id, c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups,
		       c.embedding_json, c.metadata, c.created_at, c.updated_at,
		       d.title, d.uri, d.external_id,
		       d.tenant_id, d.acl_scope, d.namespace, d.space_id, d.owner_principal, d.allowed_groups
		FROM context_chunks c
		JOIN context_documents d ON d.tenant_id = c.tenant_id AND d.id = c.document_id
		WHERE c.tenant_id = ? AND d.tenant_id = ? AND c.embedding_json IS NOT NULL
	`, tid, tid)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var scored []ScoredChunk
	for rows.Next() {
		var sc ScoredChunk
		var embRaw sql.NullString
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		var dTenant, dScope, dNS, dSpace, dOwner, dGroupsRaw string
		if err := rows.Scan(
			&sc.Chunk.TenantID, &sc.Chunk.ID, &sc.Chunk.DocumentID, &sc.Chunk.SourceID, &sc.Chunk.ChunkIndex,
			&sc.Chunk.Content, &sc.Chunk.TokenCount, &sc.Chunk.ACLScope, &sc.Chunk.Namespace,
			&sc.Chunk.SpaceID, &sc.Chunk.OwnerPrincipal, &groupsRaw, &embRaw, &metaRaw,
			&createdRaw, &updatedRaw, &sc.DocumentTitle, &sc.DocumentURI, &sc.DocumentExternal,
			&dTenant, &dScope, &dNS, &dSpace, &dOwner, &dGroupsRaw,
		); err != nil {
			return nil, err
		}
		sc.Chunk.AllowedGroups = unmarshalStringSlice(groupsRaw)
		sc.Chunk.Metadata = unmarshalMetadata([]byte(metaRaw))
		sc.Chunk.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		sc.Chunk.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if len(sourceIDs) > 0 && !slices.Contains(sourceIDs, sc.Chunk.SourceID) {
			continue
		}
		if !acl.AllowsRow(sc.Chunk.TenantID, sc.Chunk.ACLScope, sc.Chunk.Namespace, sc.Chunk.SpaceID, sc.Chunk.OwnerPrincipal, sc.Chunk.AllowedGroups) ||
			!acl.AllowsRow(dTenant, dScope, dNS, dSpace, dOwner, unmarshalStringSlice(dGroupsRaw)) {
			continue
		}
		var vec []float64
		if !embRaw.Valid || json.Unmarshal([]byte(embRaw.String), &vec) != nil || len(vec) != len(embedding) {
			continue
		}
		sc.Score = cosineSimilarity(embedding, vec)
		scored = append(scored, sc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].Score != scored[j].Score {
			return scored[i].Score > scored[j].Score
		}
		return scored[i].Chunk.ID < scored[j].Chunk.ID
	})
	if len(scored) > limit {
		scored = scored[:limit]
	}
	return scored, nil
}

func (s *SQLiteContextStore) FTSSearch(ctx context.Context, queryText string, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error) {
	tid, err := ValidateTenantID(acl.TenantID)
	if err != nil {
		return nil, err
	}
	ftsExpr := buildSQLiteFTSQuery(queryText)
	if ftsExpr == "" || limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.tenant_id, c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups,
		       c.metadata, c.created_at, c.updated_at,
		       d.title, d.uri, d.external_id,
		       d.tenant_id, d.acl_scope, d.namespace, d.space_id, d.owner_principal, d.allowed_groups,
		       (-bm25(context_chunks_fts)) AS score
		FROM context_chunks_fts
		JOIN context_chunks c ON c.tenant_id = context_chunks_fts.tenant_id AND c.id = context_chunks_fts.chunk_id
		JOIN context_documents d ON d.tenant_id = c.tenant_id AND d.id = c.document_id
		WHERE context_chunks_fts MATCH ? AND c.tenant_id = ? AND d.tenant_id = ?
		ORDER BY score DESC, c.id ASC
	`, ftsExpr, tid, tid)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []ScoredChunk
	for rows.Next() {
		var sc ScoredChunk
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		var dTenant, dScope, dNS, dSpace, dOwner, dGroupsRaw string
		if err := rows.Scan(
			&sc.Chunk.TenantID, &sc.Chunk.ID, &sc.Chunk.DocumentID, &sc.Chunk.SourceID, &sc.Chunk.ChunkIndex,
			&sc.Chunk.Content, &sc.Chunk.TokenCount, &sc.Chunk.ACLScope, &sc.Chunk.Namespace,
			&sc.Chunk.SpaceID, &sc.Chunk.OwnerPrincipal, &groupsRaw, &metaRaw,
			&createdRaw, &updatedRaw, &sc.DocumentTitle, &sc.DocumentURI, &sc.DocumentExternal,
			&dTenant, &dScope, &dNS, &dSpace, &dOwner, &dGroupsRaw,
			&sc.Score,
		); err != nil {
			return nil, err
		}
		sc.Chunk.AllowedGroups = unmarshalStringSlice(groupsRaw)
		sc.Chunk.Metadata = unmarshalMetadata([]byte(metaRaw))
		sc.Chunk.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		sc.Chunk.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if len(sourceIDs) > 0 && !slices.Contains(sourceIDs, sc.Chunk.SourceID) {
			continue
		}
		if !acl.AllowsRow(sc.Chunk.TenantID, sc.Chunk.ACLScope, sc.Chunk.Namespace, sc.Chunk.SpaceID, sc.Chunk.OwnerPrincipal, sc.Chunk.AllowedGroups) ||
			!acl.AllowsRow(dTenant, dScope, dNS, dSpace, dOwner, unmarshalStringSlice(dGroupsRaw)) {
			continue
		}
		out = append(out, sc)
		if len(out) >= limit {
			break
		}
	}
	return out, rows.Err()
}

func buildSQLiteFTSQuery(raw string) string {
	fields := strings.Fields(raw)
	var terms []string
	for _, f := range fields {
		clean := strings.TrimFunc(f, func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-'
		})
		if clean == "" {
			continue
		}
		terms = append(terms, `"`+strings.ReplaceAll(clean, `"`, `""`)+`"`)
	}
	return strings.Join(terms, " OR ")
}

func cosineSimilarity(a, b []float64) float64 {
	var dot, na, nb float64
	for i := range a {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

func unmarshalStringSlice(raw string) []string {
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []string{}
	}
	return out
}

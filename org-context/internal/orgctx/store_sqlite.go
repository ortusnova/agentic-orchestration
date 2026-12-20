package orgctx

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
func NewSQLiteStore(path string, embeddingDim int) (*SQLiteContextStore, error) {
	if embeddingDim <= 0 {
		embeddingDim = DefaultEmbeddingDimension
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, &StoreError{Message: "open sqlite", Err: err}
	}
	// Single connection keeps :memory: databases consistent across concurrent goroutines.
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(context.Background(), `PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;`); err != nil {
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

const sqliteMigration001 = `
CREATE TABLE IF NOT EXISTS org_context_migrations (
	version    TEXT PRIMARY KEY,
	name       TEXT NOT NULL,
	checksum   TEXT NOT NULL,
	applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS context_sources (
	id              TEXT PRIMARY KEY,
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
	updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS context_documents (
	id              TEXT PRIMARY KEY,
	source_id       TEXT NOT NULL REFERENCES context_sources(id) ON DELETE CASCADE,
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
	UNIQUE (source_id, external_id)
);

CREATE TABLE IF NOT EXISTS context_chunks (
	id              TEXT PRIMARY KEY,
	document_id     TEXT NOT NULL REFERENCES context_documents(id) ON DELETE CASCADE,
	source_id       TEXT NOT NULL REFERENCES context_sources(id) ON DELETE CASCADE,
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
	UNIQUE (document_id, chunk_index)
);

CREATE VIRTUAL TABLE IF NOT EXISTS context_chunks_fts USING fts5(
	chunk_id UNINDEXED,
	content,
	tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS context_chunks_ai AFTER INSERT ON context_chunks BEGIN
	INSERT INTO context_chunks_fts(chunk_id, content) VALUES (new.id, new.content);
END;

CREATE TRIGGER IF NOT EXISTS context_chunks_ad AFTER DELETE ON context_chunks BEGIN
	DELETE FROM context_chunks_fts WHERE chunk_id = old.id;
END;

CREATE TRIGGER IF NOT EXISTS context_chunks_au AFTER UPDATE OF content ON context_chunks BEGIN
	DELETE FROM context_chunks_fts WHERE chunk_id = old.id;
	INSERT INTO context_chunks_fts(chunk_id, content) VALUES (new.id, new.content);
END;
`

func (s *SQLiteContextStore) Migrate(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.ExecContext(ctx, sqliteMigration001); err != nil {
		return nil, &StoreError{Message: "apply sqlite schema", Err: err}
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
		INSERT INTO context_sources (id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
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
	`, src.ID, src.Name, src.SourceType, src.URI, normScope, ns, sp, owner, string(groupsJSON), metaJSON, now, now)
	return err
}

func (s *SQLiteContextStore) ListSources(ctx context.Context, acl CallerACL, sourceType string, limit int) ([]ContextSource, int, error) {
	if limit <= 0 {
		limit = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_sources
		ORDER BY id ASC
	`)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	var matched []ContextSource
	for rows.Next() {
		var src ContextSource
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&src.ID, &src.Name, &src.SourceType, &src.URI, &src.ACLScope, &src.Namespace, &src.SpaceID, &src.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
			return nil, 0, err
		}
		src.AllowedGroups = unmarshalStringSlice(groupsRaw)
		src.Metadata = unmarshalMetadata([]byte(metaRaw))
		src.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		src.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if sourceType != "" && src.SourceType != sourceType {
			continue
		}
		if !acl.AllowsRow(src.ACLScope, src.Namespace, src.SpaceID, src.OwnerPrincipal, src.AllowedGroups) {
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
	normScope, sp, owner, groups, err := ValidateSpaceACL(doc.ACLScope, doc.SpaceID, doc.OwnerPrincipal, doc.AllowedGroups)
	if err != nil {
		return err
	}
	ns, err := ValidateNamespace(defaultStr(doc.Namespace, DefaultNamespace))
	if err != nil {
		return err
	}
	docMeta, err := marshalMetadata(doc.Metadata)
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

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO context_documents (id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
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
	`, doc.ID, doc.SourceID, doc.ExternalID, doc.Title, doc.URI, doc.ContentHash, normScope, ns, sp, owner, string(groupsJSON), docMeta, now, now); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM context_chunks WHERE document_id = ?`, doc.ID); err != nil {
		return err
	}

	for _, ch := range chunks {
		cScope, cSp, cOwner, cGroups, cerr := ValidateSpaceACL(defaultStr(ch.ACLScope, normScope), defaultStr(ch.SpaceID, sp), defaultStr(ch.OwnerPrincipal, owner), chooseGroups(ch.AllowedGroups, groups))
		if cerr != nil {
			return cerr
		}
		cNS, cerr := ValidateNamespace(defaultStr(ch.Namespace, ns))
		if cerr != nil {
			return cerr
		}
		cMeta, cerr := marshalMetadata(ch.Metadata)
		if cerr != nil {
			return cerr
		}
		cGroupsJSON, _ := json.Marshal(NonNilStrings(cGroups))
		var embJSON any
		if len(ch.Embedding) > 0 {
			b, _ := json.Marshal(ch.Embedding)
			embJSON = string(b)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO context_chunks (id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding_json, metadata, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, ch.ID, doc.ID, doc.SourceID, ch.ChunkIndex, ch.Content, ch.TokenCount, cScope, cNS, cSp, cOwner, string(cGroupsJSON), embJSON, cMeta, now, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteContextStore) GetDocument(ctx context.Context, docID string, acl CallerACL) (*ContextDocument, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	row := s.db.QueryRowContext(ctx, `
		SELECT id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents WHERE id = ?
	`, docID)
	return scanSQLiteDoc(row, &acl)
}

func (s *SQLiteContextStore) GetDocumentByPath(ctx context.Context, sourceID, relPath string, acl CallerACL) (*ContextDocument, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	row := s.db.QueryRowContext(ctx, `
		SELECT id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents WHERE source_id = ? AND external_id = ?
	`, sourceID, relPath)
	return scanSQLiteDoc(row, &acl)
}

func scanSQLiteDoc(row *sql.Row, acl *CallerACL) (*ContextDocument, error) {
	var doc ContextDocument
	var groupsRaw, metaRaw, createdRaw, updatedRaw string
	err := row.Scan(&doc.ID, &doc.SourceID, &doc.ExternalID, &doc.Title, &doc.URI, &doc.ContentHash, &doc.ACLScope, &doc.Namespace, &doc.SpaceID, &doc.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw)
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
	if acl != nil && !acl.AllowsRow(doc.ACLScope, doc.Namespace, doc.SpaceID, doc.OwnerPrincipal, doc.AllowedGroups) {
		return nil, nil
	}
	return &doc, nil
}

func (s *SQLiteContextStore) GetDocumentChunks(ctx context.Context, docID string, acl CallerACL, maxChunks int) ([]ContextChunk, error) {
	if maxChunks <= 0 {
		maxChunks = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_chunks WHERE document_id = ? ORDER BY chunk_index ASC
	`, docID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ContextChunk
	for rows.Next() {
		var ch ContextChunk
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&ch.ID, &ch.DocumentID, &ch.SourceID, &ch.ChunkIndex, &ch.Content, &ch.TokenCount, &ch.ACLScope, &ch.Namespace, &ch.SpaceID, &ch.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
			return nil, err
		}
		ch.AllowedGroups = unmarshalStringSlice(groupsRaw)
		ch.Metadata = unmarshalMetadata([]byte(metaRaw))
		ch.CreatedAt, _ = time.Parse(time.RFC3339, createdRaw)
		ch.UpdatedAt, _ = time.Parse(time.RFC3339, updatedRaw)
		if !acl.AllowsRow(ch.ACLScope, ch.Namespace, ch.SpaceID, ch.OwnerPrincipal, ch.AllowedGroups) {
			continue
		}
		out = append(out, ch)
		if len(out) >= maxChunks {
			break
		}
	}
	return out, rows.Err()
}

func (s *SQLiteContextStore) ListDocumentsForSource(ctx context.Context, sourceID string) ([]ContextDocument, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents WHERE source_id = ? ORDER BY id ASC
	`, sourceID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ContextDocument
	for rows.Next() {
		var doc ContextDocument
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&doc.ID, &doc.SourceID, &doc.ExternalID, &doc.Title, &doc.URI, &doc.ContentHash, &doc.ACLScope, &doc.Namespace, &doc.SpaceID, &doc.OwnerPrincipal, &groupsRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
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

func (s *SQLiteContextStore) GetChunksForDocumentUnscoped(ctx context.Context, docID string) ([]ContextChunk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding_json, metadata, created_at, updated_at
		FROM context_chunks WHERE document_id = ? ORDER BY chunk_index ASC
	`, docID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ContextChunk
	for rows.Next() {
		var ch ContextChunk
		var embRaw sql.NullString
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(&ch.ID, &ch.DocumentID, &ch.SourceID, &ch.ChunkIndex, &ch.Content, &ch.TokenCount, &ch.ACLScope, &ch.Namespace, &ch.SpaceID, &ch.OwnerPrincipal, &groupsRaw, &embRaw, &metaRaw, &createdRaw, &updatedRaw); err != nil {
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

func (s *SQLiteContextStore) DeleteDocument(ctx context.Context, docID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM context_documents WHERE id = ?`, docID)
	return err
}

func (s *SQLiteContextStore) SyncSpaceACL(ctx context.Context, spaceID, ownerPrincipal string, allowedGroups []string) error {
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
		`UPDATE context_sources SET owner_principal = ?, allowed_groups = ?, updated_at = ? WHERE space_id = ?`,
		`UPDATE context_documents SET owner_principal = ?, allowed_groups = ?, updated_at = ? WHERE space_id = ?`,
		`UPDATE context_chunks SET owner_principal = ?, allowed_groups = ?, updated_at = ? WHERE space_id = ?`,
	} {
		if _, err := tx.ExecContext(ctx, stmt, owner, string(groupsJSON), now, sp); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteContextStore) VectorSearch(ctx context.Context, embedding []float64, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error) {
	if len(embedding) == 0 || limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups,
		       c.embedding_json, c.metadata, c.created_at, c.updated_at,
		       d.title, d.uri, d.external_id
		FROM context_chunks c
		JOIN context_documents d ON d.id = c.document_id
		WHERE c.embedding_json IS NOT NULL
	`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var scored []ScoredChunk
	for rows.Next() {
		var sc ScoredChunk
		var embRaw sql.NullString
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(
			&sc.Chunk.ID, &sc.Chunk.DocumentID, &sc.Chunk.SourceID, &sc.Chunk.ChunkIndex,
			&sc.Chunk.Content, &sc.Chunk.TokenCount, &sc.Chunk.ACLScope, &sc.Chunk.Namespace,
			&sc.Chunk.SpaceID, &sc.Chunk.OwnerPrincipal, &groupsRaw, &embRaw, &metaRaw,
			&createdRaw, &updatedRaw, &sc.DocumentTitle, &sc.DocumentURI, &sc.DocumentExternal,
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
		if !acl.AllowsRow(sc.Chunk.ACLScope, sc.Chunk.Namespace, sc.Chunk.SpaceID, sc.Chunk.OwnerPrincipal, sc.Chunk.AllowedGroups) {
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
	ftsExpr := buildSQLiteFTSQuery(queryText)
	if ftsExpr == "" || limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups,
		       c.metadata, c.created_at, c.updated_at,
		       d.title, d.uri, d.external_id,
		       (-bm25(context_chunks_fts)) AS score
		FROM context_chunks_fts
		JOIN context_chunks c ON c.id = context_chunks_fts.chunk_id
		JOIN context_documents d ON d.id = c.document_id
		WHERE context_chunks_fts MATCH ?
		ORDER BY score DESC, c.id ASC
	`, ftsExpr)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []ScoredChunk
	for rows.Next() {
		var sc ScoredChunk
		var groupsRaw, metaRaw, createdRaw, updatedRaw string
		if err := rows.Scan(
			&sc.Chunk.ID, &sc.Chunk.DocumentID, &sc.Chunk.SourceID, &sc.Chunk.ChunkIndex,
			&sc.Chunk.Content, &sc.Chunk.TokenCount, &sc.Chunk.ACLScope, &sc.Chunk.Namespace,
			&sc.Chunk.SpaceID, &sc.Chunk.OwnerPrincipal, &groupsRaw, &metaRaw,
			&createdRaw, &updatedRaw, &sc.DocumentTitle, &sc.DocumentURI, &sc.DocumentExternal,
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
		if !acl.AllowsRow(sc.Chunk.ACLScope, sc.Chunk.Namespace, sc.Chunk.SpaceID, sc.Chunk.OwnerPrincipal, sc.Chunk.AllowedGroups) {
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

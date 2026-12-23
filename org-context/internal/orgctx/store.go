package orgctx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// StoreError indicates a storage or migration failure.
type StoreError struct {
	Message string
	Err     error
}

func (e *StoreError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

func (e *StoreError) Unwrap() error { return e.Err }

// ContextStore is the storage abstraction implemented by PostgreSQL (CNPG +
// pgvector) and SQLite (FTS5 fallback for unit/local tests).
type ContextStore interface {
	Backend() string
	Close() error
	Migrate(ctx context.Context) ([]string, error)
	AppliedMigrations(ctx context.Context) ([]string, error)

	UpsertSource(ctx context.Context, src ContextSource) error
	ListSources(ctx context.Context, acl CallerACL, sourceType string, limit int) ([]ContextSource, int, error)

	UpsertDocumentWithChunks(ctx context.Context, doc ContextDocument, chunks []ContextChunk) error
	GetDocument(ctx context.Context, docID string, acl CallerACL) (*ContextDocument, error)
	GetDocumentByPath(ctx context.Context, sourceID, relPath string, acl CallerACL) (*ContextDocument, error)
	GetDocumentChunks(ctx context.Context, docID string, acl CallerACL, maxChunks int) ([]ContextChunk, error)
	ListDocumentsForSource(ctx context.Context, sourceID string) ([]ContextDocument, error)
	GetChunksForDocumentUnscoped(ctx context.Context, docID string) ([]ContextChunk, error)
	DeleteDocument(ctx context.Context, docID string) error
	SyncSpaceACL(ctx context.Context, spaceID, ownerPrincipal string, allowedGroups []string) error

	VectorSearch(ctx context.Context, embedding []float64, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error)
	FTSSearch(ctx context.Context, query string, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error)
}

// OpenAndMigrateStore opens the configured store and runs migrations, retrying
// transient Postgres startup errors (such as CNPG DatabaseRole/Database/pgvector
// extension reconciliation) up to retryTimeout so pods never drop into kubelet
// CrashLoopBackOff on cold bootstrap.
func OpenAndMigrateStore(
	ctx context.Context,
	databaseURL, sqlitePath string,
	embeddingDim int,
	retryTimeout time.Duration,
) (ContextStore, error) {
	return openAndMigrateWithRetry(ctx, retryTimeout, time.Second, func(attemptCtx context.Context) (ContextStore, error) {
		st, err := OpenStore(attemptCtx, databaseURL, sqlitePath, embeddingDim)
		if err != nil {
			return nil, err
		}
		if _, err := st.Migrate(attemptCtx); err != nil {
			_ = st.Close()
			return nil, err
		}
		return st, nil
	})
}

func isRetryableStartupDBError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, token := range []string{
		"connection refused",
		"connection reset",
		"unexpected eof",
		"eof",
		"no such host",
		"i/o timeout",
		"dial tcp",
		"starting up",
		"in recovery",
		"cannot connect now",
		"not yet accepting connections",
		"does not exist",
		"password authentication failed",
		"sqlstate 57p03",
		"sqlstate 3d000",
		"sqlstate 28p01",
		"sqlstate 28000",
		"sqlstate 08006",
		"sqlstate 08001",
		"sqlstate 42704",
	} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}

func openAndMigrateWithRetry(
	ctx context.Context,
	timeout, interval time.Duration,
	attempt func(context.Context) (ContextStore, error),
) (ContextStore, error) {
	st, err := attempt(ctx)
	if err == nil || timeout <= 0 || !isRetryableStartupDBError(err) {
		return st, err
	}
	if interval <= 0 {
		interval = time.Second
	}
	maxDelay := min(max(interval*3, 3*time.Second), timeout)
	deadline := time.Now().Add(timeout)
	delay := interval
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, err
		}
		timer := time.NewTimer(min(delay, remaining))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		st, err = attempt(ctx)
		if err == nil || !isRetryableStartupDBError(err) {
			return st, err
		}
		delay = min(delay*2, maxDelay)
	}
}

// OpenStore opens either PostgresContextStore or SQLiteContextStore based on
// databaseURL / sqlitePath.
func OpenStore(ctx context.Context, databaseURL, sqlitePath string, embeddingDim int) (ContextStore, error) {
	if embeddingDim <= 0 {
		embeddingDim = DefaultEmbeddingDimension
	}
	dsn := strings.TrimSpace(databaseURL)
	if dsn != "" {
		low := strings.ToLower(dsn)
		if strings.HasPrefix(low, "postgres://") || strings.HasPrefix(low, "postgresql://") {
			return NewPostgresStore(ctx, dsn, embeddingDim)
		}
		if strings.HasPrefix(low, "sqlite://") {
			u, err := url.Parse(dsn)
			if err != nil {
				return nil, &StoreError{Message: "invalid sqlite URL", Err: err}
			}
			path := u.Path
			if u.Host == ":memory:" || path == "" || path == "/:memory:" {
				path = ":memory:"
			}
			return NewSQLiteStore(path, embeddingDim)
		}
		return nil, &StoreError{Message: fmt.Sprintf("unsupported database URL scheme in %q", dsn)}
	}
	if strings.TrimSpace(sqlitePath) == "" {
		sqlitePath = ":memory:"
	}
	return NewSQLiteStore(sqlitePath, embeddingDim)
}

var reVectorType = regexp.MustCompile(`^vector\((\d+)\)$`)

// PostgresContextStore stores context sources, documents, and pgvector + FTS
// chunks in CNPG PostgreSQL.
type PostgresContextStore struct {
	pool         *pgxpool.Pool
	embeddingDim int
}

// NewPostgresStore connects a pgxpool to PostgreSQL.
func NewPostgresStore(ctx context.Context, dsn string, embeddingDim int) (*PostgresContextStore, error) {
	if embeddingDim <= 0 {
		embeddingDim = DefaultEmbeddingDimension
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, &StoreError{Message: "parse postgres DSN", Err: err}
	}
	if cfg.MaxConns == 0 || cfg.MaxConns > 8 {
		cfg.MaxConns = 8
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, &StoreError{Message: "open postgres pool", Err: err}
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, &StoreError{Message: "ping postgres", Err: err}
	}
	return &PostgresContextStore{pool: pool, embeddingDim: embeddingDim}, nil
}

func (s *PostgresContextStore) Backend() string { return "postgres" }

func (s *PostgresContextStore) Close() error {
	if s.pool != nil {
		s.pool.Close()
	}
	return nil
}

func (s *PostgresContextStore) Migrate(ctx context.Context) ([]string, error) {
	migrations, err := DiscoverMigrations(s.embeddingDim)
	if err != nil {
		return nil, &StoreError{Message: "discover migrations", Err: err}
	}

	// Acquire a session-level advisory lock serialized across HA replicas so
	// concurrent startup migrations never race on DDL or pgvector dim changes.
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, &StoreError{Message: "acquire migration connection", Err: err}
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(hashtext('org_context_migrations'))`); err != nil {
		return nil, &StoreError{Message: "acquire migration advisory lock", Err: err}
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock(hashtext('org_context_migrations'))`)
	}()

	// Ensure migrations table exists before reading existing versions.
	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS org_context_migrations (
			version    TEXT PRIMARY KEY,
			name       TEXT NOT NULL,
			checksum   TEXT NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`); err != nil {
		return nil, &StoreError{Message: "create migrations table", Err: err}
	}

	existing := make(map[string]string)
	rows, err := conn.Query(ctx, `SELECT version, checksum FROM org_context_migrations ORDER BY version`)
	if err != nil {
		return nil, &StoreError{Message: "query applied migrations", Err: err}
	}
	for rows.Next() {
		var ver, csum string
		if err := rows.Scan(&ver, &csum); err != nil {
			rows.Close()
			return nil, &StoreError{Message: "scan migration row", Err: err}
		}
		existing[ver] = csum
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, &StoreError{Message: "iterate migration rows", Err: err}
	}

	var appliedNow []string
	for _, m := range migrations {
		if storedSum, ok := existing[m.Version]; ok {
			if storedSum == m.Checksum {
				continue
			}
			if m.Version == "001" {
				reconciled, rerr := s.reconcileEmbeddingDimension(ctx, conn, m, storedSum)
				if rerr != nil {
					return nil, rerr
				}
				if reconciled {
					appliedNow = append(appliedNow, fmt.Sprintf("001:dim=%d", s.embeddingDim))
					continue
				}
			}
			return nil, &StoreError{
				Message: fmt.Sprintf("migration %s (%s) checksum mismatch: stored=%s expected=%s", m.Version, m.Name, storedSum, m.Checksum),
			}
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return nil, &StoreError{Message: "begin migration tx", Err: err}
		}
		if _, err := tx.Exec(ctx, m.SQL); err != nil {
			_ = tx.Rollback(ctx)
			return nil, &StoreError{Message: fmt.Sprintf("apply migration %s (%s)", m.Version, m.Name), Err: err}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO org_context_migrations (version, name, checksum) VALUES ($1, $2, $3)`, m.Version, m.Name, m.Checksum); err != nil {
			_ = tx.Rollback(ctx)
			return nil, &StoreError{Message: fmt.Sprintf("record migration %s", m.Version), Err: err}
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, &StoreError{Message: fmt.Sprintf("commit migration %s", m.Version), Err: err}
		}
		appliedNow = append(appliedNow, m.Version)
	}
	return appliedNow, nil
}

// reconcileEmbeddingDimension performs automatic pgvector column dimension
// migration (#374) fail-closed after verifying the stored 001 checksum matches
// the exact previous dimension rendering of 001_init.sql.
func (s *PostgresContextStore) reconcileEmbeddingDimension(ctx context.Context, conn *pgxpool.Conn, m001 Migration, storedChecksum string) (bool, error) {
	var colType string
	err := conn.QueryRow(ctx, `
		SELECT format_type(a.atttypid, a.atttypmod)
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema()
		  AND c.relname = 'context_chunks'
		  AND a.attname = 'embedding'
		  AND a.attnum > 0
		  AND NOT a.attisdropped
	`).Scan(&colType)
	if err != nil {
		return false, &StoreError{Message: "inspect existing embedding vector dimension", Err: err}
	}
	matches := reVectorType.FindStringSubmatch(strings.TrimSpace(colType))
	if matches == nil {
		return false, &StoreError{Message: fmt.Sprintf("unexpected embedding column type %q during dimension migration", colType)}
	}
	currentDim, err := strconv.Atoi(matches[1])
	if err != nil || currentDim <= 0 {
		return false, &StoreError{Message: fmt.Sprintf("invalid current vector dimension %q", colType)}
	}
	if currentDim == s.embeddingDim {
		return false, nil
	}

	// Verify stored checksum equals exact SHA-256 of 001_init.sql rendered for currentDim.
	raw001, err := migrationsFS.ReadFile("migrations/001_init.sql")
	if err != nil {
		return false, &StoreError{Message: "read embedded 001_init.sql", Err: err}
	}
	prevSQL := RenderMigrationSQL(string(raw001), currentDim)
	prevSum := sha256.Sum256([]byte(prevSQL))
	if hex.EncodeToString(prevSum[:]) != storedChecksum {
		return false, &StoreError{
			Message: fmt.Sprintf("refusing dimension migration %d->%d: stored 001 checksum does not match rendered 001_init.sql for dim=%d", currentDim, s.embeddingDim, currentDim),
		}
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, &StoreError{Message: "begin dimension migration tx", Err: err}
	}
	stmts := []string{
		`DROP INDEX IF EXISTS idx_context_chunks_embedding_hnsw`,
		`UPDATE context_chunks SET embedding = NULL WHERE embedding IS NOT NULL`,
		fmt.Sprintf(`ALTER TABLE context_chunks ALTER COLUMN embedding TYPE vector(%d)`, s.embeddingDim),
		`CREATE INDEX IF NOT EXISTS idx_context_chunks_embedding_hnsw ON context_chunks USING hnsw (embedding vector_cosine_ops)`,
	}
	for _, stmt := range stmts {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			_ = tx.Rollback(ctx)
			return false, &StoreError{Message: fmt.Sprintf("dimension migration step failed: %s", stmt), Err: err}
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE org_context_migrations SET checksum = $1 WHERE version = '001'`, m001.Checksum); err != nil {
		_ = tx.Rollback(ctx)
		return false, &StoreError{Message: "update 001 checksum after dimension migration", Err: err}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, &StoreError{Message: "commit dimension migration", Err: err}
	}
	return true, nil
}

func (s *PostgresContextStore) AppliedMigrations(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT version FROM org_context_migrations ORDER BY version`)
	if err != nil {
		return nil, &StoreError{Message: "list applied migrations", Err: err}
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, &StoreError{Message: "scan applied migration", Err: err}
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, &StoreError{Message: "iterate applied migrations", Err: err}
	}
	return out, nil
}

func (s *PostgresContextStore) UpsertSource(ctx context.Context, src ContextSource) error {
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
	_, err = s.pool.Exec(ctx, `
		INSERT INTO context_sources (id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, NOW())
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			source_type = EXCLUDED.source_type,
			uri = EXCLUDED.uri,
			acl_scope = EXCLUDED.acl_scope,
			namespace = EXCLUDED.namespace,
			space_id = EXCLUDED.space_id,
			owner_principal = EXCLUDED.owner_principal,
			allowed_groups = EXCLUDED.allowed_groups,
			metadata = EXCLUDED.metadata,
			updated_at = NOW()
	`, src.ID, src.Name, src.SourceType, src.URI, normScope, ns, sp, owner, groups, metaJSON)
	if err != nil {
		return &StoreError{Message: "upsert context source", Err: err}
	}
	return nil
}

func (s *PostgresContextStore) ListSources(ctx context.Context, acl CallerACL, sourceType string, limit int) ([]ContextSource, int, error) {
	if limit <= 0 {
		limit = 50
	}
	whereACL, args := buildPGACLClause("", acl, 1)
	conds := []string{whereACL}
	if st := strings.TrimSpace(sourceType); st != "" {
		conds = append(conds, fmt.Sprintf("source_type = $%d", len(args)+1))
		args = append(args, st)
	}
	where := strings.Join(conds, " AND ")

	var total int
	if err := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM context_sources WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, &StoreError{Message: "count sources", Err: err}
	}

	query := fmt.Sprintf(`
		SELECT id, name, source_type, uri, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_sources
		WHERE %s
		ORDER BY id ASC
		LIMIT $%d
	`, where, len(args)+1)
	args = append(args, limit)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, &StoreError{Message: "list sources", Err: err}
	}
	defer rows.Close()

	var out []ContextSource
	for rows.Next() {
		var src ContextSource
		var metaRaw []byte
		if err := rows.Scan(&src.ID, &src.Name, &src.SourceType, &src.URI, &src.ACLScope, &src.Namespace, &src.SpaceID, &src.OwnerPrincipal, &src.AllowedGroups, &metaRaw, &src.CreatedAt, &src.UpdatedAt); err != nil {
			return nil, 0, &StoreError{Message: "scan source", Err: err}
		}
		src.AllowedGroups = NonNilStrings(src.AllowedGroups)
		src.Metadata = unmarshalMetadata(metaRaw)
		if !acl.AllowsRow(src.ACLScope, src.Namespace, src.SpaceID, src.OwnerPrincipal, src.AllowedGroups) {
			return nil, 0, &ACLError{Message: "post-query ACL violation on context_sources"}
		}
		out = append(out, src)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, &StoreError{Message: "iterate sources", Err: err}
	}
	return out, total, nil
}

func (s *PostgresContextStore) UpsertDocumentWithChunks(ctx context.Context, doc ContextDocument, chunks []ContextChunk) error {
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

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return &StoreError{Message: "begin document upsert tx", Err: err}
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize concurrent multi-replica upserts of the same document.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('org_context_doc:' || $1))`, doc.ID); err != nil {
		return &StoreError{Message: "lock document upsert", Err: err}
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO context_documents (id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, NOW())
		ON CONFLICT (id) DO UPDATE SET
			source_id = EXCLUDED.source_id,
			external_id = EXCLUDED.external_id,
			title = EXCLUDED.title,
			uri = EXCLUDED.uri,
			content_hash = EXCLUDED.content_hash,
			acl_scope = EXCLUDED.acl_scope,
			namespace = EXCLUDED.namespace,
			space_id = EXCLUDED.space_id,
			owner_principal = EXCLUDED.owner_principal,
			allowed_groups = EXCLUDED.allowed_groups,
			metadata = EXCLUDED.metadata,
			updated_at = NOW()
	`, doc.ID, doc.SourceID, doc.ExternalID, doc.Title, doc.URI, doc.ContentHash, normScope, ns, sp, owner, groups, docMeta); err != nil {
		return &StoreError{Message: "upsert document", Err: err}
	}

	if _, err := tx.Exec(ctx, `DELETE FROM context_chunks WHERE document_id = $1`, doc.ID); err != nil {
		return &StoreError{Message: "delete previous chunks", Err: err}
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
		var vecArg any
		if len(ch.Embedding) > 0 {
			lit, verr := VectorLiteral(ch.Embedding)
			if verr != nil {
				return verr
			}
			vecArg = lit
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO context_chunks (id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding, metadata, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::vector, $13::jsonb, NOW())
		`, ch.ID, doc.ID, doc.SourceID, ch.ChunkIndex, ch.Content, ch.TokenCount, cScope, cNS, cSp, cOwner, cGroups, vecArg, cMeta); err != nil {
			return &StoreError{Message: "insert chunk", Err: err}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return &StoreError{Message: "commit document upsert", Err: err}
	}
	return nil
}

func (s *PostgresContextStore) GetDocument(ctx context.Context, docID string, acl CallerACL) (*ContextDocument, error) {
	whereACL, args := buildPGACLClause("", acl, 2)
	allArgs := append([]any{docID}, args...)
	row := s.pool.QueryRow(ctx, `
		SELECT id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents
		WHERE id = $1 AND `+whereACL, allArgs...)
	return scanPGDocument(row, acl)
}

func (s *PostgresContextStore) GetDocumentByPath(ctx context.Context, sourceID, relPath string, acl CallerACL) (*ContextDocument, error) {
	whereACL, args := buildPGACLClause("", acl, 3)
	allArgs := append([]any{sourceID, relPath}, args...)
	row := s.pool.QueryRow(ctx, `
		SELECT id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents
		WHERE source_id = $1 AND external_id = $2 AND `+whereACL, allArgs...)
	return scanPGDocument(row, acl)
}

func scanPGDocument(row pgx.Row, acl CallerACL) (*ContextDocument, error) {
	var doc ContextDocument
	var metaRaw []byte
	err := row.Scan(&doc.ID, &doc.SourceID, &doc.ExternalID, &doc.Title, &doc.URI, &doc.ContentHash, &doc.ACLScope, &doc.Namespace, &doc.SpaceID, &doc.OwnerPrincipal, &doc.AllowedGroups, &metaRaw, &doc.CreatedAt, &doc.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, &StoreError{Message: "scan document", Err: err}
	}
	doc.AllowedGroups = NonNilStrings(doc.AllowedGroups)
	doc.Metadata = unmarshalMetadata(metaRaw)
	if !acl.AllowsRow(doc.ACLScope, doc.Namespace, doc.SpaceID, doc.OwnerPrincipal, doc.AllowedGroups) {
		return nil, &ACLError{Message: "post-query ACL violation on context_documents"}
	}
	return &doc, nil
}

func (s *PostgresContextStore) GetDocumentChunks(ctx context.Context, docID string, acl CallerACL, maxChunks int) ([]ContextChunk, error) {
	if maxChunks <= 0 {
		maxChunks = 50
	}
	whereACL, args := buildPGACLClause("", acl, 2)
	allArgs := append([]any{docID}, args...)
	limitIdx := len(allArgs) + 1
	allArgs = append(allArgs, maxChunks)
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_chunks
		WHERE document_id = $1 AND %s
		ORDER BY chunk_index ASC
		LIMIT $%d
	`, whereACL, limitIdx), allArgs...)
	if err != nil {
		return nil, &StoreError{Message: "query document chunks", Err: err}
	}
	defer rows.Close()
	var out []ContextChunk
	for rows.Next() {
		var ch ContextChunk
		var metaRaw []byte
		if err := rows.Scan(&ch.ID, &ch.DocumentID, &ch.SourceID, &ch.ChunkIndex, &ch.Content, &ch.TokenCount, &ch.ACLScope, &ch.Namespace, &ch.SpaceID, &ch.OwnerPrincipal, &ch.AllowedGroups, &metaRaw, &ch.CreatedAt, &ch.UpdatedAt); err != nil {
			return nil, &StoreError{Message: "scan chunk", Err: err}
		}
		ch.AllowedGroups = NonNilStrings(ch.AllowedGroups)
		ch.Metadata = unmarshalMetadata(metaRaw)
		if !acl.AllowsRow(ch.ACLScope, ch.Namespace, ch.SpaceID, ch.OwnerPrincipal, ch.AllowedGroups) {
			return nil, &ACLError{Message: "post-query ACL violation on context_chunks"}
		}
		out = append(out, ch)
	}
	if err := rows.Err(); err != nil {
		return nil, &StoreError{Message: "iterate chunks", Err: err}
	}
	return out, nil
}

func (s *PostgresContextStore) ListDocumentsForSource(ctx context.Context, sourceID string) ([]ContextDocument, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, source_id, external_id, title, uri, content_hash, acl_scope, namespace, space_id, owner_principal, allowed_groups, metadata, created_at, updated_at
		FROM context_documents
		WHERE source_id = $1
		ORDER BY id ASC
	`, sourceID)
	if err != nil {
		return nil, &StoreError{Message: "list documents for source", Err: err}
	}
	defer rows.Close()
	var out []ContextDocument
	for rows.Next() {
		var doc ContextDocument
		var metaRaw []byte
		if err := rows.Scan(&doc.ID, &doc.SourceID, &doc.ExternalID, &doc.Title, &doc.URI, &doc.ContentHash, &doc.ACLScope, &doc.Namespace, &doc.SpaceID, &doc.OwnerPrincipal, &doc.AllowedGroups, &metaRaw, &doc.CreatedAt, &doc.UpdatedAt); err != nil {
			return nil, &StoreError{Message: "scan source document", Err: err}
		}
		doc.AllowedGroups = NonNilStrings(doc.AllowedGroups)
		doc.Metadata = unmarshalMetadata(metaRaw)
		out = append(out, doc)
	}
	return out, rows.Err()
}

func (s *PostgresContextStore) GetChunksForDocumentUnscoped(ctx context.Context, docID string) ([]ContextChunk, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace, space_id, owner_principal, allowed_groups, embedding::text, metadata, created_at, updated_at
		FROM context_chunks
		WHERE document_id = $1
		ORDER BY chunk_index ASC
	`, docID)
	if err != nil {
		return nil, &StoreError{Message: "query unscoped chunks", Err: err}
	}
	defer rows.Close()
	var out []ContextChunk
	for rows.Next() {
		var ch ContextChunk
		var embText *string
		var metaRaw []byte
		if err := rows.Scan(&ch.ID, &ch.DocumentID, &ch.SourceID, &ch.ChunkIndex, &ch.Content, &ch.TokenCount, &ch.ACLScope, &ch.Namespace, &ch.SpaceID, &ch.OwnerPrincipal, &ch.AllowedGroups, &embText, &metaRaw, &ch.CreatedAt, &ch.UpdatedAt); err != nil {
			return nil, &StoreError{Message: "scan unscoped chunk", Err: err}
		}
		ch.AllowedGroups = NonNilStrings(ch.AllowedGroups)
		ch.Metadata = unmarshalMetadata(metaRaw)
		if embText != nil && strings.TrimSpace(*embText) != "" {
			ch.Embedding = parseVectorLiteral(*embText)
		}
		out = append(out, ch)
	}
	return out, rows.Err()
}

func (s *PostgresContextStore) DeleteDocument(ctx context.Context, docID string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM context_documents WHERE id = $1`, docID); err != nil {
		return &StoreError{Message: "delete document", Err: err}
	}
	return nil
}

func (s *PostgresContextStore) SyncSpaceACL(ctx context.Context, spaceID, ownerPrincipal string, allowedGroups []string) error {
	_, sp, owner, groups, err := ValidateSpaceACL(SpacePrefix+spaceID, spaceID, ownerPrincipal, allowedGroups)
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return &StoreError{Message: "begin sync space acl", Err: err}
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, tbl := range []string{"context_sources", "context_documents", "context_chunks"} {
		q := fmt.Sprintf(`UPDATE %s SET owner_principal = $1, allowed_groups = $2, updated_at = NOW() WHERE space_id = $3`, tbl)
		if _, err := tx.Exec(ctx, q, owner, groups, sp); err != nil {
			return &StoreError{Message: "sync space acl on " + tbl, Err: err}
		}
	}
	return tx.Commit(ctx)
}

func (s *PostgresContextStore) VectorSearch(ctx context.Context, embedding []float64, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error) {
	if len(embedding) == 0 || limit <= 0 {
		return nil, nil
	}
	vecLit, err := VectorLiteral(embedding)
	if err != nil {
		return nil, err
	}
	whereACL, args := buildPGACLClause("c.", acl, 2)
	allArgs := append([]any{vecLit}, args...)
	conds := []string{"c.embedding IS NOT NULL", whereACL}
	if len(sourceIDs) > 0 {
		conds = append(conds, fmt.Sprintf("c.source_id = ANY($%d)", len(allArgs)+1))
		allArgs = append(allArgs, sourceIDs)
	}
	limitIdx := len(allArgs) + 1
	allArgs = append(allArgs, limit)

	query := fmt.Sprintf(`
		SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups, c.metadata,
		       c.created_at, c.updated_at, d.title, d.uri, d.external_id,
		       (1.0 - (c.embedding <=> $1::vector)) AS score
		FROM context_chunks c
		JOIN context_documents d ON d.id = c.document_id
		WHERE %s
		ORDER BY c.embedding <=> $1::vector ASC, c.id ASC
		LIMIT $%d
	`, strings.Join(conds, " AND "), limitIdx)

	return s.scanScoredChunks(ctx, query, allArgs, acl)
}

func (s *PostgresContextStore) FTSSearch(ctx context.Context, queryText string, acl CallerACL, sourceIDs []string, limit int) ([]ScoredChunk, error) {
	if strings.TrimSpace(queryText) == "" || limit <= 0 {
		return nil, nil
	}
	whereACL, args := buildPGACLClause("c.", acl, 2)
	allArgs := append([]any{queryText}, args...)
	conds := []string{"c.content_tsv @@ q.tsq", whereACL}
	if len(sourceIDs) > 0 {
		conds = append(conds, fmt.Sprintf("c.source_id = ANY($%d)", len(allArgs)+1))
		allArgs = append(allArgs, sourceIDs)
	}
	limitIdx := len(allArgs) + 1
	allArgs = append(allArgs, limit)

	query := fmt.Sprintf(`
		WITH q AS (SELECT websearch_to_tsquery('english', $1) AS tsq)
		SELECT c.id, c.document_id, c.source_id, c.chunk_index, c.content, c.token_count,
		       c.acl_scope, c.namespace, c.space_id, c.owner_principal, c.allowed_groups, c.metadata,
		       c.created_at, c.updated_at, d.title, d.uri, d.external_id,
		       ts_rank_cd(c.content_tsv, q.tsq)::double precision AS score
		FROM context_chunks c
		JOIN context_documents d ON d.id = c.document_id
		CROSS JOIN q
		WHERE %s
		ORDER BY score DESC, c.id ASC
		LIMIT $%d
	`, strings.Join(conds, " AND "), limitIdx)

	return s.scanScoredChunks(ctx, query, allArgs, acl)
}

func (s *PostgresContextStore) scanScoredChunks(ctx context.Context, query string, args []any, acl CallerACL) ([]ScoredChunk, error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, &StoreError{Message: "search context chunks", Err: err}
	}
	defer rows.Close()
	var out []ScoredChunk
	for rows.Next() {
		var sc ScoredChunk
		var metaRaw []byte
		if err := rows.Scan(
			&sc.Chunk.ID, &sc.Chunk.DocumentID, &sc.Chunk.SourceID, &sc.Chunk.ChunkIndex,
			&sc.Chunk.Content, &sc.Chunk.TokenCount, &sc.Chunk.ACLScope, &sc.Chunk.Namespace,
			&sc.Chunk.SpaceID, &sc.Chunk.OwnerPrincipal, &sc.Chunk.AllowedGroups, &metaRaw,
			&sc.Chunk.CreatedAt, &sc.Chunk.UpdatedAt, &sc.DocumentTitle, &sc.DocumentURI,
			&sc.DocumentExternal, &sc.Score,
		); err != nil {
			return nil, &StoreError{Message: "scan scored chunk", Err: err}
		}
		sc.Chunk.AllowedGroups = NonNilStrings(sc.Chunk.AllowedGroups)
		sc.Chunk.Metadata = unmarshalMetadata(metaRaw)
		if !acl.AllowsRow(sc.Chunk.ACLScope, sc.Chunk.Namespace, sc.Chunk.SpaceID, sc.Chunk.OwnerPrincipal, sc.Chunk.AllowedGroups) {
			return nil, &ACLError{Message: "post-query ACL violation on search result"}
		}
		out = append(out, sc)
	}
	if err := rows.Err(); err != nil {
		return nil, &StoreError{Message: "iterate search results", Err: err}
	}
	return out, nil
}

// buildPGACLClause constructs a fail-closed parameterized PostgreSQL WHERE
// predicate for CallerACL starting at parameter index startIdx.
func buildPGACLClause(prefix string, acl CallerACL, startIdx int) (string, []any) {
	var args []any
	nextArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", startIdx+len(args)-1)
	}

	var branches []string
	// Branch 1: non-space rows.
	if len(acl.Scopes) > 0 && acl.SpaceIDs == nil {
		nonSpace := make([]string, 0, len(acl.Scopes))
		for _, sc := range acl.Scopes {
			if !strings.HasPrefix(sc, SpacePrefix) {
				nonSpace = append(nonSpace, sc)
			}
		}
		if len(nonSpace) > 0 {
			p := nextArg(nonSpace)
			branches = append(branches, fmt.Sprintf("(%sspace_id = '' AND %sacl_scope = ANY(%s::text[]))", prefix, prefix, p))
		}
	}

	// Branch 2: space-scoped rows.
	if acl.HasSpaceIdentity() && (acl.SpaceIDs == nil || len(acl.SpaceIDs) > 0) {
		var idParts []string
		if acl.Principal != "" {
			p := nextArg(acl.Principal)
			idParts = append(idParts, fmt.Sprintf("(%sowner_principal <> '' AND %sowner_principal = %s)", prefix, prefix, p))
		}
		if len(acl.Groups) > 0 {
			p := nextArg(acl.Groups)
			idParts = append(idParts, fmt.Sprintf("(%sallowed_groups && %s::text[])", prefix, p))
		}
		if len(idParts) > 0 {
			var spCond string
			if acl.SpaceIDs != nil {
				p := nextArg(acl.SpaceIDs)
				spCond = fmt.Sprintf("%sspace_id = ANY(%s::text[])", prefix, p)
			} else {
				spCond = fmt.Sprintf("%sspace_id <> ''", prefix)
			}
			branches = append(branches, fmt.Sprintf("(%s AND (%s))", spCond, strings.Join(idParts, " OR ")))
		}
	}

	var aclExpr string
	if len(branches) == 0 {
		aclExpr = "1 = 0"
	} else {
		aclExpr = "(" + strings.Join(branches, " OR ") + ")"
	}

	if acl.Namespaces != nil {
		if len(acl.Namespaces) == 0 {
			return "1 = 0", nil
		}
		p := nextArg(acl.Namespaces)
		return fmt.Sprintf("(%s AND %snamespace = ANY(%s::text[]))", aclExpr, prefix, p), args
	}
	return aclExpr, args
}

func marshalMetadata(m map[string]any) (string, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("marshal metadata: %w", err)
	}
	return string(b), nil
}

func unmarshalMetadata(raw []byte) map[string]any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return map[string]any{}
	}
	return m
}

func parseVectorLiteral(s string) []float64 {
	trimmed := strings.TrimSpace(s)
	trimmed = strings.TrimPrefix(trimmed, "[")
	trimmed = strings.TrimSuffix(trimmed, "]")
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]float64, 0, len(parts))
	for _, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return nil
		}
		out = append(out, v)
	}
	return out
}

func defaultStr(val, fallback string) string {
	if strings.TrimSpace(val) != "" {
		return val
	}
	return fallback
}

func chooseGroups(primary, fallback []string) []string {
	if len(primary) > 0 {
		return primary
	}
	return fallback
}

// Helper to suppress unused import if time is used via ContextSource timestamps.
var _ = time.Now
var _ = slices.Contains[[]string, string]

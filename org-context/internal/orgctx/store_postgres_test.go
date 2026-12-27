package orgctx

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type testPGEnv struct {
	adminDSN   string
	runtimeDSN string
	hasVector  bool
}

var explicitOrgContextSystemTables = map[string]bool{
	"org_context_migrations": true,
}

func requirePostgresTestsEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("AO_REQUIRE_POSTGRES_TESTS"))) {
	case "1", "true":
		return true
	default:
		return false
	}
}

func skipOrFatalPostgresUnavailable(t *testing.T, msg string) {
	t.Helper()
	if requirePostgresTestsEnabled() {
		t.Fatalf("AO_REQUIRE_POSTGRES_TESTS is enabled: %s", msg)
	}
	t.Skip(msg)
}

func startTestPostgres(t *testing.T) testPGEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminDSN := strings.TrimSpace(os.Getenv("ORG_CONTEXT_TEST_POSTGRES_URL"))
	if adminDSN == "" {
		initdbPath, err := exec.LookPath("initdb")
		if err != nil {
			skipOrFatalPostgresUnavailable(t, "initdb not on PATH and ORG_CONTEXT_TEST_POSTGRES_URL unset")
		}
		pgCtlPath, err := exec.LookPath("pg_ctl")
		if err != nil {
			skipOrFatalPostgresUnavailable(t, "pg_ctl not on PATH and ORG_CONTEXT_TEST_POSTGRES_URL unset")
		}

		dataDir := filepath.Join(t.TempDir(), "pgdata")
		sockDir, err := os.MkdirTemp("", "ao-pgsock-*")
		if err != nil {
			t.Fatalf("create socket dir: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

		logFile := filepath.Join(t.TempDir(), "postgres.log")
		initCmd := exec.CommandContext(ctx, initdbPath,
			"-D", dataDir,
			"-U", "pgadmin",
			"--auth=trust",
			"--no-sync",
			"--encoding=UTF8",
			"--locale=C",
		)
		if out, err := initCmd.CombinedOutput(); err != nil {
			t.Fatalf("initdb failed: %v\n%s", err, out)
		}

		opts := fmt.Sprintf("-k %s -h '' -p 5432 -F -c fsync=off -c synchronous_commit=off", sockDir)
		startCmd := exec.CommandContext(ctx, pgCtlPath,
			"-D", dataDir,
			"-l", logFile,
			"-o", opts,
			"-w", "start",
		)
		if out, err := startCmd.CombinedOutput(); err != nil {
			logBytes, _ := os.ReadFile(logFile)
			t.Fatalf("pg_ctl start failed: %v\n%s\npostgres.log:\n%s", err, out, logBytes)
		}
		t.Cleanup(func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopCancel()
			_ = exec.CommandContext(stopCtx, pgCtlPath, "-D", dataDir, "-m", "immediate", "stop").Run()
		})

		adminDSN = fmt.Sprintf("postgres://pgadmin@/postgres?host=%s&port=5432&sslmode=disable", sockDir)
	}

	adminPool, err := pgxpool.New(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	defer adminPool.Close()

	dbName := fmt.Sprintf("orgctx_test_%d", time.Now().UnixNano())
	roleName := fmt.Sprintf("orgctx_app_%d", time.Now().UnixNano())

	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`CREATE DATABASE %s`, dbName)); err != nil {
		t.Fatalf("create test db: %v", err)
	}
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`CREATE ROLE %s LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE`, roleName)); err != nil {
		t.Fatalf("create runtime role: %v", err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		p, err := pgxpool.New(cleanCtx, adminDSN)
		if err != nil {
			return
		}
		defer p.Close()
		_, _ = p.Exec(cleanCtx, fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, dbName))
		_, _ = p.Exec(cleanCtx, fmt.Sprintf(`DROP ROLE IF EXISTS %s`, roleName))
	})

	dbAdminDSN := replacePGDBAndUser(adminDSN, "", dbName)
	dbRuntimeDSN := replacePGDBAndUser(adminDSN, roleName, dbName)

	var hasVector bool
	if err := adminPool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_available_extensions WHERE name = 'vector')`).Scan(&hasVector); err != nil {
		t.Fatalf("check pgvector availability: %v", err)
	}

	// Run schema migrations as DB owner/admin, then grant runtime DML to the
	// NOSUPERUSER NOBYPASSRLS role so PostgreSQL FORCE ROW LEVEL SECURITY is
	// genuinely enforced on every query and mutation.
	adminStore, err := NewPostgresStore(ctx, dbAdminDSN, 3)
	if err != nil {
		t.Fatalf("open admin PostgresContextStore: %v", err)
	}
	defer func() { _ = adminStore.Close() }()

	if hasVector {
		applied, err := adminStore.Migrate(ctx)
		if err != nil {
			t.Fatalf("adminStore.Migrate (with pgvector): %v", err)
		}
		if len(applied) != 3 {
			t.Fatalf("expected 3 migrations applied, got %v", applied)
		}
	} else {
		// Bootstrap 001 base tables without pgvector, then execute unmodified
		// embedded 002_space_acl.sql and 003_multi_tenant.sql via Migrate().
		migs, err := DiscoverMigrations(3)
		if err != nil {
			t.Fatalf("DiscoverMigrations: %v", err)
		}
		sql001 := migs[0].SQL
		sql001 = strings.ReplaceAll(sql001, "CREATE EXTENSION IF NOT EXISTS vector;", "-- pgvector unavailable in local postgres")
		sql001 = strings.ReplaceAll(sql001, "embedding   vector(3),", "embedding   TEXT,")
		sql001 = strings.ReplaceAll(sql001, "CREATE INDEX IF NOT EXISTS idx_context_chunks_embedding_hnsw\n    ON context_chunks USING hnsw (embedding vector_cosine_ops);", "-- hnsw index skipped without pgvector")
		if _, err := adminStore.pool.Exec(ctx, sql001); err != nil {
			t.Fatalf("apply vector-less 001 bootstrap: %v", err)
		}
		if _, err := adminStore.pool.Exec(ctx, `INSERT INTO org_context_migrations (version, name, checksum) VALUES ($1, $2, $3)`, migs[0].Version, migs[0].Name, migs[0].Checksum); err != nil {
			t.Fatalf("record 001 migration: %v", err)
		}
		applied, err := adminStore.Migrate(ctx)
		if err != nil {
			t.Fatalf("adminStore.Migrate (002 + 003): %v", err)
		}
		if len(applied) != 2 || applied[0] != "002" || applied[1] != "003" {
			t.Fatalf("expected [002 003] applied, got %v", applied)
		}
	}

	// Idempotent re-run of Migrate applies zero new migrations.
	again, err := adminStore.Migrate(ctx)
	if err != nil || len(again) != 0 {
		t.Fatalf("second Migrate expected 0 newly applied, got %v err=%v", again, err)
	}
	appliedAll, err := adminStore.AppliedMigrations(ctx)
	if err != nil || len(appliedAll) != 3 {
		t.Fatalf("AppliedMigrations = %v, err=%v", appliedAll, err)
	}

	// Grant minimal privileges to NOSUPERUSER NOBYPASSRLS runtime role.
	for _, stmt := range []string{
		fmt.Sprintf(`GRANT USAGE ON SCHEMA public TO %s`, roleName),
		fmt.Sprintf(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %s`, roleName),
	} {
		if _, err := adminStore.pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("grant runtime privileges (%s): %v", stmt, err)
		}
	}

	return testPGEnv{
		adminDSN:   dbAdminDSN,
		runtimeDSN: dbRuntimeDSN,
		hasVector:  hasVector,
	}
}

func replacePGDBAndUser(dsn, newUser, newDB string) string {
	// Parse manually to preserve ?host=/tmp/... query params verbatim.
	schemeEnd := strings.Index(dsn, "://")
	if schemeEnd < 0 {
		return dsn
	}
	scheme := dsn[:schemeEnd+3]
	rest := dsn[schemeEnd+3:]
	queryIdx := strings.Index(rest, "?")
	query := ""
	if queryIdx >= 0 {
		query = rest[queryIdx:]
		rest = rest[:queryIdx]
	}
	slashIdx := strings.Index(rest, "/")
	authority := rest
	if slashIdx >= 0 {
		authority = rest[:slashIdx]
	}
	if newUser != "" {
		if atIdx := strings.Index(authority, "@"); atIdx >= 0 {
			authority = newUser + authority[atIdx:]
		} else {
			authority = newUser + "@" + authority
		}
	}
	return scheme + authority + "/" + newDB + query
}

func TestPostgresForceRLSMultiTenantIsolationAndCRUD(t *testing.T) {
	env := startTestPostgres(t)
	ctx := context.Background()

	store, err := OpenStore(ctx, env.runtimeDSN, "", 3)
	if err != nil {
		t.Fatalf("OpenStore(postgres runtime): %v", err)
	}
	defer func() { _ = store.Close() }()
	if store.Backend() != "postgres" {
		t.Fatalf("Backend() = %q, want postgres", store.Backend())
	}
	pgStore := store.(*PostgresContextStore)

	// 1. Verify runtime role is NOSUPERUSER NOBYPASSRLS and dynamically audit
	// EVERY table in schema 'public' for NOT NULL tenant_id, ENABLE/FORCE RLS,
	// and at least one active RLS policy in pg_policies.
	var isSuper, bypassRLS bool
	if err := pgStore.pool.QueryRow(ctx, `SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user`).Scan(&isSuper, &bypassRLS); err != nil {
		t.Fatalf("inspect runtime role: %v", err)
	}
	if isSuper || bypassRLS {
		t.Fatalf("runtime role must be NOSUPERUSER NOBYPASSRLS, got super=%v bypass=%v", isSuper, bypassRLS)
	}
	rlsRows, err := pgStore.pool.Query(ctx, `
		SELECT
			t.tablename,
			c.relrowsecurity,
			c.relforcerowsecurity,
			EXISTS (
				SELECT 1
				FROM pg_attribute a
				WHERE a.attrelid = c.oid
				  AND a.attname = 'tenant_id'
				  AND a.attnum > 0
				  AND NOT a.attisdropped
				  AND a.attnotnull
			) AS has_not_null_tenant_id,
			(
				SELECT COUNT(*)
				FROM pg_policies p
				WHERE p.schemaname = t.schemaname
				  AND p.tablename = t.tablename
			) AS policy_count
		FROM pg_tables t
		JOIN pg_namespace n ON n.nspname = t.schemaname
		JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
		WHERE t.schemaname = 'public'
		ORDER BY t.tablename
	`)
	if err != nil {
		t.Fatalf("query public tables for dynamic RLS audit: %v", err)
	}
	defer rlsRows.Close()

	seenSystem := make(map[string]bool, len(explicitOrgContextSystemTables))
	var dynamicTenantTables []string
	var rlsViolations []string
	for rlsRows.Next() {
		var (
			tbl                string
			rls                bool
			forceRLS           bool
			hasNotNullTenantID bool
			policyCount        int
		)
		if err := rlsRows.Scan(&tbl, &rls, &forceRLS, &hasNotNullTenantID, &policyCount); err != nil {
			t.Fatalf("scan public table RLS metadata: %v", err)
		}
		if explicitOrgContextSystemTables[tbl] {
			seenSystem[tbl] = true
			continue
		}
		dynamicTenantTables = append(dynamicTenantTables, tbl)
		if !hasNotNullTenantID {
			rlsViolations = append(rlsViolations, fmt.Sprintf("table %s missing NOT NULL tenant_id column", tbl))
		}
		if !rls || !forceRLS {
			rlsViolations = append(rlsViolations, fmt.Sprintf("table %s missing ENABLE/FORCE ROW LEVEL SECURITY: rls=%v force=%v", tbl, rls, forceRLS))
		}
		if policyCount < 1 {
			rlsViolations = append(rlsViolations, fmt.Sprintf("table %s has 0 active RLS policies in pg_policies", tbl))
		}
	}
	if err := rlsRows.Err(); err != nil {
		t.Fatalf("iterate public table RLS metadata: %v", err)
	}
	for sysTbl := range explicitOrgContextSystemTables {
		if !seenSystem[sysTbl] {
			rlsViolations = append(rlsViolations, fmt.Sprintf("allowlisted system table %s not found in schema public", sysTbl))
		}
	}
	if len(rlsViolations) > 0 {
		t.Fatalf("dynamic org-context PostgreSQL RLS schema audit failed:\n- %s", strings.Join(rlsViolations, "\n- "))
	}
	expectedOrgTables := []string{"context_chunks", "context_documents", "context_sources"}
	sort.Strings(dynamicTenantTables)
	if !slices.Equal(dynamicTenantTables, expectedOrgTables) {
		t.Fatalf("org-context tenant tables drifted from dynamic public tables:\n  dynamic = %v\n  listed  = %v", dynamicTenantTables, expectedOrgTables)
	}

	// 2. Seed identical IDs across tenant-a and tenant-b (validating composite PKs + isolation).
	for _, tid := range []string{"tenant-a", "tenant-b"} {
		for _, src := range []ContextSource{
			{TenantID: tid, ID: "pub", Name: "Public " + tid, SourceType: "git", URI: "https://git.example/" + tid + "/pub", ACLScope: ScopePublic, Namespace: "default"},
			{TenantID: tid, ID: "priv", Name: "Private " + tid, SourceType: "git", URI: "https://git.example/" + tid + "/priv", ACLScope: ScopeOperatorPrivate, Namespace: "default"},
			{TenantID: tid, ID: "ws1", Name: "WS1 " + tid, SourceType: "git", URI: "https://git.example/" + tid + "/ws1", ACLScope: "workstream:ws-1", Namespace: "default"},
			{TenantID: tid, ID: "space:team", Name: "Team " + tid, SourceType: "webdav", URI: "files://team", ACLScope: "space:team", Namespace: "files", SpaceID: "team", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}},
		} {
			if err := store.UpsertSource(ctx, src); err != nil {
				t.Fatalf("UpsertSource(%s/%s): %v", tid, src.ID, err)
			}
		}

		var embPub, embPriv []float64
		if env.hasVector {
			embPub = []float64{1, 0, 0}
			embPriv = []float64{0.95, 0.05, 0}
		}
		docs := []struct {
			doc ContextDocument
			ch  ContextChunk
		}{
			{
				doc: ContextDocument{TenantID: tid, ID: "pub:README.md", SourceID: "pub", ExternalID: "README.md", Title: "Public Guide " + tid, ACLScope: ScopePublic, Namespace: "default", Metadata: map[string]any{"path": "README.md"}},
				ch:  ContextChunk{ID: "pub:README.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment runbook for " + tid + " public guide", Embedding: embPub},
			},
			{
				doc: ContextDocument{TenantID: tid, ID: "priv:ops.md", SourceID: "priv", ExternalID: "ops.md", Title: "Ops Secret " + tid, ACLScope: ScopeOperatorPrivate, Namespace: "default"},
				ch:  ContextChunk{ID: "priv:ops.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment operator secret for " + tid, Embedding: embPriv},
			},
			{
				doc: ContextDocument{TenantID: tid, ID: "ws1:plan.md", SourceID: "ws1", ExternalID: "plan.md", Title: "WS1 Plan " + tid, ACLScope: "workstream:ws-1", Namespace: "default"},
				ch:  ContextChunk{ID: "ws1:plan.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment workstream plan for " + tid},
			},
			{
				doc: ContextDocument{TenantID: tid, ID: "space:team::notes.md", SourceID: "space:team", ExternalID: "notes.md", Title: "Team Notes " + tid, ACLScope: "space:team", Namespace: "files", SpaceID: "team", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}},
				ch:  ContextChunk{ID: "space:team::notes.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment team space notes for " + tid},
			},
		}
		for _, item := range docs {
			if err := store.UpsertDocumentWithChunks(ctx, item.doc, []ContextChunk{item.ch}); err != nil {
				t.Fatalf("UpsertDocumentWithChunks(%s/%s): %v", tid, item.doc.ID, err)
			}
		}
	}

	// 3. Verify PostgreSQL FORCE RLS blocks unscoped raw queries and cross-tenant writes!
	for _, tbl := range []string{"context_sources", "context_documents", "context_chunks"} {
		var cnt int
		if err := pgStore.pool.QueryRow(ctx, `SELECT count(*) FROM `+tbl).Scan(&cnt); err != nil {
			t.Fatalf("unscoped count on %s: %v", tbl, err)
		}
		if cnt != 0 {
			t.Fatalf("FORCE RLS failed: unscoped SELECT on %s returned %d rows, want 0", tbl, cnt)
		}
	}
	tx, err := pgStore.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', 'tenant-a', true)`); err != nil {
		t.Fatal(err)
	}
	var crossCount int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM context_sources WHERE tenant_id = 'tenant-b'`).Scan(&crossCount); err != nil {
		t.Fatal(err)
	}
	if crossCount != 0 {
		t.Fatalf("FORCE RLS leaked tenant-b rows under app.tenant_id=tenant-a: count=%d", crossCount)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO context_sources (tenant_id, id, name, source_type, acl_scope, namespace) VALUES ('tenant-b', 'evil', 'Evil', 'git', 'public', 'default')`); err == nil {
		t.Fatalf("FORCE RLS WITH CHECK allowed tenant-b insert under app.tenant_id=tenant-a")
	}
	_ = tx.Rollback(ctx)

	// 4. Verify operator in tenant-a ONLY sees tenant-a sources/docs/FTS (never tenant-b).
	opA, _ := CallerACLForOperator([]string{"ws-1"}, true, "alice", []string{"eng"})
	opA, _ = opA.WithTenant("tenant-a")
	opB, _ := CallerACLForOperator([]string{"ws-1"}, true, "alice", []string{"eng"})
	opB, _ = opB.WithTenant("tenant-b")

	srcsA, totalA, err := store.ListSources(ctx, opA, "git", 10)
	if err != nil || totalA != 3 || len(srcsA) != 3 {
		t.Fatalf("ListSources(tenant-a, git) = %d/%d err=%v", len(srcsA), totalA, err)
	}
	for _, s := range srcsA {
		if s.TenantID != "tenant-a" || !strings.Contains(s.Name, "tenant-a") {
			t.Fatalf("cross-tenant source leaked to tenant-a: %+v", s)
		}
	}

	gotSrc, err := store.GetSource(ctx, "pub", opA)
	if err != nil || gotSrc == nil || gotSrc.Name != "Public tenant-a" {
		t.Fatalf("GetSource(tenant-a, pub) = %+v, err=%v", gotSrc, err)
	}
	missingSrc, err := store.GetSource(ctx, "nonexistent", opA)
	if err != nil || missingSrc != nil {
		t.Fatalf("GetSource(nonexistent) = %+v, err=%v", missingSrc, err)
	}

	gotDoc, err := store.GetDocument(ctx, "pub:README.md", opA)
	if err != nil || gotDoc == nil || gotDoc.Title != "Public Guide tenant-a" {
		t.Fatalf("GetDocument(tenant-a) = %+v, err=%v", gotDoc, err)
	}
	byPath, err := store.GetDocumentByPath(ctx, "pub", "README.md", opB)
	if err != nil || byPath == nil || byPath.Title != "Public Guide tenant-b" {
		t.Fatalf("GetDocumentByPath(tenant-b) = %+v, err=%v", byPath, err)
	}
	chunksA, err := store.GetDocumentChunks(ctx, "pub:README.md", opA, 10)
	if err != nil || len(chunksA) != 1 || !strings.Contains(chunksA[0].Content, "tenant-a") {
		t.Fatalf("GetDocumentChunks(tenant-a) = %+v, err=%v", chunksA, err)
	}

	ftsA, err := store.FTSSearch(ctx, "Kubernetes deployment", opA, nil, 20)
	if err != nil || len(ftsA) != 4 {
		t.Fatalf("FTSSearch(opA) = %d hits, err=%v", len(ftsA), err)
	}
	for _, hit := range ftsA {
		if hit.Chunk.TenantID != "tenant-a" || strings.Contains(hit.Chunk.Content, "tenant-b") {
			t.Fatalf("FTSSearch leaked tenant-b content into tenant-a: %+v", hit)
		}
	}

	// Source-filtered FTS search.
	ftsPubA, err := store.FTSSearch(ctx, "Kubernetes deployment", opA, []string{"pub"}, 10)
	if err != nil || len(ftsPubA) != 1 || ftsPubA[0].Chunk.SourceID != "pub" {
		t.Fatalf("FTSSearch(opA, pub) = %+v, err=%v", ftsPubA, err)
	}

	// Public caller in tenant-b cannot see tenant-b private or ANY tenant-a docs.
	pubB, _ := CallerACLForPublic("", nil)
	pubB, _ = pubB.WithTenant("tenant-b")
	ftsPubB, err := store.FTSSearch(ctx, "Kubernetes deployment", pubB, nil, 20)
	if err != nil || len(ftsPubB) != 1 || ftsPubB[0].Chunk.DocumentID != "pub:README.md" || ftsPubB[0].Chunk.TenantID != "tenant-b" {
		t.Fatalf("FTSSearch(pubB) = %+v, err=%v", ftsPubB, err)
	}

	if env.hasVector {
		vecB, err := store.VectorSearch(ctx, []float64{1, 0, 0}, pubB, nil, 10)
		if err != nil || len(vecB) != 1 || vecB[0].Chunk.TenantID != "tenant-b" || vecB[0].Chunk.DocumentID != "pub:README.md" {
			t.Fatalf("VectorSearch(pubB) = %+v, err=%v", vecB, err)
		}
	}

	// 5. Verify document-level ACL predicate is ALSO enforced alongside chunk-level ACL.
	adminPool, err := pgxpool.New(ctx, env.adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer adminPool.Close()
	if _, err := adminPool.Exec(ctx, `UPDATE context_documents SET acl_scope = 'operator-private' WHERE tenant_id = 'tenant-b' AND id = 'pub:README.md'`); err != nil {
		t.Fatal(err)
	}
	// Now chunk still says public, but parent document says operator-private -> pubB MUST see 0 results!
	ftsMismatch, err := store.FTSSearch(ctx, "Kubernetes deployment", pubB, nil, 10)
	if err != nil || len(ftsMismatch) != 0 {
		t.Fatalf("expected 0 hits when parent doc is operator-private despite public chunk, got %+v err=%v", ftsMismatch, err)
	}
	chunksMismatch, err := store.GetDocumentChunks(ctx, "pub:README.md", pubB, 10)
	if err != nil || len(chunksMismatch) != 0 {
		t.Fatalf("expected 0 chunks when parent doc is operator-private, got %+v err=%v", chunksMismatch, err)
	}
	// Restore parent doc acl_scope.
	if _, err := adminPool.Exec(ctx, `UPDATE context_documents SET acl_scope = 'public' WHERE tenant_id = 'tenant-b' AND id = 'pub:README.md'`); err != nil {
		t.Fatal(err)
	}

	// 6. SyncSpaceACL in tenant-a revokes alice ONLY in tenant-a, never affecting tenant-b!
	aliceA, _ := CallerACLForUser("alice", nil, false)
	aliceA, _ = aliceA.WithTenant("tenant-a")
	aliceB, _ := CallerACLForUser("alice", nil, false)
	aliceB, _ = aliceB.WithTenant("tenant-b")

	if err := store.SyncSpaceACL(ctx, "tenant-a", "team", "user:bob", []string{"finance"}); err != nil {
		t.Fatalf("SyncSpaceACL(tenant-a): %v", err)
	}
	hitsAliceA, err := store.FTSSearch(ctx, "Kubernetes deployment", aliceA, nil, 10)
	if err != nil || len(hitsAliceA) != 0 {
		t.Fatalf("expected alice revoked in tenant-a, got %+v err=%v", hitsAliceA, err)
	}
	hitsAliceB, err := store.FTSSearch(ctx, "Kubernetes deployment", aliceB, nil, 10)
	if err != nil || len(hitsAliceB) != 1 || hitsAliceB[0].Chunk.TenantID != "tenant-b" {
		t.Fatalf("expected alice still authorized in tenant-b, got %+v err=%v", hitsAliceB, err)
	}

	// 7. Unscoped indexer helpers & DeleteDocument are strictly tenant-scoped.
	docsForPubA, err := store.ListDocumentsForSource(ctx, "tenant-a", "pub")
	if err != nil || len(docsForPubA) != 1 || docsForPubA[0].TenantID != "tenant-a" {
		t.Fatalf("ListDocumentsForSource(tenant-a, pub) = %+v, err=%v", docsForPubA, err)
	}
	unscopedChunksA, err := store.GetChunksForDocumentUnscoped(ctx, "tenant-a", "pub:README.md")
	if err != nil || len(unscopedChunksA) != 1 || unscopedChunksA[0].TenantID != "tenant-a" {
		t.Fatalf("GetChunksForDocumentUnscoped(tenant-a) = %+v, err=%v", unscopedChunksA, err)
	}
	if err := store.DeleteDocument(ctx, "tenant-a", "pub:README.md"); err != nil {
		t.Fatalf("DeleteDocument(tenant-a): %v", err)
	}
	stillInB, err := store.GetDocument(ctx, "pub:README.md", pubB)
	if err != nil || stillInB == nil {
		t.Fatalf("deleting doc in tenant-a unexpectedly removed tenant-b doc: %+v err=%v", stillInB, err)
	}

	// 8. UpsertDocumentWithChunks rejects mismatched chunk TenantID / ACLScope / SpaceID / Namespace / Owner / Groups.
	baseDoc := ContextDocument{TenantID: "tenant-a", ID: "pub:check.md", SourceID: "pub", ExternalID: "check.md", ACLScope: ScopePublic, Namespace: "default"}
	badChunks := []ContextChunk{
		{ID: "c1", TenantID: "tenant-b", ChunkIndex: 0, Content: "x"},
		{ID: "c2", ACLScope: ScopeOperatorPrivate, ChunkIndex: 0, Content: "x"},
		{ID: "c3", SpaceID: "team", ChunkIndex: 0, Content: "x"},
		{ID: "c4", Namespace: "other", ChunkIndex: 0, Content: "x"},
		{ID: "c5", OwnerPrincipal: "user:eve", ChunkIndex: 0, Content: "x"},
		{ID: "c6", AllowedGroups: []string{"admins"}, ChunkIndex: 0, Content: "x"},
	}
	for _, bc := range badChunks {
		if err := store.UpsertDocumentWithChunks(ctx, baseDoc, []ContextChunk{bc}); err == nil {
			t.Fatalf("expected UpsertDocumentWithChunks to reject mismatched chunk %+v", bc)
		}
	}

	// 9. Fail-closed empty TenantID on every PostgresContextStore method.
	emptyACL := CallerACL{Scopes: []string{ScopePublic}}
	if err := store.UpsertSource(ctx, ContextSource{ID: "x", Name: "x", SourceType: "git", ACLScope: ScopePublic}); err == nil {
		t.Fatal("UpsertSource allowed empty TenantID")
	}
	if _, err := store.GetSource(ctx, "pub", emptyACL); err == nil {
		t.Fatal("GetSource allowed empty TenantID")
	}
	if _, _, err := store.ListSources(ctx, emptyACL, "", 10); err == nil {
		t.Fatal("ListSources allowed empty TenantID")
	}
	if err := store.UpsertDocumentWithChunks(ctx, ContextDocument{ID: "x", SourceID: "pub", ExternalID: "x", ACLScope: ScopePublic}, nil); err == nil {
		t.Fatal("UpsertDocumentWithChunks allowed empty TenantID")
	}
	if _, err := store.GetDocument(ctx, "pub:README.md", emptyACL); err == nil {
		t.Fatal("GetDocument allowed empty TenantID")
	}
	if _, err := store.GetDocumentByPath(ctx, "pub", "README.md", emptyACL); err == nil {
		t.Fatal("GetDocumentByPath allowed empty TenantID")
	}
	if _, err := store.GetDocumentChunks(ctx, "pub:README.md", emptyACL, 10); err == nil {
		t.Fatal("GetDocumentChunks allowed empty TenantID")
	}
	if _, err := store.ListDocumentsForSource(ctx, "", "pub"); err == nil {
		t.Fatal("ListDocumentsForSource allowed empty TenantID")
	}
	if _, err := store.GetChunksForDocumentUnscoped(ctx, "", "pub:README.md"); err == nil {
		t.Fatal("GetChunksForDocumentUnscoped allowed empty TenantID")
	}
	if err := store.DeleteDocument(ctx, "", "pub:README.md"); err == nil {
		t.Fatal("DeleteDocument allowed empty TenantID")
	}
	if err := store.SyncSpaceACL(ctx, "", "team", "user:alice", nil); err == nil {
		t.Fatal("SyncSpaceACL allowed empty TenantID")
	}
	if _, err := store.VectorSearch(ctx, []float64{1, 0, 0}, emptyACL, nil, 5); err == nil {
		t.Fatal("VectorSearch allowed empty TenantID")
	}
	if _, err := store.FTSSearch(ctx, "Kubernetes", emptyACL, nil, 5); err == nil {
		t.Fatal("FTSSearch allowed empty TenantID")
	}
}

func TestSQLiteLegacyUpgradeAndMultiTenantIsolation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy.sqlite")

	// Simulate a pre-003 SQLite database without tenant_id columns.
	st, err := NewSQLiteStore(ctx, dbPath, 3)
	if err != nil {
		t.Fatal(err)
	}
	legacyDDL := `
	CREATE TABLE org_context_migrations (version TEXT PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, applied_at TEXT NOT NULL);
	CREATE TABLE context_sources (id TEXT PRIMARY KEY, name TEXT NOT NULL, source_type TEXT NOT NULL, uri TEXT NOT NULL DEFAULT '', acl_scope TEXT NOT NULL, namespace TEXT NOT NULL DEFAULT 'default', space_id TEXT NOT NULL DEFAULT '', owner_principal TEXT NOT NULL DEFAULT '', allowed_groups TEXT NOT NULL DEFAULT '[]', metadata TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
	CREATE TABLE context_documents (id TEXT PRIMARY KEY, source_id TEXT NOT NULL, external_id TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', uri TEXT NOT NULL DEFAULT '', content_hash TEXT NOT NULL DEFAULT '', acl_scope TEXT NOT NULL, namespace TEXT NOT NULL DEFAULT 'default', space_id TEXT NOT NULL DEFAULT '', owner_principal TEXT NOT NULL DEFAULT '', allowed_groups TEXT NOT NULL DEFAULT '[]', metadata TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
	CREATE TABLE context_chunks (id TEXT PRIMARY KEY, document_id TEXT NOT NULL, source_id TEXT NOT NULL, chunk_index INTEGER NOT NULL, content TEXT NOT NULL, token_count INTEGER NOT NULL DEFAULT 0, acl_scope TEXT NOT NULL, namespace TEXT NOT NULL DEFAULT 'default', space_id TEXT NOT NULL DEFAULT '', owner_principal TEXT NOT NULL DEFAULT '', allowed_groups TEXT NOT NULL DEFAULT '[]', embedding_json TEXT, metadata TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
	CREATE VIRTUAL TABLE context_chunks_fts USING fts5(chunk_id UNINDEXED, content, tokenize='porter unicode61');
	INSERT INTO context_sources (id, name, source_type, acl_scope, namespace, created_at, updated_at) VALUES ('legacy', 'Legacy', 'git', 'public', 'default', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
	INSERT INTO context_documents (id, source_id, external_id, title, acl_scope, namespace, created_at, updated_at) VALUES ('legacy:doc.md', 'legacy', 'doc.md', 'Legacy Doc', 'public', 'default', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
	INSERT INTO context_chunks (id, document_id, source_id, chunk_index, content, acl_scope, namespace, created_at, updated_at) VALUES ('legacy:doc.md::chunk-0', 'legacy:doc.md', 'legacy', 0, 'legacy deployment guide', 'public', 'default', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
	INSERT INTO context_chunks_fts (chunk_id, content) VALUES ('legacy:doc.md::chunk-0', 'legacy deployment guide');
	`
	if _, err := st.db.ExecContext(ctx, legacyDDL); err != nil {
		t.Fatalf("seed legacy sqlite: %v", err)
	}

	// Migrate safely upgrades tables + rebuilds FTS5 with tenant_id.
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("Migrate legacy sqlite: %v", err)
	}
	defer func() { _ = st.Close() }()

	defACL, _ := CallerACLForPublic("", nil)
	defACL, _ = defACL.WithTenant("default")
	hitsDef, err := st.FTSSearch(ctx, "legacy deployment", defACL, nil, 5)
	if err != nil || len(hitsDef) != 1 || hitsDef[0].Chunk.TenantID != "default" {
		t.Fatalf("expected legacy row under default tenant, got %+v err=%v", hitsDef, err)
	}
	otherACL, _ := defACL.WithTenant("tenant-other")
	hitsOther, err := st.FTSSearch(ctx, "legacy deployment", otherACL, nil, 5)
	if err != nil || len(hitsOther) != 0 {
		t.Fatalf("expected 0 hits for tenant-other, got %+v err=%v", hitsOther, err)
	}

	// Verify composite (tenant_id, id) PK/UNIQUE/FK constraints work for BOTH:
	// (a) updating the migrated 'default' rows via ON CONFLICT(tenant_id, id) DO UPDATE
	// (b) inserting colliding IDs for 'tenant-b' without PK collision!
	if err := st.UpsertSource(ctx, ContextSource{
		TenantID: "default", ID: "legacy", Name: "Legacy Updated", SourceType: "git", ACLScope: ScopePublic, Namespace: "default",
	}); err != nil {
		t.Fatalf("UpsertSource update migrated default row failed: %v", err)
	}
	if err := st.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: "default", ID: "legacy:doc.md", SourceID: "legacy", ExternalID: "doc.md", Title: "Legacy Doc Updated", ACLScope: ScopePublic, Namespace: "default",
	}, []ContextChunk{{
		ID: "legacy:doc.md::chunk-0", ChunkIndex: 0, Content: "legacy deployment guide updated default", Embedding: []float64{1, 0, 0},
	}}); err != nil {
		t.Fatalf("UpsertDocumentWithChunks update migrated default row failed: %v", err)
	}

	if err := st.UpsertSource(ctx, ContextSource{
		TenantID: "tenant-b", ID: "legacy", Name: "Tenant B Legacy", SourceType: "git", ACLScope: ScopePublic, Namespace: "default",
	}); err != nil {
		t.Fatalf("UpsertSource colliding ID for tenant-b failed: %v", err)
	}
	if err := st.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: "tenant-b", ID: "legacy:doc.md", SourceID: "legacy", ExternalID: "doc.md", Title: "Tenant B Doc", ACLScope: ScopePublic, Namespace: "default",
	}, []ContextChunk{{
		ID: "legacy:doc.md::chunk-0", ChunkIndex: 0, Content: "legacy deployment guide tenant-b", Embedding: []float64{1, 0, 0},
	}}); err != nil {
		t.Fatalf("UpsertDocumentWithChunks colliding ID for tenant-b failed: %v", err)
	}

	defSrc, err := st.GetSource(ctx, "legacy", defACL)
	if err != nil || defSrc == nil || defSrc.Name != "Legacy Updated" {
		t.Fatalf("GetSource(default, legacy) = %+v, err=%v", defSrc, err)
	}
	tbACL, _ := defACL.WithTenant("tenant-b")
	tbSrc, err := st.GetSource(ctx, "legacy", tbACL)
	if err != nil || tbSrc == nil || tbSrc.Name != "Tenant B Legacy" {
		t.Fatalf("GetSource(tenant-b, legacy) = %+v, err=%v", tbSrc, err)
	}
	hitsDefAfter, err := st.FTSSearch(ctx, "legacy deployment", defACL, nil, 10)
	if err != nil || len(hitsDefAfter) != 1 || !strings.Contains(hitsDefAfter[0].Chunk.Content, "updated default") {
		t.Fatalf("FTSSearch(default after upgrade writes) = %+v, err=%v", hitsDefAfter, err)
	}
	hitsTBAfter, err := st.FTSSearch(ctx, "legacy deployment", tbACL, nil, 10)
	if err != nil || len(hitsTBAfter) != 1 || !strings.Contains(hitsTBAfter[0].Chunk.Content, "tenant-b") {
		t.Fatalf("FTSSearch(tenant-b after upgrade writes) = %+v, err=%v", hitsTBAfter, err)
	}
	vecTBAfter, err := st.VectorSearch(ctx, []float64{1, 0, 0}, tbACL, nil, 10)
	if err != nil || len(vecTBAfter) != 1 || vecTBAfter[0].Chunk.TenantID != "tenant-b" {
		t.Fatalf("VectorSearch(tenant-b after upgrade writes) = %+v, err=%v", vecTBAfter, err)
	}

	// Fail-closed empty TenantID checks on SQLite store as well.
	emptyACL := CallerACL{Scopes: []string{ScopePublic}}
	if _, err := st.GetSource(ctx, "legacy", emptyACL); err == nil {
		t.Fatal("SQLite GetSource allowed empty TenantID")
	}
	if _, err := st.VectorSearch(ctx, []float64{1, 0, 0}, emptyACL, nil, 5); err == nil {
		t.Fatal("SQLite VectorSearch allowed empty TenantID")
	}
	if _, err := st.FTSSearch(ctx, "legacy", emptyACL, nil, 5); err == nil {
		t.Fatal("SQLite FTSSearch allowed empty TenantID")
	}
	if err := st.UpsertSource(ctx, ContextSource{ID: "x", Name: "x", SourceType: "git", ACLScope: ScopePublic}); err == nil {
		t.Fatal("SQLite UpsertSource allowed empty TenantID")
	}
}

func TestPostgresPre003UpgradeToForceRLS(t *testing.T) {
	// Verify real PostgreSQL in-place upgrade of populated pre-003 tables
	// (after 001 + 002) via unmodified 003_multi_tenant.sql, then test both
	// migrated 'default' rows and colliding IDs for 'tenant-b' under a
	// NOSUPERUSER NOBYPASSRLS runtime role.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminDSN := strings.TrimSpace(os.Getenv("ORG_CONTEXT_TEST_POSTGRES_URL"))
	if adminDSN == "" {
		initdbPath, err := exec.LookPath("initdb")
		if err != nil {
			skipOrFatalPostgresUnavailable(t, "initdb not on PATH and ORG_CONTEXT_TEST_POSTGRES_URL unset")
		}
		pgCtlPath, err := exec.LookPath("pg_ctl")
		if err != nil {
			skipOrFatalPostgresUnavailable(t, "pg_ctl not on PATH and ORG_CONTEXT_TEST_POSTGRES_URL unset")
		}
		dataDir := filepath.Join(t.TempDir(), "pgdata-upgrade")
		sockDir, err := os.MkdirTemp("", "ao-pgupg-*")
		if err != nil {
			t.Fatalf("create socket dir: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

		logFile := filepath.Join(t.TempDir(), "postgres.log")
		if out, err := exec.CommandContext(ctx, initdbPath, "-D", dataDir, "-U", "pgadmin", "--auth=trust", "--no-sync", "--encoding=UTF8", "--locale=C").CombinedOutput(); err != nil {
			t.Fatalf("initdb failed: %v\n%s", err, out)
		}
		opts := fmt.Sprintf("-k %s -h '' -p 5432 -F -c fsync=off -c synchronous_commit=off", sockDir)
		if out, err := exec.CommandContext(ctx, pgCtlPath, "-D", dataDir, "-l", logFile, "-o", opts, "-w", "start").CombinedOutput(); err != nil {
			logBytes, _ := os.ReadFile(logFile)
			t.Fatalf("pg_ctl start failed: %v\n%s\n%s", err, out, logBytes)
		}
		t.Cleanup(func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopCancel()
			_ = exec.CommandContext(stopCtx, pgCtlPath, "-D", dataDir, "-m", "immediate", "stop").Run()
		})
		adminDSN = fmt.Sprintf("postgres://pgadmin@/postgres?host=%s&port=5432&sslmode=disable", sockDir)
	}

	adminPool, err := pgxpool.New(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	defer adminPool.Close()

	dbName := fmt.Sprintf("orgctx_upg_%d", time.Now().UnixNano())
	roleName := fmt.Sprintf("orgctx_upg_app_%d", time.Now().UnixNano())
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`CREATE DATABASE %s`, dbName)); err != nil {
		t.Fatalf("create db: %v", err)
	}
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`CREATE ROLE %s LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE`, roleName)); err != nil {
		t.Fatalf("create role: %v", err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		p, err := pgxpool.New(cleanCtx, adminDSN)
		if err != nil {
			return
		}
		defer p.Close()
		_, _ = p.Exec(cleanCtx, fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, dbName))
		_, _ = p.Exec(cleanCtx, fmt.Sprintf(`DROP ROLE IF EXISTS %s`, roleName))
	})

	dbAdminDSN := replacePGDBAndUser(adminDSN, "", dbName)
	dbRuntimeDSN := replacePGDBAndUser(adminDSN, roleName, dbName)

	var hasVector bool
	if err := adminPool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_available_extensions WHERE name = 'vector')`).Scan(&hasVector); err != nil {
		t.Fatalf("check pgvector: %v", err)
	}

	adminStore, err := NewPostgresStore(ctx, dbAdminDSN, 3)
	if err != nil {
		t.Fatalf("open admin store: %v", err)
	}
	defer func() { _ = adminStore.Close() }()

	// Apply 001 + 002 ONLY (pre-003 schema).
	migs, err := DiscoverMigrations(3)
	if err != nil || len(migs) != 3 {
		t.Fatalf("DiscoverMigrations: %v (%d)", err, len(migs))
	}
	sql001 := migs[0].SQL
	if !hasVector {
		sql001 = strings.ReplaceAll(sql001, "CREATE EXTENSION IF NOT EXISTS vector;", "-- pgvector unavailable")
		sql001 = strings.ReplaceAll(sql001, "embedding   vector(3),", "embedding   TEXT,")
		sql001 = strings.ReplaceAll(sql001, "CREATE INDEX IF NOT EXISTS idx_context_chunks_embedding_hnsw\n    ON context_chunks USING hnsw (embedding vector_cosine_ops);", "-- hnsw skipped")
	}
	if _, err := adminStore.pool.Exec(ctx, sql001); err != nil {
		t.Fatalf("apply 001: %v", err)
	}
	if _, err := adminStore.pool.Exec(ctx, `INSERT INTO org_context_migrations (version, name, checksum) VALUES ($1, $2, $3)`, migs[0].Version, migs[0].Name, migs[0].Checksum); err != nil {
		t.Fatalf("record 001: %v", err)
	}
	if _, err := adminStore.pool.Exec(ctx, migs[1].SQL); err != nil {
		t.Fatalf("apply 002: %v", err)
	}
	if _, err := adminStore.pool.Exec(ctx, `INSERT INTO org_context_migrations (version, name, checksum) VALUES ($1, $2, $3)`, migs[1].Version, migs[1].Name, migs[1].Checksum); err != nil {
		t.Fatalf("record 002: %v", err)
	}

	// Seed pre-003 rows (no tenant_id column yet!).
	if _, err := adminStore.pool.Exec(ctx, `
		INSERT INTO context_sources (id, name, source_type, uri, acl_scope, namespace)
		VALUES ('pre003', 'Pre-003 Source', 'git', 'https://git.example/pre003', 'public', 'default');
		INSERT INTO context_documents (id, source_id, external_id, title, uri, content_hash, acl_scope, namespace)
		VALUES ('pre003:README.md', 'pre003', 'README.md', 'Pre-003 Guide', 'https://git.example/pre003#README.md', 'abc', 'public', 'default');
		INSERT INTO context_chunks (id, document_id, source_id, chunk_index, content, token_count, acl_scope, namespace)
		VALUES ('pre003:README.md::chunk-0', 'pre003:README.md', 'pre003', 0, 'Pre-003 upgraded deployment runbook', 5, 'public', 'default');
	`); err != nil {
		t.Fatalf("seed pre-003 rows: %v", err)
	}

	// Execute real 003_multi_tenant.sql via Migrate().
	applied, err := adminStore.Migrate(ctx)
	if err != nil || len(applied) != 1 || applied[0] != "003" {
		t.Fatalf("Migrate(003) = %v, err=%v", applied, err)
	}

	// Grant minimal DML to NOSUPERUSER NOBYPASSRLS role and verify.
	for _, stmt := range []string{
		fmt.Sprintf(`GRANT USAGE ON SCHEMA public TO %s`, roleName),
		fmt.Sprintf(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %s`, roleName),
	} {
		if _, err := adminStore.pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("grant runtime privileges: %v", err)
		}
	}

	rtStore, err := NewPostgresStore(ctx, dbRuntimeDSN, 3)
	if err != nil {
		t.Fatalf("open runtime store: %v", err)
	}
	defer func() { _ = rtStore.Close() }()

	defACL, _ := CallerACLForPublic("", nil)
	defACL, _ = defACL.WithTenant("default")
	tbACL, _ := defACL.WithTenant("tenant-b")

	// Migrated pre-003 rows work under 'default' and are hidden from 'tenant-b'.
	srcDef, err := rtStore.GetSource(ctx, "pre003", defACL)
	if err != nil || srcDef == nil || srcDef.TenantID != "default" || srcDef.Name != "Pre-003 Source" {
		t.Fatalf("GetSource(default, pre003) = %+v, err=%v", srcDef, err)
	}
	hitsDef, err := rtStore.FTSSearch(ctx, "upgraded deployment runbook", defACL, nil, 10)
	if err != nil || len(hitsDef) != 1 || hitsDef[0].Chunk.TenantID != "default" {
		t.Fatalf("FTSSearch(default) = %+v, err=%v", hitsDef, err)
	}
	hitsTBEmpty, err := rtStore.FTSSearch(ctx, "upgraded deployment runbook", tbACL, nil, 10)
	if err != nil || len(hitsTBEmpty) != 0 {
		t.Fatalf("FTSSearch(tenant-b before insert) expected 0 hits, got %+v err=%v", hitsTBEmpty, err)
	}

	// Colliding IDs for 'tenant-b' succeed cleanly under NOSUPERUSER NOBYPASSRLS.
	if err := rtStore.UpsertSource(ctx, ContextSource{
		TenantID: "tenant-b", ID: "pre003", Name: "Tenant B Source", SourceType: "git", ACLScope: ScopePublic, Namespace: "default",
	}); err != nil {
		t.Fatalf("UpsertSource(tenant-b, colliding id): %v", err)
	}
	if err := rtStore.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: "tenant-b", ID: "pre003:README.md", SourceID: "pre003", ExternalID: "README.md", Title: "Tenant B Guide", ACLScope: ScopePublic, Namespace: "default",
	}, []ContextChunk{{
		ID: "pre003:README.md::chunk-0", ChunkIndex: 0, Content: "Tenant B upgraded deployment runbook",
	}}); err != nil {
		t.Fatalf("UpsertDocumentWithChunks(tenant-b, colliding id): %v", err)
	}

	hitsTB, err := rtStore.FTSSearch(ctx, "upgraded deployment runbook", tbACL, nil, 10)
	if err != nil || len(hitsTB) != 1 || hitsTB[0].Chunk.TenantID != "tenant-b" || !strings.Contains(hitsTB[0].Chunk.Content, "Tenant B") {
		t.Fatalf("FTSSearch(tenant-b) = %+v, err=%v", hitsTB, err)
	}
	// Updating migrated 'default' row via ON CONFLICT(tenant_id, id) works cleanly too.
	if err := rtStore.UpsertSource(ctx, ContextSource{
		TenantID: "default", ID: "pre003", Name: "Pre-003 Source Updated", SourceType: "git", ACLScope: ScopePublic, Namespace: "default",
	}); err != nil {
		t.Fatalf("UpsertSource(default update): %v", err)
	}
	srcDefAfter, err := rtStore.GetSource(ctx, "pre003", defACL)
	if err != nil || srcDefAfter == nil || srcDefAfter.Name != "Pre-003 Source Updated" {
		t.Fatalf("GetSource(default updated) = %+v, err=%v", srcDefAfter, err)
	}
}

func TestOpenStoreSchemes(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(ctx, "sqlite://:memory:", "", 3)
	if err != nil {
		t.Fatalf("OpenStore(sqlite://:memory:): %v", err)
	}
	_ = st.Close()

	fileDSN := "sqlite://" + filepath.Join(t.TempDir(), "url.sqlite")
	st2, err := OpenStore(ctx, fileDSN, "", 3)
	if err != nil {
		t.Fatalf("OpenStore(sqlite file): %v", err)
	}
	_ = st2.Close()

	if _, err := OpenStore(ctx, "mysql://root@localhost/db", "", 3); err == nil {
		t.Fatal("expected unsupported scheme rejected")
	}
}

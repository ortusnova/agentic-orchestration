package orgctx

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type fakeEmbedder struct {
	dim    int
	model  string
	err    error
	calls  int
	vector func(string) []float64
}

func (f *fakeEmbedder) ModelAlias() string {
	if f.model == "" {
		return "embed"
	}
	return f.model
}

func (f *fakeEmbedder) ExpectedDim() int { return f.dim }

func (f *fakeEmbedder) Embed(_ context.Context, texts []string) ([][]float64, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	out := make([][]float64, len(texts))
	for i, txt := range texts {
		if f.vector != nil {
			out[i] = f.vector(txt)
		} else {
			out[i] = []float64{1, 0, 0}
		}
	}
	return out, nil
}

func TestSQLiteHybridSearchAndACLIsolation(t *testing.T) {
	ctx := context.Background()
	store, err := NewSQLiteStore(ctx, ":memory:", 3)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	applied, err := store.Migrate(ctx)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(applied) != 3 {
		t.Fatalf("expected 3 migrations applied, got %v", applied)
	}

	const testTenant = "tenant-search"
	// Seed public, workstream, operator-private, and space-scoped docs.
	sources := []ContextSource{
		{TenantID: testTenant, ID: "pub", Name: "Public Docs", SourceType: "git", URI: "https://git.example/pub", ACLScope: "public", Namespace: "default"},
		{TenantID: testTenant, ID: "ws1", Name: "WS1", SourceType: "git", URI: "https://git.example/ws1", ACLScope: "workstream:ws-1", Namespace: "default"},
		{TenantID: testTenant, ID: "priv", Name: "Ops", SourceType: "git", URI: "https://git.example/ops", ACLScope: "operator-private", Namespace: "default"},
		{TenantID: testTenant, ID: "space:team-a", Name: "Team A", SourceType: "webdav", URI: "files://team-a", ACLScope: "space:team-a", Namespace: "files", SpaceID: "team-a", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}},
	}
	for _, s := range sources {
		if err := store.UpsertSource(ctx, s); err != nil {
			t.Fatalf("UpsertSource(%s): %v", s.ID, err)
		}
	}

	docs := []struct {
		doc ContextDocument
		ch  ContextChunk
	}{
		{
			doc: ContextDocument{TenantID: testTenant, ID: "pub:README.md", SourceID: "pub", ExternalID: "README.md", Title: "Public Guide", ACLScope: "public", Namespace: "default"},
			ch:  ContextChunk{ID: "pub:README.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment runbook for platform services", Embedding: []float64{1, 0, 0}},
		},
		{
			doc: ContextDocument{TenantID: testTenant, ID: "ws1:plan.md", SourceID: "ws1", ExternalID: "plan.md", Title: "WS1 Plan", ACLScope: "workstream:ws-1", Namespace: "default"},
			ch:  ContextChunk{ID: "ws1:plan.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment secret plan for ws1", Embedding: []float64{0.9, 0.1, 0}},
		},
		{
			doc: ContextDocument{TenantID: testTenant, ID: "priv:ops.md", SourceID: "priv", ExternalID: "ops.md", Title: "Ops Secret", ACLScope: "operator-private", Namespace: "default"},
			ch:  ContextChunk{ID: "priv:ops.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment operator private key rotation", Embedding: []float64{0.95, 0.05, 0}},
		},
		{
			doc: ContextDocument{TenantID: testTenant, ID: "space:team-a::notes.md", SourceID: "space:team-a", ExternalID: "notes.md", Title: "Team A Notes", ACLScope: "space:team-a", Namespace: "files", SpaceID: "team-a", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}},
			ch:  ContextChunk{ID: "space:team-a::notes.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment notes for Team A space", Embedding: []float64{0.85, 0.15, 0}},
		},
	}
	for _, d := range docs {
		if err := store.UpsertDocumentWithChunks(ctx, d.doc, []ContextChunk{d.ch}); err != nil {
			t.Fatalf("UpsertDocumentWithChunks(%s): %v", d.doc.ID, err)
		}
	}

	emb := &fakeEmbedder{dim: 3}

	// Worker on ws-2 with no space identity sees ONLY public.
	ws2ACL, _ := CallerACLForWorkstream("ws-2", true, "", nil)
	ws2ACL, _ = ws2ACL.WithTenant(testTenant)
	hits, err := HybridSearch(ctx, store, emb, "Kubernetes deployment", ws2ACL, nil, 10, SearchOptions{}, nil)
	if err != nil {
		t.Fatalf("HybridSearch(ws2): %v", err)
	}
	if len(hits) != 1 || hits[0].Chunk.DocumentID != "pub:README.md" {
		t.Fatalf("ws2 expected only pub:README.md, got %+v", hits)
	}
	if hits[0].VectorScore == nil || hits[0].FTSScore == nil || hits[0].RRFScore <= 0 {
		t.Fatalf("expected both vector and FTS scores in RRF hit: %+v", hits[0])
	}

	// User alice sees public + space:team-a, NOT ws1 or operator-private.
	aliceACL, _ := CallerACLForUser("alice", nil, true)
	aliceACL, _ = aliceACL.WithTenant(testTenant)
	aliceHits, err := HybridSearch(ctx, store, emb, "Kubernetes deployment", aliceACL, nil, 10, SearchOptions{}, nil)
	if err != nil {
		t.Fatalf("HybridSearch(alice): %v", err)
	}
	if len(aliceHits) != 2 {
		t.Fatalf("alice expected 2 hits (public + space:team-a), got %d", len(aliceHits))
	}

	// Revoking alice via SyncSpaceACL immediately hides space:team-a from alice.
	if err := store.SyncSpaceACL(ctx, testTenant, "team-a", "user:bob", []string{"finance"}); err != nil {
		t.Fatalf("SyncSpaceACL: %v", err)
	}
	aliceAfter, err := HybridSearch(ctx, store, emb, "Kubernetes deployment", aliceACL, nil, 10, SearchOptions{}, nil)
	if err != nil {
		t.Fatalf("HybridSearch(alice after revoke): %v", err)
	}
	if len(aliceAfter) != 1 || aliceAfter[0].Chunk.DocumentID != "pub:README.md" {
		t.Fatalf("alice expected only public after ACL revoke, got %+v", aliceAfter)
	}

	// FTS fallback when embedder fails.
	failingEmb := &fakeEmbedder{dim: 3, err: &EmbeddingError{Message: "egress down"}}
	ftsHits, err := HybridSearch(ctx, store, failingEmb, "Kubernetes deployment", ws2ACL, nil, 10, SearchOptions{}, nil)
	if err != nil || len(ftsHits) != 1 || ftsHits[0].VectorScore != nil || ftsHits[0].FTSScore == nil {
		t.Fatalf("expected FTS-only fallback hit, got hits=%+v err=%v", ftsHits, err)
	}

	// Migration SQL dimension substitution check.
	migs, err := DiscoverMigrations(1024)
	if err != nil || len(migs) != 3 {
		t.Fatalf("DiscoverMigrations(1024): %v (%d)", err, len(migs))
	}
	if !strings.Contains(migs[0].SQL, "vector(1024)") || strings.Contains(migs[0].SQL, "vector(1536)") {
		t.Fatalf("expected vector(1024) substitution in 001_init.sql")
	}
}

func TestOpenAndMigrateWithRetry(t *testing.T) {
	t.Parallel()

	if isRetryableStartupDBError(nil) || isRetryableStartupDBError(context.Canceled) {
		t.Fatal("nil and context.Canceled must not be retryable")
	}
	if isRetryableStartupDBError(errors.New("invalid migration checksum")) {
		t.Fatal("checksum mismatch must not be retryable")
	}
	for _, msg := range []string{
		`ping postgres: FATAL: database "org_context" does not exist (SQLSTATE 3D000)`,
		`ping postgres: FATAL: password authentication failed for user "org_context"`,
		`type "vector" does not exist (SQLSTATE 42704)`,
	} {
		if !isRetryableStartupDBError(errors.New(msg)) {
			t.Fatalf("expected %q to be retryable", msg)
		}
	}

	calls := 0
	st, err := openAndMigrateWithRetry(context.Background(), 200*time.Millisecond, 5*time.Millisecond, func(callCtx context.Context) (ContextStore, error) {
		calls++
		if calls < 3 {
			return nil, &StoreError{Message: "ping postgres", Err: errors.New(`FATAL: database "org_context" does not exist`)}
		}
		return NewSQLiteStore(callCtx, ":memory:", 3)
	})
	if err != nil || st == nil || calls != 3 {
		t.Fatalf("expected retry success on call 3, calls=%d err=%v", calls, err)
	}
	_ = st.Close()

	nonRetryCalls := 0
	if _, err := openAndMigrateWithRetry(context.Background(), 200*time.Millisecond, 5*time.Millisecond, func(context.Context) (ContextStore, error) {
		nonRetryCalls++
		return nil, errors.New("checksum mismatch")
	}); err == nil || nonRetryCalls != 1 {
		t.Fatalf("expected fail-fast on non-retryable error, calls=%d err=%v", nonRetryCalls, err)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	if _, err := openAndMigrateWithRetry(cancelCtx, time.Second, 50*time.Millisecond, func(context.Context) (ContextStore, error) {
		return nil, errors.New("connection refused")
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	timeoutCalls := 0
	if _, err := openAndMigrateWithRetry(context.Background(), 25*time.Millisecond, 10*time.Millisecond, func(context.Context) (ContextStore, error) {
		timeoutCalls++
		return nil, errors.New(`FATAL: role "org_context" does not exist`)
	}); err == nil || timeoutCalls < 2 {
		t.Fatalf("expected timeout error after retries, calls=%d err=%v", timeoutCalls, err)
	}

	// OpenAndMigrateStore works end-to-end with SQLite and applies migrations.
	liveStore, err := OpenAndMigrateStore(context.Background(), "", ":memory:", 3, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("OpenAndMigrateStore sqlite: %v", err)
	}
	defer func() { _ = liveStore.Close() }()
	applied, err := liveStore.AppliedMigrations(context.Background())
	if err != nil || len(applied) != 3 {
		t.Fatalf("expected 3 applied migrations, got %v err=%v", applied, err)
	}
}

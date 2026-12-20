package orgctx

import (
	"context"
	"strings"
	"testing"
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
	store, err := NewSQLiteStore(":memory:", 3)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	applied, err := store.Migrate(ctx)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(applied) != 2 {
		t.Fatalf("expected 2 migrations applied, got %v", applied)
	}

	// Seed public, workstream, operator-private, and space-scoped docs.
	sources := []ContextSource{
		{ID: "pub", Name: "Public Docs", SourceType: "git", URI: "https://git.example/pub", ACLScope: "public", Namespace: "default"},
		{ID: "ws1", Name: "WS1", SourceType: "git", URI: "https://git.example/ws1", ACLScope: "workstream:ws-1", Namespace: "default"},
		{ID: "priv", Name: "Ops", SourceType: "git", URI: "https://git.example/ops", ACLScope: "operator-private", Namespace: "default"},
		{ID: "space:team-a", Name: "Team A", SourceType: "webdav", URI: "files://team-a", ACLScope: "space:team-a", Namespace: "files", SpaceID: "team-a", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}},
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
			doc: ContextDocument{ID: "pub:README.md", SourceID: "pub", ExternalID: "README.md", Title: "Public Guide", ACLScope: "public", Namespace: "default"},
			ch:  ContextChunk{ID: "pub:README.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment runbook for platform services", Embedding: []float64{1, 0, 0}},
		},
		{
			doc: ContextDocument{ID: "ws1:plan.md", SourceID: "ws1", ExternalID: "plan.md", Title: "WS1 Plan", ACLScope: "workstream:ws-1", Namespace: "default"},
			ch:  ContextChunk{ID: "ws1:plan.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment secret plan for ws1", Embedding: []float64{0.9, 0.1, 0}},
		},
		{
			doc: ContextDocument{ID: "priv:ops.md", SourceID: "priv", ExternalID: "ops.md", Title: "Ops Secret", ACLScope: "operator-private", Namespace: "default"},
			ch:  ContextChunk{ID: "priv:ops.md::chunk-0", ChunkIndex: 0, Content: "Kubernetes deployment operator private key rotation", Embedding: []float64{0.95, 0.05, 0}},
		},
		{
			doc: ContextDocument{ID: "space:team-a::notes.md", SourceID: "space:team-a", ExternalID: "notes.md", Title: "Team A Notes", ACLScope: "space:team-a", Namespace: "files", SpaceID: "team-a", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}},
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
	aliceHits, err := HybridSearch(ctx, store, emb, "Kubernetes deployment", aliceACL, nil, 10, SearchOptions{}, nil)
	if err != nil {
		t.Fatalf("HybridSearch(alice): %v", err)
	}
	if len(aliceHits) != 2 {
		t.Fatalf("alice expected 2 hits (public + space:team-a), got %d", len(aliceHits))
	}

	// Revoking alice via SyncSpaceACL immediately hides space:team-a from alice.
	if err := store.SyncSpaceACL(ctx, "team-a", "user:bob", []string{"finance"}); err != nil {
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
	if err != nil || len(migs) != 2 {
		t.Fatalf("DiscoverMigrations(1024): %v (%d)", err, len(migs))
	}
	if !strings.Contains(migs[0].SQL, "vector(1024)") || strings.Contains(migs[0].SQL, "vector(1536)") {
		t.Fatalf("expected vector(1024) substitution in 001_init.sql")
	}
}

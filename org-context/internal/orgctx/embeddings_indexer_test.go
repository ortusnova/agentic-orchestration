package orgctx

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEmbeddingsGuardrailsAndClient(t *testing.T) {
	if err := AssertNoUpstreamProviderKeys(map[string]string{"OPENAI_API_KEY": "sk-123456"}); err == nil {
		t.Fatalf("expected OPENAI_API_KEY to be rejected")
	}
	if err := AssertNoUpstreamProviderKeys(map[string]string{"ORG_CONTEXT_EGRESS_TOKEN": "ctrl-tok"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, err := ResolveEmbeddingsURL("http://ao-egress:7691/v1/llm")
	if err != nil || got != "http://ao-egress:7691/v1/llm/embeddings" {
		t.Fatalf("ResolveEmbeddingsURL = %q, %v", got, err)
	}
	if _, err := ResolveEmbeddingsURL("http://user:pass@ao-egress:7691"); err == nil {
		t.Fatalf("expected embedded userinfo rejected")
	}
	if _, err := NewEgressEmbeddingClient(EmbeddingConfig{EgressURL: "http://ao-egress:7691", ModelAlias: "embed", Token: "sk-proj-secret"}); err == nil {
		t.Fatalf("expected direct provider token prefix rejected")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/llm/embeddings" || r.Header.Get("Authorization") != "Bearer ctrl-tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req struct {
			Model      string   `json:"model"`
			Input      []string `json:"input"`
			Dimensions int      `json:"dimensions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		data := make([]map[string]any, len(req.Input))
		for i := range req.Input {
			data[i] = map[string]any{"index": i, "embedding": []float64{0.5, 0.5, 0.0}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()

	client, err := NewEgressEmbeddingClient(EmbeddingConfig{
		EgressURL:  srv.URL + "/v1/llm",
		ModelAlias: "embed",
		Dimensions: 3,
		Token:      "ctrl-tok",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewEgressEmbeddingClient: %v", err)
	}
	vecs, err := client.Embed(context.Background(), []string{"hello", "world"})
	if err != nil || len(vecs) != 2 || len(vecs[0]) != 3 {
		t.Fatalf("Embed = %v, %v", vecs, err)
	}
}

func TestGitIndexerDefaultExcludesAndSHAReuse(t *testing.T) {
	// Verify default excludes filter out tests, CRDs, lockfiles, and archives (#376).
	for _, excluded := range []string{
		"pkg/foo_test.go", "tests/test_a.py", "catalog/crds.yaml",
		"clusters/gotk-components.yaml", "go.sum", "docs/archive/old.md", "web/bundle.min.js",
	} {
		if ShouldIncludePath(excluded, DefaultIncludeGlobs, DefaultExcludeGlobs) {
			t.Fatalf("expected %q excluded by default globs", excluded)
		}
	}
	for _, included := range []string{"README.md", "docs/architecture.md", "cmd/app/main.go"} {
		if !ShouldIncludePath(included, DefaultIncludeGlobs, DefaultExcludeGlobs) {
			t.Fatalf("expected %q included by default globs", included)
		}
	}

	// Build a real temporary Git repository.
	tmp := t.TempDir()
	originDir := filepath.Join(tmp, "origin")
	if err := os.MkdirAll(filepath.Join(originDir, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}
	runGit(originDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(originDir, "README.md"), []byte("# Sample App\n\nThis is the sample application README.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(originDir, "foo_test.go"), []byte("package foo\n// ignored test file\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(originDir, "add", ".")
	runGit(originDir, "commit", "-m", "init")

	ctx := context.Background()
	store, err := NewSQLiteStore(":memory:", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	_, _ = store.Migrate(ctx)

	emb := &fakeEmbedder{dim: 3}
	idx := NewGitContextIndexer(store, emb, filepath.Join(tmp, "workdir"), nil, nil, nil)
	src := GitSourceConfig{ID: "sample", RepoURL: originDir, Branch: "main", ACLScope: "public"}

	rep1, err := idx.IndexSource(ctx, src)
	if err != nil {
		t.Fatalf("IndexSource #1: %v", err)
	}
	if rep1.DocsIndexed != 1 || rep1.FilesScanned != 1 || rep1.EmbeddingsCalled != 1 {
		t.Fatalf("unexpected first index report: %+v", rep1)
	}

	// Second pass with no changes skips doc and makes zero embedding calls.
	rep2, err := idx.IndexSource(ctx, src)
	if err != nil {
		t.Fatalf("IndexSource #2: %v", err)
	}
	if rep2.DocsSkipped != 1 || rep2.EmbeddingsCalled != 0 {
		t.Fatalf("expected skip on unchanged repo: %+v", rep2)
	}

	// Shallow-clone check via file:// URL so git enforces --depth 1 on both
	// initial clone and subsequent fetch passes (prevents large-history repos
	// from overflowing emptyDir scratch volumes).
	shallowOrigin := filepath.Join(tmp, "shallow-origin")
	if err := os.MkdirAll(shallowOrigin, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(shallowOrigin, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(shallowOrigin, "README.md"), []byte("# v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(shallowOrigin, "add", ".")
	runGit(shallowOrigin, "commit", "-m", "c1")
	if err := os.WriteFile(filepath.Join(shallowOrigin, "README.md"), []byte("# v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(shallowOrigin, "add", ".")
	runGit(shallowOrigin, "commit", "-m", "c2")

	shallowSrc := GitSourceConfig{
		ID:       "shallow-sample",
		RepoURL:  "file://" + shallowOrigin,
		Branch:   "main",
		ACLScope: "public",
	}
	if _, err := idx.IndexSource(ctx, shallowSrc); err != nil {
		t.Fatalf("shallow IndexSource #1: %v", err)
	}
	clonedDir := filepath.Join(tmp, "workdir", "shallow-sample")
	countOut, err := exec.Command("git", "-C", clonedDir, "rev-list", "--count", "HEAD").CombinedOutput()
	if err != nil {
		t.Fatalf("rev-list #1: %v (%s)", err, countOut)
	}
	if got := strings.TrimSpace(string(countOut)); got != "1" {
		t.Fatalf("expected shallow clone depth 1, got %s commits", got)
	}

	// Add a third commit and verify the fetch pass stays shallow and indexes v3.
	if err := os.WriteFile(filepath.Join(shallowOrigin, "README.md"), []byte("# v3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(shallowOrigin, "add", ".")
	runGit(shallowOrigin, "commit", "-m", "c3")
	rep3, err := idx.IndexSource(ctx, shallowSrc)
	if err != nil {
		t.Fatalf("shallow IndexSource #2: %v", err)
	}
	if rep3.DocsIndexed != 1 {
		t.Fatalf("expected updated README re-indexed on v3, got %+v", rep3)
	}
	countOut2, err := exec.Command("git", "-C", clonedDir, "rev-list", "--count", "HEAD").CombinedOutput()
	if err != nil {
		t.Fatalf("rev-list #2: %v (%s)", err, countOut2)
	}
	if got := strings.TrimSpace(string(countOut2)); got != "1" {
		t.Fatalf("expected shallow fetch depth 1, got %s commits", got)
	}
}

func TestWebDAVIndexerWalkSyncAndPruning(t *testing.T) {
	var deleted bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "PROPFIND" && strings.TrimRight(r.URL.Path, "/") == "/dav/team":
			w.WriteHeader(http.StatusMultiStatus)
			if deleted {
				_, _ = w.Write([]byte(`<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/team/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat></d:response></d:multistatus>`))
				return
			}
			_, _ = w.Write([]byte(`<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">
				<d:response><d:href>/dav/team/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat></d:response>
				<d:response><d:href>/dav/team/notes.md</d:href><d:propstat><d:prop><d:getetag>"v1"</d:getetag><d:getcontentlength>32</d:getcontentlength></d:prop></d:propstat></d:response>
				<d:response><d:href>/dav/other/escape.md</d:href><d:propstat><d:prop><d:getetag>"v1"</d:getetag></d:prop></d:propstat></d:response>
			</d:multistatus>`))
		case r.Method == http.MethodGet && r.URL.Path == "/dav/team/notes.md":
			_, _ = w.Write([]byte("# Team Notes\n\nWebDAV indexed doc."))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	store, _ := NewSQLiteStore(":memory:", 3)
	defer func() { _ = store.Close() }()
	_, _ = store.Migrate(ctx)

	idx := NewWebDAVSpaceIndexer(store, &fakeEmbedder{dim: 3}, nil, nil, srv.Client(), nil)
	sp := WebDAVSpaceConfig{
		SpaceID:        "team",
		WebDAVURL:      srv.URL + "/dav/team",
		OwnerPrincipal: "alice",
		AllowedGroups:  []string{"eng"},
	}

	rep1, err := idx.IndexSpace(ctx, sp)
	if err != nil || rep1.DocsIndexed != 1 {
		t.Fatalf("IndexSpace #1 = %+v, %v", rep1, err)
	}
	// Second pass hits ETag fast-skip.
	rep2, err := idx.IndexSpace(ctx, sp)
	if err != nil || rep2.DocsSkipped != 1 {
		t.Fatalf("IndexSpace #2 expected ETag skip: %+v, %v", rep2, err)
	}
	// Third pass prunes deleted doc.
	deleted = true
	rep3, err := idx.IndexSpace(ctx, sp)
	if err != nil || rep3.DocsDeleted != 1 {
		t.Fatalf("IndexSpace #3 expected delete: %+v, %v", rep3, err)
	}
}

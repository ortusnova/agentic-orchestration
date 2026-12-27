package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type spyContextStore struct {
	ContextStore
	getSourceCalls   int
	listSourcesCalls int
}

func (s *spyContextStore) GetSource(ctx context.Context, sourceID string, acl CallerACL) (*ContextSource, error) {
	s.getSourceCalls++
	return s.ContextStore.GetSource(ctx, sourceID, acl)
}

func (s *spyContextStore) ListSources(ctx context.Context, acl CallerACL, sourceType string, limit int) ([]ContextSource, int, error) {
	s.listSourcesCalls++
	return s.ContextStore.ListSources(ctx, acl, sourceType, limit)
}

func TestMCPServerExtendedProtocolACLNarrowingAndGetSource(t *testing.T) {
	ctx := context.Background()
	baseStore, err := NewSQLiteStore(ctx, ":memory:", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = baseStore.Close() }()
	_, _ = baseStore.Migrate(ctx)

	const testTenant = "tenant-ext"
	_ = baseStore.UpsertSource(ctx, ContextSource{TenantID: testTenant, ID: "docs", Name: "Engineering Docs", SourceType: "git", ACLScope: ScopePublic, Namespace: "eng"})
	_ = baseStore.UpsertSource(ctx, ContextSource{TenantID: testTenant, ID: "space:team-a", Name: "Team A Files", SourceType: "webdav", ACLScope: "space:team-a", Namespace: "files", SpaceID: "team-a", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"}})
	_ = baseStore.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: testTenant, ID: "docs:arch/design.md", SourceID: "docs", ExternalID: "arch/design.md", Title: "Design Doc", ACLScope: ScopePublic, Namespace: "eng",
	}, []ContextChunk{{
		ID: "docs:arch/design.md::chunk-0", ChunkIndex: 0, Content: "Microservice boundary architecture design", Embedding: []float64{1, 0, 0},
	}})
	_ = baseStore.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: testTenant, ID: "space:team-a::plan.md", SourceID: "space:team-a", ExternalID: "plan.md", Title: "Team A Plan", ACLScope: "space:team-a", Namespace: "files", SpaceID: "team-a", OwnerPrincipal: "user:alice", AllowedGroups: []string{"eng"},
	}, []ContextChunk{{
		ID: "space:team-a::plan.md::chunk-0", ChunkIndex: 0, Content: "Team A architecture plan", Embedding: []float64{0.9, 0.1, 0},
	}})

	spy := &spyContextStore{ContextStore: baseStore}
	auth := NewAuthenticator(AuthConfig{
		OperatorTokens:      []secret.Secret{secret.New(testTenant + ":op-tok")},
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"operators"},
		OperatorProxySecret: secret.New("proxy-sec"),
	})
	srv := NewMCPServer(ServerConfig{
		Store:            spy,
		Embedder:         &fakeEmbedder{dim: 3},
		Authenticator:    auth,
		MaxRequestBytes:  512,
		MaxResponseBytes: 4096,
	})
	h := srv.Handler()

	// Healthz/Readyz HEAD and unknown route 404.
	for _, tc := range []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodHead, "/healthz", http.StatusOK},
		{http.MethodHead, "/readyz", http.StatusOK},
		{http.MethodGet, "/unknown", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, http.NoBody))
		if rec.Code != tc.want {
			t.Fatalf("%s %s = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}

	// Nil-store readyz returns 503.
	nilSrv := NewMCPServer(ServerConfig{Authenticator: auth})
	rec503 := httptest.NewRecorder()
	nilSrv.Handler().ServeHTTP(rec503, httptest.NewRequest(http.MethodGet, "/readyz", http.NoBody))
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil store /readyz = %d, want 503", rec503.Code)
	}

	opHdrs := map[string]string{"Authorization": "Bearer op-tok"}
	sendRaw := func(method string, headers map[string]string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/mcp/org-context", bytes.NewReader(body))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// HTTP verb enforcement: PUT/PATCH -> 403, GET -> 405.
	for _, m := range []string{http.MethodPut, http.MethodPatch} {
		if rec := sendRaw(m, opHdrs, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("%s = %d, want 403", m, rec.Code)
		}
	}
	if rec := sendRaw(http.MethodGet, opHdrs, nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /mcp/org-context = %d, want 405", rec.Code)
	}

	// Oversized request -> 413.
	if rec := sendRaw(http.MethodPost, opHdrs, bytes.Repeat([]byte("a"), 600)); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized request = %d, want 413", rec.Code)
	}

	// Malformed/edge JSON-RPC payloads.
	for name, payload := range map[string][]byte{
		"invalid_utf8":    {0xff, 0xfe},
		"empty":           []byte("   "),
		"batch":           []byte(`[{"jsonrpc":"2.0","id":1,"method":"ping"}]`),
		"malformed_json":  []byte(`{bad`),
		"bad_id_type":     []byte(`{"jsonrpc":"2.0","id":[1],"method":"ping"}`),
		"bad_rpc_version": []byte(`{"jsonrpc":"1.0","id":1,"method":"ping"}`),
		"unknown_method":  []byte(`{"jsonrpc":"2.0","id":1,"method":"resources/list"}`),
		"bad_params_type": []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":"not-obj"}`),
		"missing_tool":    []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}`),
		"unknown_tool":    []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope"}}`),
	} {
		rec := sendRaw(http.MethodPost, opHdrs, payload)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"error"`) {
			t.Fatalf("%s: expected JSON-RPC error, got %d %s", name, rec.Code, rec.Body.String())
		}
	}

	// Notifications return 202 Accepted.
	for _, body := range []string{
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled"}`,
		`{"jsonrpc":"2.0","method":"ping"}`,
		`{"jsonrpc":"2.0","method":"tools/list"}`,
		`{"jsonrpc":"2.0","method":"initialize"}`,
		`{"jsonrpc":"2.0","method":"unknown/notif"}`,
		`{"jsonrpc":"2.0","method":"tools/call","params":{"name":"list_context_sources","arguments":{}}}`,
	} {
		rec := sendRaw(http.MethodPost, opHdrs, []byte(body))
		if rec.Code != http.StatusAccepted {
			t.Fatalf("notification %s = %d, want 202", body, rec.Code)
		}
	}

	// ping & tools/list with id return 200.
	if rec := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":"p1","method":"ping"}`)); rec.Code != http.StatusOK {
		t.Fatalf("ping = %d", rec.Code)
	}
	if rec := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":"t1","method":"tools/list"}`)); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "get_context_doc") {
		t.Fatalf("tools/list = %d %s", rec.Code, rec.Body.String())
	}

	// get_context_doc by (source_id, path) MUST call GetSource and NOT ListSources!
	spy.getSourceCalls = 0
	spy.listSourcesCalls = 0
	byPathReq := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"get_context_doc","arguments":{"source_id":"docs","path":"arch/design.md","namespace":"eng"}}}`
	recDoc := sendRaw(http.MethodPost, opHdrs, []byte(byPathReq))
	if recDoc.Code != http.StatusOK || !strings.Contains(recDoc.Body.String(), "Engineering Docs") || !strings.Contains(recDoc.Body.String(), "Design Doc") {
		t.Fatalf("get_context_doc by (source_id, path) failed: %d %s", recDoc.Code, recDoc.Body.String())
	}
	if spy.getSourceCalls != 1 || spy.listSourcesCalls != 0 {
		t.Fatalf("get_context_doc must use GetSource once and never ListSources: getSource=%d listSources=%d", spy.getSourceCalls, spy.listSourcesCalls)
	}

	// get_context_doc missing args -> JSON-RPC -32602; nonexistent doc -> 404.
	if rec := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"get_context_doc","arguments":{}}}`)); !strings.Contains(rec.Body.String(), "-32602") {
		t.Fatalf("expected -32602 for missing doc_id/path: %s", rec.Body.String())
	}
	if rec := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"get_context_doc","arguments":{"document_id":"docs:missing.md"}}}`)); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing doc, got %d %s", rec.Code, rec.Body.String())
	}

	// ACL narrowing via verified user proxy (alice has space:team-a).
	aliceHdrs := map[string]string{
		DefaultProxySecretHeader:    "proxy-sec",
		DefaultOperatorUserHeader:   "alice",
		DefaultOperatorGroupsHeader: "eng",
		DefaultTenantHeader:         testTenant,
	}
	// Narrowing to space_id=team-a returns Team A Plan.
	recSpace := sendRaw(http.MethodPost, aliceHdrs, []byte(`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"architecture","space_id":"team-a"}}}`))
	if recSpace.Code != http.StatusOK || !strings.Contains(recSpace.Body.String(), "Team A Plan") || strings.Contains(recSpace.Body.String(), "Design Doc") {
		t.Fatalf("space_id narrowing failed: %d %s", recSpace.Code, recSpace.Body.String())
	}
	// Narrowing to acl_scope=public strips space identity so space:team-a is excluded.
	recPubOnly := sendRaw(http.MethodPost, aliceHdrs, []byte(`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"architecture","acl_scope":"public"}}}`))
	if recPubOnly.Code != http.StatusOK || !strings.Contains(recPubOnly.Body.String(), "Design Doc") || strings.Contains(recPubOnly.Body.String(), "Team A Plan") {
		t.Fatalf("acl_scope=public narrowing failed: %d %s", recPubOnly.Code, recPubOnly.Body.String())
	}
	// Conflicting acl_scope + workstream_id -> badArgsError.
	recConflict := sendRaw(http.MethodPost, aliceHdrs, []byte(`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"x","acl_scope":"public","workstream_id":"ws-1"}}}`))
	if !strings.Contains(recConflict.Body.String(), "-32602") {
		t.Fatalf("expected -32602 for conflicting scope+workstream: %s", recConflict.Body.String())
	}
	// Operator token has no space identity -> space_id rejected with 403.
	recNoSpaceID := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"x","space_id":"team-a"}}}`))
	if recNoSpaceID.Code != http.StatusForbidden {
		t.Fatalf("operator without space identity requesting space_id = %d, want 403", recNoSpaceID.Code)
	}
	// search_org_context with source_ids slice, clamped limit, and scope=space:team-a.
	recFiltered := sendRaw(http.MethodPost, aliceHdrs, []byte(`{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"architecture","source_ids":["space:team-a"],"acl_scope":"space:team-a","limit":999}}}`))
	if recFiltered.Code != http.StatusOK || !strings.Contains(recFiltered.Body.String(), "Team A Plan") {
		t.Fatalf("filtered space search = %d %s", recFiltered.Code, recFiltered.Body.String())
	}
	// Conflicting acl_scope=space:team-a + space_id=other -> -32602.
	recConfSpace := sendRaw(http.MethodPost, aliceHdrs, []byte(`{"jsonrpc":"2.0","id":18,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"x","acl_scope":"space:team-a","space_id":"other"}}}`))
	if !strings.Contains(recConfSpace.Body.String(), "-32602") {
		t.Fatalf("expected -32602 for conflicting space args: %s", recConfSpace.Body.String())
	}
	// Empty query -> -32602.
	recEmptyQ := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":19,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"   "}}}`))
	if !strings.Contains(recEmptyQ.Body.String(), "-32602") {
		t.Fatalf("expected -32602 for empty query: %s", recEmptyQ.Body.String())
	}
	// List sources with source_type and clamped limit.
	recList := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"list_context_sources","arguments":{"source_type":"git","limit":0}}}`))
	if recList.Code != http.StatusOK || !strings.Contains(recList.Body.String(), "Engineering Docs") {
		t.Fatalf("list_context_sources = %d %s", recList.Code, recList.Body.String())
	}

	// Regression: toolGetDoc resolves source_name via GetSource even when >200 sources
	// exist in the store (would have been missed by ListSources(..., 200)), AND falls
	// back safely to doc.SourceID when the parent source is outside caller ACL.
	for i := range 210 {
		sid := fmt.Sprintf("src-%03d", i)
		if err := baseStore.UpsertSource(ctx, ContextSource{
			TenantID: testTenant, ID: sid, Name: fmt.Sprintf("Source Name %03d", i), SourceType: "git", ACLScope: ScopePublic, Namespace: "default",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := baseStore.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: testTenant, ID: "src-205:guide.md", SourceID: "src-205", ExternalID: "guide.md", Title: "Guide 205", ACLScope: ScopePublic, Namespace: "default",
	}, []ContextChunk{{
		ID: "src-205:guide.md::chunk-0", ChunkIndex: 0, Content: "Guide beyond 200 sources",
	}}); err != nil {
		t.Fatal(err)
	}
	spy.getSourceCalls = 0
	spy.listSourcesCalls = 0
	rec205 := sendRaw(http.MethodPost, opHdrs, []byte(`{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"get_context_doc","arguments":{"doc_id":"src-205:guide.md"}}}`))
	if rec205.Code != http.StatusOK || !strings.Contains(rec205.Body.String(), "Source Name 205") {
		t.Fatalf("get_context_doc beyond 200 sources failed: %d %s", rec205.Code, rec205.Body.String())
	}
	if spy.getSourceCalls != 1 || spy.listSourcesCalls != 0 {
		t.Fatalf("expected GetSource=1 ListSources=0 beyond 200 sources, got %d/%d", spy.getSourceCalls, spy.listSourcesCalls)
	}

	// Parent source is operator-private while path-ACL-overridden doc is public:
	// non-operator user_proxy still retrieves the public doc and source_name safely
	// falls back to doc.SourceID without leaking the private source's name.
	if err := baseStore.UpsertSource(ctx, ContextSource{
		TenantID: testTenant, ID: "priv-parent", Name: "Secret Internal Source Name", SourceType: "git", ACLScope: ScopeOperatorPrivate, Namespace: "default",
	}); err != nil {
		t.Fatal(err)
	}
	if err := baseStore.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: testTenant, ID: "priv-parent:public-doc.md", SourceID: "priv-parent", ExternalID: "public-doc.md", Title: "Public Subdoc", ACLScope: ScopePublic, Namespace: "default",
	}, []ContextChunk{{
		ID: "priv-parent:public-doc.md::chunk-0", ChunkIndex: 0, Content: "Publicly readable excerpt",
	}}); err != nil {
		t.Fatal(err)
	}
	recFallback := sendRaw(http.MethodPost, aliceHdrs, []byte(`{"jsonrpc":"2.0","id":22,"method":"tools/call","params":{"name":"get_context_doc","arguments":{"doc_id":"priv-parent:public-doc.md"}}}`))
	bodyFallback := recFallback.Body.String()
	if recFallback.Code != http.StatusOK || !strings.Contains(bodyFallback, `\"source_name\":\"priv-parent\"`) || strings.Contains(bodyFallback, "Secret Internal Source Name") {
		t.Fatalf("expected safe source_name fallback without leaking private source name: %d %s", recFallback.Code, bodyFallback)
	}
}

func TestMatchGlobCaseInsensitiveAndLinearDPPerformance(t *testing.T) {
	// Case-insensitive matching prevents .ENV / uppercase exclusion bypasses.
	for _, tc := range []struct {
		pat  string
		path string
		want bool
	}{
		{"*.md", "README.MD", true},
		{"docs/**/01.md", "DOCS/ADR/01.MD", true},
		{".env", ".ENV", true},
		{".env", "config/.Env", true},
		{"*.env", "deploy/PROD.ENV", true},
		{"*_test.go", "pkg/Auth_TEST.GO", true},
		{".git/**", ".GIT/CONFIG", true},
		{"**/node_modules/**", "web/NODE_MODULES/pkg/index.js", true},
		{"**/node_modules/**", "node_modules/a.js", true},
		{"docs/**/*.md", "DOCS/guide.MD", true},
		{"docs/**/*.md", "DOCS/a/b/c/guide.MD", true},
		{"docs/**/*.md", "src/a/b/guide.md", false},
		{"", "README.md", false},
	} {
		if got := MatchGlob(tc.pat, tc.path); got != tc.want {
			t.Fatalf("MatchGlob(%q, %q) = %v, want %v", tc.pat, tc.path, got, tc.want)
		}
	}

	// Pathological multi-`**` pattern must complete in O(P*N) time without exponential blowup.
	pat := strings.Repeat("**/", 16) + "target.txt"
	deepPath := strings.Repeat("dir/", 64) + "other.txt"
	start := time.Now()
	if MatchGlob(pat, deepPath) {
		t.Fatal("expected mismatch for pathological multi-** pattern")
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("MatchGlob took too long (%v), expected O(P*N) DP", elapsed)
	}
}

func TestArbitraryEmbedAliasesAndEmbeddingEdgeCases(t *testing.T) {
	// Table-driven validation of arbitrary valid vs invalid logical model aliases.
	aliasCases := []struct {
		name      string
		alias     string
		wantAlias string
		wantErr   bool
	}{
		{"empty_defaults_to_embed", "", DefaultEmbedModel, false},
		{"embed", "embed", "embed", false},
		{"local", "local", "local", false},
		{"bge-m3", "bge-m3", "bge-m3", false},
		{"text-embedding-3-large", "text-embedding-3-large", "text-embedding-3-large", false},
		{"nomic-embed-text.v1", "nomic-embed-text.v1", "nomic-embed-text.v1", false},
		{"qwen3_embed-8b", "qwen3_embed-8b", "qwen3_embed-8b", false},
		{"reject_upper", "UPPER", "", true},
		{"reject_mixed_case", "BadUpper", "", true},
		{"reject_slash", "bad/alias", "", true},
		{"reject_traversal", "../evil", "", true},
		{"reject_leading_dash", "-leading", "", true},
		{"reject_spaces", "has space", "", true},
	}
	for _, tc := range aliasCases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewEgressEmbeddingClient(EmbeddingConfig{
				EgressURL:  "http://ao-control:7691",
				ModelAlias: tc.alias,
				Dimensions: 768,
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected invalid alias %q rejected", tc.alias)
				}
				return
			}
			if err != nil || c.ModelAlias() != tc.wantAlias {
				t.Fatalf("expected alias %q -> %q, got client=%v err=%v", tc.alias, tc.wantAlias, c, err)
			}
		})
	}
	if _, err := NewEgressEmbeddingClient(EmbeddingConfig{EgressURL: "http://ao-control:7691", Dimensions: MaxEmbedDim + 1}); err == nil {
		t.Fatal("expected oversized dimensions rejected")
	}

	// Test batch splitting and error paths (HTTP 500, dim mismatch, bad JSON, count mismatch).
	mode := "ok"
	batches := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		batches++
		switch mode {
		case "500":
			w.WriteHeader(http.StatusInternalServerError)
		case "badjson":
			_, _ = w.Write([]byte("{bad"))
		case "wrongcount":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{}})
		case "wrongdim":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"index": 0, "embedding": []float64{1, 2}}}})
		default:
			var req struct {
				Input []string `json:"input"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			data := make([]map[string]any, len(req.Input))
			for i := range req.Input {
				data[i] = map[string]any{"index": i, "embedding": []float64{1, 0, 0}}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		}
	}))
	defer srv.Close()

	c, err := NewEgressEmbeddingClient(EmbeddingConfig{
		EgressURL:  srv.URL + "/v1/embeddings",
		ModelAlias: "bge-m3",
		Dimensions: 3,
		BatchSize:  2,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	embedCtx := WithCorrelation(context.Background(), CorrelationAttrs{TenantID: "tenant-ext"})
	if vecs, err := c.Embed(embedCtx, nil); err != nil || vecs != nil {
		t.Fatalf("empty Embed = %v, %v", vecs, err)
	}
	vecs, err := c.Embed(embedCtx, []string{"a", "b", "c"})
	if err != nil || len(vecs) != 3 || batches != 2 {
		t.Fatalf("batched Embed = len %d batches=%d err=%v", len(vecs), batches, err)
	}
	for _, m := range []string{"500", "badjson", "wrongcount", "wrongdim"} {
		mode = m
		if _, err := c.Embed(embedCtx, []string{"a"}); err == nil {
			t.Fatalf("expected error in mode %s", m)
		}
	}

	// Token file helper.
	tokFile := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(tokFile, []byte("  file-secret-tok \n"), 0o600)
	if tok, err := ReadTokenFromEnvOrFile("", tokFile); err != nil || tok.Expose() != "file-secret-tok" {
		t.Fatalf("ReadTokenFromEnvOrFile = %q, %v", tok, err)
	}
	if _, err := ReadTokenFromEnvOrFile("", filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("expected error reading missing token file")
	}
}

func TestIndexerChunkingConfigAndPGACLClauseBranches(t *testing.T) {
	// Markdown chunking with YAML frontmatter, code fence containing fake heading, and long single line.
	md := "---\ntitle: \"Architecture Spec\"\n---\n# Intro\n\n```bash\n# not a heading\necho hi\n```\n\n## Details\n" + strings.Repeat("x", 120) + "\nline2\n"
	if title := ExtractTitle("docs/spec.md", md); title != "Architecture Spec" {
		t.Fatalf("ExtractTitle(frontmatter) = %q", title)
	}
	if title := ExtractTitle("docs/h2.md", "## Subheading\nbody"); title != "Subheading" {
		t.Fatalf("ExtractTitle(h2) = %q", title)
	}
	if title := ExtractTitle("docs/plain.txt", "no heading"); title != "plain.txt" {
		t.Fatalf("ExtractTitle(filename) = %q", title)
	}
	chunks := ChunkText("docs/spec.md", md, 80, 10, 5, 1)
	if len(chunks) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(chunks))
	}
	if InferDocType("docs/decisions/001.md") != "adr" ||
		InferDocType("ops/runbook-db.md") != "runbook" ||
		InferDocType("specs/proposal.md") != "spec" ||
		InferDocType("README.md") != "docs" ||
		InferDocType("cmd/main.go") != "code" {
		t.Fatal("InferDocType classification mismatch")
	}

	// LoadGitSourcesConfig & LoadWebDAVSpacesConfig (array + object + validation errors).
	tmp := t.TempDir()
	gitCfgPath := filepath.Join(tmp, "git.json")
	_ = os.WriteFile(gitCfgPath, []byte(`{"sources":[{"tenant_id":"acme","id":"repo1","repo_url":"https://git.example/r1","path_acl_rules":[{"pattern":"private/**","acl_scope":"operator-private","namespace":"ops"}]}]}`), 0o600)
	gitSrcs, err := LoadGitSourcesConfig(gitCfgPath)
	if err != nil || len(gitSrcs) != 1 || gitSrcs[0].TenantID != "acme" {
		t.Fatalf("LoadGitSourcesConfig = %+v, %v", gitSrcs, err)
	}
	badGitPath := filepath.Join(tmp, "bad_git.json")
	_ = os.WriteFile(badGitPath, []byte(`[{"id":"r","repo_url":"https://user:pass@git.example/r"}]`), 0o600)
	if _, err := LoadGitSourcesConfig(badGitPath); err == nil {
		t.Fatal("expected embedded credentials in repo_url rejected")
	}

	davCfgPath := filepath.Join(tmp, "dav.json")
	_ = os.WriteFile(davCfgPath, []byte(`{"spaces":[{"tenant_id":"acme","space_id":"s1","webdav_url":"https://dav.example/s1","owner_principal":"alice","subpath":"docs/team"}]}`), 0o600)
	davSpaces, err := LoadWebDAVSpacesConfig(davCfgPath)
	if err != nil || len(davSpaces) != 1 || davSpaces[0].TenantID != "acme" {
		t.Fatalf("LoadWebDAVSpacesConfig = %+v, %v", davSpaces, err)
	}
	badDavPath := filepath.Join(tmp, "bad_dav.json")
	_ = os.WriteFile(badDavPath, []byte(`[{"tenant_id":"acme","space_id":"s1","webdav_url":"https://dav.example/s1","owner_principal":"alice","subpath":"../escape"}]`), 0o600)
	if _, err := LoadWebDAVSpacesConfig(badDavPath); err == nil {
		t.Fatal("expected traversal subpath rejected")
	}
	noTenantDavPath := filepath.Join(tmp, "no_tenant_dav.json")
	_ = os.WriteFile(noTenantDavPath, []byte(`[{"space_id":"s1","webdav_url":"https://dav.example/s1","owner_principal":"alice"}]`), 0o600)
	if _, err := LoadWebDAVSpacesConfig(noTenantDavPath); err == nil {
		t.Fatal("expected missing tenant_id in WebDAV space config rejected")
	}

	// VectorLiteral edge cases & parseVectorLiteral.
	if _, err := VectorLiteral(nil); err == nil {
		t.Fatal("expected empty vector error")
	}
	if _, err := VectorLiteral([]float64{math.NaN()}); err == nil {
		t.Fatal("expected NaN vector error")
	}
	if _, err := VectorLiteral([]float64{math.Inf(1)}); err == nil {
		t.Fatal("expected Inf vector error")
	}
	lit, err := VectorLiteral([]float64{0.25, -0.5, 1.0})
	if err != nil || len(parseVectorLiteral(lit)) != 3 {
		t.Fatalf("VectorLiteral/parseVectorLiteral roundtrip failed: %q err=%v", lit, err)
	}

	// buildPGACLClause branch coverage (empty, spaces, namespaces, empty namespaces).
	if clause, _ := buildPGACLClause("c.", CallerACL{}, 1); clause != "1 = 0" {
		t.Fatalf("empty CallerACL expected 1 = 0, got %q", clause)
	}
	if clause, _ := buildPGACLClause("c.", CallerACL{Scopes: []string{ScopePublic}, Namespaces: []string{}}, 1); clause != "1 = 0" {
		t.Fatalf("empty Namespaces expected 1 = 0, got %q", clause)
	}
	spaceACL, _ := NewCallerACL([]string{ScopePublic}, []string{"files"}, "alice", []string{"eng"}, []string{"team-a"})
	clause, args := buildPGACLClause("c.", spaceACL, 2)
	if !strings.Contains(clause, "c.space_id = ANY") || !strings.Contains(clause, "c.namespace = ANY") || len(args) != 4 {
		t.Fatalf("unexpected space+namespace clause: %q args=%v", clause, args)
	}

	// SecretRedactorFromEnv & array truncation in FormatBoundedJSON.
	red := NewSecretRedactorFromEnv(map[string]string{
		"ORG_CONTEXT_DATABASE_URL":        "postgres://u:supersecretpw@db:5432/ctx",
		"ORG_CONTEXT_CONTROL_PLANE_TOKEN": "cp-super-token",
		"ORG_CONTEXT_OTLP_TOKEN":          "otlp-super-token",
	})
	scrubbed := red.ScrubText("pw=supersecretpw tok=cp-super-token otlp=otlp-super-token")
	if strings.Contains(scrubbed, "supersecretpw") || strings.Contains(scrubbed, "cp-super-token") || strings.Contains(scrubbed, "otlp-super-token") {
		t.Fatalf("redactor leaked env secrets: %s", scrubbed)
	}
	hitsPayload := map[string]any{
		"hits": []any{
			map[string]any{"excerpt": strings.Repeat("a", 80)},
			map[string]any{"excerpt": strings.Repeat("b", 80)},
			map[string]any{"excerpt": strings.Repeat("c", 80)},
		},
	}
	bounded := red.FormatBoundedJSON(hitsPayload, 200)
	if len(bounded) > 200 || !strings.Contains(bounded, `"truncated":true`) {
		t.Fatalf("FormatBoundedJSON array truncation failed: len=%d body=%s", len(bounded), bounded)
	}
	// Fallback preview envelope when payload has no trimmable array/string keys.
	deepObj := map[string]any{"a": strings.Repeat("z", 300)}
	preview := red.FormatBoundedJSON(deepObj, 140)
	if len(preview) > 140 || !strings.Contains(preview, `"preview"`) {
		t.Fatalf("FormatBoundedJSON fallback preview failed: len=%d body=%s", len(preview), preview)
	}
}

func TestGitIndexAllRenameReuseDeleteAndNilTracer(t *testing.T) {
	tmp := t.TempDir()
	origin := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(filepath.Join(origin, "private"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = origin
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-b", "main")
	_ = os.WriteFile(filepath.Join(origin, "private", "ops.md"), []byte("# Ops\n\nSecret runbook content.\n"), 0o644)
	_ = os.WriteFile(filepath.Join(origin, "bin.txt"), []byte{0x00, 0x01, 0x02}, 0o644)
	runGit("add", ".")
	runGit("commit", "-m", "c1")

	ctx := context.Background()
	st, err := NewSQLiteStore(ctx, ":memory:", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	_, _ = st.Migrate(ctx)

	emb := &fakeEmbedder{dim: 3}
	idx := NewGitContextIndexer(st, emb, filepath.Join(tmp, "work"), map[string]string{"ORG_CONTEXT_GIT_TOKEN": "tok-123"}, nil, nil)
	src := GitSourceConfig{
		TenantID:       "acme",
		ID:             "ops-repo",
		RepoURL:        origin,
		Branch:         "main",
		ACLScope:       ScopePublic,
		WebURLTemplate: "https://forge.example/org/repo/blob/{branch}/{path}",
		PathACLRules: []PathACLRule{
			{Pattern: "private/**", ACLScope: ScopeOperatorPrivate, Namespace: "ops"},
		},
	}
	reps, err := idx.IndexAll(ctx, []GitSourceConfig{src})
	if err != nil || len(reps) != 1 || reps[0].DocsIndexed != 1 {
		t.Fatalf("IndexAll #1 = %+v, %v", reps, err)
	}

	// Rename file to verify embedding SHA reuse + tombstone delete of old path.
	_ = os.Rename(filepath.Join(origin, "private", "ops.md"), filepath.Join(origin, "private", "ops-renamed.md"))
	runGit("add", "-A")
	runGit("commit", "-m", "rename")

	reps2, err := idx.IndexAll(ctx, []GitSourceConfig{src})
	if err != nil || reps2[0].DocsIndexed != 1 || reps2[0].DocsDeleted != 1 || reps2[0].EmbeddingsReused != 1 {
		t.Fatalf("IndexAll #2 expected reuse+delete: %+v, err=%v", reps2, err)
	}

	// Nil tracer still creates/propagates valid W3C traceparent without exporting.
	var nilTracer *Tracer
	spanCtx, sp := nilTracer.StartSpan(ctx, "test.op", SpanKindInternal, map[string]string{"k": "v"})
	sp.SetAttribute("extra", "val")
	sp.SetError(os.ErrNotExist)
	sp.End()
	sp.End() // idempotent
	hdr := make(http.Header)
	InjectTraceContext(spanCtx, hdr)
	if _, ok := ExtractTraceContext(hdr); !ok {
		t.Fatalf("expected valid traceparent from nil tracer, got %q", hdr.Get(TraceparentHeader))
	}
	if nilTracer.Secrets() != nil {
		t.Fatal("expected nil secrets from nil tracer")
	}
}

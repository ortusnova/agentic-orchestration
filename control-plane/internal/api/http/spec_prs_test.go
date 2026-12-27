package apihttp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func TestSpecPRs_ListAndRetiredApproveRoute(t *testing.T) {
	fakeGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/ortusnova/specs/pulls":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":     77,
					"title":      "spec: lean go control plane",
					"html_url":   "https://github.com/ortusnova/specs/pull/77",
					"draft":      false,
					"updated_at": "2026-06-01T12:00:00Z",
					"user":       map[string]any{"login": "planner-user"},
					"head":       map[string]any{"ref": "feat/ao-control", "sha": "deadbeef"},
					"base":       map[string]any{"ref": "main"},
				},
			})
		case "/repos/ortusnova/specs/pulls/77/files":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"filename": "openspec/changes/ao-control/proposal.md"},
				{"filename": "openspec/changes/ao-control/breakdown.yaml"},
				{"filename": "openspec/changes/archive/2026-01-01-old/proposal.md"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeGH.Close()

	client, err := NewHTTPSpecPRClient(domain.ForgeKindGitHub, fakeGH.URL, "spec-token", fakeGH.Client())
	if err != nil {
		t.Fatalf("NewHTTPSpecPRClient: %v", err)
	}
	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Subject: "op", Username: "op", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	RegisterSpecPRRoutes(mux, auth, func(project string) (string, string, bool) {
		if project == "" || project == "demo" {
			return "", "ortusnova/specs", true
		}
		return "", "", false
	}, client)

	// 1. GET /api/v1/spec-prs returns open PRs with touched changes & breakdown flag.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/spec-prs?project=demo", http.NoBody)
	req.Header.Set("Authorization", "Bearer op-token")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/spec-prs = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var resp SpecPRListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Repository != "ortusnova/specs" || resp.Total != 1 || len(resp.Pulls) != 1 {
		t.Fatalf("unexpected spec PR response: %+v", resp)
	}
	pr := resp.Pulls[0]
	if pr.Number != 77 || !pr.HasBreakdown || len(pr.Changes) != 1 || pr.Changes[0] != "ao-control" {
		t.Fatalf("unexpected PR summary: %+v", pr)
	}

	// 2. Dead 409 POST /api/v1/spec-prs/77/approve handoff is retired (404).
	deadReq := httptest.NewRequest(http.MethodPost, "/api/v1/spec-prs/77/approve", http.NoBody)
	deadReq.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, deadReq)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("retired POST /api/v1/spec-prs/77/approve = %d, want 404", rec.Code)
	}
}

func TestSpecPRs_RateLimitReturns502ForgeError(t *testing.T) {
	fakeGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"message":"API rate limit exceeded"}`))
	}))
	defer fakeGH.Close()

	client, err := NewHTTPSpecPRClient(domain.ForgeKindGitHub, fakeGH.URL, "", fakeGH.Client())
	if err != nil {
		t.Fatalf("NewHTTPSpecPRClient: %v", err)
	}
	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Subject: "op", Username: "op", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	RegisterSpecPRRoutes(mux, auth, func(string) (string, string, bool) {
		return "", "ortusnova/specs", true
	}, client)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/spec-prs", http.NoBody)
	req.Header.Set("Authorization", "Bearer op-token")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("GET /api/v1/spec-prs on forge rate limit = %d, want 502; body=%s", rec.Code, rec.Body.String())
	}
}

func TestParseRepoSlug(t *testing.T) {
	cases := []struct {
		in        string
		wantOwner string
		wantRepo  string
		wantOK    bool
	}{
		{"ortusnova/specs", "ortusnova", "specs", true},
		{"https://github.com/ortusnova/specs.git", "ortusnova", "specs", true},
		{"git@forge.example:ortusnova/specs.git", "ortusnova", "specs", true},
		{"ssh://git@forge.example/ortusnova/specs", "ortusnova", "specs", true},
		{"invalid", "", "", false},
	}
	for _, tc := range cases {
		owner, repo, ok := ParseRepoSlug(tc.in)
		if ok != tc.wantOK || owner != tc.wantOwner || repo != tc.wantRepo {
			t.Errorf("ParseRepoSlug(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.in, owner, repo, ok, tc.wantOwner, tc.wantRepo, tc.wantOK)
		}
	}
}

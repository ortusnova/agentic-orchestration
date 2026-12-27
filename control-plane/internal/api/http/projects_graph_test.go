package apihttp

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type fakeHatchetReader struct {
	workers []HatchetWorker
	runs    []HatchetRun
}

func (f *fakeHatchetReader) ListWorkers(_ context.Context) ([]HatchetWorker, error) {
	return append([]HatchetWorker(nil), f.workers...), nil
}

func (f *fakeHatchetReader) ListRuns(_ context.Context, _ int) ([]HatchetRun, error) {
	return append([]HatchetRun(nil), f.runs...), nil
}

// writeMinimalValidOpenSpecStore creates a real, schema-valid OpenSpec store
// on disk so tests exercise the real pkg/openspec validator and PlanSyncer.
func writeMinimalValidOpenSpecStore(t *testing.T) string {
	t.Helper()
	root := t.TempDir()

	// Copy the real JSON schemas from pkg/openspec/testdata/schemas/planning.
	srcDir := filepath.Join("..", "..", "..", "..", "pkg", "openspec", "testdata", "schemas", "planning")
	schemaDir := filepath.Join(root, filepath.FromSlash(openspec.SchemaDir))
	if err := os.MkdirAll(schemaDir, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan.schema.json", "breakdown.schema.json", "plan-graph.schema.json"} {
		raw, err := os.ReadFile(filepath.Join(srcDir, name))
		if err != nil {
			t.Fatalf("read real schema %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(schemaDir, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	changeDir := filepath.Join(root, "openspec", "changes", "work-ledger")
	specDir := filepath.Join(changeDir, "specs", "ledger")
	if err := os.MkdirAll(specDir, 0o750); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(root, "openspec", "plan.yaml"), []byte("schema_version: 1\nchanges:\n  - name: work-ledger\n    depends_on: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "goals.yaml"), []byte("goals:\n  - id: g-1\n    title: Ship work ledger\n    status: active\n    linked_changes:\n      - work-ledger\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(changeDir, "proposal.md"), []byte("# Work Ledger\n\nBuild Postgres work ledger.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(changeDir, "design.md"), []byte("# Design\n\nSingle Go binary.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(changeDir, "tasks.md"), []byte("- [ ] 1.1 [operator] Verify rollout\n- [ ] 1.2 Implement routes\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	specMD := "## ADDED Requirements\n\n### Requirement: RBAC approvals\nOnly approvers may approve stories.\n\n#### Scenario: Approver approves\n- **GIVEN** an authenticated approver\n- **WHEN** POST /api/v1/stories/{id}/approve is called\n- **THEN** approval_audit records the decision\n"
	if err := os.WriteFile(filepath.Join(specDir, "spec.md"), []byte(specMD), 0o600); err != nil {
		t.Fatal(err)
	}
	bdYAML := `schema_version: 1
repository: agentic-orchestration
deliverables:
  - id: stories-api
    title: Implement RBAC stories API
    kind: story
    depends_on: []
    covers:
      - "ledger#RBAC approvals"
    acceptance_criteria:
      - "Approver role enforced."
`
	if err := os.WriteFile(filepath.Join(changeDir, "breakdown.yaml"), []byte(bdYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestProjectsGraph_DeclarativeReadOnlyMergedGraphRequirementsAndSSE(t *testing.T) {
	ctx := context.Background()
	storeRoot := writeMinimalValidOpenSpecStore(t)

	st, err := store.Open(ctx, store.Config{
		Now: func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	started := float64(time.Date(2026, 6, 1, 11, 55, 0, 0, time.UTC).Unix())
	hatchet := &fakeHatchetReader{
		workers: []HatchetWorker{
			{ID: "w-1", Name: "worker-alpha", Status: "ACTIVE", Slots: 4, Active: 1, Labels: []string{"nested"}},
		},
		runs: []HatchetRun{
			{ID: "run-1", WorkflowName: "engineering", Status: "RUNNING", PlanKey: "work-ledger/stories-api", WorkerName: "worker-alpha", StartedAt: &started},
		},
	}

	reg, err := NewProjectRegistry(ProjectRegistryConfig{
		Projects: []ProjectConfig{
			{Slug: "demo", Name: "Demo Factory", StorePath: storeRoot, Repository: "ortusnova/specs"},
		},
		Store:             st,
		PlanSyncStore:     st,
		Hatchet:           hatchet,
		HeartbeatInterval: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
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
	reg.RegisterProjectRoutes(mux, auth)

	// 1. Legacy SQLite CRUD routes are retired (405/404).
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/projects"},
		{http.MethodPatch, "/api/projects/demo"},
		{http.MethodDelete, "/api/projects/demo"},
		{http.MethodGet, "/api/projects/demo/home"},
		{http.MethodGet, "/api/projects/demo/workers"},
		{http.MethodGet, "/api/projects/demo/sync"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, http.NoBody)
		req.Header.Set("Authorization", "Bearer op-token")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code == http.StatusOK || rec.Code == http.StatusCreated {
			t.Errorf("retired route %s %s returned %d, want 404/405", tc.method, tc.path, rec.Code)
		}
	}

	// 2. POST /api/projects/demo/sync/retry imports OpenSpec stories into api_store.
	syncReq := httptest.NewRequest(http.MethodPost, "/api/projects/demo/sync/retry", http.NoBody)
	syncReq.Header.Set("Authorization", "Bearer op-token")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, syncReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/projects/demo/sync/retry = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var syncResp SyncStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &syncResp); err != nil {
		t.Fatalf("decode sync status: %v", err)
	}
	if syncResp.State != "synced" || syncResp.Runs != 1 {
		t.Fatalf("unexpected sync status: %+v", syncResp)
	}

	// 3. GET /api/projects & GET /api/projects/demo return declarative summary.
	listReq := httptest.NewRequest(http.MethodGet, "/api/projects", http.NoBody)
	listReq.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, listReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/projects = %d, want 200", rec.Code)
	}
	var listResp struct {
		Projects []ProjectSummary `json:"projects"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode projects list: %v", err)
	}
	if len(listResp.Projects) != 1 || listResp.Projects[0].Slug != "demo" || !listResp.Projects[0].Valid || listResp.Projects[0].Stories != 1 {
		t.Fatalf("unexpected projects list: %+v", listResp.Projects)
	}

	// 4. GET /api/projects/demo/validation returns valid=true.
	valReq := httptest.NewRequest(http.MethodGet, "/api/projects/demo/validation", http.NoBody)
	valReq.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, valReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/projects/demo/validation = %d, want 200", rec.Code)
	}

	// 5. GET /api/projects/demo/graph returns Go MergedGraph with Hatchet fleet + story runtime.
	graphReq := httptest.NewRequest(http.MethodGet, "/api/projects/demo/graph", http.NoBody)
	graphReq.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, graphReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/projects/demo/graph = %d, want 200", rec.Code)
	}
	var g MergedGraph
	if err := json.Unmarshal(rec.Body.Bytes(), &g); err != nil {
		t.Fatalf("decode MergedGraph: %v", err)
	}
	if !g.Validation.Valid || len(g.Nodes) != 2 || g.Fleet == nil || len(g.Fleet.Workers) != 1 || g.Fleet.Workers[0].Name != "worker-alpha" {
		t.Fatalf("unexpected MergedGraph: nodes=%d fleet=%+v", len(g.Nodes), g.Fleet)
	}
	foundStoryRuntime := false
	for _, n := range g.Nodes {
		if n.Kind == "story" && n.PlanKey == "work-ledger/stories-api" && n.Runtime != nil && n.Runtime.Status == "running" {
			foundStoryRuntime = true
		}
	}
	if !foundStoryRuntime {
		t.Fatalf("expected running Hatchet runtime on work-ledger/stories-api node: %+v", g.Nodes)
	}

	// 6. GET /api/projects/demo/changes/work-ledger/requirements returns capability requirements.
	reqReq := httptest.NewRequest(http.MethodGet, "/api/projects/demo/changes/work-ledger/requirements", http.NoBody)
	reqReq.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, reqReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET requirements = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var reqResp openspec.ChangeRequirementsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &reqResp); err != nil {
		t.Fatalf("decode requirements: %v", err)
	}
	if reqResp.Change != "work-ledger" || len(reqResp.Capabilities["ledger"]) != 1 || reqResp.Capabilities["ledger"][0].Name != "RBAC approvals" {
		t.Fatalf("unexpected requirements: %+v", reqResp)
	}

	// 7. GET /api/projects/demo/events streams initial graph, live rebuild push, heartbeat, and exits cleanly on cancel.
	ts := httptest.NewServer(mux)
	defer ts.Close()

	sseCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/api/projects/demo/events", http.NoBody)
	if err != nil {
		t.Fatalf("new SSE request: %v", err)
	}
	sseReq.Header.Set("Authorization", "Bearer op-token")
	resp, err := ts.Client().Do(sseReq)
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE headers unexpected: status=%d ct=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	scanner := bufio.NewScanner(resp.Body)
	var graphEvents int
	var sawKeepalive bool
	triggeredUpdate := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var ev MergedGraph
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
				t.Fatalf("decode SSE graph payload: %v", err)
			}
			graphEvents++
			if !triggeredUpdate {
				triggeredUpdate = true
				go func() {
					_, _ = reg.Rebuild(authtest.ContextWithTenantID(context.Background(), testTenantID), "demo")
				}()
			}
		}
		if line == ": keepalive" {
			sawKeepalive = true
		}
		if graphEvents >= 2 && sawKeepalive {
			cancel()
			break
		}
	}
	if graphEvents < 2 || !sawKeepalive {
		t.Fatalf("SSE stream expected >=2 graph events and keepalive, got graphs=%d keepalive=%v", graphEvents, sawKeepalive)
	}
}

func TestProjectsFromWorkClassCatalog(t *testing.T) {
	dir := t.TempDir()
	cat, err := workclass.ParseOverlay([]byte(`{
		"version": "v1",
		"planning_store": {
			"repo": "ortusnova/ortus-nova-specs",
			"branch": "main"
		}
	}`))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	projects := ProjectsFromWorkClassCatalog(cat, dir)
	if len(projects) != 1 || projects[0].StorePath != dir || projects[0].Slug != "ortus-nova-specs" || projects[0].Repository != "ortusnova/ortus-nova-specs" {
		t.Fatalf("ProjectsFromWorkClassCatalog unexpected: %+v", projects)
	}
}

func TestProjectRegistry_ResolveForTenantUsesDBSpecStorePath(t *testing.T) {
	ctx := authtest.ContextWithTenantID(context.Background(), testTenantID)
	st, err := store.Open(ctx, store.Config{SQLitePath: filepath.Join(t.TempDir(), "test.db")})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		_, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
			ID:            "proj-ortus-nova",
			Slug:          "ortus-nova",
			Name:          "Ortus Nova",
			SpecStorePath: "/var/lib/ao-control/plan-store",
		})
		return err
	}); err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	reg, err := NewProjectRegistry(ProjectRegistryConfig{
		Projects: []ProjectConfig{{
			Slug:       "ortus-nova-specs",
			Name:       "ortus-nova-specs",
			StorePath:  "/var/lib/ao-control/plan-store",
			Repository: "ortusnova/ortus-nova-specs",
		}},
		Store:         st,
		PlanSyncStore: st,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
	}
	pc, ok := reg.ResolveForTenant(ctx, testTenantID, "")
	if !ok {
		t.Fatal("ResolveForTenant returned ok=false, want true")
	}
	if pc.Slug != "ortus-nova" || pc.StorePath != "/var/lib/ao-control/plan-store" {
		t.Fatalf("ResolveForTenant = %+v, want Slug=ortus-nova StorePath=/var/lib/ao-control/plan-store", pc)
	}
}

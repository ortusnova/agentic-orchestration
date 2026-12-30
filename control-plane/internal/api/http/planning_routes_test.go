package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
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
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

// stewardChangeSnapshot mirrors worker-daemon/internal/steward/sources.go ChangeSnapshot
// and httpPlanningStoreSnapshot exactly to enforce wire contract compatibility.
type stewardChangeSnapshot struct {
	ID            string            `json:"id"`
	Path          string            `json:"path"`
	Proposal      string            `json:"proposal,omitempty"`
	Design        string            `json:"design,omitempty"`
	TasksMarkdown string            `json:"tasks_markdown,omitempty"`
	UpdatedAt     time.Time         `json:"updated_at"`
	Archived      bool              `json:"archived,omitempty"`
	ArchiveName   string            `json:"archive_name,omitempty"`
	SupersededBy  string            `json:"superseded_by,omitempty"`
	Files         map[string][]byte `json:"files,omitempty"`
}

type stewardPlanningStoreSnapshot struct {
	GoalsYAML string                  `json:"goals_yaml"`
	Changes   []stewardChangeSnapshot `json:"changes"`
	Files     map[string]string       `json:"files,omitempty"`
}

func TestPlanningStoreSnapshot_StewardSourcesContract(t *testing.T) {
	ctx := context.Background()
	storeRoot := writeMinimalValidOpenSpecStore(t)

	// Add an archived change with YYYY-MM-DD- prefix and superseded_by marker.
	archDir := filepath.Join(storeRoot, "openspec", "changes", "archive", "2026-05-01-legacy-change")
	if err := os.MkdirAll(archDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(archDir, "proposal.md"), []byte("# Legacy\n\n**Superseded-By**: `work-ledger`\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Subject: "op", Username: "op", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	projects, err := NewProjectRegistry(ProjectRegistryConfig{
		Projects:      []ProjectConfig{{Slug: "demo", Name: "Demo", StorePath: storeRoot}},
		Store:         st,
		PlanSyncStore: st,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
	}

	mux := http.NewServeMux()
	if _, err := RegisterWorkLedgerRoutes(mux, WorkLedgerConfig{
		Auth:          auth,
		Store:         st,
		Projects:      projects,
		InternalToken: "steward-internal-bearer-secret",
	}); err != nil {
		t.Fatalf("RegisterWorkLedgerRoutes: %v", err)
	}

	// 1. Unauthenticated -> 401 fail-closed.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/planning-store/snapshot", http.NoBody))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth snapshot status = %d, want 401", rec.Code)
	}

	// 2. Authenticated via internal steward bearer token -> decodes into exact steward/sources.go schema.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/planning-store/snapshot", http.NoBody)
	req.Header.Set("Authorization", "Bearer steward-internal-bearer-secret")
	req.Header.Set("X-Tenant-ID", string(testTenantID))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("steward snapshot status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
	}

	var snap stewardPlanningStoreSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode into stewardPlanningStoreSnapshot: %v", err)
	}
	if !strings.Contains(snap.GoalsYAML, "Ship work ledger") {
		t.Fatalf("unexpected GoalsYAML: %q", snap.GoalsYAML)
	}
	if snap.Files["goals.yaml"] != snap.GoalsYAML || !strings.Contains(snap.Files["openspec/plan.yaml"], "work-ledger") {
		t.Fatalf("unexpected Files map: %+v", snap.Files)
	}
	if len(snap.Changes) != 2 {
		t.Fatalf("len(Changes) = %d, want 2 (1 active + 1 archived)", len(snap.Changes))
	}
	active := snap.Changes[0]
	if active.Archived || active.ID != "work-ledger" || active.Path != "openspec/changes/work-ledger" || active.Proposal == "" || active.Design == "" || active.TasksMarkdown == "" {
		t.Fatalf("unexpected active change snapshot: %+v", active)
	}
	archived := snap.Changes[1]
	if !archived.Archived || archived.ID != "legacy-change" || archived.ArchiveName != "2026-05-01-legacy-change" || archived.SupersededBy != "work-ledger" {
		t.Fatalf("unexpected archived change snapshot: %+v", archived)
	}
	if archived.Proposal != "" || archived.Design != "" || archived.TasksMarkdown != "" {
		t.Fatalf("archived change snapshot should omit markdown bodies to bound payload size: %+v", archived)
	}
}

func TestPlanningRoutes_GoalsPlanStatusInboxDeliveriesWorkstreamsTelemetry(t *testing.T) {
	ctx := context.Background()
	storeRoot := writeMinimalValidOpenSpecStore(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	st, err := store.Open(ctx, store.Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	// Seed goals, synced OpenSpec stories, delivery, workstream, and attention item.
	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		_, err := repos.Execution.CreateGoal(ctx, domain.Goal{ID: "goal-1", Title: "Consolidate control plane", Priority: 10, Project: "demo"})
		return err
	}); err != nil {
		t.Fatalf("CreateGoal: %v", err)
	}
	syncer, err := store.NewPlanSyncer(st, store.PlanSyncConfig{TenantID: testTenantID, Project: "demo", StoreRoot: storeRoot})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}
	if _, err := syncer.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		if _, _, err := repos.Execution.RecordDelivery(ctx, domain.Delivery{
			Project: "demo", PlanKey: "work-ledger/stories-api", ForgeKind: domain.ForgeKindGitHub,
			Repository: "ortusnova/factory", PRNumber: 55, Attribution: domain.AttributionBranch, Source: domain.DeliverySourcePoll,
		}); err != nil {
			return err
		}
		_, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID: "ws-1", Project: "demo", PlanKey: "work-ledger/stories-api", Kind: "engineering", Status: domain.WorkstreamStatusRunning,
		})
		return err
	}); err != nil {
		t.Fatalf("seed delivery & workstream: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Subject: "op", Username: "op", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
			{Token: "approver-token", Subject: "app", Username: "app", TenantID: testTenantID, Roles: []domain.Role{domain.RoleApprover}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	projects, err := NewProjectRegistry(ProjectRegistryConfig{
		Projects:      []ProjectConfig{{Slug: "demo", Name: "Demo", StorePath: storeRoot}},
		Store:         st,
		PlanSyncStore: st,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	mux := http.NewServeMux()
	rt, err := RegisterWorkLedgerRoutes(mux, WorkLedgerConfig{
		Auth:     auth,
		Store:    st,
		Projects: projects,
		Logger:   logger,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("RegisterWorkLedgerRoutes: %v", err)
	}

	doGET := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, http.NoBody)
		req.Header.Set("Authorization", "Bearer op-token")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. GET /api/v1/goals
	rec := doGET("/api/v1/goals?status=active")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Consolidate control plane") {
		t.Fatalf("GET /api/v1/goals = %d body=%s", rec.Code, rec.Body.String())
	}

	// 2. GET /api/v1/plan/status
	rec = doGET("/api/v1/plan/status?project=demo")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/plan/status = %d body=%s", rec.Code, rec.Body.String())
	}
	var planStatus map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &planStatus); err != nil {
		t.Fatalf("decode plan status: %v", err)
	}
	if planStatus["valid"] != true || planStatus["change_count"].(float64) != 1 || planStatus["deliverable_count"].(float64) != 1 {
		t.Fatalf("unexpected plan status: %+v", planStatus)
	}

	// 3. POST /api/v1/inbox (approver) + GET /api/v1/inbox (reconciles operator tasks + runtime item)
	postInbox := httptest.NewRequest(http.MethodPost, "/api/v1/inbox", bytes.NewBufferString(`{"kind":"incident_brief","title":"High latency","severity":"high","project":"demo"}`))
	postInbox.Header.Set("Authorization", "Bearer approver-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, postInbox)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/inbox = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}

	rec = doGET("/api/v1/inbox?project=demo")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/inbox = %d body=%s", rec.Code, rec.Body.String())
	}
	var inboxResp AttentionInbox
	if err := json.Unmarshal(rec.Body.Bytes(), &inboxResp); err != nil {
		t.Fatalf("decode inbox: %v", err)
	}
	if inboxResp.Counts.ByGroup["runtime"] != 1 || inboxResp.Counts.ByGroup["operator_metal"] != 1 {
		t.Fatalf("unexpected inbox counts: %+v", inboxResp.Counts)
	}

	// 4. GET /api/v1/deliveries & GET /api/v1/workstreams & GET /api/v1/backlog/next
	for _, tc := range []struct {
		path string
		want string
	}{
		{"/api/v1/deliveries?project=demo", "work-ledger/stories-api"},
		{"/api/v1/workstreams?project=demo", "ws-1"},
		{"/api/v1/backlog/next?project=demo", "Verify rollout"},
	} {
		rec = doGET(tc.path)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
			t.Fatalf("GET %s = %d body=%s (want %q)", tc.path, rec.Code, rec.Body.String(), tc.want)
		}
	}

	// 5. POST /api/v1/telemetry/client-error emits structured slog and enforces bounds.
	errReq := httptest.NewRequest(http.MethodPost, "/api/v1/telemetry/client-error", bytes.NewBufferString(`{"kind":"api_http","message":"502 Bad Gateway","path":"/api/projects/demo/graph","status":502,"count":2}`))
	errReq.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, errReq)
	if rec.Code != http.StatusAccepted || !strings.Contains(logBuf.String(), "workbench.client_error") {
		t.Fatalf("POST client-error = %d log=%s", rec.Code, logBuf.String())
	}

	// 6. Verify in-process GetGoals and GetPlanStatus provider methods work directly.
	tenantCtx := authtest.ContextWithTenantID(ctx, testTenantID)
	if _, err := rt.GetGoals(tenantCtx, "active", 10); err != nil {
		t.Fatalf("in-process GetGoals: %v", err)
	}
	if _, err := rt.GetPlanStatus(tenantCtx, "work-ledger", "", 10); err != nil {
		t.Fatalf("in-process GetPlanStatus: %v", err)
	}
}

func TestPlanningStoreSnapshot_NilAuthAndRoleRequiredStatus(t *testing.T) {
	ctx := context.Background()
	storeRoot := writeMinimalValidOpenSpecStore(t)
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	projects, err := NewProjectRegistry(ProjectRegistryConfig{
		Projects:      []ProjectConfig{{Slug: "demo", Name: "Demo", StorePath: storeRoot}},
		Store:         st,
		PlanSyncStore: st,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
	}

	t.Run("nil auth fails closed with 401 without panicking", func(t *testing.T) {
		rt := &WorkLedgerRouter{
			projects: projects,
		}
		req := httptest.NewRequest(http.MethodGet, "/api/v1/planning-store/snapshot", http.NoBody)
		rec := httptest.NewRecorder()
		rt.handlePlanningStoreSnapshot(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("nil-auth snapshot status = %d, want 401; body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("authenticated principal without operator role returns 403 role_required", func(t *testing.T) {
		auth, err := NewAuthenticator(AuthConfig{
			BearerTokens: []BearerTokenConfig{
				{Token: "norole-token", Subject: "viewer", Username: "viewer", TenantID: testTenantID, Roles: []domain.Role{}},
			},
		})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		mux := http.NewServeMux()
		if _, err := RegisterWorkLedgerRoutes(mux, WorkLedgerConfig{
			Auth:     auth,
			Store:    st,
			Projects: projects,
		}); err != nil {
			t.Fatalf("RegisterWorkLedgerRoutes: %v", err)
		}
		req := httptest.NewRequest(http.MethodGet, "/api/v1/planning-store/snapshot", http.NoBody)
		req.Header.Set("Authorization", "Bearer norole-token")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("no-role snapshot status = %d, want 403; body=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "role_required") {
			t.Fatalf("expected role_required code, got body=%s", rec.Body.String())
		}
	})
}

type fakeHygienePRClient struct {
	gotReqs []ports.HygienePRRequest
	res     ports.HygienePRResult
	err     error
}

func (f *fakeHygienePRClient) OpenHygienePR(_ context.Context, req ports.HygienePRRequest) (ports.HygienePRResult, error) {
	f.gotReqs = append(f.gotReqs, req)
	if f.err != nil {
		return ports.HygienePRResult{}, f.err
	}
	return f.res, nil
}

func TestPlanningStoreHygienePR_AuthTenantIsolationProtectedPathsAndSuccess(t *testing.T) {
	ctx := authtest.ContextWithTenantID(context.Background(), testTenantID)
	st, err := store.Open(ctx, store.Config{SQLitePath: filepath.Join(t.TempDir(), "hygiene.db")})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "human-op-tok", Subject: "op", Username: "op", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	projects, err := NewProjectRegistry(ProjectRegistryConfig{
		Projects: []ProjectConfig{
			{Slug: "specs", Name: "Specs", StorePath: t.TempDir(), Repository: "acme/acme-specs"},
		},
		Store:         st,
		PlanSyncStore: st,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
	}

	fakeClient := &fakeHygienePRClient{
		res: ports.HygienePRResult{
			Number:    91,
			URL:       "https://github.com/acme/acme-specs/pull/91",
			Branch:    "steward/spec-hygiene-0123456789ab",
			CommitSHA: "deadbeef12345678",
		},
	}

	mux := http.NewServeMux()
	if _, err := RegisterWorkLedgerRoutes(mux, WorkLedgerConfig{
		Auth:            auth,
		Store:           st,
		Projects:        projects,
		HygienePRClient: fakeClient,
		InternalToken:   "steward-internal-secret",
		Logger:          slog.Default(),
	}); err != nil {
		t.Fatalf("RegisterWorkLedgerRoutes: %v", err)
	}

	validPayload := PlanningHygienePRRequest{
		Repository:    "acme/acme-specs",
		BaseBranch:    "main",
		Branch:        "steward/spec-hygiene-0123456789ab",
		CommitMessage: "chore(spec): hygiene",
		Title:         "chore(spec): hygiene",
		Body:          "automated triage report",
		Mutations: []ports.FileMutation{
			{Kind: "write", Path: "openspec/triage/spec-steward-report.md", Content: []byte("# triage\n")},
		},
	}
	post := func(authHdr, tenantHdr string, payload any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/planning-store/hygiene-pr", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		if authHdr != "" {
			req.Header.Set("Authorization", authHdr)
		}
		if tenantHdr != "" {
			req.Header.Set("X-Tenant-ID", tenantHdr)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Unauthenticated & human-operator bearer both fail closed (401).
	if rec := post("", string(testTenantID), validPayload); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("Bearer human-op-tok", string(testTenantID), validPayload); rec.Code != http.StatusUnauthorized {
		t.Fatalf("human bearer status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Missing X-Tenant-ID fails closed (403 tenant_required).
	if rec := post("Bearer steward-internal-secret", "", validPayload); rec.Code != http.StatusForbidden {
		t.Fatalf("missing tenant status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Cross-tenant / foreign repository target fails closed (403 forbidden).
	foreign := validPayload
	foreign.Repository = "other-org/other-specs"
	if rec := post("Bearer steward-internal-secret", string(testTenantID), foreign); rec.Code != http.StatusForbidden {
		t.Fatalf("foreign repo status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 4. Protected paths fail closed (403 protected_path_mutation).
	for _, badPath := range []string{"openspec/decisions/d1.md", "keys.yaml", "allowed_signers", ".git/config", "../escape.md"} {
		bad := validPayload
		bad.Mutations = []ports.FileMutation{{Kind: "write", Path: badPath, Content: []byte("x")}}
		rec := post("Bearer steward-internal-secret", string(testTenantID), bad)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "protected_path_mutation") {
			t.Fatalf("protected path %q status=%d body=%s, want 403 protected_path_mutation", badPath, rec.Code, rec.Body.String())
		}
	}

	// 5. Valid request succeeds with 201 Created and exact PRResult payload.
	rec := post("Bearer steward-internal-secret", string(testTenantID), validPayload)
	if rec.Code != http.StatusCreated {
		t.Fatalf("valid hygiene-pr status = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
	}
	var got ports.HygienePRResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode HygienePRResult: %v", err)
	}
	if got.Number != 91 || got.CommitSHA != "deadbeef12345678" || got.URL != "https://github.com/acme/acme-specs/pull/91" {
		t.Fatalf("unexpected HygienePRResult: %+v", got)
	}
	if len(fakeClient.gotReqs) != 1 || fakeClient.gotReqs[0].Owner != "acme" || fakeClient.gotReqs[0].Repo != "acme-specs" {
		t.Fatalf("unexpected HygienePRClient calls: %+v", fakeClient.gotReqs)
	}

	// 6. Upstream ForgeError returns 502 forge_error without leaking upstream secret details.
	fakeClient.err = &ForgeError{Forge: domain.ForgeKindGitHub, StatusCode: 500, Message: "upstream boom"}
	recErr := post("Bearer steward-internal-secret", string(testTenantID), validPayload)
	if recErr.Code != http.StatusBadGateway || !strings.Contains(recErr.Body.String(), "forge_error") {
		t.Fatalf("forge error status=%d body=%s, want 502 forge_error", recErr.Code, recErr.Body.String())
	}
}

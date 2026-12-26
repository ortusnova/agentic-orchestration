package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

func seedTestTenants(t *testing.T, st *store.Store, tenantIDs ...domain.TenantID) {
	t.Helper()
	if err := st.System(context.Background(), func(sys system.Repos) error {
		for _, tid := range tenantIDs {
			if _, err := sys.Tenants.UpsertTenant(context.Background(), domain.Tenant{
				ID:     tid,
				Slug:   string(tid),
				Name:   string(tid),
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seedTestTenants: %v", err)
	}
}

func TestMultiTenantCLIFlagsAndValidation(t *testing.T) {
	t.Setenv("AO_DEFAULT_TENANT_ID", "")

	// Always multi-tenant by default; DefaultTenantID defaults to "default".
	cfg, err := parseFlags(nil, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags(nil): %v", err)
	}
	if cfg.DefaultTenantID != string(domain.DefaultTenantID) {
		t.Fatalf("default DefaultTenantID = %q, want %q", cfg.DefaultTenantID, domain.DefaultTenantID)
	}
	if !cfg.Egress.MultiTenant || !cfg.ACP.MultiTenant || cfg.ACP.DefaultTenantID != string(domain.DefaultTenantID) {
		t.Fatalf("always-multi-tenant propagation mismatch: Egress.MultiTenant=%v ACP.MultiTenant=%v DefaultTenantID=%q",
			cfg.Egress.MultiTenant, cfg.ACP.MultiTenant, cfg.ACP.DefaultTenantID)
	}

	// Env var populates DefaultTenantID while MultiTenant remains unconditionally true.
	t.Setenv("AO_DEFAULT_TENANT_ID", "acme-corp")
	cfg, err = parseFlags(nil, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags(env): %v", err)
	}
	if cfg.DefaultTenantID != "acme-corp" {
		t.Fatalf("env DefaultTenantID = %q, want acme-corp", cfg.DefaultTenantID)
	}
	authCfg, err := cfg.buildAuthConfig()
	if err != nil {
		t.Fatalf("buildAuthConfig: %v", err)
	}
	if !authCfg.MultiTenant || authCfg.DefaultTenantID != "acme-corp" {
		t.Fatalf("buildAuthConfig = (MultiTenant=%v, DefaultTenantID=%q), want (true, acme-corp)", authCfg.MultiTenant, authCfg.DefaultTenantID)
	}
	if !cfg.ACP.MultiTenant || cfg.ACP.DefaultTenantID != "acme-corp" {
		t.Fatalf("ACP env propagation = (MultiTenant=%v, DefaultTenantID=%q), want (true, acme-corp)", cfg.ACP.MultiTenant, cfg.ACP.DefaultTenantID)
	}

	// Invalid -default-tenant-id and removed legacy flags fail closed.
	t.Setenv("AO_DEFAULT_TENANT_ID", "")
	for _, args := range [][]string{
		{"-default-tenant-id=bad/tenant"},
		{"-default-tenant-id="},
		{"-multi-tenant=true"},
		{"-multi-tenant=false"},
		{"-forge-repos=org/repo"},
	} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Fatalf("parseFlags(%v) succeeded, want validation error", args)
		}
	}
}

func TestStoreApprovalAdapterTenantIsolationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	seedTestTenants(t, st, domain.DefaultTenantID, "tenant-a", "tenant-b")

	mtAdapter := &storeApprovalAdapter{
		store: st,
	}

	// Missing tenant always fails closed.
	if _, err := mtAdapter.Create(ctx, workstream.PendingApproval{
		ID:                 "apr-no-tenant",
		RequestedWorkClass: "arch-boundary",
		CallerWorkClass:    "planner-steward",
		ParentWorkstreamID: "ws-1",
	}); err == nil {
		t.Fatal("Create without tenant succeeded, want error")
	}
	if got := mtAdapter.List(ctx); len(got) != 0 {
		t.Fatalf("List without tenant returned %d rows, want 0", len(got))
	}

	// Create approvals in distinct tenants and verify strict isolation.
	ctxA := workstream.ContextWithTenantID(ctx, "tenant-a")
	ctxB := workstream.ContextWithTenantID(ctx, "tenant-b")

	createdA, err := mtAdapter.Create(ctxA, workstream.PendingApproval{
		ID:                 "apr-a1",
		RequestedWorkClass: "arch-boundary",
		CallerWorkClass:    "planner-steward",
		ParentWorkstreamID: "ws-a",
		Title:              "Tenant A approval",
	})
	if err != nil || createdA.TenantID != "tenant-a" {
		t.Fatalf("Create(tenant-a) = (%+v, %v)", createdA, err)
	}
	createdB, err := mtAdapter.Create(ctxB, workstream.PendingApproval{
		ID:                 "apr-b1",
		RequestedWorkClass: "arch-boundary",
		CallerWorkClass:    "planner-steward",
		ParentWorkstreamID: "ws-b",
		Title:              "Tenant B approval",
	})
	if err != nil || createdB.TenantID != "tenant-b" {
		t.Fatalf("Create(tenant-b) = (%+v, %v)", createdB, err)
	}

	listA := mtAdapter.List(ctxA)
	if len(listA) != 1 || listA[0].ID != "apr-a1" || listA[0].TenantID != "tenant-a" {
		t.Fatalf("List(tenant-a) = %+v, want only apr-a1", listA)
	}
	if _, ok := mtAdapter.Get(ctxA, "apr-b1"); ok {
		t.Fatal("tenant-a was able to Get tenant-b approval apr-b1")
	}
	gotB, ok := mtAdapter.Get(ctxB, "apr-b1")
	if !ok || gotB.TenantID != "tenant-b" {
		t.Fatalf("Get(tenant-b, apr-b1) = (%+v, %v), want found", gotB, ok)
	}
}

func TestStoryLedgerAdapterAndTokenMinterMultiTenant(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	seedTestTenants(t, st, domain.DefaultTenantID, "tenant-a", "tenant-b")

	// Seed an approved story in tenant-a and another in tenant-b.
	seedApprovedStory := func(tid domain.TenantID, storyID, title string) {
		t.Helper()
		approver := domain.Principal{
			TenantID:   tid,
			Issuer:     "proxy",
			Subject:    "approver-1",
			Username:   "approver-1",
			Roles:      []domain.Role{domain.RoleApprover},
			AuthMethod: domain.AuthMethodAuthentikProxy,
		}
		if err := st.WithTx(ctx, tid, func(repos store.Repos) error {
			if _, err := repos.Work.CreateStory(ctx, domain.Story{
				ID:         storyID,
				Project:    "demo",
				Title:      title,
				Repository: "example/repo",
			}); err != nil {
				return err
			}
			_, _, err := repos.Approvals.RecordApproval(ctx, approver, domain.DecisionRequest{
				StoryID:  storyID,
				Decision: domain.DecisionApprove,
				Reason:   "approved for dispatch",
			})
			return err
		}); err != nil {
			t.Fatalf("seed story %s in %s: %v", storyID, tid, err)
		}
	}
	seedApprovedStory("tenant-a", "story-a1", "Tenant A story")
	seedApprovedStory("tenant-b", "story-b1", "Tenant B story")

	ledger := newStoreStoryLedgerAdapter(st)
	stories, err := ledger.ListDispatchable(ctx)
	if err != nil {
		t.Fatalf("ListDispatchable: %v", err)
	}
	if len(stories) != 2 {
		t.Fatalf("ListDispatchable returned %d stories, want 2", len(stories))
	}

	// MarkDispatched updates story-b1 in tenant-b only.
	if err := ledger.MarkDispatched(ctx, "story-b1", "run-b1", 1); err != nil {
		t.Fatalf("MarkDispatched(story-b1): %v", err)
	}
	recB, found, err := ledger.GetStory(ctx, "story-b1")
	if err != nil || !found || recB.Status != string(domain.StoryStatusRunning) {
		t.Fatalf("GetStory(story-b1) = (%+v, %v, %v), want running", recB, found, err)
	}

	// RecordDispatchFailure creates an attention item strictly in tenant-a.
	if err := ledger.RecordDispatchFailure(ctx, "story-a1", "policy denied"); err != nil {
		t.Fatalf("RecordDispatchFailure(story-a1): %v", err)
	}
	var itemsA, itemsB []domain.AttentionItem
	if err := st.Read(ctx, "tenant-a", func(repos store.Repos) error {
		var rErr error
		itemsA, rErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{})
		return rErr
	}); err != nil {
		t.Fatalf("read tenant-a attention items: %v", err)
	}
	if err := st.Read(ctx, "tenant-b", func(repos store.Repos) error {
		var rErr error
		itemsB, rErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{})
		return rErr
	}); err != nil {
		t.Fatalf("read tenant-b attention items: %v", err)
	}
	if len(itemsA) != 1 || len(itemsB) != 0 {
		t.Fatalf("attention items isolation failed: tenant-a=%d tenant-b=%d", len(itemsA), len(itemsB))
	}

	// tenantAwareTokenMinter stamps the owning tenant onto MintRequest / RevokeRequest in multi-tenant mode.
	tokenSvc, err := tokens.NewService(tokens.Config{
		ControlTokens: []string{"ctrl-mt-secret"},
		Store:         tokens.NewSQLStore(st),
		MultiTenant:   true,
	})
	if err != nil {
		t.Fatalf("tokens.NewService: %v", err)
	}
	minter := &tenantAwareTokenMinter{
		tokens: tokenSvc,
		ledger: ledger,
	}
	minted, err := minter.Mint(ctx, tokens.MintRequest{
		Job:     "story-a1",
		Attempt: 1,
		Flow:    "engineering",
	})
	if err != nil {
		t.Fatalf("tenantAwareTokenMinter.Mint: %v", err)
	}
	if minted.Grant.TenantID != "tenant-a" {
		t.Fatalf("minted Grant.TenantID = %q, want tenant-a", minted.Grant.TenantID)
	}
	rev, err := minter.Revoke(ctx, tokens.RevokeRequest{Job: "story-a1", Attempt: 1})
	if err != nil || rev.Revoked != 1 {
		t.Fatalf("tenantAwareTokenMinter.Revoke = (%+v, %v), want Revoked:1", rev, err)
	}
}

func TestSessionCallbackTokenVerifierPopulatesTenantFromIntrospect(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	seedTestTenants(t, st, "tenant-a")

	tokenSvc, err := tokens.NewService(tokens.Config{
		ControlTokens: []string{"ctrl-cb-secret"},
		Store:         tokens.NewSQLStore(st),
		MultiTenant:   true,
	})
	if err != nil {
		t.Fatalf("tokens.NewService: %v", err)
	}

	minted, err := tokenSvc.Mint(ctx, tokens.MintRequest{
		TenantID:    "tenant-a",
		Flow:        "session",
		Principal:   "user:alice",
		SessionID:   "isess-cb-1",
		SessionMode: "interactive",
	})
	if err != nil {
		t.Fatalf("Mint: %v", err)
	}

	mtVerifier := &sessionCallbackTokenVerifier{
		tokens: tokenSvc,
	}

	// Valid introspected session token populates TenantID from Grant.TenantID.
	cbID, ok := mtVerifier.VerifySessionCallbackToken(ctx, "isess-cb-1", minted.Token)
	if !ok || cbID.TenantID != "tenant-a" || cbID.SessionID != "isess-cb-1" {
		t.Fatalf("VerifySessionCallbackToken(valid) = (%+v, %v), want tenant-a/isess-cb-1", cbID, ok)
	}
	// Mismatched session_id fails closed.
	if _, ok := mtVerifier.VerifySessionCallbackToken(ctx, "isess-other", minted.Token); ok {
		t.Fatal("VerifySessionCallbackToken accepted token for different session_id")
	}
	// Static unscoped shared token always fails closed.
	if _, ok := mtVerifier.VerifySessionCallbackToken(ctx, "isess-cb-1", "ctrl-cb-secret"); ok {
		t.Fatal("VerifySessionCallbackToken accepted unscoped shared token")
	}
}

func TestControlRoleMultiTenantEndToEndIsolation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "mt.db")

	const ctrlToken = "mt-ctrl-secret-0123456789"

	// Pre-seed two tenants and distinct goals in the shared SQLite ledger.
	seedSt, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	seedTestTenants(t, seedSt, "tenant-a", "tenant-b")
	if err := seedSt.WithTx(ctx, "tenant-a", func(repos store.Repos) error {
		_, err := repos.Execution.CreateGoal(ctx, domain.Goal{
			ID:      "goal-alpha",
			Title:   "Alpha Secret Goal",
			Project: "demo",
			Status:  domain.GoalStatusActive,
		})
		return err
	}); err != nil {
		t.Fatalf("seed tenant-a goal: %v", err)
	}
	if err := seedSt.WithTx(ctx, "tenant-b", func(repos store.Repos) error {
		_, err := repos.Execution.CreateGoal(ctx, domain.Goal{
			ID:      "goal-beta",
			Title:   "Beta Secret Goal",
			Project: "demo",
			Status:  domain.GoalStatusActive,
		})
		return err
	}); err != nil {
		t.Fatalf("seed tenant-b goal: %v", err)
	}
	if err := seedSt.Close(); err != nil {
		t.Fatalf("close seed store: %v", err)
	}

	fakeHatchet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"metadata":{"id":"evt-mt-1"}}`))
	}))
	defer fakeHatchet.Close()

	addrs := startRole(t, []string{
		"-role=control",
		"-control-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-control-token=" + ctrlToken,
		"-hatchet-url=" + fakeHatchet.URL,
		"-hatchet-tenant=hatchet-tenant-1",
		"-hatchet-token=hatchet-tok-1",
		"-readonly-mcp-enable",
		"-event-intake-enable",
	})
	base := "http://" + addrs.Control
	ctrlAuth := map[string]string{"Authorization": "Bearer " + ctrlToken}

	// 1. /api/v1/tokens/mint fails closed without tenant_id in multi-tenant mode.
	status, raw := httpDoJSON(t, http.MethodPost, base+"/api/v1/tokens/mint", ctrlAuth, map[string]any{
		"job":         "job-missing-tenant",
		"attempt":     1,
		"flow":        "mcp",
		"allowed_mcp": []string{"factory-state"},
	})
	if status != http.StatusBadRequest {
		t.Fatalf("mint without tenant_id in multi-tenant mode = %d %s, want 400", status, string(raw))
	}

	// 2. Mint tenant-scoped MCP tokens for tenant-a and tenant-b.
	mintForTenant := func(tid, job, flow string) string {
		t.Helper()
		s, b := httpDoJSON(t, http.MethodPost, base+"/api/v1/tokens/mint", ctrlAuth, map[string]any{
			"tenant_id":   tid,
			"job":         job,
			"attempt":     1,
			"flow":        flow,
			"allowed_mcp": []string{"factory-state"},
		})
		if s != http.StatusCreated {
			t.Fatalf("mint(%s) = %d %s, want 201", tid, s, string(b))
		}
		var out struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal(b, &out); err != nil || out.Token == "" {
			t.Fatalf("decode mint(%s): %v %s", tid, err, string(b))
		}
		return out.Token
	}
	tokA := mintForTenant("tenant-a", "job-a", "mcp")
	tokB := mintForTenant("tenant-b", "job-b", "mcp")

	// 3. /mcp/ro/factory-state get_goals isolates tenant-a vs tenant-b via romcpPlanningStateAdapter!
	callGetGoals := func(tok string) (int, string) {
		t.Helper()
		s, b := httpDoJSON(t, http.MethodPost, base+"/mcp/ro/factory-state", map[string]string{
			"Authorization":              "Bearer " + tok,
			egress.DefaultIdentityHeader: "worker-mt",
		}, map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "get_goals",
				"arguments": map[string]any{},
			},
		})
		return s, string(b)
	}

	status, bodyA := callGetGoals(tokA)
	if status != http.StatusOK || !strings.Contains(bodyA, "Alpha Secret Goal") || strings.Contains(bodyA, "Beta Secret Goal") {
		t.Fatalf("tenant-a romcp get_goals = %d %s, want only Alpha Secret Goal", status, bodyA)
	}
	status, bodyB := callGetGoals(tokB)
	if status != http.StatusOK || !strings.Contains(bodyB, "Beta Secret Goal") || strings.Contains(bodyB, "Alpha Secret Goal") {
		t.Fatalf("tenant-b romcp get_goals = %d %s, want only Beta Secret Goal", status, bodyB)
	}

	// Unscoped internal control token on /mcp/ro/factory-state fails closed in multi-tenant mode.
	status, raw = httpDoJSON(t, http.MethodPost, base+"/mcp/ro/factory-state", ctrlAuth, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "get_goals",
			"arguments": map[string]any{},
		},
	})
	if status != http.StatusForbidden {
		t.Fatalf("unscoped internal token on romcp in multi-tenant mode = %d %s, want 403", status, string(raw))
	}

	// 4. /v1/events/intake rejects unscoped static control token and accepts tenant-scoped minted token.
	status, raw = httpDoJSON(t, http.MethodPost, base+"/v1/events/intake", ctrlAuth, map[string]any{
		"event_type":    "cron.triggered",
		"schedule_name": "mt-unscoped",
	})
	if status != http.StatusForbidden {
		t.Fatalf("unscoped control token on /v1/events/intake = %d %s, want 403", status, string(raw))
	}
	status, raw = httpDoJSON(t, http.MethodPost, base+"/v1/events/intake", map[string]string{
		"Authorization": "Bearer " + tokA,
	}, map[string]any{
		"event_type":    "cron.triggered",
		"schedule_name": "mt-scoped-a",
	})
	if status != http.StatusAccepted {
		t.Fatalf("tenant-scoped token on /v1/events/intake = %d %s, want 202", status, string(raw))
	}

	// 5. romcpPlanningStateAdapter fails closed directly when no romcp tenant in ctx.
	adapter := &romcpPlanningStateAdapter{
		provider: noopPlanningProvider{},
	}
	if _, err := adapter.GetGoals(context.Background(), "", 10); err == nil {
		t.Fatal("romcpPlanningStateAdapter.GetGoals without tenant succeeded in multi-tenant mode, want error")
	}
	if _, err := adapter.GetPlanStatus(romcp.ContextWithTenantID(context.Background(), "tenant-a"), "", "", 10); err != nil {
		t.Fatalf("romcpPlanningStateAdapter.GetPlanStatus with tenant failed: %v", err)
	}

	_ = time.Second
}

type noopPlanningProvider struct{}

func (noopPlanningProvider) GetGoals(_ context.Context, _ string, _ int) (any, error) {
	return map[string]any{"goals": []any{}}, nil
}

func (noopPlanningProvider) GetPlanStatus(_ context.Context, _, _ string, _ int) (any, error) {
	return map[string]any{"changes": []any{}}, nil
}

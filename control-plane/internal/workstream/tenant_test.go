package workstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type tenantCaptureApprovalStore struct {
	*InMemoryApprovalStore
	mu              sync.Mutex
	createCtxTenant string
}

func (s *tenantCaptureApprovalStore) Create(ctx context.Context, item PendingApproval) (PendingApproval, error) {
	s.mu.Lock()
	s.createCtxTenant = TenantIDFromContext(ctx)
	s.mu.Unlock()
	return s.InMemoryApprovalStore.Create(ctx, item)
}

type tenantCaptureBudgetProvider struct {
	mu           sync.Mutex
	seenTenantID string
}

func (b *tenantCaptureBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, _ string) (BudgetSnapshot, error) {
	b.mu.Lock()
	b.seenTenantID = TenantIDFromContext(ctx)
	b.mu.Unlock()
	return BudgetSnapshot{WorkstreamID: workstreamID, SpentUSD: 1.0, LimitUSD: 20.0, RemainingUSD: 19.0}, nil
}

type tenantCaptureEmitter struct {
	recordingEmitter
	mu             sync.Mutex
	seenCtxTenants []string
}

func (e *tenantCaptureEmitter) EmitEvent(ctx context.Context, ev HatchetEvent) (EmitResult, error) {
	e.mu.Lock()
	e.seenCtxTenants = append(e.seenCtxTenants, TenantIDFromContext(ctx))
	e.mu.Unlock()
	return e.recordingEmitter.EmitEvent(ctx, ev)
}

func TestWorkstream_MultiTenantFailClosedAndApprovalPropagation(t *testing.T) {
	sub := &recordingSubmitter{}
	budget := &tenantCaptureBudgetProvider{}
	approvals := &tenantCaptureApprovalStore{InMemoryApprovalStore: NewInMemoryApprovalStore()}
	grants := map[string]TokenGrant{
		"tok-tenant-a": {
			TenantID:     "tenant-a",
			Job:          "ONS-701",
			Attempt:      1,
			Flow:         "mcp",
			WorkstreamID: "ws-tenant-a",
			WorkClass:    workclass.PresetPlannerSteward,
			SpawnDepth:   0,
		},
		"tok-tenant-b": {
			TenantID:     "tenant-b",
			Job:          "ONS-702",
			Attempt:      1,
			Flow:         "mcp",
			WorkstreamID: "ws-tenant-b",
			WorkClass:    workclass.PresetPlannerSteward,
			SpawnDepth:   0,
		},
		"tok-missing-tenant": {
			Job:          "ONS-703",
			Attempt:      1,
			Flow:         "mcp",
			WorkstreamID: "ws-no-tenant",
			WorkClass:    workclass.PresetPlannerSteward,
			SpawnDepth:   0,
		},
	}

	auth := &IntrospectAuthenticator{
		MultiTenant: true,
		Introspect: func(_ context.Context, token string) (*TokenGrant, error) {
			g, ok := grants[token]
			if !ok {
				return nil, nil
			}
			cp := g
			return &cp, nil
		},
	}

	srv, err := NewMCPServer(MCPConfig{
		MultiTenant:   true,
		Authenticator: auth,
		SpawnerConfig: SpawnerConfig{
			Policy:    mustLoadPresets(t),
			Submitter: sub,
			Budget:    budget,
			Approvals: approvals,
		},
	})
	if err != nil {
		t.Fatalf("NewMCPServer: %v", err)
	}

	// 1. Empty TenantID in multi-tenant mode fails closed 403.
	rec, resp := callSpawnMCP(t, srv, "w1", "tok-missing-tenant", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Should fail closed",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("empty tenant spawn status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	if te := decodeTypedError(t, resp); te.Code != ErrCodeUnauthorizedCaller {
		t.Fatalf("empty tenant error code = %q, want %q", te.Code, ErrCodeUnauthorizedCaller)
	}
	if len(sub.list()) != 0 {
		t.Fatalf("empty tenant submitted %d workstreams, want 0", len(sub.list()))
	}

	// 2. Valid tenant-a spawn propagates TenantID everywhere and overwrites forged metadata["tenant_id"].
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-tenant-a", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Tenant A feature",
		"metadata": map[string]any{
			"tenant_id":            "tenant-evil",
			"workstream.tenant_id": "tenant-evil",
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("tenant-a spawn status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	out := decodeSpawnResult(t, resp)
	if out.TenantID != "tenant-a" || out.Correlation.TenantID != "tenant-a" {
		t.Fatalf("spawn response tenant = %q / corr=%q, want tenant-a", out.TenantID, out.Correlation.TenantID)
	}
	if out.Metadata["tenant_id"] != "tenant-a" || out.Metadata["workstream.tenant_id"] != "tenant-a" {
		t.Fatalf("forged metadata tenant_id not overwritten: %+v", out.Metadata)
	}
	if budget.seenTenantID != "tenant-a" {
		t.Fatalf("BudgetProvider ctx tenant = %q, want tenant-a", budget.seenTenantID)
	}
	subs := sub.list()
	if len(subs) != 1 || subs[0].TenantID != "tenant-a" || subs[0].Correlation.TenantID != "tenant-a" {
		t.Fatalf("submission tenant mismatch: %+v", subs)
	}

	// 3. PendingApproval creation propagates TenantID in both item and ctx, and enforces tenant-scoped List/Get.
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-tenant-a", map[string]any{
		"workclass": workclass.PresetArchBoundary,
		"title":     "Tenant A boundary change",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("tenant-a arch-boundary status = %d, want 403", rec.Code)
	}
	teA := decodeTypedError(t, resp)
	if teA.PendingApproval == nil || teA.PendingApproval.TenantID != "tenant-a" {
		t.Fatalf("pending approval tenant = %+v, want tenant-a", teA.PendingApproval)
	}
	if approvals.createCtxTenant != "tenant-a" {
		t.Fatalf("PendingApprovalStore.Create ctx tenant = %q, want tenant-a", approvals.createCtxTenant)
	}

	rec, resp = callSpawnMCP(t, srv, "w1", "tok-tenant-b", map[string]any{
		"workclass": workclass.PresetArchBoundary,
		"title":     "Tenant B boundary change",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("tenant-b arch-boundary status = %d, want 403", rec.Code)
	}
	teB := decodeTypedError(t, resp)
	if teB.PendingApproval == nil || teB.PendingApproval.TenantID != "tenant-b" {
		t.Fatalf("pending approval B tenant = %+v, want tenant-b", teB.PendingApproval)
	}

	ctxA := ContextWithTenantID(context.Background(), "tenant-a")
	ctxB := ContextWithTenantID(context.Background(), "tenant-b")

	listA := approvals.List(ctxA)
	listB := approvals.List(ctxB)
	if len(listA) != 1 || listA[0].ID != teA.PendingApprovalID || listA[0].TenantID != "tenant-a" {
		t.Fatalf("List(ctxA) = %+v, want only tenant-a approval", listA)
	}
	if len(listB) != 1 || listB[0].ID != teB.PendingApprovalID || listB[0].TenantID != "tenant-b" {
		t.Fatalf("List(ctxB) = %+v, want only tenant-b approval", listB)
	}
	if _, ok := approvals.Get(ctxA, teB.PendingApprovalID); ok {
		t.Fatalf("cross-tenant Get(ctxA, approvalB) succeeded, want false")
	}
	if got, ok := approvals.Get(ctxA, teA.PendingApprovalID); !ok || got.TenantID != "tenant-a" {
		t.Fatalf("same-tenant Get(ctxA, approvalA) = (%+v, %t), want tenant-a", got, ok)
	}

	// 4. Direct Spawner.Spawn with MultiTenant=true and empty CallerIdentity.TenantID fails closed.
	_, directErr := srv.Spawner().Spawn(context.Background(), CallerIdentity{
		Worker:       "w1",
		Job:          "ONS-direct",
		WorkstreamID: "ws-direct",
		WorkClass:    workclass.PresetPlannerSteward,
	}, SpawnWorkstreamRequest{
		WorkClass: workclass.PresetAutonomousFeature,
		Title:     "Direct without tenant",
	})
	if directErr == nil || directErr.HTTPStatus != http.StatusForbidden || directErr.Code != ErrCodeUnauthorizedCaller {
		t.Fatalf("direct empty-tenant Spawn = %+v, want 403 unauthorized_caller", directErr)
	}
}

func TestWorkstream_SingleTenantDefaultsToDefaultTenant(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-legacy": {
			Job:          "ONS-800",
			Attempt:      1,
			Flow:         "mcp",
			WorkstreamID: "ws-legacy",
			WorkClass:    workclass.PresetPlannerSteward,
		},
	}
	srv, sub, _, _, _ := newTestMCPServer(t, grants, SpawnerConfig{})
	rec, resp := callSpawnMCP(t, srv, "w1", "tok-legacy", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Single-tenant default",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("single-tenant spawn status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	out := decodeSpawnResult(t, resp)
	if out.TenantID != DefaultTenantID || out.Metadata["tenant_id"] != DefaultTenantID {
		t.Fatalf("single-tenant spawn tenant = %q meta=%+v, want %q", out.TenantID, out.Metadata, DefaultTenantID)
	}
	subs := sub.list()
	if len(subs) != 1 || subs[0].TenantID != DefaultTenantID {
		t.Fatalf("single-tenant submission tenant = %+v, want %q", subs, DefaultTenantID)
	}
}

func TestIntakeHandler_MultiTenantFailClosedAndTenantScopedDedupe(t *testing.T) {
	emitter := &tenantCaptureEmitter{}
	var onEventTenants []string

	h, err := NewIntakeHandler(IntakeConfig{
		Token:       "static-intake-secret",
		MultiTenant: true,
		Introspect: func(_ context.Context, tok string) (*TokenGrant, error) {
			switch tok {
			case "tok-tenant-a":
				return &TokenGrant{TenantID: "tenant-a", Job: "intake-a", Flow: "intake"}, nil
			case "tok-tenant-b":
				return &TokenGrant{TenantID: "tenant-b", Job: "intake-b", Flow: "intake"}, nil
			case "tok-no-tenant":
				return &TokenGrant{Job: "intake-x", Flow: "intake"}, nil
			default:
				return nil, nil
			}
		},
		Emitter: emitter,
		OnEvent: func(ctx context.Context, ev NormalizedEvent) {
			onEventTenants = append(onEventTenants, TenantIDFromContext(ctx)+":"+ev.TenantID)
		},
	})
	if err != nil {
		t.Fatalf("NewIntakeHandler: %v", err)
	}

	payload := `{"event_type":"alert.fired","source":"openobserve","fingerprint":"shared-fp-1","tenant_id":"forged-tenant"}`

	// 1. Unscoped static token without verified tenant context fails closed 403.
	req := httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(payload))
	req.Header.Set("Authorization", "Bearer static-intake-secret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unscoped static intake token status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Introspected token without tenant_id fails closed 403.
	req = httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(payload))
	req.Header.Set("Authorization", "Bearer tok-no-tenant")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing tenant introspected token status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Tenant A token succeeds, stamps authoritative tenant-a (ignoring forged payload tenant_id).
	req = httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(payload))
	req.Header.Set("Authorization", "Bearer tok-tenant-a")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("tenant-a intake status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 4. Tenant B token with the SAME fingerprint is NOT suppressed by Tenant A's cooldown.
	req = httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(payload))
	req.Header.Set("Authorization", "Bearer tok-tenant-b")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("tenant-b intake status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `"suppressed"`) {
		t.Fatalf("tenant-b was suppressed by tenant-a dedupe entry: %s", rec.Body.String())
	}

	emitted := emitter.list()
	if len(emitted) != 2 {
		t.Fatalf("emitted %d events, want 2", len(emitted))
	}
	if emitted[0].TenantID != "tenant-a" || emitted[0].Correlation.TenantID != "tenant-a" {
		t.Errorf("event[0] tenant mismatch: %+v", emitted[0])
	}
	if emitted[1].TenantID != "tenant-b" || emitted[1].Correlation.TenantID != "tenant-b" {
		t.Errorf("event[1] tenant mismatch: %+v", emitted[1])
	}
	if len(emitter.seenCtxTenants) != 2 || emitter.seenCtxTenants[0] != "tenant-a" || emitter.seenCtxTenants[1] != "tenant-b" {
		t.Errorf("emitter ctx tenants = %v, want [tenant-a tenant-b]", emitter.seenCtxTenants)
	}
	if len(onEventTenants) != 2 || onEventTenants[0] != "tenant-a:tenant-a" || onEventTenants[1] != "tenant-b:tenant-b" {
		t.Errorf("onEvent tenants = %v, want [tenant-a:tenant-a tenant-b:tenant-b]", onEventTenants)
	}

	// 5. Single-tenant mode defaults static token to DefaultTenantID ("default").
	stEmitter := &tenantCaptureEmitter{}
	stHandler, err := NewIntakeHandler(IntakeConfig{
		Token:   "static-intake-secret",
		Emitter: stEmitter,
	})
	if err != nil {
		t.Fatalf("single-tenant NewIntakeHandler: %v", err)
	}
	req = httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(payload))
	req.Header.Set("Authorization", "Bearer static-intake-secret")
	rec = httptest.NewRecorder()
	stHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("single-tenant intake status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	stEvents := stEmitter.list()
	if len(stEvents) != 1 || stEvents[0].TenantID != DefaultTenantID || stEmitter.seenCtxTenants[0] != DefaultTenantID {
		t.Fatalf("single-tenant intake tenant mismatch: events=%+v ctx=%v", stEvents, stEmitter.seenCtxTenants)
	}
}

func TestIntakeHandler_MTLSClientCertTenantExtraction(t *testing.T) {
	emitter := &tenantCaptureEmitter{}
	h, err := NewIntakeHandler(IntakeConfig{
		MultiTenant: true,
		AllowMTLS:   true,
		MTLSTenantMap: map[string]string{
			"webhook.mapped.internal": "tenant-mapped",
		},
		Introspect: func(_ context.Context, tok string) (*TokenGrant, error) {
			if tok == "tok-tenant-b" {
				return &TokenGrant{TenantID: "tenant-b", Job: "intake-b", Flow: "intake"}, nil
			}
			return nil, nil
		},
		Emitter: emitter,
	})
	if err != nil {
		t.Fatalf("NewIntakeHandler: %v", err)
	}

	makeMTLSReq := func(leaf *x509.Certificate, fp string) *http.Request {
		body := `{"event_type":"alert.fired","source":"openobserve","fingerprint":"` + fp + `"}`
		req := httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(body))
		req.TLS = &tls.ConnectionState{
			HandshakeComplete: true,
			VerifiedChains:    [][]*x509.Certificate{{leaf}},
		}
		return req
	}

	spiffeURI, _ := url.Parse("spiffe://cluster.local/tenant/tenant-spiffe/sa/intake")
	cases := []struct {
		name       string
		cert       *x509.Certificate
		wantStatus int
		wantTenant string
	}{
		{
			name:       "explicit MTLSTenantMap via DNS SAN",
			cert:       &x509.Certificate{DNSNames: []string{"webhook.mapped.internal"}},
			wantStatus: http.StatusAccepted,
			wantTenant: "tenant-mapped",
		},
		{
			name:       "SPIFFE URI SAN tenant",
			cert:       &x509.Certificate{URIs: []*url.URL{spiffeURI}},
			wantStatus: http.StatusAccepted,
			wantTenant: "tenant-spiffe",
		},
		{
			name:       "OU tenant tag",
			cert:       &x509.Certificate{Subject: pkix.Name{CommonName: "relay-1", OrganizationalUnit: []string{"tenant:tenant-ou"}}},
			wantStatus: http.StatusAccepted,
			wantTenant: "tenant-ou",
		},
		{
			name:       "CN tenant tag",
			cert:       &x509.Certificate{Subject: pkix.Name{CommonName: "tenant:tenant-cn/relay"}},
			wantStatus: http.StatusAccepted,
			wantTenant: "tenant-cn",
		},
		{
			name:       "cert with no tenant identity fails closed",
			cert:       &x509.Certificate{DNSNames: []string{"unmapped.internal"}, Subject: pkix.Name{CommonName: "plain-client"}},
			wantStatus: http.StatusForbidden,
		},
	}

	emittedBefore := 0
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, makeMTLSReq(tc.cert, "fp-"+tc.name))
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantStatus == http.StatusAccepted {
				evs := emitter.list()
				if len(evs) != emittedBefore+1 {
					t.Fatalf("emitted count = %d, want %d (case %d)", len(evs), emittedBefore+1, i)
				}
				if got := evs[emittedBefore].TenantID; got != tc.wantTenant {
					t.Fatalf("emitted tenant = %q, want %q", got, tc.wantTenant)
				}
				emittedBefore++
			}
		})
	}

	// Mismatched mTLS cert tenant vs bearer token tenant MUST fail closed 403.
	req := makeMTLSReq(&x509.Certificate{Subject: pkix.Name{OrganizationalUnit: []string{"tenant:tenant-a"}}}, "fp-mismatch")
	req.Header.Set("Authorization", "Bearer tok-tenant-b")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mTLS/bearer tenant mismatch status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
}

func TestWorkstream_InMemoryRuntimeStateAndSpawnerTenantIsolation(t *testing.T) {
	tightCat, err := workclass.ParseOverlay([]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"budget":{"concurrency":1}}}}`))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	restrictedCat, err := workclass.ParseOverlay([]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"budget":{"concurrency":1},"scope":{"repos":["restricted/service"]}}}}`))
	if err != nil {
		t.Fatalf("ParseOverlay restricted: %v", err)
	}
	state := NewInMemoryRuntimeState()
	sub := &recordingSubmitter{}
	var spawnedEvents []string

	spawner := NewSpawner(SpawnerConfig{
		Policy:       workclass.NewPolicyEvaluator(tightCat),
		RuntimeState: state,
		Submitter:    sub,
		MultiTenant:  true,
		WorkClassResolver: func(_ context.Context, tenantID string) (*workclass.Catalog, error) {
			if tenantID == "tenant-restricted" {
				return restrictedCat, nil
			}
			return tightCat, nil
		},
		OnWorkstreamSpawned: func(_ context.Context, resp SpawnWorkstreamResponse, _ SpawnWorkstreamRequest) {
			spawnedEvents = append(spawnedEvents, resp.TenantID+":"+resp.WorkstreamID)
		},
	})

	callerA := CallerIdentity{
		TenantID:     "tenant-a",
		Worker:       "w1",
		Job:          "job-a",
		WorkstreamID: "ws-a",
		WorkClass:    workclass.PresetPlannerSteward,
	}
	callerB := CallerIdentity{
		TenantID:     "tenant-b",
		Worker:       "w1",
		Job:          "job-b",
		WorkstreamID: "ws-b",
		WorkClass:    workclass.PresetPlannerSteward,
	}

	// Tenant A takes its 1/1 concurrency slot.
	respA, te := spawner.Spawn(context.Background(), callerA, SpawnWorkstreamRequest{
		WorkClass: workclass.PresetAutonomousFeature,
		Title:     "A1",
	})
	if te != nil {
		t.Fatalf("tenant-a first spawn failed: %+v", te)
	}

	// Tenant A second spawn hits max_concurrent=1.
	if _, te2 := spawner.Spawn(context.Background(), callerA, SpawnWorkstreamRequest{
		WorkClass: workclass.PresetAutonomousFeature,
		Title:     "A2",
	}); te2 == nil || te2.Code != ErrCodeConcurrencyExceeded {
		t.Fatalf("tenant-a second spawn = %+v, want ErrCodeConcurrencyExceeded", te2)
	}

	// Tenant B MUST NOT be starved by Tenant A's active run.
	respB, teB := spawner.Spawn(context.Background(), callerB, SpawnWorkstreamRequest{
		WorkClass: workclass.PresetAutonomousFeature,
		Title:     "B1",
	})
	if teB != nil {
		t.Fatalf("tenant-b spawn was starved by tenant-a: %+v", teB)
	}

	// Completing Tenant A frees Tenant A without disturbing Tenant B.
	state.RecordCompleteForTenant("tenant-a", respA.WorkstreamID)
	mA, _ := state.WorkClassMetrics(ContextWithTenantID(context.Background(), "tenant-a"), workclass.PresetAutonomousFeature, "")
	mB, _ := state.WorkClassMetrics(ContextWithTenantID(context.Background(), "tenant-b"), workclass.PresetAutonomousFeature, "")
	if mA.ActiveRuns != 0 || mB.ActiveRuns != 1 {
		t.Fatalf("metrics after tenant-a complete: mA=%+v mB=%+v, want 0 and 1", mA, mB)
	}

	// WorkClassResolver enforces tenant-specific repo scope override.
	callerR := CallerIdentity{
		TenantID:     "tenant-restricted",
		Worker:       "w1",
		Job:          "job-r",
		WorkstreamID: "ws-r",
		WorkClass:    workclass.PresetPlannerSteward,
	}
	if _, teR := spawner.Spawn(context.Background(), callerR, SpawnWorkstreamRequest{
		WorkClass: workclass.PresetAutonomousFeature,
		Title:     "Out of scope",
		Repo:      "other/repo",
	}); teR == nil || teR.Code != ErrCodeRepoOutOfScope {
		t.Fatalf("restricted tenant out-of-scope spawn = %+v, want ErrCodeRepoOutOfScope", teR)
	}

	if len(spawnedEvents) != 2 || spawnedEvents[0] != "tenant-a:"+respA.WorkstreamID || spawnedEvents[1] != "tenant-b:"+respB.WorkstreamID {
		t.Fatalf("OnWorkstreamSpawned callbacks = %v", spawnedEvents)
	}
}

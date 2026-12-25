package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

func seedMultiTenantDB(t *testing.T, dbPath string) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("seed store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	if err := st.System(ctx, func(sys system.Repos) error {
		for _, tid := range []domain.TenantID{"tenant-a", "tenant-b"} {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     tid,
				Slug:   string(tid),
				Name:   string(tid),
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   "authentik_proxy",
			Subject:  "uid-appr-a",
			TenantID: "tenant-a",
			Roles:    []domain.Role{domain.RoleOperator, domain.RoleApprover},
		}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   "authentik_proxy",
			Subject:  "uid-appr-b",
			TenantID: "tenant-b",
			Roles:    []domain.Role{domain.RoleOperator, domain.RoleApprover},
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants/memberships: %v", err)
	}

	// Seed a deferred HITLApproval + matching AttentionItem and a WorkstreamFlow +
	// Workstream + runtime gate in tenant-a for OnGateResolved verification.
	if err := st.WithTx(ctx, "tenant-a", func(repos store.Repos) error {
		if _, err := repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 "hitl-resume-1",
			Status:             domain.HITLApprovalPending,
			RequestedWorkClass: "arch-boundary",
			CallerWorkClass:    "planner-steward",
			CallerWorker:       "worker-1",
			CallerJob:          "job-parent",
			ParentWorkstreamID: "ws-parent-1",
			ChildSpawnDepth:    1,
			Repository:         "acme-a/app",
			Title:              "Modify boundary",
			TargetPaths:        []string{".ael/system.k"},
			DenialReason:       "signed_approval_required",
			Message:            "requires human approver",
			CreatedAt:          time.Now().UTC(),
		}); err != nil {
			return err
		}
		if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "hitl-resume-1",
			Kind:         domain.AttentionKindHITLGate,
			Category:     domain.AttentionCategoryRuntime,
			Source:       "spawn_workstream",
			Severity:     domain.SeverityHigh,
			Title:        "Approve arch-boundary spawn",
			Status:       domain.AttentionStatusPending,
			DecisionMode: domain.DecisionModeRuntimeHITL,
			WorkstreamID: "ws-parent-1",
		}); err != nil {
			return err
		}

		flow, err := repos.Catalog.CreateFlow(ctx, domain.WorkstreamFlow{
			ID:        "flow-two-stage",
			Slug:      "two-stage",
			Name:      "Two Stage Flow",
			WorkClass: "autonomous-feature",
			Enabled:   true,
			Steps: []domain.FlowStep{
				{ID: "plan", Name: "Plan", Kind: "plan", WorkClass: "planner-steward"},
				{ID: "implement", Name: "Implement", Kind: "execute", WorkClass: "autonomous-feature"},
			},
		})
		if err != nil {
			return err
		}
		if _, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:           "ws-flow-1",
			Kind:         "engineering",
			Status:       domain.WorkstreamStatusWaitingHITL,
			Repository:   "acme-a/app",
			FlowID:       flow.ID,
			CurrentStage: "plan",
		}); err != nil {
			return err
		}
		if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "gate-flow-1",
			Kind:         domain.AttentionKindHITLGate,
			Category:     domain.AttentionCategoryRuntime,
			Source:       "flow-engine",
			Severity:     domain.SeverityMedium,
			Title:        "Advance flow to implement stage",
			Status:       domain.AttentionStatusPending,
			DecisionMode: domain.DecisionModeRuntimeHITL,
			WorkstreamID: "ws-flow-1",
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenant-a HITL/flow: %v", err)
	}
}

func TestSecurityMultiTenantAllRoleIntegration(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "mt.db")
	seedMultiTenantDB(t, dbPath)

	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "nono-pass-mt")
	caCert, caKey := writeTempCA(t, dir)
	bundlesDir := filepath.Join(dir, "bundles")
	const ctrlSecret = "mt-ctrl-secret-value-999"

	var otlpMu sync.Mutex
	var otlpPaths []string
	var otlpTraceparents []string
	var otlpBodies []string
	fakeOTLP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		otlpMu.Lock()
		otlpPaths = append(otlpPaths, r.URL.Path)
		otlpTraceparents = append(otlpTraceparents, r.Header.Get("traceparent"))
		otlpBodies = append(otlpBodies, string(raw))
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer fakeOTLP.Close()

	fakeHatchet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata":{"id":"evt-mt-1"}}`))
	}))
	defer fakeHatchet.Close()

	addrs := startRole(t, []string{
		"-role=all",
		"-multi-tenant",
		"-deploy-env=staging-mt",
		"-control-listen=127.0.0.1:0",
		"-egress-listen=127.0.0.1:0",
		"-acp-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-control-token=" + ctrlSecret,
		"-require-mfa",
		"-trust-proxy-headers",
		"-trusted-proxy-cidrs=127.0.0.1/32",
		"-proxy-auth-enable",
		"-proxy-operator-groups=operators",
		"-proxy-approver-groups=approvers",
		"-bundles-dir=" + bundlesDir,
		"-otlp-endpoint=" + fakeOTLP.URL,
		"-hatchet-url=" + fakeHatchet.URL,
		"-hatchet-tenant=hatchet-t1",
		"-hatchet-token=hatchet-tok-1",
		"-nono=127.0.0.1:17690",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})

	ctrlBase := "http://" + addrs.Control
	ctrlAuth := map[string]string{"Authorization": "Bearer " + ctrlSecret}
	proxyHdrs := func(uid, user, tenant, groups, amr string, withOrigin bool) map[string]string {
		h := map[string]string{
			"X-authentik-uid":       uid,
			"X-authentik-username":  user,
			"X-authentik-email":     user + "@example.com",
			"X-authentik-groups":    groups,
			"X-authentik-tenant-id": tenant,
		}
		if amr != "" {
			h["X-authentik-amr"] = amr
		}
		if withOrigin {
			h["Origin"] = ctrlBase
		}
		return h
	}

	// 1. Mint tenant-scoped attempt tokens for tenant-a and tenant-b.
	mintToken := func(tenantID, job, wsID string) string {
		t.Helper()
		status, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", ctrlAuth, map[string]any{
			"tenant_id":     tenantID,
			"job":           job,
			"attempt":       2,
			"flow":          "engineering",
			"workstream_id": wsID,
		})
		if status != http.StatusOK && status != http.StatusCreated {
			t.Fatalf("mint token (%s): %d %s", tenantID, status, string(raw))
		}
		var resp struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil || resp.Token == "" {
			t.Fatalf("decode minted token (%s): %v %s", tenantID, err, string(raw))
		}
		return resp.Token
	}
	tokA := mintToken("tenant-a", "job-a-1", "ws-a-1")
	tokB := mintToken("tenant-b", "job-b-1", "ws-b-1")

	// 2. Cross-tenant isolation on /api/v1/bundles/* and /api/v1/checkpoints/*.
	doRaw := func(method, url string, hdrs map[string]string, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}

	// Unscoped static control token in MultiTenant mode MUST fail closed 403 on bundles.
	if stCode, _ := doRaw(http.MethodPut, ctrlBase+"/api/v1/bundles/demo/b1.bundle", ctrlAuth, "data"); stCode != http.StatusForbidden {
		t.Fatalf("unscoped static token PUT /api/v1/bundles = %d, want 403", stCode)
	}
	// Tenant A uploads bundle & checkpoint; Tenant A reads; Tenant B gets 404.
	if stCode, b := doRaw(http.MethodPut, ctrlBase+"/api/v1/bundles/demo/b1.bundle", map[string]string{"Authorization": "Bearer " + tokA}, "tenant-a-bundle"); stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("tenant-a PUT bundle = %d %s", stCode, string(b))
	}
	if stCode, b := doRaw(http.MethodGet, ctrlBase+"/api/v1/bundles/demo/b1.bundle", map[string]string{"Authorization": "Bearer " + tokA}, ""); stCode != http.StatusOK || string(b) != "tenant-a-bundle" {
		t.Fatalf("tenant-a GET bundle = %d %q", stCode, string(b))
	}
	if stCode, _ := doRaw(http.MethodGet, ctrlBase+"/api/v1/bundles/demo/b1.bundle", map[string]string{"Authorization": "Bearer " + tokB}, ""); stCode != http.StatusNotFound {
		t.Fatalf("cross-tenant GET bundle = %d, want 404", stCode)
	}
	if stCode, b := doRaw(http.MethodPut, ctrlBase+"/api/v1/checkpoints/sess-1/ckpt-1.tar", map[string]string{"Authorization": "Bearer " + tokA}, "tenant-a-ckpt"); stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("tenant-a PUT checkpoint = %d %s", stCode, string(b))
	}
	if stCode, _ := doRaw(http.MethodGet, ctrlBase+"/api/v1/checkpoints/sess-1/ckpt-1.tar", map[string]string{"Authorization": "Bearer " + tokB}, ""); stCode != http.StatusNotFound {
		t.Fatalf("cross-tenant GET checkpoint = %d, want 404", stCode)
	}

	// 3. acp-broker cross-worker resume/transcript & snapshot routes (/v1/workstreams/*/sessions* & /v1/snapshots*).
	metaPayload := `{"session_id":"sess-x","workstream_id":"ws-x","status":"running","agent":"claude"}`
	if stCode, b := doRaw(http.MethodPut, ctrlBase+"/v1/workstreams/ws-x/sessions/sess-x/metadata", map[string]string{
		"Authorization": "Bearer " + tokA,
		"Content-Type":  "application/json",
	}, metaPayload); stCode != http.StatusOK && stCode != http.StatusCreated {
		t.Fatalf("PUT session metadata = %d %s", stCode, string(b))
	}
	if stCode, b := doRaw(http.MethodPost, ctrlBase+"/v1/workstreams/ws-x/sessions/sess-x/events", map[string]string{
		"Authorization": "Bearer " + tokA,
		"Content-Type":  "application/json",
	}, `{"events":[{"seq":1,"type":"message","text":"hello from worker 1"}]}`); stCode != http.StatusOK && stCode != http.StatusCreated {
		t.Fatalf("POST session events = %d %s", stCode, string(b))
	}
	if stCode, b := doRaw(http.MethodGet, ctrlBase+"/v1/workstreams/ws-x/sessions/sess-x", map[string]string{"Authorization": "Bearer " + tokA}, ""); stCode != http.StatusOK || !strings.Contains(string(b), "hello from worker 1") {
		t.Fatalf("tenant-a GET session transcript = %d %s", stCode, string(b))
	}
	if stCode, _ := doRaw(http.MethodGet, ctrlBase+"/v1/workstreams/ws-x/sessions/sess-x", map[string]string{"Authorization": "Bearer " + tokB}, ""); stCode != http.StatusNotFound {
		t.Fatalf("cross-tenant GET session transcript = %d, want 404", stCode)
	}
	var snapBuf bytes.Buffer
	mw := multipart.NewWriter(&snapBuf)
	_ = mw.WriteField("metadata", `{"workstream_id":"ws-x","session_id":"sess-x","snapshot_id":"snap-1","commit_sha":"deadbeef"}`)
	pw, err := mw.CreateFormFile("bundle", "snap.bundle")
	if err != nil {
		t.Fatalf("CreateFormFile: %v", err)
	}
	_, _ = pw.Write([]byte("snapshot-bytes-a"))
	_ = mw.Close()
	stCode, snapResp := doRaw(http.MethodPost, ctrlBase+"/v1/snapshots", map[string]string{
		"Authorization": "Bearer " + tokA,
		"Content-Type":  mw.FormDataContentType(),
	}, snapBuf.String())
	if stCode != http.StatusOK && stCode != http.StatusCreated {
		t.Fatalf("POST /v1/snapshots = %d %s", stCode, string(snapResp))
	}
	var snapCreated struct {
		Ref string `json:"ref"`
	}
	if err := json.Unmarshal(snapResp, &snapCreated); err != nil || snapCreated.Ref == "" {
		t.Fatalf("decode snapshot ref: %v %s", err, string(snapResp))
	}
	if stCode, b := doRaw(http.MethodGet, ctrlBase+"/v1/snapshots/"+snapCreated.Ref, map[string]string{"Authorization": "Bearer " + tokA}, ""); stCode != http.StatusOK || !strings.Contains(string(b), "deadbeef") {
		t.Fatalf("tenant-a GET snapshot = %d %s", stCode, string(b))
	}
	if stCode, _ := doRaw(http.MethodGet, ctrlBase+"/v1/snapshots/"+snapCreated.Ref, map[string]string{"Authorization": "Bearer " + tokB}, ""); stCode != http.StatusNotFound {
		t.Fatalf("cross-tenant GET snapshot = %d, want 404", stCode)
	}

	// 4. Egress usage & budget-override: approver + MFA + tenant isolation.
	opA := proxyHdrs("uid-op-a", "op-a", "tenant-a", "operators", "mfa", true)
	apprANoMFA := proxyHdrs("uid-appr-a", "appr-a", "tenant-a", "operators|approvers", "", true)
	apprAMFA := proxyHdrs("uid-appr-a", "appr-a", "tenant-a", "operators|approvers", "pwd,mfa", true)
	apprBMFA := proxyHdrs("uid-appr-b", "appr-b", "tenant-b", "operators|approvers", "pwd,mfa", true)

	overrideBody := map[string]any{"job": "job-a-1", "add_usd": 10.0, "reason": "mfa approved bump"}
	if stCode, _ := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/egress/budget-override", opA, overrideBody); stCode != http.StatusForbidden {
		t.Fatalf("operator budget-override = %d, want 403", stCode)
	}
	if stCode, _ := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/egress/budget-override", apprANoMFA, overrideBody); stCode != http.StatusForbidden {
		t.Fatalf("approver without MFA budget-override = %d, want 403", stCode)
	}
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/egress/budget-override", apprAMFA, overrideBody); stCode != http.StatusOK {
		t.Fatalf("approver+MFA budget-override = %d %s", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/egress/usage", apprAMFA, nil); stCode != http.StatusOK || !strings.Contains(string(raw), "job-a-1") {
		t.Fatalf("tenant-a GET /api/egress/usage = %d %s", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/egress/usage", apprBMFA, nil); stCode != http.StatusOK || strings.Contains(string(raw), "job-a-1") {
		t.Fatalf("tenant-b GET /api/egress/usage leaked tenant-a job: %d %s", stCode, string(raw))
	}

	// 5. Multi-tenant /api/v1/auth/{providers,connect,revoke} and /api/v1/models.
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/models", apprAMFA, nil); stCode != http.StatusOK {
		t.Fatalf("GET /api/v1/models = %d %s", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/auth/providers", apprAMFA, nil); stCode != http.StatusOK {
		t.Fatalf("GET /api/v1/auth/providers = %d %s", stCode, string(raw))
	}

	// 6. /api/v1/tenants, /api/v1/tenants/{id}/memberships, and /api/me.
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/me", apprAMFA, nil); stCode != http.StatusOK || !strings.Contains(string(raw), `"tenant-a"`) {
		t.Fatalf("GET /api/me = %d %s", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/tenants", apprAMFA, nil); stCode != http.StatusOK || !strings.Contains(string(raw), `"tenant-a"`) || strings.Contains(string(raw), `"tenant-b"`) {
		t.Fatalf("GET /api/v1/tenants for tenant-a = %d %s", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tenants/tenant-a/memberships", apprAMFA, map[string]any{
		"issuer":  "authentik_proxy",
		"subject": "dev-a@example.com",
		"roles":   []string{"operator"},
	}); stCode != http.StatusOK && stCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/tenants/tenant-a/memberships = %d %s", stCode, string(raw))
	}
	// Cross-tenant membership mutation MUST fail closed 403.
	if stCode, _ := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tenants/tenant-b/memberships", apprAMFA, map[string]any{
		"issuer":  "authentik_proxy",
		"subject": "evil@example.com",
		"roles":   []string{"approver"},
	}); stCode != http.StatusForbidden {
		t.Fatalf("cross-tenant membership upsert = %d, want 403", stCode)
	}
	// Cross-tenant suspend/overwrite via POST /api/v1/tenants MUST fail closed 403.
	if stCode, _ := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tenants", apprAMFA, map[string]any{
		"id":     "tenant-b",
		"name":   "Suspended By A",
		"status": "suspended",
	}); stCode != http.StatusForbidden {
		t.Fatalf("cross-tenant POST /api/v1/tenants = %d, want 403", stCode)
	}

	// 7. Authenticated OTLP relay (/api/v1/telemetry/otlp/v1/traces & /v1/metrics).
	const wantTP = "00-11112222333344445555666677778888-9999aaaabbbbcccc-01"
	tracePayload := `{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"spoofed-tenant"}},{"key":"debug","value":{"stringValue":"secret ` + ctrlSecret + `"}}]},"scopeSpans":[]}]}`
	if stCode, _ := doRaw(http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/traces", nil, tracePayload); stCode != http.StatusUnauthorized {
		t.Fatalf("unauth OTLP relay = %d, want 401", stCode)
	}
	if stCode, b := doRaw(http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/traces", map[string]string{
		"Authorization": "Bearer " + tokA,
		"Content-Type":  "application/json",
		"traceparent":   wantTP,
	}, tracePayload); stCode != http.StatusAccepted {
		t.Fatalf("auth OTLP trace relay = %d %s", stCode, string(b))
	}
	if stCode, b := doRaw(http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/metrics", map[string]string{
		"Authorization": "Bearer " + ctrlSecret,
		"X-Tenant-ID":   "tenant-b",
		"Content-Type":  "application/json",
	}, `{"resourceMetrics":[{"resource":{"attributes":[]},"scopeMetrics":[]}]}`); stCode != http.StatusAccepted {
		t.Fatalf("auth OTLP metrics relay = %d %s", stCode, string(b))
	}

	otlpMu.Lock()
	foundRelayedTrace := false
	foundRelayedMetrics := false
	for i, p := range otlpPaths {
		if p == "/v1/traces" && otlpTraceparents[i] == wantTP {
			if strings.Contains(otlpBodies[i], ctrlSecret) {
				t.Errorf("OTLP relay leaked control secret in body: %s", otlpBodies[i])
			}
			if strings.Contains(otlpBodies[i], "spoofed-tenant") {
				t.Errorf("OTLP relay failed to overwrite forged tenant.id: %s", otlpBodies[i])
			}
			if strings.Contains(otlpBodies[i], `"tenant-a"`) && strings.Contains(otlpBodies[i], `"ws-a-1"`) && strings.Contains(otlpBodies[i], `"staging-mt"`) {
				foundRelayedTrace = true
			}
		}
		if p == "/v1/metrics" && strings.Contains(otlpBodies[i], `"tenant-b"`) {
			foundRelayedMetrics = true
		}
	}
	otlpMu.Unlock()
	if !foundRelayedTrace || !foundRelayedMetrics {
		t.Fatalf("expected relayed trace (%t) and metrics (%t) at collector", foundRelayedTrace, foundRelayedMetrics)
	}

	// 8. HITL OnGateResolved workstream resume & WorkstreamFlow stage advancement.
	// Tenant B cannot approve Tenant A's gate.
	if stCode, _ := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/ao/gates/hitl-resume-1/decision", apprBMFA, map[string]any{
		"decision": "approve",
		"reason":   "cross-tenant attempt",
	}); stCode != http.StatusNotFound {
		t.Fatalf("cross-tenant gate decision = %d, want 404", stCode)
	}
	// Tenant A MFA approver approves deferred HITL gate -> spawns resumed workstream.
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/ao/gates/hitl-resume-1/decision", apprAMFA, map[string]any{
		"decision": "approve",
		"reason":   "approved boundary spawn",
	}); stCode != http.StatusOK {
		t.Fatalf("HITL gate approve = %d %s", stCode, string(raw))
	}
	// Tenant A MFA approver approves flow gate -> advances ws-flow-1 from plan -> implement.
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/ao/gates/gate-flow-1/decision", apprAMFA, map[string]any{
		"decision": "approve",
		"reason":   "advance to implement",
	}); stCode != http.StatusOK {
		t.Fatalf("flow gate approve = %d %s", stCode, string(raw))
	}

	// Verify both resumed workstream & advanced flow workstream in DB!
	stCheck, err := store.Open(context.Background(), store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() { _ = stCheck.Close() }()
	if err := stCheck.Read(context.Background(), "tenant-a", func(repos store.Repos) error {
		resumed, err := repos.Execution.GetWorkstream(context.Background(), "ws-resumed-hitl-resume-1")
		if err != nil {
			return err
		}
		if resumed.ParentWorkstreamID != "ws-parent-1" || resumed.Status != domain.WorkstreamStatusQueued {
			t.Errorf("resumed workstream mismatch: %+v", resumed)
		}
		flowWS, err := repos.Execution.GetWorkstream(context.Background(), "ws-flow-1")
		if err != nil {
			return err
		}
		if flowWS.CurrentStage != "implement" || flowWS.Status != domain.WorkstreamStatusRunning {
			t.Errorf("flow workstream did not advance to implement: %+v", flowWS)
		}
		attempts, err := repos.Execution.ListExecutionAttempts(context.Background(), store.ExecutionAttemptFilter{WorkstreamID: "ws-flow-1"})
		if err != nil {
			return err
		}
		if len(attempts) == 0 {
			t.Errorf("expected execution attempt recorded for advanced flow stage")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify OnGateResolved persistence: %v", err)
	}
}

func TestSplitRoleMultiTenantEgressAndACPIsolation(t *testing.T) {
	dir := t.TempDir()
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "nono-pass-split-mt")
	caCert, caKey := writeTempCA(t, dir)
	acpCfgPath := filepath.Join(dir, "acp-gateway.json")
	writeFileStr(t, acpCfgPath, testValidACPPolicyJSON)
	const ctrlTok = "split-mt-ctrl-token"

	egAddrs := startRole(t, []string{
		"-role=egress",
		"-multi-tenant",
		"-egress-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token=" + ctrlTok,
		"-nono=127.0.0.1:17690",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})
	acpAddrs := startRole(t, []string{
		"-role=acp",
		"-multi-tenant",
		"-acp-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token=" + ctrlTok,
		"-acp-gateway-config=" + acpCfgPath,
	})

	egBase := "http://" + egAddrs.Egress
	acpBase := "http://" + acpAddrs.ACP

	// Egress role: /v1/usage without token -> 401; without tenant_id in MultiTenant -> 400; with tenant_id -> 200.
	if st, _ := httpDoJSON(t, http.MethodGet, egBase+"/v1/usage", nil, nil); st != http.StatusUnauthorized {
		t.Fatalf("egress unauth /v1/usage = %d, want 401", st)
	}
	if st, _ := httpDoJSON(t, http.MethodGet, egBase+"/v1/usage", map[string]string{"Authorization": "Bearer " + ctrlTok}, nil); st != http.StatusBadRequest {
		t.Fatalf("egress multi-tenant /v1/usage without tenant_id = %d, want 400", st)
	}
	if st, raw := httpDoJSON(t, http.MethodGet, egBase+"/v1/usage?tenant_id=tenant-a", map[string]string{"Authorization": "Bearer " + ctrlTok}, nil); st != http.StatusOK {
		t.Fatalf("egress multi-tenant /v1/usage with tenant_id = %d %s", st, string(raw))
	}
	// Egress role never serves control-plane routes.
	if st, _ := httpDoJSON(t, http.MethodGet, egBase+"/api/v1/tenants", map[string]string{"Authorization": "Bearer " + ctrlTok}, nil); st == http.StatusOK {
		t.Fatalf("egress role unexpectedly served /api/v1/tenants")
	}

	// ACP role: /v1/acp/status without token -> 401; with control token -> 200; never serves control routes.
	if st, _ := httpDoJSON(t, http.MethodGet, acpBase+"/v1/acp/status", nil, nil); st != http.StatusUnauthorized {
		t.Fatalf("acp unauth /v1/acp/status = %d, want 401", st)
	}
	if st, raw := httpDoJSON(t, http.MethodGet, acpBase+"/v1/acp/status", map[string]string{
		"Authorization": "Bearer " + ctrlTok,
		"X-Tenant-ID":   "tenant-a",
	}, nil); st != http.StatusOK {
		t.Fatalf("acp auth /v1/acp/status = %d %s", st, string(raw))
	}
	if st, _ := httpDoJSON(t, http.MethodGet, acpBase+"/api/v1/tenants", map[string]string{"Authorization": "Bearer " + ctrlTok}, nil); st == http.StatusOK {
		t.Fatalf("acp role unexpectedly served /api/v1/tenants")
	}
}

func writeFileStr(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

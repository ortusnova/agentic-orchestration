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

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
)

func TestOperatorTokenTenantAndWorkerTokenLeastPrivilege(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "worker-lp.db")
	bundlesDir := filepath.Join(dir, "bundles")
	ctx := context.Background()

	st, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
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
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}
	_ = st.Close()

	const (
		ctrlSecret     = "master-ctrl-secret-999"
		workerSecret   = "scoped-worker-secret-777"
		operatorSecret = "scoped-operator-secret-555"
	)
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "nono-pass-lp")
	caCert, caKey := writeTempCA(t, dir)

	fakeHatchet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata":{"id":"evt-1"}}`))
	}))
	defer fakeHatchet.Close()

	fakeLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-wlp","object":"chat.completion","model":"review-model","choices":[{"index":0,"message":{"role":"assistant","content":"{\"passed\":true,\"summary\":\"ok\",\"findings\":[]}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`))
	}))
	defer fakeLLM.Close()

	gwCfgFile := writeTempSecret(t, dir, "gateway-config.json", `{
		"backends": {
			"local-review": {
				"base_url": "`+fakeLLM.URL+`/v1",
				"allow_http": true,
				"protocol": "openai-chat",
				"transport": "direct",
				"billing_mode": "local",
				"timeout": "10s"
			}
		},
		"aliases": {
			"review": [{"backend": "local-review", "model": "review-model"}]
		}
	}`)

	addrs := startRole(t, []string{
		"-role=all",
		"-deploy-env=test-lp",
		"-control-listen=127.0.0.1:0",
		"-egress-listen=127.0.0.1:0",
		"-acp-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-bundles-dir=" + bundlesDir,
		"-control-token=" + ctrlSecret,
		"-worker-token=" + workerSecret,
		"-operator-token=" + operatorSecret,
		"-operator-token-tenant=tenant-a",
		"-dispatcher-enable=true",
		"-hatchet-url=" + fakeHatchet.URL,
		"-hatchet-tenant=hatchet-t1",
		"-hatchet-token=hatchet-tok-1",
		"-nono=127.0.0.1:17695",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-gateway-config=" + gwCfgFile,
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})

	ctrlBase := "http://" + addrs.Control
	egressBase := "http://" + addrs.Egress
	acpBase := "http://" + addrs.ACP

	doRaw := func(method, target string, hdrs map[string]string, body string) (int, []byte) {
		t.Helper()
		req, reqErr := http.NewRequestWithContext(ctx, method, target, strings.NewReader(body))
		if reqErr != nil {
			t.Fatalf("new request: %v", reqErr)
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		resp, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			t.Fatalf("%s %s: %v", method, target, doErr)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, raw
	}

	opHdrs := map[string]string{"Authorization": "Bearer " + operatorSecret}
	workerHdrs := map[string]string{"Authorization": "Bearer " + workerSecret}

	// 1. Static -operator-token in multi-tenant mode defaults cleanly to -default-tenant-id ("tenant-a")
	//    and CANNOT switch tenants via X-Tenant-ID header.
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/me", opHdrs, nil); stCode != http.StatusOK || !strings.Contains(string(raw), `"tenant-a"`) {
		t.Fatalf("operator-token GET /api/me = %d %s, want 200 with tenant-a", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/inbox", opHdrs, nil); stCode != http.StatusOK {
		t.Fatalf("operator-token GET /api/v1/inbox = %d %s, want 200", stCode, string(raw))
	}
	if stCode, _ := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/me", map[string]string{
		"Authorization": "Bearer " + operatorSecret,
		"X-Tenant-ID":   "tenant-b",
	}, nil); stCode != http.StatusForbidden {
		t.Fatalf("operator-token cross-tenant X-Tenant-ID = %d, want 403", stCode)
	}

	// 2. Worker token SUCCEEDS on worker-fabric routes:
	//    2a. POST /api/v1/tokens/mint -> 201 Created
	mintCode, mintRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", workerHdrs, map[string]any{
		"tenant_id": "tenant-a",
		"job":       "worker-job-1",
		"attempt":   1,
		"flow":      "engineering",
	})
	if mintCode != http.StatusCreated && mintCode != http.StatusOK {
		t.Fatalf("worker-token POST /api/v1/tokens/mint = %d %s, want 201", mintCode, string(mintRaw))
	}
	var minted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(mintRaw, &minted); err != nil || minted.Token == "" {
		t.Fatalf("decode minted token: %v %s", err, string(mintRaw))
	}

	//    2b. Bundles & Checkpoints PUT/GET using freshly minted tenant-scoped tokens -> 201/200
	if stCode, raw := doRaw(http.MethodPut, ctrlBase+"/api/v1/bundles/wlp/seed.bundle", map[string]string{
		"Authorization": "Bearer " + minted.Token,
	}, "bundle-payload"); stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("minted-token PUT /api/v1/bundles = %d %s", stCode, string(raw))
	}
	if stCode, raw := doRaw(http.MethodGet, ctrlBase+"/api/v1/bundles/wlp/seed.bundle", map[string]string{
		"Authorization": "Bearer " + minted.Token,
	}, ""); stCode != http.StatusOK || string(raw) != "bundle-payload" {
		t.Fatalf("minted-token GET /api/v1/bundles = %d %q", stCode, string(raw))
	}
	ckptMintCode, ckptMintRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", workerHdrs, map[string]any{
		"tenant_id": "tenant-a",
		"job":       "ckpt-worker-1",
		"attempt":   1,
		"flow":      "checkpoints",
	})
	if ckptMintCode != http.StatusCreated && ckptMintCode != http.StatusOK {
		t.Fatalf("worker-token mint checkpoints token = %d %s", ckptMintCode, string(ckptMintRaw))
	}
	var ckptMinted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(ckptMintRaw, &ckptMinted); err != nil || ckptMinted.Token == "" {
		t.Fatalf("decode checkpoints minted token: %v %s", err, string(ckptMintRaw))
	}
	if stCode, raw := doRaw(http.MethodPut, ctrlBase+"/api/v1/checkpoints/wlp/ckpt-1", map[string]string{
		"Authorization": "Bearer " + ckptMinted.Token,
	}, "ckpt-payload"); stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("minted-token PUT /api/v1/checkpoints = %d %s", stCode, string(raw))
	}
	if stCode, raw := doRaw(http.MethodGet, ctrlBase+"/api/v1/checkpoints/wlp/ckpt-1", map[string]string{
		"Authorization": "Bearer " + ckptMinted.Token,
	}, ""); stCode != http.StatusOK || string(raw) != "ckpt-payload" {
		t.Fatalf("minted-token GET /api/v1/checkpoints = %d %q", stCode, string(raw))
	}

	//    2b-ii. Interactive session callback POST /api/v1/sessions/{id}/broker using freshly minted
	//           flow="session" token (tenant-a) succeeds!
	sessCreateCode, sessCreateRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/sessions", opHdrs, map[string]any{
		"workspace_uri": "scratch://wlp-session",
		"profile":       "standard",
	})
	if sessCreateCode != http.StatusCreated && sessCreateCode != http.StatusOK {
		t.Fatalf("operator POST /api/v1/sessions = %d %s", sessCreateCode, string(sessCreateRaw))
	}
	var sessCreated struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	if err := json.Unmarshal(sessCreateRaw, &sessCreated); err != nil || sessCreated.Session.ID == "" {
		t.Fatalf("decode session id: %v %s", err, string(sessCreateRaw))
	}
	sessMintCode, sessMintRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", workerHdrs, map[string]any{
		"tenant_id":  "tenant-a",
		"job":        "interactive-" + sessCreated.Session.ID,
		"attempt":    1,
		"flow":       "session",
		"session_id": sessCreated.Session.ID,
		"principal":  "worker:worker-1",
	})
	if sessMintCode != http.StatusCreated && sessMintCode != http.StatusOK {
		t.Fatalf("worker-token mint session token = %d %s", sessMintCode, string(sessMintRaw))
	}
	var sessMinted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(sessMintRaw, &sessMinted); err != nil || sessMinted.Token == "" {
		t.Fatalf("decode session minted token: %v %s", err, string(sessMintRaw))
	}
	brokerURL := ctrlBase + "/api/v1/sessions/" + sessCreated.Session.ID + "/broker"
	if stCode, raw := doRaw(http.MethodPost, brokerURL, map[string]string{
		"Authorization": "Bearer " + sessMinted.Token,
		"X-Tenant-ID":   "tenant-a",
		"Content-Type":  "application/json",
	}, `{"session_id":"`+sessCreated.Session.ID+`","worker_id":"worker-1","state":"running","broker_url":"http://127.0.0.1:7700"}`); stCode != http.StatusOK {
		t.Fatalf("minted session-token POST %s = %d %s, want 200", brokerURL, stCode, string(raw))
	}

	//    2b-iii. ao-egress POST /v1/llm/chat/completions using freshly minted flow="egress"
	//            token (tenant-a) succeeds 200 OK!
	egressMintCode, egressMintRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", workerHdrs, map[string]any{
		"tenant_id": "tenant-a",
		"job":       "review-worker-1",
		"attempt":   1,
		"flow":      "egress",
	})
	if egressMintCode != http.StatusCreated && egressMintCode != http.StatusOK {
		t.Fatalf("worker-token mint egress token = %d %s", egressMintCode, string(egressMintRaw))
	}
	var egressMinted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(egressMintRaw, &egressMinted); err != nil || egressMinted.Token == "" {
		t.Fatalf("decode egress minted token: %v %s", err, string(egressMintRaw))
	}
	if stCode, raw := doRaw(http.MethodPost, egressBase+"/v1/llm/chat/completions", map[string]string{
		"Authorization":              "Bearer " + egressMinted.Token,
		"X-Tenant-ID":                "tenant-a",
		egress.DefaultIdentityHeader: "worker-1",
		"Content-Type":               "application/json",
	}, `{"model":"review","messages":[{"role":"user","content":"review diff"}]}`); stCode != http.StatusOK {
		t.Fatalf("minted egress-token POST /v1/llm/chat/completions = %d %s, want 200", stCode, string(raw))
	}

	//    2c. OTLP relay with worker-token + X-Tenant-ID -> 202 Accepted
	if stCode, raw := doRaw(http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/traces", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
		"Content-Type":  "application/json",
	}, `{"resourceSpans":[]}`); stCode != http.StatusAccepted {
		t.Fatalf("worker-token POST /api/v1/telemetry/otlp/v1/traces = %d %s, want 202", stCode, string(raw))
	}

	//    2d. ao-acp POST/DELETE /v1/sandbox/register with worker-token + tenant_id -> 201/200,
	//        and WITHOUT tenant_id/X-Tenant-ID MUST fail closed 403!
	regBodyNoTenant := `{"dispatch_id":"disp-wlp-1","job_id":"worker-job-1","attempt":1,"endpoint_url":"http://10.244.0.9:9900","sandbox_token":"sb-tok-1"}`
	if stCode, raw := doRaw(http.MethodPost, acpBase+"/v1/sandbox/register", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"Content-Type":  "application/json",
	}, regBodyNoTenant); stCode != http.StatusForbidden {
		t.Fatalf("worker-token POST /v1/sandbox/register without tenant = %d %s, want 403", stCode, string(raw))
	}
	regBody := `{"tenant_id":"tenant-a","dispatch_id":"disp-wlp-1","job_id":"worker-job-1","attempt":1,"endpoint_url":"http://10.244.0.9:9900","sandbox_token":"sb-tok-1"}`
	if stCode, raw := doRaw(http.MethodPost, acpBase+"/v1/sandbox/register", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
		"Content-Type":  "application/json",
	}, regBody); stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("worker-token POST /v1/sandbox/register = %d %s, want 201", stCode, string(raw))
	}
	if stCode, raw := doRaw(http.MethodDelete, acpBase+"/v1/sandbox/register?dispatch_id=disp-wlp-1&job_id=worker-job-1&attempt=1&tenant_id=tenant-a", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
	}, ""); stCode != http.StatusOK {
		t.Fatalf("worker-token DELETE /v1/sandbox/register = %d %s, want 200", stCode, string(raw))
	}

	//    2e. ao-acp GET /v1/acp/session with worker-token passes auth (426 Upgrade Required, NOT 401!)
	if stCode, _ := doRaw(http.MethodGet, acpBase+"/v1/acp/session", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
	}, ""); stCode != http.StatusUpgradeRequired {
		t.Fatalf("worker-token GET /v1/acp/session = %d, want 426 (auth passed)", stCode)
	}

	// 3. Raw worker-token MUST be DENIED (401/403) on EVERY master control/admin/governance
	//    route AND on bundles, checkpoints, session callbacks, and egress LLM calls!
	deniedCases := []struct {
		name   string
		method string
		url    string
		body   string
	}{
		{"tokens/revoke", http.MethodPost, ctrlBase + "/api/v1/tokens/revoke", `{"tenant_id":"tenant-a","job":"worker-job-1"}`},
		{"tokens/introspect", http.MethodPost, ctrlBase + "/api/v1/tokens/introspect", `{"token":"` + minted.Token + `"}`},
		{"tokens/forge-token", http.MethodPost, ctrlBase + "/api/v1/tokens/forge-token", `{"token":"` + minted.Token + `"}`},
		{"bundles/put", http.MethodPut, ctrlBase + "/api/v1/bundles/wlp/raw.bundle", `raw-bundle`},
		{"bundles/get", http.MethodGet, ctrlBase + "/api/v1/bundles/wlp/seed.bundle", ""},
		{"checkpoints/put", http.MethodPut, ctrlBase + "/api/v1/checkpoints/wlp/raw-ckpt", `raw-ckpt`},
		{"checkpoints/get", http.MethodGet, ctrlBase + "/api/v1/checkpoints/wlp/ckpt-1", ""},
		{"sessions/broker", http.MethodPost, brokerURL, `{"state":"running"}`},
		{"sessions/escalate", http.MethodPost, ctrlBase + "/api/v1/sessions/" + sessCreated.Session.ID + "/escalate", `{"kind":"test","message":"test"}`},
		{"egress/llm", http.MethodPost, egressBase + "/v1/llm/chat/completions", `{"model":"review","messages":[{"role":"user","content":"hi"}]}`},
		{"dispatcher/tick", http.MethodPost, ctrlBase + "/api/v1/dispatcher/tick", `{}`},
		{"tenants/list", http.MethodGet, ctrlBase + "/api/v1/tenants", ""},
		{"tenants/upsert", http.MethodPost, ctrlBase + "/api/v1/tenants", `{"id":"tenant-c","name":"Evil"}`},
		{"acp/status", http.MethodGet, acpBase + "/v1/acp/status?tenant_id=tenant-a", ""},
		{"acp/breaker/reset", http.MethodPost, acpBase + "/v1/acp/breaker/reset", `{}`},
	}
	for _, tc := range deniedCases {
		stCode, raw := doRaw(tc.method, tc.url, map[string]string{
			"Authorization":              "Bearer " + workerSecret,
			"X-Tenant-ID":                "tenant-a",
			egress.DefaultIdentityHeader: "worker-1",
			"Content-Type":               "application/json",
		}, tc.body)
		if stCode != http.StatusUnauthorized && stCode != http.StatusForbidden {
			t.Errorf("worker-token on denied route %s returned HTTP %d %s, want 401 or 403", tc.name, stCode, string(raw))
		}
	}
}

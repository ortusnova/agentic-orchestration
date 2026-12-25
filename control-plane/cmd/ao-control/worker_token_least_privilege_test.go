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

	addrs := startRole(t, []string{
		"-role=all",
		"-multi-tenant=true",
		"-default-tenant-id=tenant-a",
		"-deploy-env=test-lp",
		"-control-listen=127.0.0.1:0",
		"-egress-listen=127.0.0.1:0",
		"-acp-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-bundles-dir=" + bundlesDir,
		"-control-token=" + ctrlSecret,
		"-worker-token=" + workerSecret,
		"-operator-token=" + operatorSecret,
		"-dispatcher-enable=true",
		"-hatchet-url=" + fakeHatchet.URL,
		"-hatchet-tenant=hatchet-t1",
		"-hatchet-token=hatchet-tok-1",
		"-nono=127.0.0.1:17695",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})

	ctrlBase := "http://" + addrs.Control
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

	//    2b. Bundles PUT/GET using the freshly minted attempt token -> 201/200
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

	//    2c. OTLP relay with worker-token + X-Tenant-ID -> 202 Accepted
	if stCode, raw := doRaw(http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/traces", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
		"Content-Type":  "application/json",
	}, `{"resourceSpans":[]}`); stCode != http.StatusAccepted {
		t.Fatalf("worker-token POST /api/v1/telemetry/otlp/v1/traces = %d %s, want 202", stCode, string(raw))
	}

	//    2d. ao-acp POST/DELETE /v1/sandbox/register with worker-token -> 201/200
	regBody := `{"dispatch_id":"disp-wlp-1","job_id":"worker-job-1","attempt":1,"endpoint_url":"http://10.244.0.9:9900","sandbox_token":"sb-tok-1"}`
	if stCode, raw := doRaw(http.MethodPost, acpBase+"/v1/sandbox/register", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
		"Content-Type":  "application/json",
	}, regBody); stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("worker-token POST /v1/sandbox/register = %d %s, want 201", stCode, string(raw))
	}
	if stCode, raw := doRaw(http.MethodDelete, acpBase+"/v1/sandbox/register?dispatch_id=disp-wlp-1&job_id=worker-job-1&attempt=1", map[string]string{
		"Authorization": "Bearer " + workerSecret,
		"X-Tenant-ID":   "tenant-a",
	}, ""); stCode != http.StatusOK {
		t.Fatalf("worker-token DELETE /v1/sandbox/register = %d %s, want 200", stCode, string(raw))
	}

	//    2e. ao-acp GET /v1/acp/session with worker-token passes auth (426 Upgrade Required, NOT 401!)
	if stCode, _ := doRaw(http.MethodGet, acpBase+"/v1/acp/session", workerHdrs, ""); stCode != http.StatusUpgradeRequired {
		t.Fatalf("worker-token GET /v1/acp/session = %d, want 426 (auth passed)", stCode)
	}

	// 3. Worker token MUST be DENIED (401/403) on EVERY master control/admin/governance route!
	deniedCases := []struct {
		name   string
		method string
		url    string
		body   string
	}{
		{"tokens/revoke", http.MethodPost, ctrlBase + "/api/v1/tokens/revoke", `{"tenant_id":"tenant-a","job":"worker-job-1"}`},
		{"tokens/introspect", http.MethodPost, ctrlBase + "/api/v1/tokens/introspect", `{"token":"` + minted.Token + `"}`},
		{"tokens/forge-token", http.MethodPost, ctrlBase + "/api/v1/tokens/forge-token", `{"token":"` + minted.Token + `"}`},
		{"dispatcher/tick", http.MethodPost, ctrlBase + "/api/v1/dispatcher/tick", `{}`},
		{"tenants/list", http.MethodGet, ctrlBase + "/api/v1/tenants", ""},
		{"tenants/upsert", http.MethodPost, ctrlBase + "/api/v1/tenants", `{"id":"tenant-c","name":"Evil"}`},
		{"acp/status", http.MethodGet, acpBase + "/v1/acp/status?tenant_id=tenant-a", ""},
		{"acp/breaker/reset", http.MethodPost, acpBase + "/v1/acp/breaker/reset", `{}`},
	}
	for _, tc := range deniedCases {
		stCode, raw := doRaw(tc.method, tc.url, map[string]string{
			"Authorization": "Bearer " + workerSecret,
			"Content-Type":  "application/json",
		}, tc.body)
		if stCode != http.StatusUnauthorized && stCode != http.StatusForbidden {
			t.Errorf("worker-token on admin route %s returned HTTP %d %s, want 401 or 403", tc.name, stCode, string(raw))
		}
	}
}

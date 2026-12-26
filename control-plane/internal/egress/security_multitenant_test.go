package egress

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func newTestGateMultiTenant(t *testing.T, cfg Config) (*Gate, *httptest.Server) {
	t.Helper()
	if cfg.ControlToken == "" {
		cfg.ControlToken = "ctrl-secret"
	}
	if cfg.Nono == "" {
		cfg.Nono = "127.0.0.1:1"
	}
	if cfg.NonoPass == "" {
		cfg.NonoPass = "nono-secret"
	}
	g, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("New gate: %v", err)
	}
	t.Cleanup(g.Close)
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	return g, srv
}

type otlpCapture struct {
	mu      sync.Mutex
	traces  []map[string]any
	metrics []map[string]any
	srv     *httptest.Server
}

func newOTLPCapture(t *testing.T) *otlpCapture {
	t.Helper()
	c := &otlpCapture{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		c.mu.Lock()
		switch r.URL.Path {
		case "/v1/traces":
			c.traces = append(c.traces, body)
		case "/v1/metrics":
			c.metrics = append(c.metrics, body)
		}
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *otlpCapture) waitTraces(t *testing.T, want int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		n := len(c.traces)
		c.mu.Unlock()
		if n >= want {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.traces) < want {
		t.Fatalf("captured %d OTLP traces, want >= %d", len(c.traces), want)
	}
	return append([]map[string]any(nil), c.traces...)
}

func extractSpanFromTracePayload(t *testing.T, payload map[string]any) (resAttrs map[string]any, scopeName string, span map[string]any, spanAttrs map[string]any) {
	t.Helper()
	rs := payload["resourceSpans"].([]any)[0].(map[string]any)
	resAttrs = kvSliceToMap(rs["resource"].(map[string]any)["attributes"].([]any))
	ss := rs["scopeSpans"].([]any)[0].(map[string]any)
	scopeName = ss["scope"].(map[string]any)["name"].(string)
	span = ss["spans"].([]any)[0].(map[string]any)
	spanAttrs = kvSliceToMap(span["attributes"].([]any))
	return resAttrs, scopeName, span, spanAttrs
}

func kvSliceToMap(raw []any) map[string]any {
	out := map[string]any{}
	for _, item := range raw {
		kv := item.(map[string]any)
		k := kv["key"].(string)
		val := kv["value"].(map[string]any)
		for _, field := range []string{"stringValue", "intValue", "doubleValue"} {
			if v, ok := val[field]; ok {
				out[k] = v
				break
			}
		}
	}
	return out
}

func TestMultiTenantQuotaOverrideAndFailClosedAdmission(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chat-1","model":"gpt-4o","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":1000,"completion_tokens":500}}`)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "local_api": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "api"}
	  },
	  "aliases": {
	    "fast": [{"backend": "local_api", "model": "gpt-4o"}]
	  }
	}`)

	grants := map[string]Grant{
		"tok-a":       {TenantID: "tenant-a", Job: "job-shared", Attempt: 1, Flow: GatewayFlow, WorkstreamID: "ws-shared"},
		"tok-b":       {TenantID: "tenant-b", Job: "job-shared", Attempt: 1, Flow: GatewayFlow, WorkstreamID: "ws-shared"},
		"tok-noten":   {TenantID: "", Job: "job-orphan", Attempt: 1, Flow: GatewayFlow, WorkstreamID: "ws-orphan"},
		"tok-egress0": {TenantID: "", Job: "job-orphan", Attempt: 1, Flow: Flow},
	}

	g, srv := newTestGateMultiTenant(t, Config{
		MultiTenant: true,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{
			Now: func() time.Time { return now },
			Limits: QuotaLimits{
				JobMaxTokens:      1500,
				MaxRequestsPerMin: 20,
			},
		},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if gr, ok := grants[tok]; ok {
				cp := gr
				return &cp, nil
			}
			return nil, nil
		},
	})

	callChat := func(tok string) (int, http.Header) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST chat: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header
	}

	// 1. Missing TenantID in MultiTenant mode fails closed on /v1/llm/*.
	code, _ := callChat("tok-noten")
	if code != http.StatusUnauthorized {
		t.Fatalf("missing tenant on gateway = %d, want 401", code)
	}

	// 2. Missing TenantID fails closed on CONNECT as well.
	gateURL, _ := url.Parse(srv.URL)
	conn, err := net.Dial("tcp", gateURL.Host)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(conn, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Bearer tok-egress0\r\n\r\n")
	cResp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	_ = cResp.Body.Close()
	if cResp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("missing tenant on CONNECT = %d, want 407", cResp.StatusCode)
	}

	// 3. Tenant-a consumes 1500 tokens (hits limit) and gets blocked on next request.
	code, _ = callChat("tok-a")
	if code != http.StatusOK {
		t.Fatalf("tenant-a req 1 = %d, want 200", code)
	}
	code, hdr := callChat("tok-a")
	if code != http.StatusTooManyRequests || hdr.Get(StopReasonHeader) != StopReasonQuotaExceeded {
		t.Fatalf("tenant-a req 2 = %d (reason=%q), want 429 quota_exceeded", code, hdr.Get(StopReasonHeader))
	}

	// 4. Tenant-b using exact same job/workstream ID MUST still succeed (isolated!).
	code, _ = callChat("tok-b")
	if code != http.StatusOK {
		t.Fatalf("tenant-b req 1 = %d, want 200 (isolated from tenant-a)", code)
	}

	// 5. UsageSnapshotForTenant returns strictly tenant-scoped data.
	snapA := g.UsageSnapshotForTenant("tenant-a", "", "")
	if len(snapA.Jobs) != 1 || snapA.Jobs["job-shared"].TenantID != "tenant-a" || !snapA.Jobs["job-shared"].Blocked {
		t.Fatalf("tenant-a snapshot unexpected: %+v", snapA.Jobs)
	}
	snapB := g.UsageSnapshotForTenant("tenant-b", "", "")
	if len(snapB.Jobs) != 1 || snapB.Jobs["job-shared"].TenantID != "tenant-b" || snapB.Jobs["job-shared"].TotalTokens != 1500 {
		t.Fatalf("tenant-b snapshot unexpected: %+v", snapB.Jobs)
	}

	// 6. GET /v1/usage and POST /v1/budget-override without tenant_id fail closed in MultiTenant mode.
	uReq, _ := http.NewRequest(http.MethodGet, srv.URL+UsagePath, nil)
	uReq.Header.Set("Authorization", "Bearer ctrl-secret")
	uResp, err := http.DefaultClient.Do(uReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = uResp.Body.Close()
	if uResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET /v1/usage without tenant_id in MultiTenant = %d, want 400", uResp.StatusCode)
	}

	// 7. ApplyBudgetOverrideForTenant on tenant-a unlocks tenant-a without affecting tenant-b.
	if _, _, err := g.ApplyBudgetOverride(BudgetOverrideRequest{Job: "job-shared", AddTokens: 2000, Operator: "ops", Reason: "unblock"}); err == nil {
		t.Fatal("ApplyBudgetOverride without TenantID in MultiTenant mode must fail")
	}
	sub, rec, err := g.ApplyBudgetOverrideForTenant("tenant-a", BudgetOverrideRequest{
		Job:       "job-shared",
		AddTokens: 5000,
		Operator:  "ops",
		Reason:    "approved increase",
	})
	if err != nil || sub.Blocked || rec.TenantID != "tenant-a" {
		t.Fatalf("ApplyBudgetOverrideForTenant(tenant-a) = (%+v, %+v, %v)", sub, rec, err)
	}
	// tenant-b must still be blocked on its next request (override did not leak to tenant-b!).
	code, _ = callChat("tok-b")
	if code != http.StatusTooManyRequests {
		t.Fatalf("tenant-b req 2 = %d, want 429 (tenant-a override must not leak)", code)
	}
	// tenant-a now succeeds.
	code, _ = callChat("tok-a")
	if code != http.StatusOK {
		t.Fatalf("tenant-a req 3 after override = %d, want 200", code)
	}
}

func TestMultiTenantForgeIsolation(t *testing.T) {
	dir := t.TempDir()
	f, err := newForge(ForgeTokens{
		Nono:    "nono",
		CACert:  "ca.crt",
		CAKey:   "ca.key",
		Dir:     dir,
		Capture: []string{"ao-control", CredentialCommand},
	}, "pass", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()

	var mu sync.Mutex
	portSeq := 0
	f.start = func(a *attemptNono, _ string) (string, func(), error) {
		mu.Lock()
		portSeq++
		addr := "127.0.0.1:" + string(rune('0'+portSeq)) + "000"
		mu.Unlock()
		return addr, func() {}, nil
	}

	if attemptKey("tenant-a", "job-1", 1) == attemptKey("tenant-b", "job-1", 1) {
		t.Fatal("attemptKey must isolate distinct tenants")
	}
	if err := f.register(ForgeRegistration{TenantID: "tenant-a", Job: "job-1", Attempt: 1, Tokens: map[string]string{"org": "tok-a"}}); err != nil {
		t.Fatal(err)
	}
	if err := f.register(ForgeRegistration{TenantID: "tenant-b", Job: "job-1", Attempt: 1, Tokens: map[string]string{"org": "tok-b"}}); err != nil {
		t.Fatal(err)
	}
	addrA, okA := f.routeForTenant("tenant-a", "job-1", 1, "api.github.com:443")
	addrB, okB := f.routeForTenant("tenant-b", "job-1", 1, "api.github.com:443")
	if !okA || !okB || addrA == addrB {
		t.Fatalf("tenant forge routes must be distinct: a=(%q,%v) b=(%q,%v)", addrA, okA, addrB, okB)
	}
	// Unregister tenant-a must not affect tenant-b.
	f.unregisterForTenant("tenant-a", "job-1", 1, "done")
	if _, ok := f.routeForTenant("tenant-a", "job-1", 1, "api.github.com:443"); ok {
		t.Fatal("tenant-a route should be removed")
	}
	if gotB, ok := f.routeForTenant("tenant-b", "job-1", 1, "api.github.com:443"); !ok || gotB != addrB {
		t.Fatalf("tenant-b route must survive tenant-a unregister: (%q,%v)", gotB, ok)
	}
}

func TestAllowSessionTokensFalseRejectsXSessionTokenHeader(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("upstream should never be called when AllowSessionTokens is false")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "local_api": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {
	    "fast": [{"backend": "local_api", "model": "gpt-4o"}]
	  }
	}`)

	_, srv := newTestGateMultiTenant(t, Config{
		AllowSessionTokens: false,
		LLMGateway:         gwCfg,
		LLMMetering:        &LLMMetering{},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if tok == "valid-session-tok" {
				return &Grant{
					Flow:      SessionFlow,
					Principal: "alice@example.com",
					SessionID: "sess-1",
				}, nil
			}
			return nil, nil
		},
	})

	// 1. Without worker identity header + X-Session-Token header MUST fail 401.
	req1, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
	req1.Header.Set("X-Session-Token", "valid-session-tok")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusUnauthorized {
		t.Fatalf("AllowSessionTokens=false with X-Session-Token (no worker) = %d, want 401", resp1.StatusCode)
	}

	// 2. With worker identity header + X-Session-Token header MUST ALSO fail 401.
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
	req2.Header.Set(DefaultIdentityHeader, "worker-1")
	req2.Header.Set("X-Session-Token", "valid-session-tok")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("AllowSessionTokens=false with X-Session-Token (with worker) = %d, want 401", resp2.StatusCode)
	}
}

func TestConnectAllowedConnectHostsFailClosed(t *testing.T) {
	// Fake nono listener that counts CONNECT dials and answers 200 OK.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	var dialCount int
	var mu sync.Mutex
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			mu.Lock()
			dialCount++
			mu.Unlock()
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				br := bufio.NewReader(conn)
				_, _ = http.ReadRequest(br)
				_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n")
			}(c)
		}
	}()

	_, srv := newTestGateMultiTenant(t, Config{
		Nono:                ln.Addr().String(),
		AllowedConnectHosts: []string{"api.openai.com", "*.allowed.example"},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if tok == "tok-ok" {
				return &Grant{TenantID: "t1", Job: "job-1", Attempt: 1, Flow: Flow}, nil
			}
			return nil, nil
		},
	})
	gateURL, _ := url.Parse(srv.URL)

	doConnect := func(target string) int {
		conn, err := net.Dial("tcp", gateURL.Host)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		_, _ = io.WriteString(conn, "CONNECT "+target+" HTTP/1.1\r\nHost: "+target+"\r\nProxy-Authorization: Bearer tok-ok\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if code := doConnect("evil.example:443"); code != http.StatusForbidden {
		t.Fatalf("disallowed host status = %d, want 403", code)
	}
	if code := doConnect("allowed.example:443"); code != http.StatusForbidden {
		t.Fatalf("bare apex against wildcard status = %d, want 403", code)
	}
	mu.Lock()
	if dialCount != 0 {
		t.Fatalf("nono was dialed %d times for disallowed hosts, want 0", dialCount)
	}
	mu.Unlock()

	if code := doConnect("sub.allowed.example:443"); code != http.StatusOK {
		t.Fatalf("wildcard subdomain status = %d, want 200", code)
	}
	if code := doConnect("api.openai.com:443"); code != http.StatusOK {
		t.Fatalf("exact allowed host status = %d, want 200", code)
	}
}

func TestWorkClassBudgetEnforcementInEgress(t *testing.T) {
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	// ops-triage has max_usd=5.0, max_spawn_depth=0.
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 1_000_000 output tokens of claude-sonnet-4 => $15.00 (> $5.00 ops-triage max_usd).
		_, _ = io.WriteString(w, `{"id":"c1","model":"claude-sonnet-4","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":100,"completion_tokens":1000000}}`)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "local_api": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "api"}
	  },
	  "aliases": {
	    "sonnet": [{"backend": "local_api", "model": "claude-sonnet-4"}]
	  }
	}`)

	grants := map[string]Grant{
		"tok-triage":     {TenantID: "t1", Job: "job-wc", Attempt: 1, Flow: GatewayFlow, WorkClass: "ops-triage", SpawnDepth: 0},
		"tok-bad-wc":     {TenantID: "t1", Job: "job-badwc", Attempt: 1, Flow: GatewayFlow, WorkClass: "nonexistent-wc"},
		"tok-deep-spawn": {TenantID: "t1", Job: "job-depth", Attempt: 1, Flow: GatewayFlow, WorkClass: "ops-triage", SpawnDepth: 5},
	}

	g, srv := newTestGateMultiTenant(t, Config{
		WorkClasses: cat,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{
			Limits: QuotaLimits{JobMaxUSD: 100.0}, // high global cap so WorkClass ($5) triggers first
		},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if gr, ok := grants[tok]; ok {
				cp := gr
				return &cp, nil
			}
			return nil, nil
		},
	})

	callChat := func(tok string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"sonnet","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(b)
	}

	// Unknown WorkClass fails closed immediately.
	if status, body := callChat("tok-bad-wc"); status != http.StatusTooManyRequests || !strings.Contains(body, `"scope":"workclass"`) {
		t.Fatalf("unknown workclass = %d %s, want 429 workclass", status, body)
	}
	// Spawn depth violation fails closed immediately.
	if status, body := callChat("tok-deep-spawn"); status != http.StatusTooManyRequests || !strings.Contains(body, `"scope":"workclass"`) {
		t.Fatalf("spawn depth violation = %d %s, want 429 workclass", status, body)
	}
	// First request succeeds and records $15 spend (> $5 ops-triage budget).
	if status, body := callChat("tok-triage"); status != http.StatusOK {
		t.Fatalf("first ops-triage request = %d %s, want 200", status, body)
	}
	// Second request is blocked fail-closed by WorkClass budget ($15 >= $5).
	if status, body := callChat("tok-triage"); status != http.StatusTooManyRequests || !strings.Contains(body, "budget_usd_exceeded") {
		t.Fatalf("second ops-triage request = %d %s, want 429 budget_usd_exceeded", status, body)
	}
	// Operator budget override grants headroom and unblocks.
	if _, _, err := g.ApplyBudgetOverrideForTenant("t1", BudgetOverrideRequest{
		Job: "job-wc", AddUSD: 20, Operator: "approver", Reason: "approved extra budget",
	}); err != nil {
		t.Fatal(err)
	}
	if status, body := callChat("tok-triage"); status != http.StatusOK {
		t.Fatalf("post-override ops-triage request = %d %s, want 200", status, body)
	}
}

func TestFailClosedRollingWindowEnforcement(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","model":"sub-m1","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":600,"completion_tokens":400}}`)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "sub_be": {
	      "base_url": "`+upSrv.URL+`/v1",
	      "transport": "direct",
	      "allow_http": true,
	      "billing_mode": "subscription",
	      "account": "acct-1",
	      "subscription_window": "1h",
	      "estimated_window_tokens": 1000
	    }
	  },
	  "aliases": {
	    "sub": [{"backend": "sub_be", "model": "sub-m1"}]
	  }
	}`)

	grants := map[string]Grant{
		"tok-a": {TenantID: "tenant-a", Job: "job-1", Attempt: 1, Flow: GatewayFlow},
		"tok-b": {TenantID: "tenant-b", Job: "job-1", Attempt: 1, Flow: GatewayFlow},
	}

	_, srv := newTestGateMultiTenant(t, Config{
		MultiTenant: true,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{
			Now: func() time.Time { return now },
			Limits: QuotaLimits{
				EnforceRollingWindowCaps: true,
				RollingWindowHardCapPct:  100,
			},
		},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if gr, ok := grants[tok]; ok {
				cp := gr
				return &cp, nil
			}
			return nil, nil
		},
	})

	callChat := func(tok string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"sub","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(b)
	}

	// Tenant-a consumes 1000 tokens (100% of estimated_window_tokens).
	if status, body := callChat("tok-a"); status != http.StatusOK {
		t.Fatalf("tenant-a req 1 = %d %s, want 200", status, body)
	}
	// Next call for tenant-a is blocked fail-closed by rolling window cap.
	if status, body := callChat("tok-a"); status != http.StatusTooManyRequests || !strings.Contains(body, `"scope":"subscription_window"`) {
		t.Fatalf("tenant-a req 2 = %d %s, want 429 subscription_window", status, body)
	}
	// Tenant-b has its own isolated rolling window and succeeds!
	if status, body := callChat("tok-b"); status != http.StatusOK {
		t.Fatalf("tenant-b req 1 = %d %s, want 200", status, body)
	}
	// After the 1h window expires, tenant-a is admitted again.
	now = now.Add(61 * time.Minute)
	if status, body := callChat("tok-a"); status != http.StatusOK {
		t.Fatalf("tenant-a after window reset = %d %s, want 200", status, body)
	}
}

func TestRealtimeQuotasRunawayAndCorrelatedOTLP(t *testing.T) {
	otlp := newOTLPCapture(t)

	var (
		mu             sync.Mutex
		gotTraceParent string
		dialedCount    int
	)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		dialedCount++
		gotTraceParent = r.Header.Get("Traceparent")
		mu.Unlock()

		key := r.Header.Get("Sec-WebSocket-Key")
		hj, _ := w.(http.Hijacker)
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + wsAcceptKey(key) + "\r\n\r\n")
		_ = rw.Flush()
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "voice_be": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "voice": [{"backend": "voice_be", "model": "audio-v1"}]
	  }
	}`)

	g, srv := newTestGateMultiTenant(t, Config{
		MultiTenant: true,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{
			OTLPEndpoint: otlp.srv.URL,
			DeployEnv:    "staging",
			Limits: QuotaLimits{
				MaxRequestsPerMin: 1, // 2nd request triggers runaway_loop fail-closed
			},
		},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if tok == "tok-rt" {
				return &Grant{
					TenantID:     "tenant-rt",
					Job:          "job-rt",
					Attempt:      3,
					Flow:         GatewayFlow,
					WorkstreamID: "ws-rt",
				}, nil
			}
			return nil, nil
		},
	})

	const (
		inboundTraceID  = "4bf92f3577b34da6a3ce929d0e0e4736"
		inboundParentID = "00f067aa0ba902b7"
		inboundTP       = "00-" + inboundTraceID + "-" + inboundParentID + "-01"
	)

	gateURL, _ := url.Parse(srv.URL)
	dialWS := func() int {
		conn, err := net.Dial("tcp", gateURL.Host)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		rawReq := "GET " + GatewayRealtimePath + "?model=voice HTTP/1.1\r\n" +
			"Host: " + gateURL.Host + "\r\n" +
			DefaultIdentityHeader + ": worker-1\r\n" +
			"Authorization: Bearer tok-rt\r\n" +
			"Traceparent: " + inboundTP + "\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
			"Sec-WebSocket-Version: 13\r\n\r\n"
		_, _ = io.WriteString(conn, rawReq)
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// 1st realtime WS upgrades cleanly.
	if code := dialWS(); code != http.StatusSwitchingProtocols {
		t.Fatalf("realtime req 1 status = %d, want 101", code)
	}
	// 2nd realtime WS exceeds MaxRequestsPerMin (1) and is blocked 429 BEFORE dialing upstream!
	if code := dialWS(); code != http.StatusTooManyRequests {
		t.Fatalf("realtime req 2 status = %d, want 429 runaway_loop", code)
	}
	mu.Lock()
	if dialedCount != 1 {
		t.Fatalf("upstream realtime dialed %d times, want 1 (2nd must fail closed)", dialedCount)
	}
	tpOut := gotTraceParent
	mu.Unlock()

	if outTID, outSID, ok := parseTraceParent(tpOut); !ok || outTID != inboundTraceID || outSID == inboundParentID {
		t.Fatalf("outbound Traceparent = %q, want trace %s with new child span", tpOut, inboundTraceID)
	}

	// Flush OTLP queue by checking captured traces order-independently (async
	// HTTP POSTs for the 101 upgrade and 429 runaway_loop may arrive in either order).
	traces := otlp.waitTraces(t, 2)
	var runawayCount, normalCount int
	for i, tr := range traces {
		resAttrs, scopeName, span, spanAttrs := extractSpanFromTracePayload(t, tr)
		if resAttrs["service.name"] != "ao-control-egress" || scopeName != "ao-control-egress" {
			t.Fatalf("trace[%d] OTLP service/scope = (%v, %q), want ao-control-egress", i, resAttrs["service.name"], scopeName)
		}
		if span["name"] != "gen_ai.realtime" || span["traceId"] != inboundTraceID || span["parentSpanId"] != inboundParentID {
			t.Fatalf("trace[%d] realtime span correlation mismatch: %+v", i, span)
		}
		if spanAttrs["tenant.id"] != "tenant-rt" || spanAttrs["workstream.id"] != "ws-rt" ||
			spanAttrs["job.id"] != "job-rt" || spanAttrs["attempt"] != "3" ||
			spanAttrs["deploy.env"] != "staging" || spanAttrs["gen_ai.request.model"] != "voice" {
			t.Fatalf("trace[%d] realtime span attributes missing canonical labels: %+v", i, spanAttrs)
		}
		stopReason, hasStopReason := spanAttrs["egress.stop_reason"]
		switch {
		case stopReason == StopReasonRunawayLoop:
			runawayCount++
		case !hasStopReason || stopReason == "" || stopReason == nil:
			normalCount++
		default:
			t.Fatalf("trace[%d] unexpected egress.stop_reason = %v", i, stopReason)
		}
	}
	if runawayCount != 1 || normalCount != 1 {
		t.Fatalf("expected 1 normal realtime span and 1 runaway_loop span, got normal=%d runaway=%d", normalCount, runawayCount)
	}

	// Verify UsageSnapshotForTenant reflects the realtime request + breach.
	snap := g.UsageSnapshotForTenant("tenant-rt", "", "")
	if !snap.Jobs["job-rt"].RunawayLocked || snap.Jobs["job-rt"].Breaches < 1 {
		t.Fatalf("realtime job usage not tracked: %+v", snap.Jobs["job-rt"])
	}
}

func TestRealtimeStripsAllCallerAuthAndIdentityHeaders(t *testing.T) {
	var (
		mu      sync.Mutex
		gotHdrs http.Header
	)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHdrs = r.Header.Clone()
		mu.Unlock()
		key := r.Header.Get("Sec-WebSocket-Key")
		hj, _ := w.(http.Hijacker)
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + wsAcceptKey(key) + "\r\n\r\n")
		_ = rw.Flush()
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "voice_be": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "voice": [{"backend": "voice_be", "model": "audio-v1"}]
	  }
	}`)

	_, srv := newTestGateMultiTenant(t, Config{
		MultiTenant: true,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if tok == "tok-hdr-strip" {
				return &Grant{TenantID: "tenant-a", Job: "job-1", Attempt: 1, Flow: GatewayFlow}, nil
			}
			return nil, nil
		},
	})

	gateURL, _ := url.Parse(srv.URL)
	conn, err := net.Dial("tcp", gateURL.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	rawReq := "GET " + GatewayRealtimePath + "?model=voice HTTP/1.1\r\n" +
		"Host: " + gateURL.Host + "\r\n" +
		DefaultIdentityHeader + ": worker-1\r\n" +
		JobHeader + ": job-1\r\n" +
		"Authorization: Bearer tok-hdr-strip\r\n" +
		"Proxy-Authorization: Bearer proxy-secret\r\n" +
		"X-Session-Token: sess-secret\r\n" +
		"X-Api-Key: sk-caller-secret\r\n" +
		"Api-Key: azure-caller-secret\r\n" +
		"X-Goog-Api-Key: google-caller-secret\r\n" +
		"Cookie: workbench_session=cookie-secret\r\n" +
		"X-Tenant-ID: tenant-a\r\n" +
		"X-Pomerium-Jwt-Assertion: pom-jwt-secret\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	_, _ = io.WriteString(conn, rawReq)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("realtime status = %d, want 101", resp.StatusCode)
	}

	mu.Lock()
	hdrs := gotHdrs
	mu.Unlock()
	for _, forbidden := range []string{
		"Authorization",
		"Proxy-Authorization",
		"X-Session-Token",
		"X-Api-Key",
		"Api-Key",
		"X-Goog-Api-Key",
		"Cookie",
		"X-Tenant-ID",
		DefaultIdentityHeader,
		JobHeader,
		"X-Pomerium-Jwt-Assertion",
	} {
		if v := hdrs.Get(forbidden); v != "" {
			t.Errorf("upstream realtime backend received forbidden header %s=%q", forbidden, v)
		}
	}
}

func TestInternalGatewayTokenEnforcesMultiTenantFailClosed(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","model":"gpt-4o","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "local_api": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {
	    "fast": [{"backend": "local_api", "model": "gpt-4o"}]
	  }
	}`)

	_, srv := newTestGateMultiTenant(t, Config{
		MultiTenant:           true,
		GatewayInternalTokens: []string{"internal-svc-tok"},
		LLMGateway:            gwCfg,
		LLMMetering:           &LLMMetering{},
		IntrospectFunc:        func(context.Context, string) (*Grant, error) { return nil, nil },
	})

	// Missing X-Tenant-ID on internal bearer call MUST fail closed 400.
	reqNoTenant, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
	reqNoTenant.Header.Set("Authorization", "Bearer internal-svc-tok")
	resp1, err := http.DefaultClient.Do(reqNoTenant)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusBadRequest {
		t.Fatalf("internal bearer without X-Tenant-ID in MultiTenant = %d, want 400", resp1.StatusCode)
	}

	// With X-Tenant-ID, internal bearer call succeeds 200.
	reqWithTenant, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
	reqWithTenant.Header.Set("Authorization", "Bearer internal-svc-tok")
	reqWithTenant.Header.Set("X-Tenant-ID", "tenant-internal")
	resp2, err := http.DefaultClient.Do(reqWithTenant)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("internal bearer with X-Tenant-ID = %d, want 200", resp2.StatusCode)
	}
}

func TestRealtimeUpstreamErrorLoopTriggersRunawayLock(t *testing.T) {
	var (
		mu         sync.Mutex
		upstreamUp int
	)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		upstreamUp++
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"identical backend failure"}`)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "voice_be": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "voice": [{"backend": "voice_be", "model": "audio-v1"}]
	  }
	}`)

	g, srv := newTestGateMultiTenant(t, Config{
		MultiTenant: true,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{
			Limits: QuotaLimits{
				MaxIdenticalLoops: 2, // 2 identical 500s lock the job
			},
		},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if tok == "tok-errloop" {
				return &Grant{TenantID: "tenant-err", Job: "job-err", Attempt: 1, Flow: GatewayFlow}, nil
			}
			return nil, nil
		},
	})

	gateURL, _ := url.Parse(srv.URL)
	dialWS := func(reqNum string) (int, string) {
		conn, err := net.Dial("tcp", gateURL.Host)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		// Distinct query param so request-hash loop detector doesn't trip first;
		// only the upstream error-loop detector triggers!
		rawReq := "GET " + GatewayRealtimePath + "?model=voice&seq=" + reqNum + " HTTP/1.1\r\n" +
			"Host: " + gateURL.Host + "\r\n" +
			DefaultIdentityHeader + ": worker-1\r\n" +
			"Authorization: Bearer tok-errloop\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
			"Sec-WebSocket-Version: 13\r\n\r\n"
		_, _ = io.WriteString(conn, rawReq)
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header.Get(StopReasonHeader)
	}

	if code, _ := dialWS("1"); code != http.StatusInternalServerError {
		t.Fatalf("realtime error req 1 = %d, want 500", code)
	}
	if code, _ := dialWS("2"); code != http.StatusInternalServerError {
		t.Fatalf("realtime error req 2 = %d, want 500", code)
	}
	// 3rd request must be blocked fail-closed 429 runaway_loop BEFORE dialing upstream!
	if code, reason := dialWS("3"); code != http.StatusTooManyRequests || reason != StopReasonRunawayLoop {
		t.Fatalf("realtime error req 3 = (%d, %q), want (429, runaway_loop)", code, reason)
	}
	mu.Lock()
	if upstreamUp != 2 {
		t.Fatalf("upstream dialed %d times, want 2 (3rd must fail closed before dialing)", upstreamUp)
	}
	mu.Unlock()
	if snap := g.UsageSnapshotForTenant("tenant-err", "", ""); !snap.Jobs["job-err"].RunawayLocked {
		t.Fatalf("job-err should be RunawayLocked after 2 identical realtime errors: %+v", snap.Jobs["job-err"])
	}
}

func TestMultiTenantInternalGatewayTenantHeaders(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chat-int-1","model":"gpt-4o","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`)
	}))
	t.Cleanup(upSrv.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "local_api": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "api"}
	  },
	  "aliases": {
	    "fast": [{"backend": "local_api", "model": "gpt-4o"}]
	  }
	}`)

	const internalTok = "internal-gw-secret-123"
	_, srv := newTestGateMultiTenant(t, Config{
		MultiTenant:           true,
		LLMGateway:            gwCfg,
		LLMMetering:           &LLMMetering{},
		GatewayInternalTokens: []string{internalTok},
		IntrospectFunc:        func(context.Context, string) (*Grant, error) { return nil, nil },
	})

	callInternal := func(hdrs map[string]string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+GatewayChatPath,
			strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+internalTok)
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Missing tenant header fails closed 400.
	if st := callInternal(nil); st != http.StatusBadRequest {
		t.Fatalf("internal call without tenant header = %d, want 400", st)
	}
	// Legacy X-Ortus-Tenant-ID header succeeds 200.
	if st := callInternal(map[string]string{"X-Ortus-Tenant-ID": "tenant-a"}); st != http.StatusOK {
		t.Fatalf("internal call with X-Ortus-Tenant-ID = %d, want 200", st)
	}
	// Canonical X-Tenant-ID + matching X-Ortus-Tenant-ID succeeds 200.
	if st := callInternal(map[string]string{"X-Tenant-ID": "tenant-a", "X-Ortus-Tenant-ID": "tenant-a"}); st != http.StatusOK {
		t.Fatalf("internal call with matching tenant headers = %d, want 200", st)
	}
	// Conflicting X-Tenant-ID vs X-Ortus-Tenant-ID MUST fail closed 400.
	if st := callInternal(map[string]string{"X-Tenant-ID": "tenant-a", "X-Ortus-Tenant-ID": "tenant-b"}); st != http.StatusBadRequest {
		t.Fatalf("internal call with conflicting tenant headers = %d, want 400", st)
	}
}

func TestEgressTenantScopedProviderRoutesAndBreakerIsolation(t *testing.T) {
	var (
		mu       sync.Mutex
		hits     = map[string]string{} // backend -> last requested upstream model
		failBack bool
	)
	newBackend := func(name string, failFlag *bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			mdl, _ := body["model"].(string)
			mu.Lock()
			hits[name] = mdl
			shouldFail := failFlag != nil && *failFlag
			mu.Unlock()
			if shouldFail {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"error":"backend unavailable"}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"chat-1","model":"`+mdl+`","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":5,"completion_tokens":3}}`)
		}))
	}

	beA := newBackend("backend-a", nil)
	t.Cleanup(beA.Close)
	beB := newBackend("backend-b", nil)
	t.Cleanup(beB.Close)
	beShared := newBackend("backend-shared", &failBack)
	t.Cleanup(beShared.Close)

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "backend-a": {"base_url": "`+beA.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"},
	    "backend-b": {"base_url": "`+beB.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"},
	    "backend-shared": {"base_url": "`+beShared.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "shared": [{"backend": "backend-shared", "model": "shared-v1"}]
	  }
	}`)

	tenantRoutes := map[string][]TenantProviderRoute{
		"tenant-a": {{Alias: "smart", Provider: "backend-a", Model: "model-a", Priority: 1, Enabled: true}},
		"tenant-b": {{Alias: "smart", Provider: "backend-b", Model: "model-b", Priority: 1, Enabled: true}},
	}

	_, srv := newTestGateMultiTenant(t, Config{
		MultiTenant: true,
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			switch tok {
			case "tok-a":
				return &Grant{TenantID: "tenant-a", Job: "job-a", Attempt: 1, Flow: GatewayFlow}, nil
			case "tok-b":
				return &Grant{TenantID: "tenant-b", Job: "job-b", Attempt: 1, Flow: GatewayFlow}, nil
			case "tok-c":
				return &Grant{TenantID: "tenant-c", Job: "job-c", Attempt: 1, Flow: GatewayFlow}, nil
			default:
				return nil, nil
			}
		},
		ProviderRouteLookupFunc: func(_ context.Context, tenantID, alias string) ([]TenantProviderRoute, error) {
			var out []TenantProviderRoute
			for _, rt := range tenantRoutes[tenantID] {
				if alias == "" || rt.Alias == alias {
					out = append(out, rt)
				}
			}
			return out, nil
		},
	})

	callChat := func(tok, alias, prompt string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+GatewayChatPath,
			strings.NewReader(`{"model":"`+alias+`","messages":[{"role":"user","content":"`+prompt+`"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// 1. Tenant-scoped provider_routes steer alias "smart" independently per tenant.
	if st := callChat("tok-a", "smart", "p1"); st != http.StatusOK {
		t.Fatalf("tenant-a smart = %d, want 200", st)
	}
	if st := callChat("tok-b", "smart", "p2"); st != http.StatusOK {
		t.Fatalf("tenant-b smart = %d, want 200", st)
	}
	// Tenant C has no "smart" route -> fails closed 400 (never borrows Tenant A/B routes).
	if st := callChat("tok-c", "smart", "p3"); st != http.StatusBadRequest {
		t.Fatalf("tenant-c unconfigured smart = %d, want 400", st)
	}
	mu.Lock()
	gotA, gotB := hits["backend-a"], hits["backend-b"]
	mu.Unlock()
	if gotA != "model-a" || gotB != "model-b" {
		t.Fatalf("tenant route mismatch: backend-a=%q (want model-a), backend-b=%q (want model-b)", gotA, gotB)
	}

	// 2. Circuit breaker isolation: Tenant A tripping backend-shared 3 times opens
	// Tenant A's breaker, while Tenant B's breaker for backend-shared remains CLOSED.
	mu.Lock()
	failBack = true
	mu.Unlock()
	for i := range gatewayBreakerThreshold {
		if st := callChat("tok-a", "shared", fmt.Sprintf("fail-%d", i)); st != http.StatusBadGateway {
			t.Fatalf("tenant-a failing call %d = %d, want 502", i, st)
		}
	}
	// Now heal backend-shared: Tenant A is still breaker-open (502 without dialing),
	// whereas Tenant B's breaker is independent and succeeds immediately (200).
	mu.Lock()
	failBack = false
	hits["backend-shared"] = ""
	mu.Unlock()
	if st := callChat("tok-a", "shared", "after-trip-a"); st != http.StatusBadGateway {
		t.Fatalf("tenant-a during open breaker = %d, want 502", st)
	}
	mu.Lock()
	if hits["backend-shared"] != "" {
		mu.Unlock()
		t.Fatal("tenant-a dialed backend-shared while its breaker was open")
	}
	mu.Unlock()
	if st := callChat("tok-b", "shared", "after-trip-b"); st != http.StatusOK {
		t.Fatalf("tenant-b must NOT be impacted by tenant-a breaker trip; got %d, want 200", st)
	}
}

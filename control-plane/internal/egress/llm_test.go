package egress

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// writeTestCAPEM writes ca's certificate and private key as PEM files for LLMMetering.
func writeTestCAPEM(t *testing.T, ca *testCA) (certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	certFile = filepath.Join(dir, "ca.crt")
	keyFile = filepath.Join(dir, "ca.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
	keyDER, err := x509.MarshalPKCS8PrivateKey(ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certFile, certPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// mockLLMNono simulates unmodified upstream nono: it requires Proxy-Authorization,
// terminates TLS with cp-egress-ca, replaces placeholder credentials with a real
// provider secret (which cp-egress never sees), and forwards the HTTP request to
// a custom handler representing the upstream LLM provider.
type mockLLMNono struct {
	addr          string
	pass          string
	ca            *testCA
	secretKey     string
	handler       http.HandlerFunc
	requests      atomic.Int64
	connects      atomic.Int64
	mu            sync.Mutex
	seenAuths     []string
	seenEncodings []string
	seenBodies    []string
}

func startMockLLMNono(t *testing.T, ca *testCA, secretKey string, handler http.HandlerFunc) *mockLLMNono {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	n := &mockLLMNono{
		addr:      l.Addr().String(),
		pass:      "nono-pass-" + rand.Text(),
		ca:        ca,
		secretKey: secretKey,
		handler:   handler,
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go n.serve(c)
		}
	}()
	return n
}

func (n *mockLLMNono) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	br := bufio.NewReader(c)
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	n.connects.Add(1)
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("nono:"+n.pass))
	if req.Method != http.MethodConnect || req.Header.Get("Proxy-Authorization") != want {
		_, _ = io.WriteString(c, "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
		return
	}
	_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\n\r\n")
	name, _, _ := net.SplitHostPort(req.Host)
	tc := tls.Server(&bufConn{Conn: c, r: br}, &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return n.ca.leaf(name)
		},
	})
	if err := tc.Handshake(); err != nil {
		return
	}
	serveConn(tc, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.requests.Add(1)
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		origAuth := r.Header.Get("Authorization")
		origKey := r.Header.Get("x-api-key")
		// Simulate nono replacing placeholder with real provider secret before upstream.
		r.Header.Set("Authorization", strings.ReplaceAll(strings.ReplaceAll(origAuth, placeholder, n.secretKey), PlaceholderCredential, n.secretKey))
		if origKey != "" {
			r.Header.Set("x-api-key", strings.ReplaceAll(strings.ReplaceAll(origKey, placeholder, n.secretKey), PlaceholderCredential, n.secretKey))
		}
		n.mu.Lock()
		n.seenAuths = append(n.seenAuths, origAuth)
		n.seenEncodings = append(n.seenEncodings, r.Header.Get("Accept-Encoding"))
		n.seenBodies = append(n.seenBodies, string(body))
		n.mu.Unlock()
		ctx := context.WithValue(r.Context(), mockNonoAuthKey{}, r.Header.Get("Authorization"))
		n.handler(w, r.WithContext(ctx))
	}))
}

// mockNonoAuthKey carries, on a mock nono's upstream request, the
// Authorization the upstream saw after nono injected its key: the request's
// Header was overwritten, so the original is kept here for assertions.
type mockNonoAuthKey struct{}

// mintWithWorkstream registers an egress job token with an authoritative workstream_id.
func (f *fakeSortie) mintWithWorkstream(job, workstreamID string) string {
	tok := "tok-" + Flow + "-" + rand.Text()
	f.mu.Lock()
	f.grants[tok] = Grant{TenantID: "tenant-test", Job: job, Attempt: 2, Flow: Flow, WorkstreamID: workstreamID}
	f.mu.Unlock()
	return tok
}

type llmTestEnv struct {
	t        *testing.T
	sortie   *fakeSortie
	ca       *testCA
	certFile string
	keyFile  string
	nono     *mockLLMNono
	gate     *httptest.Server
	g        *Gate
	log      *syncBuffer
}

func newLLMTestEnv(t *testing.T, nonoHandler http.HandlerFunc, configure func(*LLMMetering)) *llmTestEnv {
	t.Helper()
	sortie := newFakeSortie(t)
	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	nono := startMockLLMNono(t, ca, "sk-real-secret-never-in-cp-egress", nonoHandler)

	meter := LLMMetering{
		Hosts:     []string{"api.anthropic.com", "api.openai.com"},
		CACert:    certFile,
		CAKey:     keyFile,
		DeployEnv: "test-env",
	}
	if configure != nil {
		configure(&meter)
	}
	logBuf := &syncBuffer{}
	g, err := New(Config{
		ControlPlane:     sortie.URL,
		ControlTokenFile: writeSecret(t, "control-token", controlToken),
		Nono:             nono.addr,
		NonoPassFile:     writeSecret(t, "nono-pass", nono.pass),
		LLMMetering:      &meter,
	}, slog.New(slog.NewTextHandler(logBuf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set(DefaultIdentityHeader, "worker-1")
		g.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return &llmTestEnv{
		t: t, sortie: sortie, ca: ca, certFile: certFile, keyFile: keyFile,
		nono: nono, gate: srv, g: g, log: logBuf,
	}
}

func (e *llmTestEnv) agentClient(token string) *http.Client {
	u, _ := url.Parse(e.gate.URL)
	u.User = url.UserPassword("job", token)
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			Proxy:              http.ProxyURL(u),
			DisableCompression: true,
			TLSClientConfig:    &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: e.ca.pool},
		},
	}
}

func (e *llmTestEnv) getUsage(t *testing.T, token string) (int, UsageSnapshot) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, e.gate.URL+UsagePath, nil)
	req.Header.Set("X-Tenant-ID", "tenant-test")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var snap UsageSnapshot
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode, snap
}

func (e *llmTestEnv) postOverride(t *testing.T, token string, body BudgetOverrideRequest) (int, map[string]any) {
	t.Helper()
	if strings.TrimSpace(body.TenantID) == "" {
		body.TenantID = "tenant-test"
	}
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, e.gate.URL+BudgetOverridePath, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", body.TenantID)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestParseSSEAnthropicAndMalformedChunks(t *testing.T) {
	sse := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_1","model":"claude-sonnet-4-20250514","usage":{"input_tokens":1200,"cache_creation_input_tokens":400,"cache_read_input_tokens":800,"output_tokens":5}}}`,
		"",
		"event: content_block_delta",
		`data: {not-valid-json`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","usage":{"output_tokens":350}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	u := parseSSEUsage(strings.NewReader(sse))
	if u.Model != "claude-sonnet-4-20250514" || u.InputTokens != 1200 || u.OutputTokens != 350 || u.CacheReadTokens != 800 || u.CacheWriteTokens != 400 {
		t.Fatalf("unexpected Anthropic SSE usage: %+v", u)
	}
	p := DefaultPricing()
	cost := p.CostUSD("", u)
	// (1200*3 + 350*15 + 800*0.30 + 400*3.75) / 1e6 = (3600+5250+240+1500)/1e6 = 0.01059
	if math.Abs(cost-0.01059) > 1e-9 {
		t.Fatalf("cost = %.8f, want 0.01059", cost)
	}
}

func TestParseSSEOpenAI(t *testing.T) {
	sse := strings.Join([]string{
		`data: {"id":"chatcmpl-1","model":"gpt-4o-mini-2024-07-18","choices":[{"delta":{"content":"hi"}}]}`,
		"",
		`data: {"id":"chatcmpl-1","model":"gpt-4o-mini-2024-07-18","choices":[],"usage":{"prompt_tokens":1000,"completion_tokens":200,"prompt_tokens_details":{"cached_tokens":400}}}`,
		"",
		`data: [DONE]`,
		"",
	}, "\n")
	u := parseSSEUsage(strings.NewReader(sse))
	if u.Model != "gpt-4o-mini-2024-07-18" || u.InputTokens != 600 || u.CacheReadTokens != 400 || u.OutputTokens != 200 {
		t.Fatalf("unexpected OpenAI SSE usage: %+v", u)
	}
	p := DefaultPricing()
	cost := p.CostUSD("", u)
	// gpt-4o-mini: (600*0.15 + 400*0.075 + 200*0.60) / 1e6 = (90+30+120)/1e6 = 0.00024
	if math.Abs(cost-0.00024) > 1e-9 {
		t.Fatalf("cost = %.8f, want 0.00024", cost)
	}
}

func TestLLMChainedMITM_AnthropicSSE_OpenAIGzip_NoSecretInGate(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		// Verify unmodified nono injected the real secret upstream.
		if !strings.Contains(r.Header.Get("Authorization"), "sk-real-secret-never-in-cp-egress") {
			http.Error(w, "nono did not inject real key", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/messages":
			w.Header().Set("Content-Type", "text/event-stream")
			fl, _ := w.(http.Flusher)
			_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-sonnet-4-20250514\",\"usage\":{\"input_tokens\":1000,\"cache_read_input_tokens\":500,\"output_tokens\":1}}}\n\n")
			if fl != nil {
				fl.Flush()
			}
			_, _ = io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":200}}\n\n")
			if fl != nil {
				fl.Flush()
			}
		case "/v1/chat/completions":
			// Respond with gzipped non-streaming JSON.
			payload := `{"model":"gpt-4o","usage":{"prompt_tokens":500,"completion_tokens":100,"prompt_tokens_details":{"cached_tokens":100}}}`
			var gzBuf bytes.Buffer
			gw := gzip.NewWriter(&gzBuf)
			_, _ = gw.Write([]byte(payload))
			_ = gw.Close()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(gzBuf.Bytes())
		}
	}, nil)

	tok := env.sortie.mintWithWorkstream("ONS-10", "ws-core")
	client := env.agentClient(tok)

	// 1. Anthropic SSE request with unsupported Accept-Encoding: br -> normalized to identity.
	req1, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages",
		strings.NewReader(`{"model":"claude-sonnet-4-20250514","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req1.Header.Set("Authorization", "Bearer "+placeholder)
	req1.Header.Set("Accept-Encoding", "br")
	resp1, err := client.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK || !strings.Contains(string(b1), `"output_tokens":200`) {
		t.Fatalf("anthropic sse resp = %d %s", resp1.StatusCode, b1)
	}

	// 2. OpenAI gzipped JSON request with Accept-Encoding: br, gzip -> normalized to gzip.
	req2, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
		strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req2.Header.Set("Authorization", "Bearer "+placeholder)
	req2.Header.Set("Accept-Encoding", "br, gzip")
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	gr, err := gzip.NewReader(resp2.Body)
	if err != nil {
		t.Fatalf("expected gzipped response: %v", err)
	}
	b2, _ := io.ReadAll(gr)
	_ = gr.Close()
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), `"prompt_tokens":500`) {
		t.Fatalf("openai gzip resp = %d %s", resp2.StatusCode, b2)
	}

	// Verify cp-egress forwarded ONLY the placeholder to nono (never held real key)
	// and normalized Accept-Encoding + injected stream_options for OpenAI streaming.
	env.nono.mu.Lock()
	auths := append([]string(nil), env.nono.seenAuths...)
	encs := append([]string(nil), env.nono.seenEncodings...)
	bodies := append([]string(nil), env.nono.seenBodies...)
	env.nono.mu.Unlock()
	for i, a := range auths {
		if a != "Bearer "+placeholder {
			t.Errorf("request %d to nono had auth %q, want placeholder only", i, a)
		}
	}
	if len(encs) != 2 || encs[0] != "identity" || encs[1] != "gzip" {
		t.Errorf("Accept-Encoding seen by nono = %v, want [identity gzip]", encs)
	}
	if !strings.Contains(bodies[1], `"include_usage":true`) {
		t.Errorf("expected stream_options.include_usage injected for OpenAI stream, got %s", bodies[1])
	}
	if strings.Contains(env.log.String(), "sk-real-secret") {
		t.Errorf("real provider key leaked into cp-egress logs!")
	}

	// Verify GET /v1/usage reports aggregated job & workstream counts.
	status, snap := env.getUsage(t, controlToken)
	if status != http.StatusOK {
		t.Fatalf("GET /v1/usage status = %d", status)
	}
	j := snap.Jobs["ONS-10"]
	// Anthropic: in=1000, cache_read=500, out=200; OpenAI: in=400, cache_read=100, out=100
	if j.WorkstreamID != "ws-core" || j.InputTokens != 1400 || j.OutputTokens != 300 || j.CacheReadTokens != 600 || j.TotalTokens != 2300 {
		t.Fatalf("unexpected job usage: %+v", j)
	}
	ws := snap.Workstreams["ws-core"]
	if ws.TotalTokens != 2300 || ws.CostUSD == nil || *ws.CostUSD <= 0 {
		t.Fatalf("unexpected workstream usage: %+v", ws)
	}
}

func TestLLMHardQuotaCutoffAndBudgetOverrideResume(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// claude-opus-4: 100k input ($1.50) + 10k output ($0.75) = $2.25 per request.
		_, _ = io.WriteString(w, `{"model":"claude-opus-4","usage":{"input_tokens":100000,"output_tokens":10000}}`)
	}, func(m *LLMMetering) {
		m.Limits.JobMaxUSD = 2.00
		m.Limits.JobSoftUSD = 1.00
	})

	tok := env.sortie.mintWithWorkstream("ONS-20", "ws-budget")
	client := env.agentClient(tok)

	call := func(prompt string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages",
			strings.NewReader(fmt.Sprintf(`{"model":"claude-opus-4","messages":[{"role":"user","content":%q}]}`, prompt)))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// First request succeeds and pushes spend to $2.25 (> $2.00 cap).
	r1 := call("turn-1")
	_, _ = io.ReadAll(r1.Body)
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusOK {
		t.Fatalf("first call status = %d, want 200", r1.StatusCode)
	}
	if env.nono.requests.Load() != 1 {
		t.Fatalf("nono requests = %d, want 1", env.nono.requests.Load())
	}

	// Second request MUST fail closed with 429 and X-Egress-Stop-Reason: quota_exceeded WITHOUT calling nono!
	r2 := call("turn-2")
	b2, _ := io.ReadAll(r2.Body)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second call status = %d, want 429 (body: %s)", r2.StatusCode, b2)
	}
	if got := r2.Header.Get(StopReasonHeader); got != StopReasonQuotaExceeded {
		t.Fatalf("%s = %q, want %q", StopReasonHeader, got, StopReasonQuotaExceeded)
	}
	if env.nono.requests.Load() != 1 {
		t.Fatalf("nono was dialed on quota breach! requests = %d, want 1", env.nono.requests.Load())
	}

	// Control endpoints must reject missing/bad bearer tokens with 401.
	if st, _ := env.getUsage(t, ""); st != http.StatusUnauthorized {
		t.Fatalf("GET /v1/usage without token = %d, want 401", st)
	}
	if st, _ := env.getUsage(t, "wrong-token"); st != http.StatusUnauthorized {
		t.Fatalf("GET /v1/usage with bad token = %d, want 401", st)
	}
	if st, _ := env.postOverride(t, "wrong-token", BudgetOverrideRequest{Job: "ONS-20", AddUSD: 5, Operator: "op", Reason: "need more"}); st != http.StatusUnauthorized {
		t.Fatalf("POST /v1/budget-override with bad token = %d, want 401", st)
	}

	// Authenticated operator grants +$5.00 override -> job resumes!
	st, out := env.postOverride(t, controlToken, BudgetOverrideRequest{
		Job: "ONS-20", AddUSD: 5.0, Operator: "alice", Reason: "approved extension",
	})
	if st != http.StatusOK {
		t.Fatalf("POST /v1/budget-override status = %d, out = %v", st, out)
	}

	r3 := call("turn-3")
	_, _ = io.ReadAll(r3.Body)
	_ = r3.Body.Close()
	if r3.StatusCode != http.StatusOK {
		t.Fatalf("call after budget override status = %d, want 200", r3.StatusCode)
	}
	if env.nono.requests.Load() != 2 {
		t.Fatalf("nono requests after resume = %d, want 2", env.nono.requests.Load())
	}
	_, snap := env.getUsage(t, controlToken)
	if len(snap.Overrides) != 1 || snap.Overrides[0].Operator != "alice" || snap.Overrides[0].Reason != "approved extension" {
		t.Fatalf("audit override missing: %+v", snap.Overrides)
	}
}

func TestLLMTokenCapAndWorkstreamCap(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"gpt-4o-mini","usage":{"prompt_tokens":600,"completion_tokens":400}}`)
	}, func(m *LLMMetering) {
		m.Limits.WorkstreamMaxTokens = 1500
	})

	// Two different jobs share the same workstream "ws-shared".
	tokA := env.sortie.mintWithWorkstream("ONS-A", "ws-shared")
	tokB := env.sortie.mintWithWorkstream("ONS-B", "ws-shared")

	send := func(tok, msg string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
			strings.NewReader(fmt.Sprintf(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":%q}]}`, msg)))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := env.agentClient(tok).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header.Get(StopReasonHeader)
	}

	if status, _ := send(tokA, "m1"); status != http.StatusOK {
		t.Fatalf("job A call 1 = %d, want 200", status)
	}
	// Workstream now at 1000 tokens; job B adds another 1000 -> 2000 (>= 1500).
	if status, _ := send(tokB, "m2"); status != http.StatusOK {
		t.Fatalf("job B call 1 = %d, want 200", status)
	}
	// Next call from job A MUST be blocked by workstream cap before dialing nono!
	before := env.nono.requests.Load()
	status3, stop3 := send(tokA, "m3")
	if status3 != http.StatusTooManyRequests || stop3 != StopReasonQuotaExceeded {
		t.Fatalf("workstream cap breach: status=%d header=%q", status3, stop3)
	}
	if env.nono.requests.Load() != before {
		t.Fatalf("nono was dialed despite workstream token cap breach")
	}
}

func TestLLMRunawayRateBurstAndIdenticalLoop(t *testing.T) {
	t.Run("rate_burst", func(t *testing.T) {
		now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
		env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"model":"gpt-4o-mini","usage":{"prompt_tokens":10,"completion_tokens":10}}`)
		}, func(m *LLMMetering) {
			m.Limits.MaxRequestsPerMin = 3
			m.Limits.Window = time.Minute
			m.Now = func() time.Time { return now }
		})

		tok := env.sortie.mintWithWorkstream("ONS-RATE", "ws-rate")
		client := env.agentClient(tok)
		for i := range 3 {
			req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
				strings.NewReader(fmt.Sprintf(`{"model":"gpt-4o-mini","n":%d}`, i)))
			req.Header.Set("Authorization", "Bearer "+placeholder)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("call %d status = %d, want 200", i+1, resp.StatusCode)
			}
		}
		// 4th call within the 1-minute window triggers runaway_loop without calling nono!
		req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
			strings.NewReader(`{"model":"gpt-4o-mini","n":4}`))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get(StopReasonHeader) != StopReasonRunawayLoop {
			t.Fatalf("rate burst status=%d stop=%q, want 429 runaway_loop", resp.StatusCode, resp.Header.Get(StopReasonHeader))
		}
		if env.nono.requests.Load() != 3 {
			t.Fatalf("nono requests = %d, want 3 (4th blocked before dialing)", env.nono.requests.Load())
		}

		// Reset runaway lock via operator override and confirm resume.
		if st, _ := env.postOverride(t, controlToken, BudgetOverrideRequest{
			Job: "ONS-RATE", ResetRunaway: true, Operator: "ops", Reason: "loop fixed",
		}); st != http.StatusOK {
			t.Fatalf("reset_runaway status = %d", st)
		}
		req5, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
			strings.NewReader(`{"model":"gpt-4o-mini","n":5}`))
		req5.Header.Set("Authorization", "Bearer "+placeholder)
		resp5, err := client.Do(req5)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp5.Body)
		_ = resp5.Body.Close()
		if resp5.StatusCode != http.StatusOK {
			t.Fatalf("after reset_runaway status = %d, want 200", resp5.StatusCode)
		}
	})

	t.Run("identical_prompt_loop", func(t *testing.T) {
		env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"model":"claude-haiku-4","usage":{"input_tokens":50,"output_tokens":20}}`)
		}, func(m *LLMMetering) {
			m.Limits.MaxIdenticalLoops = 3
		})
		tok := env.sortie.mintWithWorkstream("ONS-LOOP", "ws-loop")
		client := env.agentClient(tok)
		for i := range 2 {
			req, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages",
				strings.NewReader(`{"model":"claude-haiku-4","messages":[{"role":"user","content":"same prompt"}]}`))
			req.Header.Set("Authorization", "Bearer "+placeholder)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("call %d = %d, want 200", i+1, resp.StatusCode)
			}
		}
		// 3rd identical consecutive request trips runaway_loop before dialing nono!
		req, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages",
			strings.NewReader(`{"model":"claude-haiku-4","messages":[{"role":"user","content":"same prompt"}]}`))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get(StopReasonHeader) != StopReasonRunawayLoop {
			t.Fatalf("identical loop status=%d stop=%q, want 429 runaway_loop", resp.StatusCode, resp.Header.Get(StopReasonHeader))
		}
		if env.nono.requests.Load() != 2 {
			t.Fatalf("nono requests = %d, want 2", env.nono.requests.Load())
		}
	})

	t.Run("identical_error_loop", func(t *testing.T) {
		env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"type":"invalid_request_error","message":"bad tool schema"}}`)
		}, func(m *LLMMetering) {
			m.Limits.MaxIdenticalLoops = 2
		})
		tok := env.sortie.mintWithWorkstream("ONS-ERRLOOP", "ws-errloop")
		client := env.agentClient(tok)
		// Send 2 distinct prompts that both get the exact same 400 error -> locks job.
		for i := range 2 {
			req, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages",
				strings.NewReader(fmt.Sprintf(`{"model":"claude-haiku-4","n":%d}`, i)))
			req.Header.Set("Authorization", "Bearer "+placeholder)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("call %d = %d, want 400", i+1, resp.StatusCode)
			}
		}
		// 3rd call (even with a different prompt) MUST be cut off fail-closed before dialing nono!
		req, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages",
			strings.NewReader(`{"model":"claude-haiku-4","n":99}`))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get(StopReasonHeader) != StopReasonRunawayLoop {
			t.Fatalf("error loop status=%d stop=%q, want 429 runaway_loop", resp.StatusCode, resp.Header.Get(StopReasonHeader))
		}
		if env.nono.requests.Load() != 2 {
			t.Fatalf("nono requests = %d, want 2", env.nono.requests.Load())
		}
	})
}

func TestLLMRestartStatePersistence(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "egress-state.json")
	pricingFile := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(pricingFile, []byte(`{
		"version": "test-v1",
		"default": {"input_per_mtok": 10.0, "output_per_mtok": 20.0},
		"models": {"custom-model": {"input_per_mtok": 100.0, "output_per_mtok": 200.0}}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 10k input ($1.00) + 5k output ($1.00) = $2.00 per call on custom-model.
		_, _ = io.WriteString(w, `{"model":"custom-model","usage":{"input_tokens":10000,"output_tokens":5000}}`)
	}

	// First gate process: burn $2.00 against $2.00 hard cap.
	env1 := newLLMTestEnv(t, handler, func(m *LLMMetering) {
		m.StateFile = stateFile
		m.PricingFile = pricingFile
		m.Limits.JobMaxUSD = 2.00
	})
	tok1 := env1.sortie.mintWithWorkstream("ONS-PERSIST", "ws-persist")
	req1, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages", strings.NewReader(`{"model":"custom-model"}`))
	req1.Header.Set("Authorization", "Bearer "+placeholder)
	resp1, err := env1.agentClient(tok1).Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("gate1 call = %d, want 200", resp1.StatusCode)
	}

	// Simulate restart: new Gate instance loading the exact same StateFile.
	env2 := newLLMTestEnv(t, handler, func(m *LLMMetering) {
		m.StateFile = stateFile
		m.PricingFile = pricingFile
		m.Limits.JobMaxUSD = 2.00
	})
	tok2 := env2.sortie.mintWithWorkstream("ONS-PERSIST", "ws-persist")
	req2, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages", strings.NewReader(`{"model":"custom-model"}`))
	req2.Header.Set("Authorization", "Bearer "+placeholder)
	resp2, err := env2.agentClient(tok2).Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusTooManyRequests || resp2.Header.Get(StopReasonHeader) != StopReasonQuotaExceeded {
		t.Fatalf("after restart expected persisted 429 quota_exceeded, got %d %q", resp2.StatusCode, resp2.Header.Get(StopReasonHeader))
	}
	if env2.nono.requests.Load() != 0 {
		t.Fatalf("restarted gate dialed nono despite persisted quota breach")
	}
	_, snap := env2.getUsage(t, controlToken)
	if snap.PricingVersion != "test-v1" || snap.Jobs["ONS-PERSIST"].CostUSD == nil || math.Abs(*snap.Jobs["ONS-PERSIST"].CostUSD-2.0) > 1e-6 {
		t.Fatalf("restarted usage snapshot = %+v", snap)
	}
}

func TestLLMOTLPExportToMockCollector(t *testing.T) {
	var mu sync.Mutex
	var metricPayloads []string
	var tracePayloads []string

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		switch r.URL.Path {
		case "/v1/metrics":
			metricPayloads = append(metricPayloads, string(b))
		case "/v1/traces":
			tracePayloads = append(tracePayloads, string(b))
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"claude-opus-4","usage":{"input_tokens":100000,"output_tokens":10000}}`)
	}, func(m *LLMMetering) {
		m.OTLPEndpoint = collector.URL
		m.DeployEnv = "prod-talos"
		m.Limits.JobMaxUSD = 1.00
	})

	tok := env.sortie.mintWithWorkstream("ONS-OTEL", "ws-otel")
	client := env.agentClient(tok)

	// 1st call succeeds ($2.25 > $1.00).
	r1, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages", strings.NewReader(`{"model":"claude-opus-4"}`))
	r1.Header.Set("Authorization", "Bearer "+placeholder)
	resp1, err := client.Do(r1)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	// 2nd call triggers quota_exceeded breach.
	r2, _ := http.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages", strings.NewReader(`{"model":"claude-opus-4","n":2}`))
	r2.Header.Set("Authorization", "Bearer "+placeholder)
	resp2, err := client.Do(r2)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()

	// Drain OTLP queue deterministically.
	env.g.Close()

	mu.Lock()
	allMetrics := strings.Join(metricPayloads, "\n")
	allTraces := strings.Join(tracePayloads, "\n")
	mu.Unlock()

	for _, want := range []string{
		"egress.llm.tokens.input",
		"egress.llm.tokens.output",
		"egress.llm.cost.usd",
		"egress.quota.breaches",
		"workstream.id", "ws-otel",
		"job.id", "ONS-OTEL",
		"deploy.env", "prod-talos",
		"quota_exceeded",
	} {
		if !strings.Contains(allMetrics, want) {
			t.Errorf("OTLP metrics missing %q; got:\n%s", want, allMetrics)
		}
	}
	for _, want := range []string{
		"gen_ai.chat",
		"gen_ai.system", "anthropic",
		"gen_ai.request.model", "claude-opus-4",
		"gen_ai.usage.input_tokens",
		"gen_ai.usage.output_tokens",
		"workstream.id", "ws-otel",
		"job.id", "ONS-OTEL",
		"deploy.env", "prod-talos",
	} {
		if !strings.Contains(allTraces, want) {
			t.Errorf("OTLP traces missing %q; got:\n%s", want, allTraces)
		}
	}
}

func TestNonLLMHostStaysOnBlindConnectPipe(t *testing.T) {
	// Ensure non-LLM hosts (like api.github.com) still bypass TLS-MITM even when LLMMetering is enabled.
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "github-ok")
	}, nil)

	tok := env.sortie.mintWithWorkstream("ONS-GH", "ws-gh")
	req, _ := http.NewRequest(http.MethodGet, "https://api.github.com/repos/ortusnova/agentic-orchestration", nil)
	req.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := env.agentClient(tok).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "github-ok" {
		t.Fatalf("non-LLM host response = %d %q", resp.StatusCode, body)
	}
	if !strings.Contains(env.log.String(), `msg="egress tunnel"`) {
		t.Errorf("expected blind CONNECT tunnel log for api.github.com, got:\n%s", env.log.String())
	}
	_, snap := env.getUsage(t, controlToken)
	if len(snap.Jobs) != 0 {
		t.Errorf("non-LLM host should not record LLM usage, got %+v", snap.Jobs)
	}
}

package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// gatewayStreamHandler answers one OpenAI-compatible request: an SSE stream
// of two chunks and the usage chunk when stream is set, else one JSON body.
func gatewayStreamHandler(model, input, output string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Stream bool `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"c-1\",\"model\":%q,\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\n", model)
			fl.Flush()
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"c-1\",\"model\":%q,\"choices\":[{\"delta\":{\"content\":\"llo\"}}]}\n\n", model)
			fl.Flush()
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"c-1\",\"model\":%q,\"choices\":[],\"usage\":{\"prompt_tokens\":%s,\"completion_tokens\":%s}}\n\n", model, input, output)
			fl.Flush()
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"c-1","model":%q,"choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":%s,"completion_tokens":%s}}`, model, input, output)
	}
}

// gatewayTestEnv is a gate serving the OpenAI-compatible gateway, with a mock
// nono and a fake control-plane token introspector.
type gatewayTestEnv struct {
	t      *testing.T
	sortie *fakeSortie
	ca     *testCA
	nono   *mockLLMNono
	gate   *httptest.Server
	// raw is the gate without Pomerium's identity set in front of it.
	raw *httptest.Server
	g   *Gate
	log *syncBuffer
}

// newGatewayEnv starts the gate with the raw gateway config, a nono backend
// host of "llm.cloud.internal", and one direct backend on plain http.
func newGatewayEnv(t *testing.T, cfg *LLMGatewayConfig, nonoHandler http.HandlerFunc, configure func(*LLMMetering)) *gatewayTestEnv {
	t.Helper()
	sortie := newFakeSortie(t)
	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	if nonoHandler == nil {
		nonoHandler = func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "nothing to serve", http.StatusNotFound)
		}
	}
	// The real key nono holds and injects; it replaces the placeholder.
	nono := startMockLLMNono(t, ca, "sk-real-provider-key-never-in-egress", nonoHandler)
	meter := LLMMetering{
		CACert:    certFile,
		CAKey:     keyFile,
		DeployEnv: "prod",
		Gateway:   cfg,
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
	raw := httptest.NewServer(g)
	t.Cleanup(raw.Close)
	return &gatewayTestEnv{t: t, sortie: sortie, ca: ca, nono: nono, gate: srv, raw: raw, g: g, log: logBuf}
}

// post sends an OpenAI-compatible gateway request with the job token.
func (e *gatewayTestEnv) getUsage(t *testing.T) (int, UsageSnapshot) {
	return (&llmTestEnv{t: t, gate: e.gate}).getUsage(t, controlToken)
}

func (e *gatewayTestEnv) postOverride(t *testing.T, token string, body BudgetOverrideRequest) (int, map[string]any) {
	return (&llmTestEnv{t: t, gate: e.gate}).postOverride(t, token, body)
}

// gatewayReply is one answered gateway call, its body read and closed.
type gatewayReply struct {
	Status int
	Header http.Header
	Body   string
}

func (e *gatewayTestEnv) post(token, path, body string) gatewayReply {
	e.t.Helper()
	req, err := http.NewRequest(http.MethodPost, e.gate.URL+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return gatewayReply{Status: resp.StatusCode, Header: resp.Header, Body: string(b)}
}

// gatewayTwoTargetJSON declares a nono cloud backend and a direct local one,
// with alias "build" failing over from cloud to local.
func gatewayTwoTargetJSON(localURL, cloudModel, localModel string) string {
	return `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono",
	              "headers": {"Authorization": "Bearer cp-egress-placeholder"}},
	    "local": {"base_url": "` + localURL + `", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {
	    "build": [{"backend": "cloud", "model": "` + cloudModel + `"},
	              {"backend": "local", "model": "` + localModel + `"}]
	  }
	}`
}

const gatewayChatBody = `{"model":"build","stream":true,"messages":[{"role":"user","content":"hi"}]}`

// wireAuthorization is the Authorization nono put on the wire to the upstream,
// after it replaced the placeholder with the real key.
func wireAuthorization(r *http.Request) string {
	return r.Header.Get("Authorization")
}

// TestGatewayAliasRoutingStreamsUnbuffered proves a streaming alias is
// rewritten to the mapped upstream model ID and its chunks reach the worker
// before the upstream answers in full: without buffering.
func TestGatewayAliasRoutingStreamsUnbuffered(t *testing.T) {
	release := make(chan struct{})
	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		if body["model"] != "upstream-build-model" {
			http.Error(w, "the alias reached the upstream unrewritten", http.StatusBadRequest)
			return
		}
		if wireAuthorization(r) != "Bearer sk-real-provider-key-never-in-egress" {
			http.Error(w, "nono did not inject the key", http.StatusUnauthorized)
			return
		}
		r.Header.Set("Content-Type", "application/json")
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n")
		fl.Flush()
		<-release
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":7}}\n\ndata: [DONE]\n\n")
	}
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON("http://127.0.0.1:1/v1", "upstream-build-model", "local-model")), nonoHandler, nil)

	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	req, _ := http.NewRequest(http.MethodPost, env.gate.URL+GatewayChatPath, strings.NewReader(gatewayChatBody))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, body %s", resp.StatusCode, b)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want the upstream's SSE", ct)
	}
	br := bufio.NewReader(resp.Body)
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(line, "first") {
		t.Fatalf("first line = %q, want the first chunk before the upstream finished", line)
	}
	close(release)
	rest, _ := io.ReadAll(br)
	if !strings.Contains(string(rest), `"prompt_tokens":11`) || !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("stream ended without its usage chunk and [DONE]: %q", rest)
	}

	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-GW"].InputTokens; got != 11 {
		t.Fatalf("job input tokens = %d, want the streamed usage's 11", got)
	}

}

// TestGatewayStreamingWithoutBufferingFailsOver proves the dial that fails
// over is a pre-stream one and the served stream is still unbuffered: the
// primary answers nothing, the fallback streams its first chunk while its
// second is withheld.
func TestGatewayStreamingWithoutBufferingFailsOver(t *testing.T) {
	hold := make(chan struct{})
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"one\"}}]}\n\n")
		fl.Flush()
		<-hold
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(local.Close)
	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(local.URL+"/v1", "cloud-build", "local-build")), nonoHandler, nil)

	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	req, _ := http.NewRequest(http.MethodPost, env.gate.URL+GatewayChatPath, strings.NewReader(gatewayChatBody))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.Contains(line, "one") {
		t.Fatalf("first chunk = %q, %v; want the fallback's first chunk before it finished", line, err)
	}
	close(hold)
	_, _ = io.Copy(io.Discard, resp.Body)
}

// TestGatewayRejectsUnknownAliasBeforeDialing proves an undeclared alias or a
// raw upstream model ID is refused 400 with an OpenAI error before any backend
// or nono is dialed.
func TestGatewayRejectsUnknownAliasBeforeDialing(t *testing.T) {
	local := &atomic.Int64{}
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.Add(1)
		_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(localSrv.Close)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(localSrv.URL+"/v1", "cloud-build", "local-build")), nil, nil)

	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	for _, model := range []string{"cloud-build", "gpt-4o", "undeclared", ""} {
		body := env.post(tok, GatewayChatPath, `{"model":"`+model+`","messages":[]}`)
		if body.Status != http.StatusBadRequest {
			t.Fatalf("model %q: status = %d, want 400 (body %s)", model, body.Status, body.Body)
		}
		var parsed gatewayErrorBody
		if err := json.Unmarshal([]byte(body.Body), &parsed); err != nil || parsed.Error.Code != "model_not_found" {
			t.Fatalf("model %q: body = %s", model, body.Body)
		}
	}
	if env.nono.connects.Load() != 0 || env.nono.requests.Load() != 0 {
		t.Fatalf("nono saw %d CONNECTs and %d requests, want none", env.nono.connects.Load(), env.nono.requests.Load())
	}
	if local.Load() != 0 {
		t.Fatalf("the direct backend saw %d requests, want none", local.Load())
	}
}

// TestGatewayAuthenticatesWorkerAndToken proves the gateway needs Pomerium's
// worker identity and a live token granting the egress flow, and dials nothing
// without them.
func TestGatewayAuthenticatesWorkerAndToken(t *testing.T) {
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("an unauthenticated request reached a backend")
	}))
	t.Cleanup(localSrv.Close)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(localSrv.URL+"/v1", "cloud-build", "local-build")), nil, nil)

	// No identity header, as when Pomerium did not authenticate the worker:
	// the gate refuses, with or without a live token, across all /v1/llm/* routes.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, GatewayModelsPath},
		{http.MethodPost, GatewayChatPath},
		{http.MethodPost, GatewayResponsesPath},
		{http.MethodPost, GatewayEmbeddingsPath},
	} {
		for _, withToken := range []bool{false, true} {
			var body io.Reader
			if tc.method == http.MethodPost {
				body = strings.NewReader(gatewayChatBody)
			}
			req, _ := http.NewRequest(tc.method, env.raw.URL+tc.path, body)
			if withToken {
				req.Header.Set("Authorization", "Bearer "+env.sortie.mint("ONS-GW", Flow))
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("%s %s without identity header (token %v) = %d, want 401", tc.method, tc.path, withToken, resp.StatusCode)
			}
		}

		// A token that ended, one of another flow, and none at all.
		for _, token := range []string{"unknown-token", env.sortie.mint("ONS-GW", "control"), env.sortie.mint("ONS-GW", "mcp"), ""} {
			var body io.Reader
			if tc.method == http.MethodPost {
				body = strings.NewReader(gatewayChatBody)
			}
			req, _ := http.NewRequest(tc.method, env.gate.URL+tc.path, body)
			if token != "" {
				req.Header.Set("Authorization", "Bearer "+token)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("%s %s token %q: status = %d, want 401", tc.method, tc.path, token, resp.StatusCode)
			}
		}
	}
	if env.nono.connects.Load() != 0 || env.nono.requests.Load() != 0 {
		t.Fatal("nono was dialed for an unauthenticated request")
	}
}

// TestGatewayAdmitsLLMFlowTokenAndRefusesItOnConnect proves a scoped llm flow
// token is admitted on GET /v1/llm/models, POST /v1/llm/chat/completions, and
// POST /v1/llm/responses, while still being refused on CONNECT tunnels.
func TestGatewayAdmitsLLMFlowTokenAndRefusesItOnConnect(t *testing.T) {
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/responses"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"resp-1","usage":{"input_tokens":4,"output_tokens":2}}`)
		default:
			gatewayStreamHandler("local-build", "4", "2")(w, r)
		}
	}))
	t.Cleanup(local.Close)

	cfgJSON := `{
	  "backends": {
	    "local": {"base_url": "` + local.URL + `/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {
	    "build": [{"backend": "local", "model": "local-build"}]
	  }
	}`
	env := newGatewayEnv(t, mustParseGateway(t, cfgJSON), nil, nil)
	llmTok := env.sortie.mintWithWorkstream("ONS-LLM", "ws-llm")
	env.sortie.mu.Lock()
	g := env.sortie.grants[llmTok]
	g.Flow = GatewayFlow
	env.sortie.grants[llmTok] = g
	env.sortie.mu.Unlock()

	getReq, _ := http.NewRequest(http.MethodGet, env.gate.URL+GatewayModelsPath, nil)
	getReq.Header.Set("Authorization", "Bearer "+llmTok)
	resp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s with llm token = %d, want 200", GatewayModelsPath, resp.StatusCode)
	}

	if rep := env.post(llmTok, GatewayChatPath, `{"model":"build","messages":[{"role":"user","content":"hi"}]}`); rep.Status != http.StatusOK {
		t.Fatalf("POST %s with llm token = %d (%s), want 200", GatewayChatPath, rep.Status, rep.Body)
	}
	if rep := env.post(llmTok, GatewayResponsesPath, `{"model":"build","input":"hi"}`); rep.Status != http.StatusOK {
		t.Fatalf("POST %s with llm token = %d (%s), want 200", GatewayResponsesPath, rep.Status, rep.Body)
	}

	conn, err := net.Dial("tcp", strings.TrimPrefix(env.gate.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprintf(conn, "CONNECT api.example.com:443 HTTP/1.1\r\nHost: api.example.com:443\r\nProxy-Authorization: Bearer %s\r\n\r\n", llmTok); err != nil {
		t.Fatal(err)
	}
	connectResp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	_ = connectResp.Body.Close()
	if connectResp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("CONNECT with llm flow token = %d, want 407", connectResp.StatusCode)
	}
}

// TestGatewayStripsSensitiveAndIdentityHeaders proves custom identity headers,
// guest-supplied API keys, cookies, Pomerium headers, and Connection-listed
// headers never leak to an upstream backend.
func TestGatewayStripsSensitiveAndIdentityHeaders(t *testing.T) {
	var gotHeaders http.Header
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		gatewayStreamHandler("local-build", "1", "1")(w, r)
	}))
	t.Cleanup(local.Close)

	sortie := newFakeSortie(t)
	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	nono := startMockLLMNono(t, ca, "sk-real", nil)
	g, err := New(Config{
		ControlPlane:     sortie.URL,
		ControlTokenFile: writeSecret(t, "control-token", controlToken),
		IdentityHeader:   "X-Custom-Worker",
		Nono:             nono.addr,
		NonoPassFile:     writeSecret(t, "nono-pass", nono.pass),
		LLMMetering:      &LLMMetering{CACert: certFile, CAKey: keyFile},
		LLMGateway: mustParseGateway(t, `{
		  "backends": {"local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}},
		  "aliases": {"build": [{"backend": "local", "model": "local-build"}]}
		}`),
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)

	req, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"build","stream":false,"messages":[]}`))
	req.Header.Set("X-Custom-Worker", "worker-custom")
	req.Header.Set("Authorization", "Bearer "+sortie.mint("ONS-H", Flow))
	req.Header.Set("X-Api-Key", "sk-guest-forged")
	req.Header.Set("X-Goog-Api-Key", "goog-guest-forged")
	req.Header.Set("Cookie", "session=secret")
	req.Header.Set("X-Sortie-Job", "ONS-H")
	req.Header.Set("X-Pomerium-Jwt", "pomerium-internal")
	req.Header.Set("Connection", "X-Hop-Secret")
	req.Header.Set("X-Hop-Secret", "drop-me")
	req.Header.Set("X-Request-Id", "keep-me")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	for _, forbidden := range []string{
		"X-Custom-Worker", "X-Sortie-Worker-Identity", "Authorization",
		"X-Api-Key", "X-Goog-Api-Key", "Cookie", "X-Sortie-Job",
		"X-Pomerium-Jwt", "X-Hop-Secret",
	} {
		if got := gotHeaders.Get(forbidden); got != "" {
			t.Errorf("upstream received forbidden header %s=%q", forbidden, got)
		}
	}
	if got := gotHeaders.Get("X-Request-Id"); got != "keep-me" {
		t.Errorf("upstream X-Request-Id = %q, want keep-me", got)
	}
}

// TestGatewayFailsOverOnTransientPreStreamFailures proves, for each transient
// pre-stream cause, that alias build fails over from cloud to local, the
// fallback answers, and the fallback count is exported.
func TestGatewayFailsOverOnTransientPreStreamFailures(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"http 503", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }},
		{"http 500", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }},
		{"http 429", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTooManyRequests) }},
		{"timeout", func(w http.ResponseWriter, r *http.Request) { time.Sleep(2 * time.Second) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			local := httptest.NewServer(gatewayStreamHandler("local-build", "100", "10"))
			t.Cleanup(local.Close)
			cfg := `{
			  "backends": {
			    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono", "timeout": "500ms"},
			    "local": {"base_url": "` + local.URL + `/v1", "transport": "direct", "allow_http": true}
			  },
			  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}, {"backend": "local", "model": "local-build"}]}
			}`
			env := newGatewayEnv(t, mustParseGateway(t, cfg), tc.handler, nil)
			tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")

			body := env.post(tok, GatewayChatPath, gatewayChatBody)
			if body.Status != http.StatusOK {
				t.Fatalf("status = %d, want 200 from the fallback (body %s)", body.Status, body.Body)
			}
			if !strings.Contains(body.Body, "local-build") || !strings.Contains(body.Body, "[DONE]") {
				t.Fatalf("body = %s, want the fallback's stream", body.Body)
			}
			if env.nono.requests.Load() != 1 {
				t.Fatalf("nono requests = %d, want 1 (the failing primary)", env.nono.requests.Load())
			}
			_, snap := env.getUsage(t)
			if got := snap.Jobs["ONS-GW"].Requests; got != 1 {
				t.Fatalf("job requests = %d, want 1", got)
			}
			if got := snap.Jobs["ONS-GW"].InputTokens; got != 100 {
				t.Fatalf("job input tokens = %d, want the fallback's 100", got)
			}
		})
	}
}

// TestGatewayFallbackAttributesTelemetry proves the OTLP export names the
// alias, the serving fallback backend and model, and the fallback count, and
// bills the fallback model's price.
func TestGatewayFallbackAttributesTelemetry(t *testing.T) {
	var mu sync.Mutex
	var metrics, traces []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		if r.URL.Path == "/v1/metrics" {
			metrics = append(metrics, string(b))
		} else {
			traces = append(traces, string(b))
		}
		mu.Unlock()
	}))
	t.Cleanup(collector.Close)

	pricingFile := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(pricingFile, []byte(`{
	  "version": "test-fallback",
	  "default": {"input_per_mtok": 0, "output_per_mtok": 0},
	  "models": {
	    "cloud-build": {"input_per_mtok": 10.0, "output_per_mtok": 30.0},
	    "local-build": {"input_per_mtok": 1000.0, "output_per_mtok": 2000.0}
	  }
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	local := httptest.NewServer(gatewayStreamHandler("local-build", "200000", "100000"))
	t.Cleanup(local.Close)
	cfg := `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono",
	              "headers": {"Authorization": "Bearer cp-egress-placeholder"}},
	    "local": {"base_url": "` + local.URL + `/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}, {"backend": "local", "model": "local-build"}]}
	}`
	env := newGatewayEnv(t, mustParseGateway(t, cfg), func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}, func(m *LLMMetering) {
		m.OTLPEndpoint = collector.URL
		m.PricingFile = pricingFile
	})
	tok := env.sortie.mintWithWorkstream("ONS-FB", "ws-fb")
	body := env.post(tok, GatewayChatPath, gatewayChatBody)
	if body.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", body.Status, body.Body)
	}
	env.g.Close()

	_, snap := env.getUsage(t)
	// 200k input at $1000/MTok + 100k output at $2000/MTok = $200 + $200.
	if got := snap.Jobs["ONS-FB"].CostUSD; got == nil || math.Abs(*got-400.0) > 1e-6 {
		t.Fatalf("job cost = %v, want 400 (the fallback model's price), job %+v", got, snap.Jobs["ONS-FB"])
	}
	if got := snap.Workstreams["ws-fb"].CostUSD; got == nil || math.Abs(*got-400.0) > 1e-6 {
		t.Fatalf("workstream cost = %v, want 400", got)
	}

	mu.Lock()
	allMetrics := strings.Join(metrics, "\n")
	allTraces := strings.Join(traces, "\n")
	mu.Unlock()
	for _, want := range []string{
		"llm.gateway.fallback_count",
		"llm.gateway.backend", "local",
		"gen_ai.request.model", "build",
		"gen_ai.response.model", "local-build",
		"job.id", "ONS-FB",
		"workstream.id", "ws-fb",
		"deploy.env", "prod",
	} {
		if !strings.Contains(allMetrics, want) {
			t.Errorf("OTLP metrics missing %q; got:\n%s", want, allMetrics)
		}
	}
	for _, want := range []string{
		"gen_ai.chat",
		"gen_ai.request.model", "build",
		"gen_ai.response.model", "local-build",
		"llm.gateway.backend", "local",
		"llm.gateway.fallback_count",
		"gen_ai.usage.input_tokens",
		"egress.llm.cost.usd",
		"workstream.id", "ws-fb",
		"job.id", "ONS-FB",
		"deploy.env", "prod",
	} {
		if !strings.Contains(allTraces, want) {
			t.Errorf("OTLP traces missing %q; got:\n%s", want, allTraces)
		}
	}
	for _, leak := range []string{"sk-real-provider-key", "llm.cloud.internal", local.URL} {
		if strings.Contains(allTraces, leak) || strings.Contains(allMetrics, leak) {
			t.Errorf("OTLP export leaks %q", leak)
		}
	}
}

// TestGatewayClientErrorDoesNotFailOver proves a client 4xx from the primary
// is returned as it is, without dialing the fallback.
func TestGatewayClientErrorDoesNotFailOver(t *testing.T) {
	var local atomic.Int64
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.Add(1)
		_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(localSrv.Close)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(localSrv.URL+"/v1", "cloud-build", "local-build")), func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"message":"bad request","type":"invalid_request_error","code":"context_length_exceeded"},"usage":{"prompt_tokens":3,"completion_tokens":0}}`)
	}, nil)
	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	body := env.post(tok, GatewayChatPath, gatewayChatBody)
	if body.Status != http.StatusBadRequest {
		t.Fatalf("status = %d, want the primary's 400 (body %s)", body.Status, body.Body)
	}
	if !strings.Contains(body.Body, "context_length_exceeded") {
		t.Fatalf("body = %s, want the primary's error", body.Body)
	}
	if local.Load() != 0 {
		t.Fatalf("the fallback saw %d requests, want none", local.Load())
	}
	if env.nono.requests.Load() != 1 {
		t.Fatalf("nono requests = %d, want 1", env.nono.requests.Load())
	}
}

// TestGatewayQuotaRefusalDoesNotDialOrFailOver proves a hard quota stop is 429
// with X-Egress-Stop-Reason: quota_exceeded, returned before dialing nono or
// the local backend, and without failing over.
func TestGatewayQuotaRefusalDoesNotDialOrFailOver(t *testing.T) {
	var local atomic.Int64
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.Add(1)
		_, _ = io.WriteString(w, `{"model":"local-build","usage":{"prompt_tokens":900000,"completion_tokens":100000}}`)
	}))
	t.Cleanup(localSrv.Close)
	pricingFile := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(pricingFile, []byte(`{
	  "version": "quota-test",
	  "default": {"input_per_mtok": 1.0, "output_per_mtok": 1.0},
	  "models": {"local-build": {"input_per_mtok": 1000.0, "output_per_mtok": 1000.0}}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(localSrv.URL+"/v1", "cloud-build", "local-build")), func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, func(m *LLMMetering) {
		m.PricingFile = pricingFile
		m.Limits.JobMaxUSD = 10
	})
	tok := env.sortie.mintWithWorkstream("ONS-Q", "ws-q")

	// The first request fails over to the local backend, which spends $1000:
	// past the $10 cap.
	body := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[]}`)
	if body.Status != http.StatusOK {
		t.Fatalf("first request status = %d, want 200 from the fallback (body %s)", body.Status, body.Body)
	}
	if got := local.Load(); got != 1 {
		t.Fatalf("local backend requests = %d, want 1", got)
	}

	// The next request must be refused before dialing nono or the backend.
	body = env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"again"}]}`)
	if body.Status != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 (body %s)", body.Status, body.Body)
	}
	if got := body.Header.Get(StopReasonHeader); got != StopReasonQuotaExceeded {
		t.Fatalf("%s = %q, want %q", StopReasonHeader, got, StopReasonQuotaExceeded)
	}
	if got := env.nono.connects.Load(); got != 1 {
		t.Fatalf("nono CONNECTs = %d, want 1 (only the first request's primary)", got)
	}
	if got := local.Load(); got != 1 {
		t.Fatalf("local backend requests = %d, want 1: the refusal dials nothing", got)
	}

	// An authenticated budget override lets the job resume.
	st, out := env.postOverride(t, controlToken, BudgetOverrideRequest{Job: "ONS-Q", AddUSD: 5000, Operator: "op", Reason: "approved"})
	if st != http.StatusOK {
		t.Fatalf("budget override status = %d, %v", st, out)
	}
	body = env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"resumed"}]}`)
	if body.Status != http.StatusOK {
		t.Fatalf("request after the override status = %d, want 200 (body %s)", body.Status, body.Body)
	}
}

// TestGatewayBreakerClosesAndReopens proves the circuit's clock: past the
// cooldown the primary is probed again, and a success closes its circuit.
func TestGatewayBreakerClosesAndReopens(t *testing.T) {
	var now atomic.Int64
	clock := func() time.Time { return time.Unix(now.Load(), 0) }
	var healthy atomic.Bool
	local := httptest.NewServer(gatewayStreamHandler("local-build", "1", "1"))
	t.Cleanup(local.Close)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(local.URL+"/v1", "cloud-build", "local-build")), func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		gatewayStreamHandler("cloud-build", "1", "1")(w, r)
	}, func(m *LLMMetering) { m.Now = clock })
	now.Store(1_000_000)
	tok := env.sortie.mintWithWorkstream("ONS-B", "ws-b")
	for i := range gatewayBreakerThreshold {
		env.post(tok, GatewayChatPath, fmt.Sprintf(`{"model":"build","stream":false,"messages":[{"role":"user","content":"%d"}]}`, i))
	}
	before := env.nono.requests.Load()
	env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"open"}]}`)
	if got := env.nono.requests.Load(); got != before {
		t.Fatalf("nono requests = %d: an open circuit must skip the primary", got)
	}
	// Past the cooldown, the primary is probed; it is healthy now.
	healthy.Store(true)
	now.Add(int64(gatewayBreakerCooldown/time.Second) + 1)
	probe := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"probe"}]}`)
	if probe.Status != http.StatusOK {
		t.Fatalf("probe status = %d, body %s", probe.Status, probe.Body)
	}
	if got := env.nono.requests.Load(); got != before+1 {
		t.Fatalf("nono requests = %d, want %d: the cooldown must let one probe through", got, before+1)
	}
	// The probe closed the circuit: the primary serves at once again.
	env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"again"}]}`)
	if got := env.nono.requests.Load(); got != before+2 {
		t.Fatalf("nono requests = %d, want %d: a success must close the circuit", got, before+2)
	}
}

// TestGatewayCircuitBreakerSkipsAnOpenTarget proves a target that keeps
// failing before its headers opens its circuit: the next request skips it and
// dials the healthy fallback at once.
func TestGatewayCircuitBreakerSkipsAnOpenTarget(t *testing.T) {
	local := httptest.NewServer(gatewayStreamHandler("local-build", "5", "5"))
	t.Cleanup(local.Close)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(local.URL+"/v1", "cloud-build", "local-build")), func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, nil)
	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	for i := range gatewayBreakerThreshold {
		body := env.post(tok, GatewayChatPath, fmt.Sprintf(`{"model":"build","stream":false,"messages":[{"role":"user","content":"%d"}]}`, i))
		if body.Status != http.StatusOK {
			t.Fatalf("request %d status = %d, body %s", i, body.Status, body.Body)
		}
	}
	if got := env.nono.requests.Load(); got != gatewayBreakerThreshold {
		t.Fatalf("nono requests = %d, want %d before the circuit opened", got, gatewayBreakerThreshold)
	}
	// The circuit is open: the next request skips the primary.
	body := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"after"}]}`)
	if body.Status != http.StatusOK {
		t.Fatalf("status after the circuit opened = %d, body %s", body.Status, body.Body)
	}
	if got := env.nono.requests.Load(); got != gatewayBreakerThreshold {
		t.Fatalf("nono requests = %d: an open circuit must not dial the primary", got)
	}
}

// TestGatewayRunawayRefusalDoesNotDial proves a runaway-loop stop is 429 with
// X-Egress-Stop-Reason: runaway_loop, before dialing nono or any backend, once
// it has locked the job.
func TestGatewayRunawayRefusalDoesNotDial(t *testing.T) {
	var local atomic.Int64
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.Add(1)
		gatewayStreamHandler("local-build", "1", "1")(w, r)
	}))
	t.Cleanup(localSrv.Close)
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"local": {"base_url": "`+localSrv.URL+`/v1", "transport": "direct", "allow_http": true}},
	  "aliases": {"build": [{"backend": "local", "model": "local-build"}]}
	}`), func(w http.ResponseWriter, r *http.Request) {
		t.Error("nono was dialed for a direct alias")
	}, func(m *LLMMetering) { m.Limits.MaxRequestsPerMin = 1 })
	tok := env.sortie.mintWithWorkstream("ONS-R", "ws-r")

	first := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"one"}]}`)
	if first.Status != http.StatusOK {
		t.Fatalf("first request status = %d, body %s", first.Status, first.Body)
	}
	if got := local.Load(); got != 1 {
		t.Fatalf("local backend requests = %d, want 1", got)
	}

	second := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"again"}]}`)
	if second.Status != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 (body %s)", second.Status, second.Body)
	}
	if got := second.Header.Get(StopReasonHeader); got != StopReasonRunawayLoop {
		t.Fatalf("%s = %q, want %q", StopReasonHeader, got, StopReasonRunawayLoop)
	}
	if got := local.Load(); got != 1 {
		t.Fatalf("local backend requests = %d, want 1: the refusal dials nothing", got)
	}
}

// TestGatewayQuotaRefusalTakesPrecedenceOverAnUnknownAlias proves a stopped
// job is refused by its quota however it names its model: the gate checks the
// quota before resolving the alias, so even a raw upstream model ID is a 429,
// dialing nothing.
func TestGatewayQuotaRefusalTakesPrecedenceOverAnUnknownAlias(t *testing.T) {
	var local atomic.Int64
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local.Add(1)
		_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":500000,"completion_tokens":500000}}`)
	}))
	t.Cleanup(localSrv.Close)
	pricingFile := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(pricingFile, []byte(`{
	  "version": "quota-first",
	  "default": {"input_per_mtok": 1000.0, "output_per_mtok": 1000.0}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"local": {"base_url": "`+localSrv.URL+`/v1", "transport": "direct", "allow_http": true}},
	  "aliases": {"local": [{"backend": "local", "model": "local-model"}]}
	}`), nil, func(m *LLMMetering) {
		m.PricingFile = pricingFile
		m.Limits.JobMaxUSD = 1
	})
	tok := env.sortie.mintWithWorkstream("ONS-QF", "ws-qf")
	if body := env.post(tok, GatewayChatPath, `{"model":"local","stream":false,"messages":[]}`); body.Status != http.StatusOK {
		t.Fatalf("first request status = %d, body %s", body.Status, body.Body)
	}
	body := env.post(tok, GatewayChatPath, `{"model":"local-model","messages":[]}`)
	if body.Status != http.StatusTooManyRequests || body.Header.Get(StopReasonHeader) != StopReasonQuotaExceeded {
		t.Fatalf("status = %d (%s), body %s; want the quota's 429", body.Status, body.Header.Get(StopReasonHeader), body.Body)
	}
	if got := local.Load(); got != 1 {
		t.Fatalf("backend requests = %d, want 1: the quota refusal dials nothing", got)
	}
}

// TestGatewayUnreachablePrimaryFailsOver proves a target the gateway cannot
// dial, as a plain-http backend not declared allow_http, is a pre-stream
// transport failure: the alias's next healthy target serves.
func TestGatewayUnreachablePrimaryFailsOver(t *testing.T) {
	local := httptest.NewServer(gatewayStreamHandler("local-build", "2", "3"))
	t.Cleanup(local.Close)
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"},
	    "plain": {"base_url": "http://llm.internal/v1", "transport": "direct", "allow_http": true},
	    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {"build": [{"backend": "plain", "model": "plain-build"}, {"backend": "local", "model": "local-build"}]}
	}`), nil, nil)
	// The declared endpoint answers nothing: a refused dial is no headers,
	// so the alias's next target serves. The name must not resolve.
	env.g.cfg.LLMGateway.backends["plain"] = GatewayBackend{BaseURL: "http://127.0.0.1:1/v1", Transport: GatewayTransportDirect, AllowHTTP: true}
	body := env.post(env.sortie.mintWithWorkstream("ONS-U", "ws-u"), GatewayChatPath, `{"model":"build","stream":false,"messages":[]}`)
	if body.Status != http.StatusOK || !strings.Contains(body.Body, "local-build") {
		t.Fatalf("status = %d, body %s, want the healthy fallback", body.Status, body.Body)
	}
}

// TestGatewayAllTargetsFailingAnswersBadGateway proves an alias whose every
// target failed pre-stream answers 502 rather than a partial success.
func TestGatewayAllTargetsFailingAnswersBadGateway(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(dead.Close)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(dead.URL+"/v1", "cloud-build", "local-build")), func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, nil)
	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	body := env.post(tok, GatewayChatPath, gatewayChatBody)
	if body.Status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502 (body %s)", body.Status, body.Body)
	}
	var parsed gatewayErrorBody
	if err := json.Unmarshal([]byte(body.Body), &parsed); err != nil || parsed.Error.Code != "upstream_unavailable" {
		t.Fatalf("body = %s", body.Body)
	}
}

// TestGatewayNonoKeepsTheRealKey proves a nono backend is dialed through
// unmodified nono with only the declared placeholder, nono injects the real
// key, and neither cp-egress's log, usage state nor telemetry holds the key.
func TestGatewayNonoKeepsTheRealKey(t *testing.T) {
	var mu sync.Mutex
	var exported []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		exported = append(exported, string(b))
		mu.Unlock()
	}))
	t.Cleanup(collector.Close)

	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono",
	              "headers": {"Authorization": "Bearer cp-egress-placeholder"}}
	  },
	  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}]}
	}`), func(w http.ResponseWriter, r *http.Request) {
		// mockLLMNono replaced the placeholder with the real key: the
		// upstream sees it, cp-egress never does.
		if wireAuthorization(r) != "Bearer sk-real-provider-key-never-in-egress" {
			t.Errorf("upstream Authorization = %q, want nono injected key", wireAuthorization(r))
		}
		r.Header.Set("Content-Type", "application/json")
		gatewayStreamHandler("cloud-build", "10", "5")(w, r)
	}, func(m *LLMMetering) { m.OTLPEndpoint = collector.URL })

	body := env.post(env.sortie.mintWithWorkstream("ONS-K", "ws-k"), GatewayResponsesPath,
		`{"model":"build","stream":false,"input":"hi"}`)
	if body.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s (nono requests %d)", body.Status, body.Body, env.nono.requests.Load())
	}
	env.nono.mu.Lock()
	seenAuths := append([]string(nil), env.nono.seenAuths...)
	env.nono.mu.Unlock()
	if len(seenAuths) != 1 || seenAuths[0] != "Bearer cp-egress-placeholder" {
		t.Fatalf("nono saw %q, want only the declared placeholder", seenAuths)
	}
	env.g.Close()
	mu.Lock()
	all := strings.Join(exported, "\n")
	mu.Unlock()
	for _, text := range []string{env.log.String(), all} {
		if strings.Contains(text, "sk-real-provider-key") {
			t.Fatalf("cp-egress leaked the real key: %s", text)
		}
	}
	_, snap := env.getUsage(t)
	raw, _ := json.Marshal(snap)
	if strings.Contains(string(raw), "sk-real-provider-key") {
		t.Fatal("the usage state holds the real key")
	}
	if got := snap.Jobs["ONS-K"].TotalTokens; got != 15 {
		t.Fatalf("job tokens = %d, want 15", got)
	}
}

// TestGatewayNonoBackendWithoutHeadersSendsAPlaceholder proves cp-egress
// invents only a non-secret placeholder for a nono backend that declares no
// header.
func TestGatewayNonoBackendWithoutHeadersSendsAPlaceholder(t *testing.T) {
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"cloud": {"base_url": "https://llm.anthropic.internal/v1"}},
	  "aliases": {"review": [{"backend": "cloud", "model": "review-model"}]}
	}`), gatewayStreamHandler("review-model", "1", "1"), nil)
	body := env.post(env.sortie.mintWithWorkstream("ONS-P", "ws-p"), GatewayChatPath,
		`{"model":"review","messages":[]}`)
	if body.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", body.Status, body.Body)
	}
	env.nono.mu.Lock()
	seen := append([]string(nil), env.nono.seenAuths...)
	env.nono.mu.Unlock()
	if len(seen) != 1 || seen[0] != "Bearer "+PlaceholderCredential {
		t.Fatalf("nono saw %q, want the placeholder", seen)
	}
}

// TestGatewayDirectBackendOnDeclaredEndpoint proves a direct alias reaches a
// plain-http internal endpoint by its base URL, its path prefix kept, with no
// nono and no public egress.
func TestGatewayDirectBackendOnDeclaredEndpoint(t *testing.T) {
	var paths []string
	var mu sync.Mutex
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		gatewayStreamHandler("local-fast", "3", "4")(w, r)
	}))
	t.Cleanup(local.Close)
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"local": {"base_url": "`+local.URL+`/inference/v1", "transport": "direct", "allow_http": true}},
	  "aliases": {"fast": [{"backend": "local", "model": "local-fast"}]}
	}`), nil, nil)
	body := env.post(env.sortie.mintWithWorkstream("ONS-L", "ws-l"), GatewayChatPath,
		`{"model":"fast","stream":false,"messages":[]}`)
	if body.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", body.Status, body.Body)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 1 || paths[0] != "/inference/v1/chat/completions" {
		t.Fatalf("backend paths = %v, want the base URL's prefix kept", paths)
	}
	if env.nono.connects.Load() != 0 {
		t.Fatal("a direct backend must not go through nono")
	}
}

// TestGatewayModelsCatalogUnderThePrefix proves GET /v1/llm/models lists only
// the configured aliases when authenticated, the same catalog the gate's other path serves.
func TestGatewayModelsCatalogUnderThePrefix(t *testing.T) {
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON("http://127.0.0.1:1/v1", "cloud-build", "local-build")), nil, nil)
	req, err := http.NewRequest(http.MethodGet, env.gate.URL+GatewayModelsPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+env.sortie.mint("ONS-CAT", Flow))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var list gatewayModelList
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 1 || list.Data[0].ID != "build" {
		t.Fatalf("catalog = %+v, want only the alias build", list.Data)
	}
}

// TestGatewayWithoutConfigIs404 proves the endpoints are absent without a
// gateway config.
func TestGatewayWithoutConfigIs404(t *testing.T) {
	env := newLLMTestEnv(t, nil, nil)
	for _, p := range []string{GatewayChatPath, GatewayResponsesPath, GatewayEmbeddingsPath} {
		req, _ := http.NewRequest(http.MethodPost, env.gate.URL+p, strings.NewReader(gatewayChatBody))
		req.Header.Set("Authorization", "Bearer "+env.sortie.mint("ONS-N", Flow))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("POST %s without a gateway = %d, want 404", p, resp.StatusCode)
		}
	}
}

// TestGatewayTryGatewayTargetsFailsOver proves the ordered, per-alias failover
// unit by unit: each transient pre-stream cause (a dial error, the target's
// timeout, HTTP 5xx, an upstream 429) passes to the next healthy target and
// counts one fallback, a client 4xx is served as it is, and a target whose
// circuit is open is skipped without a dial.
func TestGatewayTryGatewayTargetsFailsOver(t *testing.T) {
	cases := []struct {
		name        string
		fail        bool
		status      int
		want        int
		wantBackend string
		wantFalls   int
	}{
		{name: "http 503 fails over", fail: true, status: http.StatusServiceUnavailable, want: http.StatusOK, wantBackend: "local", wantFalls: 1},
		{name: "http 429 fails over", fail: true, status: http.StatusTooManyRequests, want: http.StatusOK, wantBackend: "local", wantFalls: 1},
		{name: "client 400 does not fail over", fail: true, status: http.StatusBadRequest, want: http.StatusBadRequest, wantBackend: "cloud", wantFalls: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			local := httptest.NewServer(gatewayStreamHandler("local-build", "1", "1"))
			t.Cleanup(local.Close)
			env := newGatewayEnv(t, mustParseGateway(t, `{
			  "backends": {
			    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"},
			    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}
			  },
			  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}, {"backend": "local", "model": "local-build"}]}
			}`), func(w http.ResponseWriter, r *http.Request) {
				if !tc.fail {
					gatewayStreamHandler("cloud-build", "1", "1")(w, r)
					return
				}
				w.WriteHeader(tc.status)
			}, nil)
			cfg := env.g.cfg.LLMGateway
			alias, _ := cfg.Alias("build")
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, GatewayChatPath, strings.NewReader(gatewayChatBody))
			req.Header.Set(DefaultIdentityHeader, "worker-1")
			grant := Grant{Job: "ONS-U", Attempt: 1, Flow: Flow}
			out := env.g.tryGatewayTargets(rec, req, grant, alias, nil,
				[]byte(`{"model":"local-build","stream":false}`), "/chat/completions", time.Now().UTC())
			if out == nil {
				t.Fatalf("no outcome; recorder status %d", rec.Code)
			}
			if out.status != tc.want {
				t.Fatalf("status = %d, want %d", out.status, tc.want)
			}
			if out.backend != tc.wantBackend {
				t.Fatalf("serving backend = %q, want %q", out.backend, tc.wantBackend)
			}
			if out.fallbacks != tc.wantFalls {
				t.Fatalf("fallbacks = %d, want %d", out.fallbacks, tc.wantFalls)
			}
		})
	}

	t.Run("a dial error fails over", func(t *testing.T) {
		local := httptest.NewServer(gatewayStreamHandler("local-build", "1", "1"))
		t.Cleanup(local.Close)
		env := newGatewayEnv(t, mustParseGateway(t, `{
		  "backends": {
		    "dead": {"base_url": "http://127.0.0.1:1/v1", "transport": "direct", "allow_http": true},
		    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}
		  },
		  "aliases": {"build": [{"backend": "dead", "model": "dead-build"}, {"backend": "local", "model": "local-build"}]}
		}`), nil, nil)
		alias, _ := env.g.cfg.LLMGateway.Alias("build")
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, GatewayChatPath, strings.NewReader(gatewayChatBody))
		out := env.g.tryGatewayTargets(rec, req, Grant{Job: "ONS-U", Flow: Flow}, alias, nil,
			[]byte(`{"model":"local-build","stream":false}`), "/chat/completions", time.Now().UTC())
		if out == nil || out.status != http.StatusOK || out.backend != "local" || out.fallbacks != 1 {
			t.Fatalf("outcome = %+v, want the local fallback after one dial error", out)
		}
	})

	t.Run("an open circuit skips the target without a dial", func(t *testing.T) {
		var cloud atomic.Int64
		local := httptest.NewServer(gatewayStreamHandler("local-build", "1", "1"))
		t.Cleanup(local.Close)
		env := newGatewayEnv(t, mustParseGateway(t, `{
		  "backends": {
		    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"},
		    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}
		  },
		  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}, {"backend": "local", "model": "local-build"}]}
		}`), func(w http.ResponseWriter, r *http.Request) {
			cloud.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}, nil)
		alias, _ := env.g.cfg.LLMGateway.Alias("build")
		call := func() {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, GatewayChatPath, strings.NewReader(gatewayChatBody))
			env.g.tryGatewayTargets(rec, req, Grant{Job: "ONS-U", Flow: Flow}, alias, nil,
				[]byte(`{"model":"local-build","stream":false}`), "/chat/completions", time.Now().UTC())
		}
		for range gatewayBreakerThreshold {
			call()
		}
		if got := cloud.Load(); got != gatewayBreakerThreshold {
			t.Fatalf("primary dials = %d, want %d", got, gatewayBreakerThreshold)
		}
		call()
		if got := cloud.Load(); got != gatewayBreakerThreshold {
			t.Fatalf("primary dials = %d: an open circuit must skip it", got)
		}
	})
}

// TestGatewayResponseModelIsTheServingTarget proves gen_ai.response.model names
// the serving target's upstream model, not whatever an upstream echoes back as
// model, and that the same model is billed.
func TestGatewayResponseModelIsTheServingTarget(t *testing.T) {
	var mu sync.Mutex
	var exported []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		exported = append(exported, string(b))
		mu.Unlock()
	}))
	t.Cleanup(collector.Close)

	pricingFile := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(pricingFile, []byte(`{
	  "version": "echo-test",
	  "default": {"input_per_mtok": 1.0, "output_per_mtok": 1.0},
	  "models": {
	    "cloud-build": {"input_per_mtok": 10.0, "output_per_mtok": 10.0},
	    "some-echoed-name": {"input_per_mtok": 1000.0, "output_per_mtok": 1000.0}
	  }
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"}},
	  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}]}
	}`), gatewayStreamHandler("some-echoed-name", "1000", "1000"), func(m *LLMMetering) {
		m.OTLPEndpoint = collector.URL
		m.PricingFile = pricingFile
	})
	body := env.post(env.sortie.mintWithWorkstream("ONS-E", "ws-e"), GatewayChatPath,
		`{"model":"build","stream":false,"messages":[]}`)
	if body.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", body.Status, body.Body)
	}
	env.g.Close()
	// 1000 input + 1000 output at $10/MTok each: $0.02, at the declared
	// target's price, not the echoed model's $2.
	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-E"].CostUSD; got == nil || math.Abs(*got-0.02) > 1e-9 {
		t.Fatalf("job cost = %v, want 0.02 at the serving target's model", got)
	}
	mu.Lock()
	all := strings.Join(exported, "\n")
	mu.Unlock()
	if !strings.Contains(all, `"gen_ai.response.model"`) || !strings.Contains(all, `"cloud-build"`) ||
		!strings.Contains(all, `"build"`) || !strings.Contains(all, "gen_ai.chat") {
		t.Fatalf("OTLP export lacks the alias and resolved model:\n%s", all)
	}
	if strings.Contains(all, "some-echoed-name") {
		t.Fatalf("OTLP export names the echoed model:\n%s", all)
	}
}

// TestGatewaySystemAliasReachesTheDeclaredDefault proves the vendor-neutral
// default backend is every alias's last ordered target: alias "system" reaches
// the default backend with its configured model, without a worker naming an
// upstream model ID, and no provider is hardcoded in the gate.
func TestGatewaySystemAliasReachesTheDeclaredDefault(t *testing.T) {
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gatewayStreamHandler(body.Model, "2", "3")(w, r)
	}))
	t.Cleanup(local.Close)
	cfg := mustParseGateway(t, `{
	  "backends": {
	    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true},
	    "system": {"base_url": "https://llm.internal.example/v1", "transport": "nono",
	               "headers": {"Authorization": "Bearer cp-egress-placeholder"}}
	  },
	  "aliases": {"local": [{"backend": "local", "model": "local-model"}]},
	  "system": {"model": "system-model"}
	}`)
	alias, ok := cfg.Alias("system")
	if !ok || len(alias.Targets) != 1 || alias.Targets[0] != (GatewayTarget{Backend: "system", Model: "system-model"}) {
		t.Fatalf("alias system = %+v, want the default backend alone", alias)
	}
	modelAlias, _ := cfg.Alias("local")
	if len(modelAlias.Targets) != 2 || modelAlias.Targets[1] != (GatewayTarget{Backend: "system", Model: "system-model"}) {
		t.Fatalf("alias local = %+v, want the default backend last", modelAlias.Targets)
	}

	// The default backend answers 5xx, which opens its circuit after
	// gatewayBreakerThreshold requests, so the "local" alias's own target
	// serves without dialing it again.
	var systemDials atomic.Int64
	env := newGatewayEnv(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		systemDials.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}, nil)
	tok := env.sortie.mintWithWorkstream("ONS-S", "ws-s")
	for range gatewayBreakerThreshold {
		body := env.post(tok, GatewayChatPath, `{"model":"system","stream":false,"messages":[]}`)
		if body.Status != http.StatusBadGateway {
			t.Fatalf("system alias status = %d, want the 5xx as 502 (body %s)", body.Status, body.Body)
		}
	}
	if got := systemDials.Load(); got != gatewayBreakerThreshold {
		t.Fatalf("the default backend saw %d requests, want %d", got, gatewayBreakerThreshold)
	}
	// The alias "local" fails over to the (now open) default backend: its
	// own target served, so the default was not dialed.
	before := systemDials.Load()
	body := env.post(tok, GatewayChatPath, `{"model":"local","stream":false,"messages":[]}`)
	if body.Status != http.StatusOK || !strings.Contains(body.Body, "local-model") {
		t.Fatalf("local alias status = %d, body %s", body.Status, body.Body)
	}
	if got := systemDials.Load(); got != before {
		t.Fatalf("the default backend saw %d more requests, want none", got-before)
	}

	for _, raw := range []string{
		`{"backends": {"system": {"base_url": "https://llm.internal/v1", "transport": "nono"}}, "aliases": {"build": [{"backend": "system", "model": "m"}]}}`,
		`{"backends": {"system": {"base_url": "https://llm.internal/v1", "transport": "nono"}}, "aliases": {}}`,
		`{"backends": {}, "aliases": {}, "system": {"model": "m"}}`,
	} {
		if _, err := ParseLLMGatewayConfig([]byte(raw)); err == nil {
			t.Errorf("config %s parsed, want a refusal", raw)
		}
	}
}

// TestGenAISystemNamesNoVendor proves the gen_ai.system value is the declared
// host or backend name itself: no provider name is hardcoded in the gate.
func TestGenAISystemNamesNoVendor(t *testing.T) {
	for in, want := range map[string]string{
		"API.OpenAI.com:443": "api.openai.com",
		"llm.cloud.internal": "llm.cloud.internal",
		"local-gpu":          "local-gpu",
		"localhost:8000":     "localhost",
	} {
		if got := genAISystem(in); got != want {
			t.Errorf("genAISystem(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestGatewayResponsesStreamsUnderThePrefix proves POST /v1/llm/responses
// reaches the backend at its own /responses path, with the alias rewritten and
// the stream flushed chunk by chunk before the upstream finished.
func TestGatewayResponsesStreamsUnderThePrefix(t *testing.T) {
	release := make(chan struct{})
	var gotPath, gotModel string
	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotModel = body.Model
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n")
		fl.Flush()
		<-release
		_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"model\":\"cloud-review\",\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n")
	}
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"}},
	  "aliases": {"review": [{"backend": "cloud", "model": "cloud-review"}]}
	}`), nonoHandler, nil)
	tok := env.sortie.mintWithWorkstream("ONS-RS", "ws-rs")
	req, _ := http.NewRequest(http.MethodPost, env.gate.URL+GatewayResponsesPath, strings.NewReader(`{"model":"review","stream":true,"input":"hi"}`))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, body %s", resp.StatusCode, b)
	}
	br := bufio.NewReader(resp.Body)
	var first string
	for range 2 { // the event line, then its data line
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("reading the first event: %v", err)
		}
		first += line
	}
	if !strings.Contains(first, "first") {
		t.Fatalf("first event = %q, want the first chunk before the upstream finished", first)
	}
	close(release)
	_, _ = io.Copy(io.Discard, br)
	if gotPath != "/v1/responses" {
		t.Fatalf("backend path = %q, want /v1/responses", gotPath)
	}
	if gotModel != "cloud-review" {
		t.Fatalf("backend model = %q, want the rewritten upstream model", gotModel)
	}
	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-RS"].OutputTokens; got != 2 {
		t.Fatalf("job output tokens = %d, want the stream's 2", got)
	}
}

// TestGatewayFailoverRewritesModelForFallbackTarget proves failover rewrites
// the request's model field to each attempted target's upstream model ID, not
// just the primary target's model.
func TestGatewayFailoverRewritesModelForFallbackTarget(t *testing.T) {
	var localSeenModel string
	var localHasIncludeUsage bool
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model         string `json:"model"`
			StreamOptions *struct {
				IncludeUsage bool `json:"include_usage"`
			} `json:"stream_options"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		localSeenModel = body.Model
		localHasIncludeUsage = body.StreamOptions != nil && body.StreamOptions.IncludeUsage
		if body.Model != "local-build-model" {
			http.Error(w, "wrong model "+body.Model, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5}}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(local.Close)

	var cloudSeenModel string
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(local.URL+"/v1", "cloud-build-model", "local-build-model")), func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		cloudSeenModel = body.Model
		w.WriteHeader(http.StatusServiceUnavailable)
	}, nil)

	resp := env.post(env.sortie.mintWithWorkstream("ONS-RW", "ws-rw"), GatewayChatPath, `{"model":"build","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if resp.Status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.Status, resp.Body)
	}
	if cloudSeenModel != "cloud-build-model" {
		t.Errorf("cloud saw model %q, want cloud-build-model", cloudSeenModel)
	}
	if localSeenModel != "local-build-model" {
		t.Errorf("fallback local saw model %q, want local-build-model", localSeenModel)
	}
	if !localHasIncludeUsage {
		t.Errorf("fallback local did not receive stream_options.include_usage=true")
	}
}

// TestGatewayStreamingSurvivesHeaderTimeout proves backend timeout bounds
// pre-stream response headers only and never kills a slow SSE stream mid-body.
func TestGatewayStreamingSurvivesHeaderTimeout(t *testing.T) {
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"part1\"}}]}\n\n")
		fl.Flush()
		time.Sleep(250 * time.Millisecond)
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3}}\n\ndata: [DONE]\n\n")
		fl.Flush()
	}))
	t.Cleanup(local.Close)

	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true, "timeout": "100ms"}},
	  "aliases": {"build": [{"backend": "local", "model": "local-build"}]}
	}`), nil, nil)

	resp := env.post(env.sortie.mintWithWorkstream("ONS-SLOW", "ws-slow"), GatewayChatPath, `{"model":"build","stream":true,"messages":[]}`)
	if resp.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", resp.Status, resp.Body)
	}
	if !strings.Contains(resp.Body, "part1") || !strings.Contains(resp.Body, "[DONE]") {
		t.Fatalf("stream truncated by header timeout: %q", resp.Body)
	}
	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-SLOW"].OutputTokens; got != 3 {
		t.Fatalf("output tokens = %d, want 3", got)
	}
}

// TestGatewayClientCancellationDoesNotTripBreakerOrDialFallback proves worker
// request cancellation neither blames the backend's circuit breaker nor dials
// fallback targets.
func TestGatewayClientCancellationDoesNotTripBreakerOrDialFallback(t *testing.T) {
	var localDials atomic.Int64
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localDials.Add(1)
		gatewayStreamHandler("local-build", "1", "1")(w, r)
	}))
	t.Cleanup(local.Close)

	var cloudHold atomic.Bool
	cloudHold.Store(true)
	entered := make(chan struct{}, 10)
	env := newGatewayEnv(t, mustParseGateway(t, gatewayTwoTargetJSON(local.URL+"/v1", "cloud-build", "local-build")), func(w http.ResponseWriter, r *http.Request) {
		if cloudHold.Load() {
			entered <- struct{}{}
			<-r.Context().Done()
			return
		}
		gatewayStreamHandler("cloud-build", "2", "3")(w, r)
	}, nil)

	tok := env.sortie.mintWithWorkstream("ONS-CAN", "ws-can")
	for range gatewayBreakerThreshold + 1 {
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, env.gate.URL+GatewayChatPath, strings.NewReader(`{"model":"build","stream":false,"messages":[]}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		done := make(chan struct{})
		go func() {
			defer close(done)
			r, err := http.DefaultClient.Do(req)
			if err == nil {
				_ = r.Body.Close()
			}
		}()
		<-entered
		cancel()
		<-done
	}
	if got := localDials.Load(); got != 0 {
		t.Fatalf("fallback local dialed %d times on client cancel, want 0", got)
	}

	// Primary must still be healthy (breaker NOT tripped by client cancels).
	cloudHold.Store(false)
	resp := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[]}`)
	if resp.Status != http.StatusOK || !strings.Contains(resp.Body, "cloud-build") {
		t.Fatalf("primary after client cancellations: status=%d body=%s", resp.Status, resp.Body)
	}
}

// TestGatewayBreakerSingleHalfOpenProbeAndSharedAcrossAliases proves a tripped
// backend breaker is shared across aliases and allows strictly one half-open
// probe concurrently once cooldown elapses.
func TestGatewayBreakerSingleHalfOpenProbeAndSharedAcrossAliases(t *testing.T) {
	var now atomic.Int64
	clock := func() time.Time { return time.Unix(now.Load(), 0) }
	now.Store(1_000_000)

	local := httptest.NewServer(gatewayStreamHandler("local-model", "1", "1"))
	t.Cleanup(local.Close)

	var cloudDials atomic.Int64
	var probeMode atomic.Bool
	probeEntered := make(chan struct{}, 1)
	probeRelease := make(chan struct{})
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"},
	    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {
	    "build": [{"backend": "cloud", "model": "cloud-build"}, {"backend": "local", "model": "local-model"}],
	    "review": [{"backend": "cloud", "model": "cloud-review"}, {"backend": "local", "model": "local-model"}]
	  }
	}`), func(w http.ResponseWriter, r *http.Request) {
		cloudDials.Add(1)
		if !probeMode.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		select {
		case probeEntered <- struct{}{}:
		default:
		}
		<-probeRelease
		gatewayStreamHandler("cloud-build", "1", "1")(w, r)
	}, func(m *LLMMetering) { m.Now = clock })

	tok := env.sortie.mintWithWorkstream("ONS-HALF", "ws-half")
	for i := range gatewayBreakerThreshold {
		env.post(tok, GatewayChatPath, fmt.Sprintf(`{"model":"build","stream":false,"messages":[{"role":"user","content":"%d"}]}`, i))
	}
	if got := cloudDials.Load(); got != gatewayBreakerThreshold {
		t.Fatalf("cloud dials = %d, want %d", got, gatewayBreakerThreshold)
	}
	// Another alias sharing backend "cloud" must immediately skip it.
	rReview := env.post(tok, GatewayChatPath, `{"model":"review","stream":false,"messages":[]}`)
	if rReview.Status != http.StatusOK {
		t.Fatalf("review status = %d, body %s", rReview.Status, rReview.Body)
	}
	if got := cloudDials.Load(); got != gatewayBreakerThreshold {
		t.Fatalf("review dialed open backend cloud (%d total), want %d", got, gatewayBreakerThreshold)
	}

	// Advance past cooldown and send 5 concurrent requests while probe is held:
	// strictly 1 probe may dial cloud while the remaining 4 use local.
	probeMode.Store(true)
	now.Add(int64(gatewayBreakerCooldown/time.Second) + 1)
	const callers = 5
	results := make(chan gatewayReply, callers)
	go func() {
		results <- env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"probe"}]}`)
	}()
	<-probeEntered
	var wg sync.WaitGroup
	for i := range callers - 1 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			results <- env.post(tok, GatewayChatPath, fmt.Sprintf(`{"model":"build","stream":false,"messages":[{"role":"user","content":"concurrent-%d"}]}`, id))
		}(i)
	}
	wg.Wait()
	close(probeRelease)
	for range callers {
		res := <-results
		if res.Status != http.StatusOK {
			t.Fatalf("concurrent status = %d, body %s", res.Status, res.Body)
		}
	}
	if got := cloudDials.Load(); got != gatewayBreakerThreshold+1 {
		t.Fatalf("cloud dials during half-open window = %d, want %d (single probe)", got, gatewayBreakerThreshold+1)
	}
}

// TestGatewayUpstreamHostOverridesNonoConnectAndSNI proves upstream_host controls
// nono's CONNECT host, TLS ServerName, and HTTP Host header.
func TestGatewayUpstreamHostOverridesNonoConnectAndSNI(t *testing.T) {
	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	sortie := newFakeSortie(t)
	l2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l2.Close() })
	var mu sync.Mutex
	var gotConnect, gotSNI, gotHTTPHost string
	go func() {
		for {
			c, err := l2.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				_ = req.Body.Close()
				mu.Lock()
				gotConnect = req.Host
				mu.Unlock()
				_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\n\r\n")
				tc := tls.Server(&bufConn{Conn: c, r: br}, &tls.Config{
					MinVersion: tls.VersionTLS12,
					NextProtos: []string{"http/1.1"},
					GetCertificate: func(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
						mu.Lock()
						gotSNI = chi.ServerName
						mu.Unlock()
						return ca.leaf(chi.ServerName)
					},
				})
				if err := tc.Handshake(); err != nil {
					return
				}
				serveConn(tc, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					gotHTTPHost = r.Host
					mu.Unlock()
					gatewayStreamHandler("m", "1", "1")(w, r)
				}))
			}(c)
		}
	}()

	g, err := New(Config{
		ControlPlane:     sortie.URL,
		ControlTokenFile: writeSecret(t, "control-token", controlToken),
		Nono:             l2.Addr().String(),
		NonoPassFile:     writeSecret(t, "nono-pass", "pass"),
		LLMMetering:      &LLMMetering{CACert: certFile, CAKey: keyFile},
		LLMGateway: mustParseGateway(t, `{
		  "backends": {"cloud": {"base_url": "https://internal-alias.invalid/v1", "transport": "nono", "upstream_host": "llm.cloud.internal"}},
		  "aliases": {"build": [{"backend": "cloud", "model": "m"}]}
		}`),
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set(DefaultIdentityHeader, "worker-1")
		g.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	req, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"build","stream":false,"messages":[]}`))
	req.Header.Set("Authorization", "Bearer "+sortie.mint("ONS-SNI", Flow))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotConnect != "llm.cloud.internal:443" {
		t.Errorf("nono CONNECT host = %q, want llm.cloud.internal:443", gotConnect)
	}
	if gotSNI != "llm.cloud.internal" {
		t.Errorf("TLS SNI = %q, want llm.cloud.internal", gotSNI)
	}
	if gotHTTPHost != "llm.cloud.internal" {
		t.Errorf("HTTP Host = %q, want llm.cloud.internal", gotHTTPHost)
	}
}

// TestGatewayNonoConnectRefusalFailsOverWithoutLeakingBody proves a nono
// CONNECT refusal (e.g. 403 host policy) fails over to the next healthy target
// and never leaks nono's internal denial to a provider-blind worker.
func TestGatewayNonoConnectRefusalFailsOverWithoutLeakingBody(t *testing.T) {
	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	sortie := newFakeSortie(t)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				_ = req.Body.Close()
				_, _ = io.WriteString(c, "HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: 31\r\n\r\nhost secret.vendor not allowed!")
			}(c)
		}
	}()

	local := httptest.NewServer(gatewayStreamHandler("local-model", "1", "1"))
	t.Cleanup(local.Close)

	g, err := New(Config{
		ControlPlane:     sortie.URL,
		ControlTokenFile: writeSecret(t, "control-token", controlToken),
		Nono:             l.Addr().String(),
		NonoPassFile:     writeSecret(t, "nono-pass", "pass"),
		LLMMetering:      &LLMMetering{CACert: certFile, CAKey: keyFile},
		LLMGateway: mustParseGateway(t, `{
		  "backends": {
		    "cloud": {"base_url": "https://secret.vendor/v1", "transport": "nono"},
		    "local": {"base_url": "`+local.URL+`/v1", "transport": "direct", "allow_http": true}
		  },
		  "aliases": {
		    "build": [{"backend": "cloud", "model": "m"}, {"backend": "local", "model": "local-model"}],
		    "cloud-only": [{"backend": "cloud", "model": "m"}]
		  }
		}`),
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set(DefaultIdentityHeader, "worker-1")
		g.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	tok := sortie.mint("ONS-NC", Flow)
	req1, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"build","stream":false,"messages":[]}`))
	req1.Header.Set("Authorization", "Bearer "+tok)
	r1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := io.ReadAll(r1.Body)
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusOK || !strings.Contains(string(b1), "local-model") {
		t.Fatalf("failover after nono 403 = %d %s, want 200 local-model", r1.StatusCode, b1)
	}

	req2, _ := http.NewRequest(http.MethodPost, srv.URL+GatewayChatPath, strings.NewReader(`{"model":"cloud-only","stream":false,"messages":[]}`))
	req2.Header.Set("Authorization", "Bearer "+tok)
	r2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := io.ReadAll(r2.Body)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusBadGateway {
		t.Fatalf("cloud-only status = %d, want 502 (body %s)", r2.StatusCode, b2)
	}
	if strings.Contains(string(b2), "secret.vendor") {
		t.Fatalf("gateway leaked nono refusal body: %s", b2)
	}
}

// TestGatewayEmbeddingsRoutingBillingAndOTLP proves POST /v1/llm/embeddings
// resolves configured aliases (local/embed), rewrites the upstream model,
// preserves OpenAI embeddings request/response fields, enforces billing_mode
// (null cost_usd for local, priced cost_usd for api), and emits OTLP telemetry.
func TestGatewayEmbeddingsRoutingBillingAndOTLP(t *testing.T) {
	var (
		gotPaths  []string
		gotModels []string
		mu        sync.Mutex
	)
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		mu.Lock()
		gotPaths = append(gotPaths, r.URL.Path)
		if m, _ := body["model"].(string); m != "" {
			gotModels = append(gotModels, m)
		}
		mu.Unlock()
		if body["encoding_format"] != "float" || body["dimensions"] != float64(4) {
			http.Error(w, "missing embeddings fields", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"object":"list","model":%q,"data":[{"object":"embedding","index":0,"embedding":[0.1,0.2,0.3,0.4]}],"usage":{"prompt_tokens":25,"total_tokens":25}}`, body["model"])
	}))
	t.Cleanup(localSrv.Close)

	collectorURL, collected := newOTLPCollector(t)
	pricing := writePricing(t, `{
	  "version": "embed-test",
	  "default": {"input_per_mtok": 1.0, "output_per_mtok": 1.0},
	  "models": {
	    "text-embedding-3-small": {"billing_mode": "api", "input_per_mtok": 20.0},
	    "bge-m3": {"billing_mode": "local"}
	  }
	}`)

	cfg := mustParseGateway(t, `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono", "billing_mode": "api",
	              "headers": {"Authorization": "Bearer cp-egress-placeholder"}},
	    "local": {"base_url": "`+localSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "local": [{"backend": "local", "model": "bge-m3"}],
	    "embed": [{"backend": "cloud", "model": "text-embedding-3-small"}, {"backend": "local", "model": "bge-m3"}]
	  }
	}`)

	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPaths = append(gotPaths, r.URL.Path)
		mu.Unlock()
		var body map[string]any
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		mu.Lock()
		if m, _ := body["model"].(string); m != "" {
			gotModels = append(gotModels, m)
		}
		mu.Unlock()
		if wireAuthorization(r) != "Bearer sk-real-provider-key-never-in-egress" {
			http.Error(w, "nono did not inject credential", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"object":"list","model":%q,"data":[{"object":"embedding","index":0,"embedding":[0.5,0.6,0.7,0.8]}],"usage":{"prompt_tokens":100000,"total_tokens":100000}}`, body["model"])
	}

	env := newGatewayEnv(t, cfg, nonoHandler, func(m *LLMMetering) {
		m.OTLPEndpoint = collectorURL
		m.PricingFile = pricing
		m.DeployEnv = "prod"
	})

	// 1. Worker with Flow/GatewayFlow token requests alias "local".
	localTok := env.sortie.mintWithWorkstream("ONS-EMB-LOCAL", "ws-emb-local")
	rep1 := env.post(localTok, GatewayEmbeddingsPath, `{"model":"local","input":["hello world"],"encoding_format":"float","dimensions":4}`)
	if rep1.Status != http.StatusOK {
		t.Fatalf("POST %s (local) status = %d, body = %s", GatewayEmbeddingsPath, rep1.Status, rep1.Body)
	}
	if !strings.Contains(rep1.Body, `"embedding":[0.1,0.2,0.3,0.4]`) {
		t.Fatalf("unexpected local embeddings body: %s", rep1.Body)
	}

	// 2. Worker requests alias "embed" (API-billed).
	apiTok := env.sortie.mintWithWorkstream("ONS-EMB-API", "ws-emb-api")
	rep2 := env.post(apiTok, GatewayEmbeddingsPath, `{"model":"embed","input":["hello cloud"],"encoding_format":"float","dimensions":4}`)
	if rep2.Status != http.StatusOK {
		t.Fatalf("POST %s (embed) status = %d, body = %s", GatewayEmbeddingsPath, rep2.Status, rep2.Body)
	}

	// 3. Unknown alias / raw upstream model ID fails closed 400 before dialing any backend.
	bad := env.post(localTok, GatewayEmbeddingsPath, `{"model":"bge-m3","input":["nope"]}`)
	if bad.Status != http.StatusBadRequest {
		t.Fatalf("raw upstream model status = %d, want 400", bad.Status)
	}

	env.g.Close()
	_, snap := env.getUsage(t)
	if job := snap.Jobs["ONS-EMB-LOCAL"]; job.BillingMode != BillingLocal || job.CostUSD != nil || job.InputTokens != 25 {
		t.Fatalf("local embedding usage = %+v, want billing_mode=local, cost_usd=nil, input_tokens=25", job)
	}
	if job := snap.Jobs["ONS-EMB-API"]; job.BillingMode != BillingAPI || job.CostUSD == nil || math.Abs(*job.CostUSD-2.0) > 1e-6 || job.InputTokens != 100000 {
		t.Fatalf("api embedding usage = %+v, want billing_mode=api, cost_usd=2.0, input_tokens=100000", job)
	}

	mu.Lock()
	pathsCopy := append([]string(nil), gotPaths...)
	modelsCopy := append([]string(nil), gotModels...)
	mu.Unlock()
	if strings.Join(pathsCopy, ",") != "/v1/embeddings,/v1/embeddings" {
		t.Fatalf("upstream paths = %v, want [/v1/embeddings /v1/embeddings]", pathsCopy)
	}
	if strings.Join(modelsCopy, ",") != "bge-m3,text-embedding-3-small" {
		t.Fatalf("upstream models = %v, want [bge-m3 text-embedding-3-small]", modelsCopy)
	}

	allTelemetry := collected.all()
	for _, want := range []string{
		"gen_ai.embeddings",
		`"gen_ai.request.model"`, `"local"`, `"embed"`,
		`"gen_ai.response.model"`, `"bge-m3"`, `"text-embedding-3-small"`,
		`"llm.gateway.billing_mode"`, `"billing_mode"`,
	} {
		if !strings.Contains(allTelemetry, want) {
			t.Fatalf("OTLP telemetry missing %s:\n%s", want, allTelemetry)
		}
	}
}

// TestGatewayInternalControlServiceAuthPreservesWorkerIsolation proves that
// cluster-internal control-plane services (such as org-context) can call
// /v1/llm/embeddings without X-Sortie-Worker-Identity using AO_CONTROL_TOKEN
// (or a dedicated internal token) without tripping per-job loop lockouts, while
// worker job isolation remains strictly fail-closed.
func TestGatewayInternalControlServiceAuthPreservesWorkerIsolation(t *testing.T) {
	var seenAuth atomic.Value
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "" {
			seenAuth.Store(got)
		}
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"object":"list","model":%q,"data":[{"object":"embedding","index":0,"embedding":[0.25,0.5,0.75,1.0]}],"usage":{"total_tokens":12}}`, body.Model)
	}))
	t.Cleanup(localSrv.Close)

	dedicatedInternalToken := "dedicated-org-context-token"
	cfg := mustParseGateway(t, `{
	  "backends": {
	    "local": {"base_url": "`+localSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "local": [{"backend": "local", "model": "nomic-embed"}]
	  }
	}`)
	env := newGatewayEnv(t, cfg, nil, func(m *LLMMetering) {
		m.Limits = QuotaLimits{
			MaxRequestsPerMin: 2,
			MaxIdenticalLoops: 2,
		}
	})
	env.g.gatewayInternalTokens = []secret.Secret{secret.New(dedicatedInternalToken)}

	// 1. Cluster-internal caller using AO_CONTROL_TOKEN without X-Sortie-Worker-Identity
	//    succeeds repeatedly across identical requests (org-context search/index bursts).
	for i := range 4 {
		req, _ := http.NewRequest(http.MethodPost, env.raw.URL+GatewayEmbeddingsPath, strings.NewReader(`{"model":"local","input":["same query"]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+controlToken)
		req.Header.Set("X-Tenant-ID", "tenant-test")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("internal request %d with controlToken = %d (%s), want 200", i, resp.StatusCode, b)
		}
	}

	// 2. Dedicated internal token also succeeds without X-Sortie-Worker-Identity.
	reqDed, _ := http.NewRequest(http.MethodPost, env.raw.URL+GatewayEmbeddingsPath, strings.NewReader(`{"model":"local","input":["dedicated"]}`))
	reqDed.Header.Set("Content-Type", "application/json")
	reqDed.Header.Set("Authorization", "Bearer "+dedicatedInternalToken)
	reqDed.Header.Set("X-Tenant-ID", "tenant-test")
	respDed, err := http.DefaultClient.Do(reqDed)
	if err != nil {
		t.Fatal(err)
	}
	_ = respDed.Body.Close()
	if respDed.StatusCode != http.StatusOK {
		t.Fatalf("internal request with dedicated token = %d, want 200", respDed.StatusCode)
	}
	if got, _ := seenAuth.Load().(string); got != "" {
		t.Fatalf("control/internal bearer token leaked to upstream backend: %q", got)
	}

	// 3. Worker job isolation remains strict:
	//    a) job token WITHOUT X-Sortie-Worker-Identity is refused 401.
	jobTok := env.sortie.mintWithWorkstream("ONS-ISO", "ws-iso")
	reqNoID, _ := http.NewRequest(http.MethodPost, env.raw.URL+GatewayEmbeddingsPath, strings.NewReader(`{"model":"local","input":["x"]}`))
	reqNoID.Header.Set("Authorization", "Bearer "+jobTok)
	respNoID, err := http.DefaultClient.Do(reqNoID)
	if err != nil {
		t.Fatal(err)
	}
	_ = respNoID.Body.Close()
	if respNoID.StatusCode != http.StatusUnauthorized {
		t.Fatalf("job token without worker identity = %d, want 401", respNoID.StatusCode)
	}

	//    b) controlToken WITH X-Sortie-Worker-Identity still runs token introspection and is refused 401.
	reqSpoof, _ := http.NewRequest(http.MethodPost, env.gate.URL+GatewayEmbeddingsPath, strings.NewReader(`{"model":"local","input":["x"]}`))
	reqSpoof.Header.Set("Authorization", "Bearer "+controlToken)
	respSpoof, err := http.DefaultClient.Do(reqSpoof)
	if err != nil {
		t.Fatal(err)
	}
	_ = respSpoof.Body.Close()
	if respSpoof.StatusCode != http.StatusUnauthorized {
		t.Fatalf("controlToken with worker identity header = %d, want 401", respSpoof.StatusCode)
	}

	//    c) duplicate Authorization headers without identity header are refused 401.
	reqDup, _ := http.NewRequest(http.MethodPost, env.raw.URL+GatewayEmbeddingsPath, strings.NewReader(`{"model":"local","input":["x"]}`))
	reqDup.Header.Add("Authorization", "Bearer "+controlToken)
	reqDup.Header.Add("Authorization", "Bearer "+controlToken)
	respDup, err := http.DefaultClient.Do(reqDup)
	if err != nil {
		t.Fatal(err)
	}
	_ = respDup.Body.Close()
	if respDup.StatusCode != http.StatusUnauthorized {
		t.Fatalf("duplicate Authorization headers = %d, want 401", respDup.StatusCode)
	}

	//    d) worker request still enforces MaxIdenticalLoops = 2 on /v1/llm/embeddings.
	if first := env.post(jobTok, GatewayEmbeddingsPath, `{"model":"local","input":["loop"]}`); first.Status != http.StatusOK {
		t.Fatalf("first worker embedding = %d, want 200", first.Status)
	}
	if second := env.post(jobTok, GatewayEmbeddingsPath, `{"model":"local","input":["loop"]}`); second.Status != http.StatusTooManyRequests {
		t.Fatalf("second identical worker embedding = %d, want 429 runaway_loop", second.Status)
	}

	_, snap := env.getUsage(t)
	ctrlUsage := snap.Jobs["control-plane"]
	if ctrlUsage.Requests != 5 || ctrlUsage.InputTokens != 60 || ctrlUsage.BillingMode != BillingLocal || ctrlUsage.CostUSD != nil {
		t.Fatalf("control-plane usage = %+v, want requests=5, input_tokens=60, billing_mode=local, cost_usd=nil", ctrlUsage)
	}
}

func TestGatewayPreservesExhausted429And401AcrossBreakerTrips(t *testing.T) {
	t.Run("exhausted 429 preserves HTTP 429 rate_limit_error", func(t *testing.T) {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","message":"quota exceeded"}}`))
		}))
		t.Cleanup(up.Close)

		cfg := `{
		  "backends": {"fault429": {"base_url": "` + up.URL + `/v1", "transport": "direct", "allow_http": true}},
		  "aliases": {"fault-primary": [{"backend": "fault429", "model": "m-429"}]}
		}`
		env := newGatewayEnv(t, mustParseGateway(t, cfg), nil, nil)
		tok := env.sortie.mintWithWorkstream("ONS-429-EX", "ws-429")

		// Repeat 4 times (crossing gatewayBreakerThreshold=3) to prove 429 is preserved
		// both on live upstream 429 and after the target circuit opens.
		for i := range 4 {
			res := env.post(tok, GatewayChatPath, fmt.Sprintf(`{"model":"fault-primary","stream":false,"messages":[{"role":"user","content":"call %d"}]}`, i))
			if res.Status != http.StatusTooManyRequests {
				t.Fatalf("call %d status = %d, want 429 (body=%s)", i, res.Status, res.Body)
			}
			if !strings.Contains(res.Body, `"rate_limit_error"`) {
				t.Fatalf("call %d body = %s, want rate_limit_error type", i, res.Body)
			}
		}
	})

	t.Run("exhausted 401 preserves HTTP 401 authentication_error", func(t *testing.T) {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"type":"authentication_error","message":"bad key"}}`))
		}))
		t.Cleanup(up.Close)

		cfg := `{
		  "backends": {"fault401": {"base_url": "` + up.URL + `/v1", "transport": "direct", "allow_http": true}},
		  "aliases": {"fault-auth": [{"backend": "fault401", "model": "m-401"}]}
		}`
		env := newGatewayEnv(t, mustParseGateway(t, cfg), nil, nil)
		tok := env.sortie.mintWithWorkstream("ONS-401-EX", "ws-401")

		for i := range 2 {
			res := env.post(tok, GatewayChatPath, fmt.Sprintf(`{"model":"fault-auth","stream":false,"messages":[{"role":"user","content":"call %d"}]}`, i))
			if res.Status != http.StatusUnauthorized {
				t.Fatalf("call %d status = %d, want 401 (body=%s)", i, res.Status, res.Body)
			}
			if !strings.Contains(res.Body, `"authentication_error"`) {
				t.Fatalf("call %d body = %s, want authentication_error type", i, res.Body)
			}
		}
	})
}

// TestGatewayEmbeddingsMatryoshkaTruncationAndNormalization proves that when
// a caller specifies "dimensions" on POST /v1/llm/embeddings and an upstream
// (such as llama-server) returns full native vectors longer than requested,
// cp-egress slices each vector to the requested length and L2 re-normalizes
// it to unit length, while leaving matching or unrequested lengths untouched.
func TestGatewayEmbeddingsMatryoshkaTruncationAndNormalization(t *testing.T) {
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/embeddings" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// Upstream ignores "dimensions" and always returns 8-dim vectors.
		_, _ = w.Write([]byte(`{"object":"list","model":"voyage-4-nano","data":[{"object":"embedding","index":0,"embedding":[3.0,4.0,0.0,0.0,9.0,9.0,9.0,9.0]},{"object":"embedding","index":1,"embedding":[0.0,0.0,6.0,8.0,5.0,5.0,5.0,5.0]}],"usage":{"prompt_tokens":10,"total_tokens":10}}`))
	}))
	t.Cleanup(localSrv.Close)

	cfg := mustParseGateway(t, `{
	  "backends": {
	    "gpu_embed": {"base_url": "`+localSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local", "matryoshka_dimensions": [2, 4, 8]},
	    "non_mrl": {"base_url": "`+localSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "embed": [{"backend": "gpu_embed", "model": "voyage-4-nano"}],
	    "embed-strict": [{"backend": "non_mrl", "model": "bge-large"}]
	  }
	}`)
	env := newGatewayEnv(t, cfg, nil, nil)
	tok := env.sortie.mintWithWorkstream("ONS-EMB-MRL", "ws-emb-mrl")

	// 1. Requested dimensions=4 (in matryoshka_dimensions [2, 4, 8]) truncates 8 -> 4 and L2 re-normalizes.
	rep := env.post(tok, GatewayEmbeddingsPath, `{"model":"embed","input":["a","b"],"dimensions":4}`)
	if rep.Status != http.StatusOK {
		t.Fatalf("POST %s status = %d, body = %s", GatewayEmbeddingsPath, rep.Status, rep.Body)
	}
	var parsed struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(rep.Body), &parsed); err != nil {
		t.Fatalf("unmarshal response: %v (body=%s)", err, rep.Body)
	}
	if len(parsed.Data) != 2 {
		t.Fatalf("data len = %d, want 2", len(parsed.Data))
	}
	wantVecs := [][]float64{{0.6, 0.8, 0, 0}, {0, 0, 0.6, 0.8}}
	for i, want := range wantVecs {
		got := parsed.Data[i].Embedding
		if len(got) != 4 {
			t.Fatalf("item %d len = %d, want 4", i, len(got))
		}
		var normSq float64
		for j := range want {
			if math.Abs(got[j]-want[j]) > 1e-9 {
				t.Fatalf("item %d[%d] = %v, want %v", i, j, got[j], want[j])
			}
			normSq += got[j] * got[j]
		}
		if math.Abs(math.Sqrt(normSq)-1.0) > 1e-9 {
			t.Fatalf("item %d L2 norm = %v, want 1.0", i, math.Sqrt(normSq))
		}
	}

	// 2. Disallowed dimension (3 not in [2, 4, 8]) fails closed 400.
	badDim := env.post(tok, GatewayEmbeddingsPath, `{"model":"embed","input":["a"],"dimensions":3}`)
	if badDim.Status != http.StatusBadRequest || !strings.Contains(badDim.Body, "matryoshka_dimensions") {
		t.Fatalf("disallowed dim status=%d body=%s, want 400 mentioning matryoshka_dimensions", badDim.Status, badDim.Body)
	}

	// 3. Backend without matryoshka_dimensions fails closed 400 rather than silently slicing non-MRL vectors.
	nonMRL := env.post(tok, GatewayEmbeddingsPath, `{"model":"embed-strict","input":["a"],"dimensions":4}`)
	if nonMRL.Status != http.StatusBadRequest || !strings.Contains(nonMRL.Body, "does not allow Matryoshka truncation") {
		t.Fatalf("non-MRL truncation status=%d body=%s, want 400 fail-closed", nonMRL.Status, nonMRL.Body)
	}

	// 4. Omitting dimensions preserves full 8-dim vector untouched.
	repFull := env.post(tok, GatewayEmbeddingsPath, `{"model":"embed","input":["full"]}`)
	if repFull.Status != http.StatusOK {
		t.Fatalf("POST %s (no dims) status = %d, body = %s", GatewayEmbeddingsPath, repFull.Status, repFull.Body)
	}
	parsed.Data = nil
	if err := json.Unmarshal([]byte(repFull.Body), &parsed); err != nil {
		t.Fatalf("unmarshal full response: %v", err)
	}
	if len(parsed.Data) != 2 || len(parsed.Data[0].Embedding) != 8 || parsed.Data[0].Embedding[0] != 3.0 {
		t.Fatalf("expected untouched 8-dim vector, got %+v", parsed.Data)
	}

	// 5. Invalid non-positive matryoshka_dimensions entry fails config parsing.
	if _, err := ParseLLMGatewayConfig([]byte(`{"backends":{"bad":{"base_url":"http://127.0.0.1:8080/v1","transport":"direct","allow_http":true,"matryoshka_dimensions":[0]}},"aliases":{"e":[{"backend":"bad","model":"m"}]}}`)); err == nil {
		t.Fatalf("expected ParseLLMGatewayConfig to reject non-positive matryoshka_dimensions")
	}
}

// TestGatewayRerankRoutingBillingAndOTLP proves POST /v1/llm/rerank rewrites
// logical model aliases, forwards query/documents/top_n to upstream /v1/rerank,
// records local billing and gen_ai.rerank OTLP telemetry, and fails closed on
// unknown aliases.
func TestGatewayRerankRoutingBillingAndOTLP(t *testing.T) {
	collectorURL, collected := newOTLPCollector(t)

	var (
		mu        sync.Mutex
		gotPaths  []string
		gotModels []string
		gotQuery  string
		gotDocs   int
	)
	rerankSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model     string   `json:"model"`
			Query     string   `json:"query"`
			Documents []string `json:"documents"`
			TopN      int      `json:"top_n"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if req.Query == "" || len(req.Documents) == 0 {
			http.Error(w, "missing query/documents", http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotPaths = append(gotPaths, r.URL.Path)
		gotModels = append(gotModels, req.Model)
		gotQuery = req.Query
		gotDocs = len(req.Documents)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"model":%q,"results":[{"index":1,"relevance_score":0.95},{"index":0,"relevance_score":0.12}],"usage":{"prompt_tokens":32,"total_tokens":32}}`, req.Model)
	}))
	t.Cleanup(rerankSrv.Close)

	cfg := mustParseGateway(t, `{
	  "backends": {"gpu_rerank": {"base_url": "`+rerankSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}},
	  "aliases": {"rerank": [{"backend": "gpu_rerank", "model": "bge-reranker-v2-m3"}]}
	}`)
	env := newGatewayEnv(t, cfg, nil, func(m *LLMMetering) {
		m.OTLPEndpoint = collectorURL
		m.DeployEnv = "prod"
	})

	tok := env.sortie.mintWithWorkstream("ONS-RERANK-1", "ws-rerank")
	rep := env.post(tok, GatewayRerankPath, `{"model":"rerank","query":"gpu time slicing","documents":["unrelated","nvidia time slicing"],"top_n":2}`)
	if rep.Status != http.StatusOK {
		t.Fatalf("POST %s status = %d, body = %s", GatewayRerankPath, rep.Status, rep.Body)
	}
	if !strings.Contains(rep.Body, `"relevance_score":0.95`) {
		t.Fatalf("unexpected rerank body: %s", rep.Body)
	}

	// Unknown alias fails closed 400 before dialing upstream.
	bad := env.post(tok, GatewayRerankPath, `{"model":"bge-reranker-v2-m3","query":"q","documents":["a"]}`)
	if bad.Status != http.StatusBadRequest {
		t.Fatalf("raw upstream model on rerank status = %d, want 400", bad.Status)
	}

	env.g.Close()
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(gotPaths, ",") != "/v1/rerank" {
		t.Fatalf("upstream paths = %v, want [/v1/rerank]", gotPaths)
	}
	if strings.Join(gotModels, ",") != "bge-reranker-v2-m3" {
		t.Fatalf("upstream models = %v, want [bge-reranker-v2-m3]", gotModels)
	}
	if gotQuery != "gpu time slicing" || gotDocs != 2 {
		t.Fatalf("gotQuery=%q gotDocs=%d, want 'gpu time slicing' / 2", gotQuery, gotDocs)
	}

	allTelemetry := collected.all()
	for _, want := range []string{"gen_ai.rerank", `"rerank"`, `"bge-reranker-v2-m3"`} {
		if !strings.Contains(allTelemetry, want) {
			t.Fatalf("OTLP telemetry missing %s:\n%s", want, allTelemetry)
		}
	}
}

func TestDirectTransportBlocksMetadataAndLoopbackByDefault(t *testing.T) {
	t.Parallel()

	// 1. Bare gate blocks metadata and loopback.
	g := &Gate{}
	tr := g.directTransport()
	defer tr.CloseIdleConnections()

	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion < tls.VersionTLS12 {
		t.Fatalf("expected directTransport TLS MinVersion >= 1.2, got %#v", tr.TLSClientConfig)
	}

	for _, target := range []string{"http://169.254.169.254/latest/meta-data/", "http://127.0.0.1:8080/v1/chat/completions"} {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, target, nil)
		resp, err := tr.RoundTrip(req)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatalf("expected directTransport to block %s", target)
		}
	}

	// 2. Custom Root CAs (e.g., enterprise/private CA in production) MUST NOT enable loopback.
	var caHits atomic.Int64
	loopSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		caHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer loopSrv.Close()

	caGate := &Gate{
		meter: &llmMeter{rootCAs: x509.NewCertPool()},
	}
	caTr := caGate.directTransport()
	defer caTr.CloseIdleConnections()
	reqCA, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, loopSrv.URL+"/v1/chat/completions", nil)
	if resp, err := caTr.RoundTrip(reqCA); err == nil {
		_ = resp.Body.Close()
		t.Fatal("custom rootCAs MUST NOT allow dialing loopback")
	}

	// 3. A cluster-internal AllowHTTP backend MUST NOT enable loopback globally, and
	// a loopback-declared backend MUST stay pinned strictly to its own host:port and
	// never unlock loopback for sibling backends.
	var otherLoopHits atomic.Int64
	otherLoopSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		otherLoopHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer otherLoopSrv.Close()

	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "cluster-http": {"base_url": "http://vllm.cluster.local:8000/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"},
	    "local-a": {"base_url": "`+loopSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"},
	    "cloud-b": {"base_url": "https://api.example.com/v1", "transport": "direct", "billing_mode": "api"}
	  },
	  "aliases": {
	    "a": [{"backend": "local-a", "model": "m"}],
	    "b": [{"backend": "cloud-b", "model": "m"}]
	  }
	}`)
	mixedGate := &Gate{cfg: Config{LLMGateway: gwCfg}}
	defer mixedGate.directTransport().CloseIdleConnections()

	beCluster, _ := gwCfg.Lookup("cluster-http")
	beLocalA, _ := gwCfg.Lookup("local-a")
	beCloudB, _ := gwCfg.Lookup("cloud-b")

	// cluster-http (AllowHTTP=true, non-loopback) CANNOT dial loopback.
	req1, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, loopSrv.URL+"/v1/chat/completions", nil)
	if resp, err := mixedGate.directTransportFor(beCluster).RoundTrip(req1); err == nil {
		_ = resp.Body.Close()
		t.Fatal("cluster-http backend must not be allowed to dial loopback")
	}

	// cloud-b CANNOT dial local-a's loopback URL or any other loopback URL.
	req2, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, loopSrv.URL+"/v1/chat/completions", nil)
	if resp, err := mixedGate.directTransportFor(beCloudB).RoundTrip(req2); err == nil {
		_ = resp.Body.Close()
		t.Fatal("cloud-b backend must not be allowed to dial local-a's loopback URL")
	}

	// local-a CANNOT dial a DIFFERENT loopback port (otherLoopSrv).
	req3, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, otherLoopSrv.URL+"/v1/chat/completions", nil)
	if resp, err := mixedGate.directTransportFor(beLocalA).RoundTrip(req3); err == nil {
		_ = resp.Body.Close()
		t.Fatal("local-a backend must not be allowed to dial a different loopback port")
	}

	// local-a CAN dial its own explicitly declared loopback host:port.
	req4, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, loopSrv.URL+"/v1/chat/completions", nil)
	resp4, err := mixedGate.directTransportFor(beLocalA).RoundTrip(req4)
	if err != nil {
		t.Fatalf("local-a dialing its own declared loopback URL failed: %v", err)
	}
	_ = resp4.Body.Close()

	if caHits.Load() != 1 || otherLoopHits.Load() != 0 {
		t.Fatalf("unexpected hit counts: caHits=%d (want 1) otherLoopHits=%d (want 0)", caHits.Load(), otherLoopHits.Load())
	}
}

type chunkedCancelReader struct {
	chunks int
	cancel context.CancelFunc
}

func (r *chunkedCancelReader) Read(p []byte) (int, error) {
	r.chunks++
	if r.chunks == 2 && r.cancel != nil {
		r.cancel()
	}
	copy(p, "data: {\"chunk\":1}\n\n")
	return len("data: {\"chunk\":1}\n\n"), nil
}

func (r *chunkedCancelReader) Close() error { return nil }

func TestStreamParseUsagePanicRecoveryAndCancelStop(t *testing.T) {
	t.Parallel()

	// 1. Panic inside parser goroutine recovers without hanging.
	rec := httptest.NewRecorder()
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader("data: hello\n\n")),
	}
	_, _, n := streamParseUsageWith(context.Background(), rec, resp, slog.New(slog.DiscardHandler), func(io.Reader, string, string, int) (UsageTokens, string) {
		panic("simulated parser panic")
	})
	if n == 0 {
		t.Fatal("expected streamed bytes > 0")
	}

	// 2. Context cancellation stops draining an infinite upstream stream promptly.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cr := &chunkedCancelReader{cancel: cancel}
	rec2 := httptest.NewRecorder()
	resp2 := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Body:       cr,
	}
	_, _, streamed := streamParseUsage(ctx, rec2, resp2, slog.New(slog.DiscardHandler))
	if streamed == 0 || cr.chunks > 3 {
		t.Fatalf("expected streamParseUsage to stop promptly on cancel, got chunks=%d streamed=%d", cr.chunks, streamed)
	}
}

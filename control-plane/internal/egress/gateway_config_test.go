package egress

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// gatewayTestJSON is a valid declarative gateway config: named backends of both
// transports and the logical aliases the story names.
const gatewayTestJSON = `{
  "backends": {
    "cloud": {
      "base_url": "https://llm.cloud.internal/v1",
      "transport": "nono",
      "upstream_host": "llm.cloud.internal"
    },
    "local": {
      "base_url": "http://127.0.0.1:8000/v1",
      "transport": "direct",
      "allow_http": true
    }
  },
  "aliases": {
    "build": [
      {"backend": "cloud", "model": "upstream-build-model"},
      {"backend": "local", "model": "local-build-model"}
    ],
    "review": [
      {"backend": "cloud", "model": "upstream-review-model"}
    ],
    "fast": [
      {"backend": "local", "model": "local-fast-model"}
    ],
    "local": [
      {"backend": "local", "model": "local-model"}
    ]
  }
}`

func mustParseGateway(t *testing.T, raw string) *LLMGatewayConfig {
	t.Helper()
	cfg, err := ParseLLMGatewayConfig([]byte(raw))
	if err != nil {
		t.Fatalf("ParseLLMGatewayConfig: %v", err)
	}
	return cfg
}

func TestGatewayConfigLoadsValidConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gateway.json")
	if err := os.WriteFile(path, []byte(gatewayTestJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadLLMGatewayConfig(path)
	if err != nil {
		t.Fatalf("LoadLLMGatewayConfig: %v", err)
	}

	cloud, ok := cfg.Lookup("cloud")
	if !ok {
		t.Fatal("backend cloud is not defined")
	}
	if cloud.BaseURL != "https://llm.cloud.internal/v1" || cloud.Transport != GatewayTransportNono || cloud.UpstreamHost != "llm.cloud.internal" {
		t.Errorf("backend cloud = %+v", cloud)
	}
	local, ok := cfg.Lookup("local")
	if !ok {
		t.Fatal("backend local is not defined")
	}
	if local.BaseURL != "http://127.0.0.1:8000/v1" || local.Transport != GatewayTransportDirect || local.UpstreamHost != "" {
		t.Errorf("backend local = %+v", local)
	}

	build, ok := cfg.Alias("build")
	if !ok {
		t.Fatal("alias build is not defined")
	}
	want := []GatewayTarget{{Backend: "cloud", Model: "upstream-build-model"}, {Backend: "local", Model: "local-build-model"}}
	if len(build.Targets) != len(want) || build.Targets[0] != want[0] || build.Targets[1] != want[1] {
		t.Errorf("alias build targets = %+v, want %+v", build.Targets, want)
	}

	names := []string{}
	for _, a := range cfg.Aliases() {
		names = append(names, a.Name)
	}
	if got := strings.Join(names, ","); got != "build,fast,local,review" {
		t.Errorf("aliases = %s, want build,fast,local,review (sorted)", got)
	}
}

// TestGatewayConfigBackendHeadersTimeoutAndHTTP proves a backend may declare
// the non-secret placeholder headers it sets, its own pre-stream timeout, and
// that a direct internal endpoint may be plain http.
func TestGatewayConfigBackendHeadersTimeoutAndHTTP(t *testing.T) {
	cfg := mustParseGateway(t, `{
	  "backends": {
	    "cloud": {
	      "base_url": "https://llm.cloud.internal/v1",
	      "headers": {"x-provider-key": "cp-egress-placeholder", "X-Tenant": "ortus"},
	      "timeout": "2.5s"
	    },
	    "local-gpu": {"base_url": "http://local-gpu:8080/v1", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {"build": [{"backend": "cloud", "model": "m"}, {"backend": "local-gpu", "model": "n"}]}
	}`)
	cloud, ok := cfg.Lookup("cloud")
	if !ok {
		t.Fatal("backend cloud is not defined")
	}
	if cloud.Headers["X-Provider-Key"] != "cp-egress-placeholder" || cloud.Headers["X-Tenant"] != "ortus" {
		t.Errorf("cloud headers = %+v, want canonical names kept", cloud.Headers)
	}
	if cloud.Timeout != 2500*time.Millisecond {
		t.Errorf("cloud timeout = %v, want 2.5s", cloud.Timeout)
	}
	if cloud.AllowHTTP {
		t.Error("a https backend took allow_http")
	}
	localGPU, ok := cfg.Lookup("local-gpu")
	if !ok || !localGPU.AllowHTTP || localGPU.Transport != GatewayTransportDirect {
		t.Errorf("backend local-gpu = %+v, want a direct plain-http internal endpoint", localGPU)
	}
}

func TestGatewayConfigDefaultTransportIsNono(t *testing.T) {
	cfg := mustParseGateway(t, `{
	  "backends": {"b": {"base_url": "https://b.example/"}},
	  "aliases": {"a": [{"backend": "b", "model": "m"}]}
	}`)
	b, ok := cfg.Lookup("b")
	if !ok || b.Transport != GatewayTransportNono {
		t.Fatalf("backend b = %+v, want transport nono", b)
	}
	if b.BaseURL != "https://b.example" {
		t.Errorf("base_url = %q, want trailing slash trimmed", b.BaseURL)
	}
}

func TestGatewayConfigEmptyPathLoadsNothing(t *testing.T) {
	cfg, err := LoadLLMGatewayConfig("")
	if err != nil || cfg != nil {
		t.Fatalf("LoadLLMGatewayConfig(\"\") = %v, %v; want nil, nil", cfg, err)
	}
}

func TestGatewayConfigRejectsInvalid(t *testing.T) {
	valid := func(backends, aliases string) string {
		return `{"backends": {` + backends + `}, "aliases": {` + aliases + `}}`
	}
	const okBackend = `"b": {"base_url": "https://b.example/v1", "transport": "nono"}`
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "unknown transport",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "transport": "smtp"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `unknown transport "smtp"`,
		},
		{
			name: "plain http without allow_http",
			raw:  valid(`"b": {"base_url": "http://b.example/v1", "transport": "direct"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `set allow_http`,
		},
		{
			name: "plain http for a nono backend",
			raw:  valid(`"b": {"base_url": "http://b.example/v1", "transport": "nono", "allow_http": true}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `an external backend must be https`,
		},
		{
			name: "malformed timeout",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "timeout": "soon"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `is not a duration`,
		},
		{
			name: "header with a line break",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "headers": {"Authorization": "Bearer x\r\nX-Evil: 1"}}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `carries a line break`,
		},
		{
			name: "the gate's own proxy credential as a header",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "headers": {"Proxy-Authorization": "Basic x"}}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `proxy credential`,
		},
		{
			name: "reserved Host header",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "headers": {"Host": "evil.example"}}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `reserved proxy credential or framing header`,
		},
		{
			name: "invalid header name",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "headers": {"X Bad": "1"}}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `is not a valid HTTP header name`,
		},
		{
			name: "upstream_host with CRLF",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "upstream_host": "api.example.com\r\nX-Evil: 1"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `is not a host or host:port`,
		},
		{
			name: "upstream_host with invalid port",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "upstream_host": "api.example.com:99999"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `is not a host or host:port`,
		},
		{
			name: "empty alias list with system backend",
			raw:  `{"backends": {"system": {"base_url": "https://b.example/v1"}}, "aliases": {"a": []}, "system": {"model": "m"}}`,
			want: `alias "a" has no targets`,
		},
		{
			name: "empty alias list",
			raw:  valid(okBackend, `"a": []`),
			want: `alias "a" has no targets`,
		},
		{
			name: "empty backend list",
			raw:  valid("", `"a": [{"backend": "b", "model": "m"}]`),
			want: `references undefined backend "b"`,
		},
		{
			name: "duplicate alias names",
			raw:  valid(okBackend, `"a": [{"backend": "b", "model": "m"}], "a": [{"backend": "b", "model": "n"}]`),
			want: `duplicate key "a"`,
		},
		{
			name: "duplicate backend names",
			raw:  valid(okBackend+`, "b": {"base_url": "https://c.example", "transport": "direct"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `duplicate key "b"`,
		},
		{
			name: "invalid alias name",
			raw:  valid(okBackend, `"Build Model": [{"backend": "b", "model": "m"}]`),
			want: `alias name "Build Model" is not`,
		},
		{
			name: "invalid backend name",
			raw:  valid(`"https://b.example": {"base_url": "https://b.example", "transport": "nono"}`, `"a": [{"backend": "https://b.example", "model": "m"}]`),
			want: `backend name "https://b.example" is not`,
		},
		{
			name: "malformed base URL",
			raw:  valid(`"b": {"base_url": "://nope", "transport": "nono"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `base_url "://nope" is malformed`,
		},
		{
			name: "base URL without scheme",
			raw:  valid(`"b": {"base_url": "llm.example/v1", "transport": "nono"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `is not an http(s) URL`,
		},
		{
			name: "base URL with user information",
			raw:  valid(`"b": {"base_url": "https://user:secret@b.example/v1"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `without user information`,
		},
		{
			name: "insufficient base URL",
			raw:  valid(`"b": {"base_url": "https://"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `is not an http(s) URL`,
		},
		{
			name: "target names undefined backend",
			raw:  valid(okBackend, `"a": [{"backend": "missing", "model": "m"}]`),
			want: `alias "a" target 1 references undefined backend "missing"`,
		},
		{
			name: "target names no backend",
			raw:  valid(okBackend, `"a": [{"model": "m"}]`),
			want: `alias "a" target 1 names no backend`,
		},
		{
			name: "target names no model",
			raw:  valid(okBackend, `"a": [{"backend": "b"}]`),
			want: `alias "a" target 1 names no model`,
		},
		{
			name: "unknown field",
			raw:  valid(`"b": {"base_url": "https://b.example/v1", "api_key": "sk-secret"}`, `"a": [{"backend": "b", "model": "m"}]`),
			want: `unknown field "api_key"`,
		},
		{
			name: "not JSON",
			raw:  `not json`,
			want: `not the JSON object it wants`,
		},
		{
			name: "trailing data",
			raw:  valid(okBackend, `"a": [{"backend": "b", "model": "m"}]`) + ` {}`,
			want: `want one JSON object`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseLLMGatewayConfig([]byte(tc.raw))
			if err == nil {
				t.Fatalf("ParseLLMGatewayConfig accepted invalid config")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to contain %q", err, tc.want)
			}
			if !strings.HasPrefix(err.Error(), "llm gateway config:") {
				t.Errorf("error %q does not name the llm gateway config", err)
			}
		})
	}
}

func TestGatewayConfigRejectsDuplicateNames(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{
			name: "alias",
			raw: `{
			  "backends": {"b": {"base_url": "https://b.example"}},
			  "aliases": {"a": [{"backend": "b", "model": "m"}], "a": [{"backend": "b", "model": "m"}]}
			}`,
		},
		{
			name: "backend",
			raw: `{
			  "backends": {
			    "b": {"base_url": "https://b.example"},
			    "b": {"base_url": "https://c.example"}
			  },
			  "aliases": {"a": [{"backend": "b", "model": "m"}]}
			}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseLLMGatewayConfig([]byte(tc.raw))
			if err == nil || !strings.Contains(err.Error(), `duplicate key "`+tc.name[:1]+`"`) {
				t.Fatalf("ParseLLMGatewayConfig = %v, want a duplicate key %q error", err, tc.name[:1])
			}
		})
	}
}

func TestGatewayConfigMissingFile(t *testing.T) {
	if _, err := LoadLLMGatewayConfig(filepath.Join(t.TempDir(), "absent.json")); err == nil {
		t.Fatal("LoadLLMGatewayConfig accepted a missing file")
	}
}

func TestGatewayConfigResolveFailsClosed(t *testing.T) {
	cfg := mustParseGateway(t, gatewayTestJSON)
	alias, target, err := cfg.Resolve("build")
	if err != nil {
		t.Fatalf("Resolve(build): %v", err)
	}
	if alias.Name != "build" || target.Backend != "cloud" || target.Model != "upstream-build-model" {
		t.Fatalf("Resolve(build) = %q %+v, want build's first target", alias.Name, target)
	}
	for _, raw := range []string{"upstream-build-model", "local-model", "undeclared", "", "Build", "gpt-4o"} {
		_, _, err := cfg.Resolve(raw)
		if err == nil {
			t.Fatalf("Resolve(%q) accepted an undeclared model", raw)
		}
		ge, ok := err.(*GatewayError)
		if !ok || ge.Status != http.StatusBadRequest || ge.Code != "model_not_found" {
			t.Fatalf("Resolve(%q) error = %#v, want a 400 model_not_found GatewayError", raw, err)
		}
	}
}

// newGatewayTestGate builds a gate with the declarative gateway configured and
// no other optional subsystem.
func newGatewayTestGate(t *testing.T, raw string) (*Gate, *fakeSortie, *syncBuffer) {
	t.Helper()
	sortie := newFakeSortie(t)
	cfg := mustParseGateway(t, raw)
	certFile, keyFile := writeTestCAPEM(t, newTestCA(t))
	logBuf := &syncBuffer{}
	g, err := New(Config{
		ControlPlane:     sortie.URL,
		ControlTokenFile: writeSecret(t, "control-token", controlToken),
		Nono:             "nono:7690",
		NonoPassFile:     writeSecret(t, "nono-pass", "pass"),
		LLMMetering:      &LLMMetering{CACert: certFile, CAKey: keyFile},
		LLMGateway:       cfg,
	}, slog.New(slog.NewTextHandler(logBuf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return g, sortie, logBuf
}

func TestGatewayModelsEndpointDeterministic(t *testing.T) {
	g, sortie, _ := newGatewayTestGate(t, gatewayTestJSON)
	tok := sortie.mint("ONS-MODELS", Flow)

	want := `{"object":"list","data":[` +
		`{"id":"build","object":"model","owned_by":"control-plane"},` +
		`{"id":"fast","object":"model","owned_by":"control-plane"},` +
		`{"id":"local","object":"model","owned_by":"control-plane"},` +
		`{"id":"review","object":"model","owned_by":"control-plane"}` +
		`]}` + "\n"
	for range 3 {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, GatewayPath, nil)
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+tok)
		g.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, body %s", GatewayPath, rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q", ct)
		}
		if got := rec.Body.String(); got != want {
			t.Fatalf("GET %s body =\n%s\nwant\n%s", GatewayPath, got, want)
		}
		for _, leak := range []string{"llm.cloud.internal", "127.0.0.1", "upstream-build-model", "local-model", "cloud"} {
			if strings.Contains(rec.Body.String(), leak) {
				t.Errorf("GET %s exposes %q", GatewayPath, leak)
			}
		}
	}
}

func TestGatewayModelsEndpointWhenUnconfigured(t *testing.T) {
	g, sortie, _ := newGatewayTestGate(t, `{"backends": {}, "aliases": {}}`)
	tok := sortie.mint("ONS-EMPTY", Flow)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, GatewayPath, nil)
	req.Header.Set(DefaultIdentityHeader, "worker-1")
	req.Header.Set("Authorization", "Bearer "+tok)
	g.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got, want := rec.Body.String(), `{"object":"list","data":[]}`+"\n"; got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}

	// Without the gateway at all, the endpoint is not there.
	plain := newLLMTestEnv(t, nil, nil)
	resp, err := http.Get(plain.gate.URL + GatewayPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET %s without the gateway = %d, want 404", GatewayPath, resp.StatusCode)
	}
}

func TestGatewayModelsEndpointRejectsPost(t *testing.T) {
	g, sortie, _ := newGatewayTestGate(t, gatewayTestJSON)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, GatewayPath, strings.NewReader(`{}`))
	req.Header.Set(DefaultIdentityHeader, "worker-1")
	req.Header.Set("Authorization", "Bearer "+sortie.mint("ONS-POST", Flow))
	g.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST %s = %d, want 405", GatewayPath, rec.Code)
	}
}

func TestGatewayResolutionRejectsUnknownAlias(t *testing.T) {
	g, _, logBuf := newGatewayTestGate(t, gatewayTestJSON)
	for _, model := range []string{"upstream-build-model", "local-build-model", "gpt-4o", "unconfigured", ""} {
		rec := httptest.NewRecorder()
		g.gatewayRefusal(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), model)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("model %q: status = %d, want 400", model, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("model %q: Content-Type = %q, want application/json", model, ct)
		}
		var body struct {
			Error struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("model %q: body %q is not JSON: %v", model, rec.Body.String(), err)
		}
		if body.Error.Type != "invalid_request_error" || body.Error.Code != "model_not_found" || body.Error.Message == "" {
			t.Errorf("model %q: error body = %+v", model, body.Error)
		}
	}
	if !strings.Contains(logBuf.String(), "egress gateway refused") {
		t.Errorf("expected a refusal log, got:\n%s", logBuf.String())
	}
}

func TestGatewayResolutionAcceptsDeclaredAlias(t *testing.T) {
	g, _, _ := newGatewayTestGate(t, gatewayTestJSON)
	for _, model := range []string{"build", "review", "fast", "local"} {
		rec := httptest.NewRecorder()
		alias, target, ok := g.gatewayRefusal(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), model)
		if !ok {
			t.Fatalf("model %q refused: %d %s", model, rec.Code, rec.Body.String())
		}
		if alias.Name != model || target == nil || target.Backend == "" || target.Model == "" {
			t.Fatalf("model %q resolved to %+v %+v", model, alias, target)
		}
	}
}

func TestGatewayUnconfiguredRefusesEveryModel(t *testing.T) {
	g, _, _ := newGatewayTestGate(t, `{"backends": {}, "aliases": {}}`)
	rec := httptest.NewRecorder()
	if _, _, ok := g.gatewayRefusal(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), "build"); ok {
		t.Fatal("an unconfigured gateway resolved an alias")
	}
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

// TestGatewayRefusesUnknownAliasInMITMPath proves the tunnel path itself fails
// closed: a worker's request for a raw upstream model ID is answered 400 with
// an OpenAI error, and neither nono nor an upstream sees a request.
func TestGatewayRefusesUnknownAliasInMITMPath(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"upstream-build-model","usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}, func(m *LLMMetering) {
		m.Gateway = mustParseGateway(t, gatewayHostJSON("api.openai.com", "upstream-build-model"))
	})

	tok := env.sortie.mintWithWorkstream("ONS-GW", "ws-gw")
	client := env.agentClient(tok)

	for _, model := range []string{"upstream-build-model", "gpt-4o", "undeclared"} {
		req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
			strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("model %q: status = %d, body %s", model, resp.StatusCode, body)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("model %q: Content-Type = %q", model, ct)
		}
		var parsed struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil || parsed.Error.Code != "model_not_found" {
			t.Fatalf("model %q: body %s (err %v)", model, body, err)
		}
	}
	if n := env.nono.requests.Load(); n != 0 {
		t.Fatalf("nono saw %d upstream requests, want 0: the refusal must dial nothing", n)
	}

	// The tunnel is untouched by the refusal: it saw no request at all.
	if n := env.nono.connects.Load(); n != 0 {
		t.Fatalf("nono saw %d CONNECTs while refusing, want 0", n)
	}
}

// gatewayHostJSON declares one nono-transport backend on one host, so the MITM
// path can resolve an alias to a target whose model is rewritten.
func gatewayHostJSON(host, upstreamModel string) string {
	return `{
	  "backends": {
	    "cloud": {"base_url": "https://` + host + `/v1", "transport": "nono"}
	  },
	  "aliases": {
	    "build": [{"backend": "cloud", "model": "` + upstreamModel + `"}]
	  }
	}`
}

// TestGatewayRewritesAliasOnMITMPath proves a declared alias's request reaches
// the upstream with its model rewritten to the mapped upstream model ID, both
// non-streaming and streaming, and that the alias itself never leaves cp-egress.
func TestGatewayRewritesAliasOnMITMPath(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"upstream-build-model","usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}, func(m *LLMMetering) {
		m.Gateway = mustParseGateway(t, gatewayHostJSON("api.openai.com", "upstream-build-model"))
	})

	tok := env.sortie.mintWithWorkstream("ONS-GW2", "ws-gw2")
	client := env.agentClient(tok)

	for _, body := range []string{
		`{"model":"build","messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"build","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
	} {
		req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("body %s: status = %d", body, resp.StatusCode)
		}
	}

	env.nono.mu.Lock()
	seen := append([]string(nil), env.nono.seenBodies...)
	env.nono.mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("nono saw %d requests, want 2: %v", len(seen), seen)
	}
	for i, b := range seen {
		var obj map[string]any
		if err := json.Unmarshal([]byte(b), &obj); err != nil {
			t.Fatalf("upstream body %d = %q: %v", i, b, err)
		}
		if obj["model"] != "upstream-build-model" {
			t.Errorf("upstream body %d model = %v, want the mapped upstream model ID", i, obj["model"])
		}
		if strings.Contains(b, `"build"`) || strings.Contains(b, `"local"`) {
			t.Errorf("upstream body %d still names the alias: %s", i, b)
		}
		if msgs, _ := obj["messages"].([]any); len(msgs) != 1 {
			t.Errorf("upstream body %d lost its messages: %s", i, b)
		}
	}
	var streamed map[string]any
	_ = json.Unmarshal([]byte(seen[1]), &streamed)
	if streamed["stream"] != true {
		t.Errorf("streaming request lost stream=true: %s", seen[1])
	}
	opts, _ := streamed["stream_options"].(map[string]any)
	if opts == nil || opts["include_usage"] != true {
		t.Errorf("streaming request lost stream_options.include_usage=true: %s", seen[1])
	}
}

// TestGatewayDefaultStartupUnchanged proves the gate started without
// -llm-gateway-config (LoadLLMGatewayConfig("") == nil, as in cmd/cp-egress)
// keeps its earlier behaviour: no catalog endpoint, and a worker's model
// reaches the upstream exactly as it was, unre-written and unrefused.
func TestGatewayDefaultStartupUnchanged(t *testing.T) {
	cfg, err := LoadLLMGatewayConfig("")
	if err != nil || cfg != nil {
		t.Fatalf("LoadLLMGatewayConfig(\"\") = %v, %v", cfg, err)
	}
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"upstream-model","usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}, nil)
	if env.g.cfg.LLMGateway != nil {
		t.Fatal("the gate took a gateway config without the flag")
	}

	resp, err := http.Get(env.gate.URL + GatewayPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET %s without -llm-gateway-config = %d, want 404", GatewayPath, resp.StatusCode)
	}

	want := `{"model":"upstream-model","messages":[{"role":"user","content":"hi"}]}`
	tok := env.sortie.mintWithWorkstream("ONS-GW0", "ws-gw0")
	req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions", strings.NewReader(want))
	req.Header.Set("Authorization", "Bearer "+placeholder)
	r, err := env.agentClient(tok).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, r.Body)
	_ = r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", r.StatusCode)
	}
	env.nono.mu.Lock()
	seen := append([]string(nil), env.nono.seenBodies...)
	env.nono.mu.Unlock()
	if len(seen) != 1 {
		t.Fatalf("nono saw %d requests, want 1", len(seen))
	}
	var got, wantObj map[string]any
	if err := json.Unmarshal([]byte(seen[0]), &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &wantObj); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, wantObj) {
		t.Errorf("upstream body = %s, want the worker's own body unchanged", seen[0])
	}
}

// TestGatewayRefusesTargetOnAnotherHost proves the gateway fails closed with a
// 400, dialing nothing, when an alias's first target is a host the CONNECT did
// not reach: forwarding a logical alias to another upstream is not done behind
// its back.
func TestGatewayRefusesTargetOnAnotherHost(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}, func(m *LLMMetering) {
		m.Gateway = mustParseGateway(t, gatewayHostJSON("llm.elsewhere.internal", "upstream-build-model"))
	})

	tok := env.sortie.mintWithWorkstream("ONS-GW3", "ws-gw3")
	req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
		strings.NewReader(`{"model":"build","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := env.agentClient(tok).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body %s", resp.StatusCode, body)
	}
	var parsed struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.Error.Code != "unsupported_route" {
		t.Fatalf("body = %s (err %v)", body, err)
	}
	if n := env.nono.requests.Load(); n != 0 {
		t.Fatalf("nono saw %d upstream requests, want 0", n)
	}
}

// TestGatewayRewriteModelKeepsBody proves the rewrite changes the model and
// nothing else.
func TestGatewayRewriteModelKeepsBody(t *testing.T) {
	out, err := rewriteGatewayModel([]byte(`{"model":"build","stream":true,"messages":[{"role":"user","content":"hi"}]}`), "upstream-x")
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]any
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatal(err)
	}
	if obj["model"] != "upstream-x" || obj["stream"] != true || obj["messages"] == nil {
		t.Fatalf("rewritten body = %s", out)
	}
	if _, err := rewriteGatewayModel([]byte(`not json`), "m"); err == nil {
		t.Fatal("rewriteGatewayModel accepted a non-object body")
	}
}

// TestGatewayConfiguredRefusesWhatTheDefaultForwards proves the only earlier-
// gate behaviour a configured gateway changes is the MITM path's model
// resolution: the same raw upstream model ID the unconfigured gate
// (TestGatewayDefaultStartupUnchanged) forwards untouched is refused, dialing
// nothing, once the gateway is set.
func TestGatewayConfiguredRefusesWhatTheDefaultForwards(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"upstream-model","usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}, func(m *LLMMetering) {
		m.Gateway = mustParseGateway(t, gatewayHostJSON("api.openai.com", "build-model"))
	})
	client := env.agentClient(env.sortie.mintWithWorkstream("ONS-GW5", "ws-gw5"))
	req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
		strings.NewReader(`{"model":"upstream-model","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status with a gateway = %d, want 400", resp.StatusCode)
	}
	if n := env.nono.requests.Load(); n != 0 {
		t.Fatalf("nono saw %d requests, want 0", n)
	}
}

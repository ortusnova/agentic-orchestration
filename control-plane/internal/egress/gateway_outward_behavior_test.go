package egress

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// collectorBuffer accumulates the OTLP metrics and traces of a test's
// collector.
type collectorBuffer struct {
	mu      sync.Mutex
	metrics []string
	traces  []string
}

// newOTLPCollector starts an OTLP/HTTP collector and returns its address and
// everything it received.
func newOTLPCollector(t *testing.T) (string, *collectorBuffer) {
	t.Helper()
	buf := &collectorBuffer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		buf.mu.Lock()
		defer buf.mu.Unlock()
		if r.URL.Path == "/v1/metrics" {
			buf.metrics = append(buf.metrics, string(b))
		} else {
			buf.traces = append(buf.traces, string(b))
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, buf
}

// all returns everything collected so far, metrics and traces.
func (b *collectorBuffer) all() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Join(append(append([]string(nil), b.metrics...), b.traces...), "\n")
}

// has reports whether any collected payload contains every wanted string.
func (b *collectorBuffer) hasOneWith(wants ...string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, payload := range append(append([]string(nil), b.metrics...), b.traces...) {
		all := true
		for _, want := range wants {
			if !strings.Contains(payload, want) {
				all = false
				break
			}
		}
		if all {
			return true
		}
	}
	return false
}

// writePricing writes a test pricing table and returns its path.
func writePricing(t *testing.T, table string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pricing.json")
	if err := os.WriteFile(path, []byte(table), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const toolsChatBody = `{"model":"build","stream":true,"tools":[{"type":"function","function":{"name":"read_file","parameters":{"type":"object"}}}],"messages":[{"role":"user","content":"read the plan"}]}`

// TestOutwardACPBridgeCapabilitySkip proves the scenario: a request declaring
// client-defined tools never reaches a tool-limited acp-bridge target. When the
// alias has a compatible fallback the bridge is skipped, not dialed, and the
// tools reach the fallback as they were; when it has none the gateway fails
// closed 400 unsupported_capability, dialing nothing.
func TestOutwardACPBridgeCapabilitySkip(t *testing.T) {
	acp := newACPBridgeServer(t, 0, "", "should not be served")
	cloud := httptest.NewServer(gatewayStreamHandler("cloud-build", "40", "8"))
	t.Cleanup(cloud.Close)
	env := newGatewayEnv(t, testGatewayConfig(t, acpBridgeJSON(acp.url(), "llm.cloud.internal")), func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if tools, _ := body["tools"].([]any); len(tools) != 1 {
			t.Errorf("the fallback lost the client's tools: %v", body["tools"])
		}
		gatewayStreamHandler("cloud-build", "40", "8")(w, r)
	}, nil)
	tok := env.sortie.mintWithWorkstream("ONS-CAP", "ws-cap")

	reply := env.post(tok, GatewayChatPath, toolsChatBody)
	if reply.Status != http.StatusOK {
		t.Fatalf("status = %d, want 200 from the compatible fallback (body %s)", reply.Status, reply.Body)
	}
	if !strings.Contains(reply.Body, "cloud-build") {
		t.Fatalf("body = %s, want the fallback's stream", reply.Body)
	}
	if got := acp.requests.Load(); got != 0 {
		t.Fatalf("the tool-limited acp bridge saw %d requests, want none", got)
	}
	if got := acpBridgeDialed.Load(); got > 0 {
		t.Fatalf("the acp bridge was dialed %d times, want none", got)
	}
	if got := env.nono.requests.Load(); got != 1 {
		t.Fatalf("the fallback saw %d requests, want 1", got)
	}

	// Alias "agent" has only the bridge: fail closed, dialing nothing.
	only := newGatewayEnv(t, testGatewayConfig(t, `{
	  "backends": {"agent": {"base_url": "`+acp.url()+`", "protocol": "acp-bridge", "auth": "acp-endpoint", "billing_mode": "subscription", "allow_http": true}},
	  "aliases": {"agent": [{"backend": "agent", "model": "agent-model"}]}
	}`), nil, nil)
	before := acp.requests.Load()
	limited := only.post(only.sortie.mintWithWorkstream("ONS-CAP2", "ws-cap2"), GatewayChatPath, strings.Replace(toolsChatBody, `"model":"build"`, `"model":"agent"`, 1))
	if limited.Status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %s)", limited.Status, limited.Body)
	}
	var parsed gatewayErrorBody
	if err := json.Unmarshal([]byte(limited.Body), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.Error.Code != "unsupported_capability" || !strings.Contains(parsed.Error.Message, "supports_client_tools") {
		t.Fatalf("error = %+v, want unsupported_capability naming supports_client_tools", parsed.Error)
	}
	if got := acp.requests.Load(); got != before {
		t.Fatalf("the bridge saw %d requests while failing closed, want none", got-before)
	}
}

// TestOutwardACPBridgeServesStreamedWithoutTools proves an acp-bridge backend
// serves a request that needs none of what it lacks: its streamed deltas are
// translated to the worker's OpenAI chunks, its subscription billing is $0.00
// marginal USD, yet its tokens are still counted from the gateway's
// conservative estimate (supports_usage_reporting: false), and the OTLP export
// carries the provider protocol, auth mode, billing mode and the estimation
// warning.
func TestOutwardACPBridgeServesStreamedWithoutTools(t *testing.T) {
	acp := newACPBridgeServer(t, 0, "", "hello from the bridge")
	collectorURL, collected := newOTLPCollector(t)
	env := newGatewayEnv(t, testGatewayConfig(t, acpBridgeJSON(acp.url(), "")), nil, func(m *LLMMetering) {
		m.OTLPEndpoint = collectorURL
	})
	tok := env.sortie.mintWithWorkstream("ONS-ACP", "ws-acp")

	reply := env.post(tok, GatewayChatPath, `{"model":"build","stream":true,"messages":[{"role":"user","content":"say hello"}]}`)
	if reply.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", reply.Status, reply.Body)
	}
	if ct := reply.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream for translated SSE", ct)
	}
	var deltas []string
	var sawDone bool
	for _, line := range sseDataLines(reply.Body) {
		if line == "[DONE]" {
			sawDone = true
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(line), &chunk); err != nil {
			t.Fatalf("chunk %q is not JSON: %v", line, err)
		}
		for _, c := range chunk.Choices {
			deltas = append(deltas, c.Delta.Content)
		}
	}
	if got := strings.Join(deltas, ""); strings.TrimSpace(got) != "hello from the bridge" {
		t.Fatalf("streamed text = %q, want the bridge's translated deltas", got)
	}
	if !sawDone {
		t.Fatalf("stream ended without [DONE]: %s", reply.Body)
	}
	if got, _ := acp.lastModel.Load().(string); got != "agent-model" {
		t.Fatalf("bridge model = %q, want the target's upstream model", got)
	}

	_, snap := env.getUsage(t)
	job := snap.Jobs["ONS-ACP"]
	if job.CostUSD != nil {
		t.Fatalf("subscription job cost = %v, want nil (omitted, never fake $0.0000)", *job.CostUSD)
	}
	if job.BillingMode != BillingSubscription {
		t.Fatalf("subscription job billing_mode = %q, want subscription", job.BillingMode)
	}
	if job.TotalTokens <= 0 {
		t.Fatalf("subscription job tokens = %d, want the conservative estimate counted", job.TotalTokens)
	}

	env.g.Close()
	if !collected.hasOneWith("llm.gateway.provider_protocol", "acp-bridge", "llm.gateway.auth_mode", "acp-endpoint", "llm.gateway.billing_mode", "subscription") {
		t.Fatalf("OTLP export lacks the outward provider's attributes:\n%s", collected.all())
	}
	if strings.Contains(collected.all(), "egress.llm.cost.usd") {
		t.Fatalf("subscription OTLP export must omit egress.llm.cost.usd:\n%s", collected.all())
	}
	if !strings.Contains(collected.all(), "egress.llm.usage.estimated") {
		t.Fatalf("OTLP export lacks the estimation warning metric:\n%s", collected.all())
	}
	if !strings.Contains(env.log.String(), "estimates usage") {
		t.Fatalf("the gate did not warn of estimated usage:\n%s", env.log.String())
	}
}

// TestOutwardSubscriptionQuotaFailsOverToMetered proves the scenario: a
// subscription-backed primary answering a pre-stream quota error fails over to
// the alias's metered fallback at once, opening its circuit; the fallback is
// both priced and tagged metered, and the telemetry records the protocol, auth
// mode, billing mode and fallback count of what actually served.
func TestOutwardSubscriptionQuotaFailsOverToMetered(t *testing.T) {
	acp := newACPBridgeServer(t, http.StatusTooManyRequests, `{"error":"subscription quota exhausted"}`, "")
	collectorURL, collected := newOTLPCollector(t)
	pricing := writePricing(t, `{
	  "version": "outward",
	  "default": {"input_per_mtok": 0, "output_per_mtok": 0},
	  "models": {"cloud-build": {"input_per_mtok": 1000.0, "output_per_mtok": 1000.0}}
	}`)
	env := newGatewayEnv(t, testGatewayConfig(t, acpBridgeJSON(acp.url(), "llm.cloud.internal")),
		gatewayStreamHandler("cloud-build", "400000", "100000"), func(m *LLMMetering) {
			m.OTLPEndpoint = collectorURL
			m.PricingFile = pricing
		})
	tok := env.sortie.mintWithWorkstream("ONS-SUB", "ws-sub")

	for i := range 2 {
		reply := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"hello"}]}`)
		if reply.Status != http.StatusOK {
			t.Fatalf("request %d status = %d, body %s", i, reply.Status, reply.Body)
		}
		if !strings.Contains(reply.Body, "cloud-build") {
			t.Fatalf("request %d body = %s, want the metered fallback", i, reply.Body)
		}
	}
	if got := acp.requests.Load(); got != 2 {
		t.Fatalf("the exhausting bridge saw %d requests, want 2: one failed send per request, before each failover", got)
	}

	_, snap := env.getUsage(t)
	// 400k input + 100k output at $1000/MTok: $500 for the first request,
	// the api fallback's own price, twice.
	if got := snap.Jobs["ONS-SUB"].CostUSD; got == nil || math.Abs(*got-1000.0) > 1e-6 {
		t.Fatalf("job cost = %v, want 1000 at the api serving target's price", got)
	}
	if got := snap.Jobs["ONS-SUB"].TotalTokens; got != 2*500000 {
		t.Fatalf("job tokens = %d, want both requests' 1000000", got)
	}

	env.g.Close()
	if !collected.hasOneWith("llm.gateway.provider_protocol", "openai-chat", "llm.gateway.auth_mode", "nono", "llm.gateway.billing_mode", "api", "llm.gateway.fallback_count") {
		t.Fatalf("OTLP export lacks the serving target's outward attributes:\n%s", collected.all())
	}
	if strings.Contains(collected.all(), "acp-bridge") {
		t.Fatalf("OTLP export names the skipped bridge as the server:\n%s", collected.all())
	}
}

// sseDataLines returns the data of each server-sent event of an SSE body,
// whether or not events are separated by a blank line.
func sseDataLines(body string) []string {
	var out []string
	for line := range strings.SplitSeq(body, "\n") {
		line = strings.TrimSpace(line)
		if data, ok := strings.CutPrefix(line, "data:"); ok {
			out = append(out, strings.TrimSpace(data))
		}
	}
	return out
}

// TestOutwardAuthConfigErrorFailsOverAtOnce proves an AuthConfigError (an
// OAuth-managed backend's credential the proxy does not hold) classifies as its
// own failure class, fails over to the next compatible target, and opens the
// target's circuit at once: unlike a transient failure, which is probed again
// after the cooldown, an auth error is not retried until an operator fixes it.
func TestOutwardAuthConfigErrorFailsOverAtOnce(t *testing.T) {
	now := func() time.Time { return time.Unix(1_000_000, 0) }
	breakers := newGatewayBreakers(now)
	if got := ClassifyError(&AuthConfigError{Backend: "oauth", Detail: "no credential"}); got != FailureAuthConfigError {
		t.Fatalf("class = %q, want auth_config_error", got)
	}
	if ok, _ := breakers.acquire("k"); !ok {
		t.Fatal("a fresh circuit must be closed")
	}
	if opened := breakers.failureOfClass("k", FailureAuthConfigError); !opened {
		t.Fatal("an auth error must open the target's circuit at once")
	}
	if ok, _ := breakers.acquire("k"); ok {
		t.Fatal("an open circuit must skip the target")
	}
	// A transient failure takes the full threshold, and fails over too.
	other := newGatewayBreakers(now)
	for i := 1; i < gatewayBreakerThreshold; i++ {
		if other.failureOfClass("k", FailureRetryableFailover) {
			t.Fatalf("circuit opened at failure %d, want %d", i, gatewayBreakerThreshold)
		}
		if ok, _ := other.acquire("k"); !ok {
			t.Fatalf("circuit opened at failure %d, want it closed", i)
		}
	}
	if !other.failureOfClass("k", FailureRetryableFailover) {
		t.Fatalf("circuit did not open at failure %d", gatewayBreakerThreshold)
	}
	if ok, _ := other.acquire("k"); ok {
		t.Fatalf("circuit stayed closed after failure %d", gatewayBreakerThreshold)
	}
	if !FailureAuthConfigError.FailsOver() || !FailureRetryableFailover.FailsOver() {
		t.Fatal("auth and transient failures must both fail over")
	}
}

// TestOutwardAuthConfigErrorFailsOverServing proves an AuthConfigError of a
// nono-oauth primary is not served to the worker: the alias's next compatible
// target answers, and the telemetry bills and tags that target.
func TestOutwardAuthConfigErrorFailsOverServing(t *testing.T) {
	var oauthDials atomic.Int64
	failing := &transportRegistry{transports: map[GatewayTransportKind]OutwardTransport{}}
	failing.Register(nonoTransport{})
	failing.Register(directTransport{})
	failing.Register(authErrorTransport{dials: &oauthDials})
	local := httptest.NewServer(gatewayStreamHandler("local-model", "10", "5"))
	t.Cleanup(local.Close)
	cfg, err := parseLLMGatewayConfig([]byte(`{
	  "backends": {
	    "oauth": {"base_url": "https://oauth.llm.internal/v1", "transport": "nono-oauth", "billing_mode": "subscription"},
	    "local": {"base_url": "`+local.URL+`", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {"build": [{"backend": "oauth", "model": "oauth-model"}, {"backend": "local", "model": "local-model"}]}
	}`), builtinProtocols, failing)
	if err != nil {
		t.Fatal(err)
	}
	env := newGatewayEnv(t, cfg, nil, nil)

	tok := env.sortie.mintWithWorkstream("ONS-OAUTH", "ws-oauth")
	reply := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"hello"}]}`)
	if reply.Status != http.StatusOK || !strings.Contains(reply.Body, "local-model") {
		t.Fatalf("status = %d, body %s; want the fallback", reply.Status, reply.Body)
	}
	if got := oauthDials.Load(); got != 1 {
		t.Fatalf("the OAuth endpoint was dialed %d times, want 1", got)
	}
	if !strings.Contains(env.log.String(), "auth_config_error") {
		t.Fatalf("the failover is not logged with its failure class:\n%s", env.log.String())
	}
}

// TestOutwardAuthConfigErrorServesThroughTheWire proves the same failover end
// to end, over the gateway's HTTP endpoint: the worker's request is served by
// the direct fallback, neither reached nor answered by the failing OAuth
// backend.
func TestOutwardAuthConfigErrorServesThroughTheWire(t *testing.T) {
	var oauthDials atomic.Int64
	transports := testTransports()
	transports.Register(authErrorTransport{dials: &oauthDials})
	local := httptest.NewServer(gatewayStreamHandler("local-model", "10", "5"))
	t.Cleanup(local.Close)
	cfg, err := parseLLMGatewayConfig([]byte(`{
	  "backends": {
	    "oauth": {"base_url": "https://oauth.llm.internal/v1", "transport": "nono-oauth", "billing_mode": "subscription"},
	    "local": {"base_url": "`+local.URL+`", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {"build": [{"backend": "oauth", "model": "oauth-model"}, {"backend": "local", "model": "local-model"}]}
	}`), testProtocols(), transports)
	if err != nil {
		t.Fatal(err)
	}
	env := newGatewayEnv(t, cfg, nil, nil)
	reply := env.post(env.sortie.mintWithWorkstream("ONS-OAUTH", "ws-oauth"), GatewayChatPath,
		`{"model":"build","stream":false,"messages":[{"role":"user","content":"hello"}]}`)
	if reply.Status != http.StatusOK || !strings.Contains(reply.Body, "local-model") {
		t.Fatalf("status = %d, body %s; want the fallback's answer", reply.Status, reply.Body)
	}
	if got := oauthDials.Load(); got != 1 {
		t.Fatalf("the OAuth endpoint was dialed %d times, want 1", got)
	}
	if !strings.Contains(env.log.String(), "auth_config_error") {
		t.Fatalf("the failover is not logged with its failure class:\n%s", env.log.String())
	}
}

// TestOutwardNonoOAuthServesSubscription proves a nono-oauth backend serves
// through nono, which injects the credential, billed at $0.00 marginal USD by
// its subscription mode and tagged with its own outward attributes.
func TestOutwardNonoOAuthServesSubscription(t *testing.T) {
	collectorURL, collected := newOTLPCollector(t)
	env := newGatewayEnv(t, testGatewayConfig(t, `{
	  "backends": {
	    "oauth": {"base_url": "https://oauth.llm.internal/v1", "transport": "nono-oauth", "billing_mode": "subscription",
	              "headers": {"Authorization": "Bearer cp-egress-placeholder"}}
	  },
	  "aliases": {"build": [{"backend": "oauth", "model": "subscribed-model"}]}
	}`), gatewayStreamHandler("subscribed-model", "30000", "20000"), func(m *LLMMetering) {
		m.OTLPEndpoint = collectorURL
	})
	tok := env.sortie.mintWithWorkstream("ONS-OAUTH2", "ws-oauth2")
	reply := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if reply.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", reply.Status, reply.Body)
	}
	env.nono.mu.Lock()
	seen := append([]string(nil), env.nono.seenAuths...)
	env.nono.mu.Unlock()
	if len(seen) != 1 || seen[0] != "Bearer "+PlaceholderCredential {
		t.Fatalf("nono saw %q, want only the placeholder", seen)
	}
	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-OAUTH2"].CostUSD; got != nil {
		t.Fatalf("subscription cost = %v, want nil", *got)
	}
	if got := snap.Jobs["ONS-OAUTH2"].TotalTokens; got != 50000 {
		t.Fatalf("subscription tokens = %d, want the reported 50000", got)
	}
	env.g.Close()
	if !collected.hasOneWith("llm.gateway.provider_protocol", "openai-chat", "llm.gateway.auth_mode", "nono-oauth", "llm.gateway.billing_mode", "subscription") {
		t.Fatalf("OTLP export lacks the nono-oauth provider's attributes:\n%s", collected.all())
	}
	if strings.Contains(collected.all(), "egress.llm.cost.usd") {
		t.Fatalf("subscription OTLP export must omit egress.llm.cost.usd:\n%s", collected.all())
	}
	for _, leak := range []string{"sk-real-provider-key", "oauth.llm.internal"} {
		if strings.Contains(collected.all(), leak) || strings.Contains(env.log.String(), leak) {
			t.Fatalf("cp-egress leaked %q", leak)
		}
	}
}

// TestOutwardSubscriptionRunawayStillEnforced proves a subscription backend
// whose usage is $0.00 still trips the runaway breaker: its second request in
// the window is refused 429 before the bridge is dialed again.
func TestOutwardSubscriptionRunawayStillEnforced(t *testing.T) {
	acp := newACPBridgeServer(t, 0, "", "ok")
	env := newGatewayEnv(t, testGatewayConfig(t, acpBridgeJSON(acp.url(), "")), nil, func(m *LLMMetering) {
		m.Limits.MaxRequestsPerMin = 1
	})
	tok := env.sortie.mintWithWorkstream("ONS-RUNAWAY", "ws-runaway")
	first := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"one"}]}`)
	if first.Status != http.StatusOK {
		t.Fatalf("first status = %d, body %s", first.Status, first.Body)
	}
	var decoded struct {
		Object  string `json:"object"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(first.Body), &decoded); err != nil {
		t.Fatalf("non-streaming acp-bridge reply is not JSON: %v (body %s)", err, first.Body)
	}
	if decoded.Object != "chat.completion" || len(decoded.Choices) != 1 || decoded.Choices[0].Message.Content != "ok" {
		t.Fatalf("non-streaming acp-bridge reply was not translated by DecodeResponse: %s", first.Body)
	}
	second := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"two"}]}`)
	if second.Status != http.StatusTooManyRequests || second.Header.Get(StopReasonHeader) != StopReasonRunawayLoop {
		t.Fatalf("second status = %d (%s), want the runaway 429", second.Status, second.Header.Get(StopReasonHeader))
	}
	if got := acp.requests.Load(); got != 1 {
		t.Fatalf("the bridge saw %d requests, want 1: a subscription backend still enforces runaway limits", got)
	}
}

// TestOutwardSubscriptionTokenQuotaStillEnforced proves a subscription
// backend's estimated tokens count against the job's hard token ceiling: once
// the first request's estimate reaches it, the next is refused 429 before any
// dial, though its marginal cost is $0.00.
func TestOutwardSubscriptionTokenQuotaStillEnforced(t *testing.T) {
	acp := newACPBridgeServer(t, 0, "", strings.Repeat("token ", 200))
	env := newGatewayEnv(t, testGatewayConfig(t, acpBridgeJSON(acp.url(), "")), nil, func(m *LLMMetering) {
		m.Limits.JobMaxTokens = 10
	})
	tok := env.sortie.mintWithWorkstream("ONS-TOKENS", "ws-tokens")
	first := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if first.Status != http.StatusOK {
		t.Fatalf("first status = %d, body %s", first.Status, first.Body)
	}
	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-TOKENS"]; got.CostUSD != nil || got.TotalTokens < 10 {
		t.Fatalf("job = %+v, want nil CostUSD with the estimate counted", got)
	}
	second := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"again"}]}`)
	if second.Status != http.StatusTooManyRequests || second.Header.Get(StopReasonHeader) != StopReasonQuotaExceeded {
		t.Fatalf("second status = %d (%s), want the quota's 429", second.Status, second.Header.Get(StopReasonHeader))
	}
	if got := acp.requests.Load(); got != 1 {
		t.Fatalf("the bridge saw %d requests, want 1: the refusal dials nothing", got)
	}
}

// TestOutwardFailoverToBridgeWhenFallbackIsSkips proves the filter runs per
// request, not per alias: a plain request takes the bridge first (its order's
// primary), while a tool request skips it for the fallback, both without a
// change to the router.
func TestOutwardFailoverToBridgeWhenFallbackIsSkips(t *testing.T) {
	acp := newACPBridgeServer(t, 0, "", "bridge answer")
	cloud := httptest.NewServer(gatewayStreamHandler("cloud-build", "5", "5"))
	t.Cleanup(cloud.Close)
	env := newGatewayEnv(t, testGatewayConfig(t, acpBridgeJSON(acp.url(), "llm.cloud.internal")), func(w http.ResponseWriter, r *http.Request) {
		gatewayStreamHandler("cloud-build", "5", "5")(w, r)
	}, nil)
	tok := env.sortie.mintWithWorkstream("ONS-ORDER", "ws-order")

	plain := env.post(tok, GatewayChatPath, `{"model":"build","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if plain.Status != http.StatusOK || !strings.Contains(plain.Body, "bridge") {
		t.Fatalf("plain status = %d, body %s; want the bridge's answer", plain.Status, plain.Body)
	}
	if got := acp.requests.Load(); got != 1 {
		t.Fatalf("bridge requests = %d, want 1", got)
	}
	tooled := env.post(tok, GatewayChatPath, toolsChatBody)
	if tooled.Status != http.StatusOK || !strings.Contains(tooled.Body, "cloud-build") {
		t.Fatalf("tool status = %d, body %s; want the fallback", tooled.Status, tooled.Body)
	}
	if got := acp.requests.Load(); got != 1 {
		t.Fatalf("bridge requests = %d, want still 1: the tool request must skip it", got)
	}
}

// TestOutwardMITMPathSkipsToolLimitedTarget proves the TLS-MITM path applies
// the same capability filter: a tool request to an alias whose only target on
// the intercepted host lacks client tools fails closed 400 unsupported_capability
// and reaches no upstream.
func TestOutwardMITMPathSkipsToolLimitedTarget(t *testing.T) {
	env := newLLMTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("the tool-limited target was dialed")
	}, func(m *LLMMetering) {
		m.Gateway = mustParseGateway(t, `{
		  "backends": {"cloud": {"base_url": "https://api.openai.com/v1", "transport": "nono",
		                         "capabilities": {"supports_client_tools": false}}},
		  "aliases": {"build": [{"backend": "cloud", "model": "build-model"}]}
		}`)
	})
	tok := env.sortie.mintWithWorkstream("ONS-MITM", "ws-mitm")
	req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
		strings.NewReader(`{"model":"build","tools":[{"type":"function","function":{"name":"read"}}],"messages":[]}`))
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
	var parsed gatewayErrorBody
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.Error.Code != "unsupported_capability" {
		t.Fatalf("body = %s", body)
	}
	if n := env.nono.requests.Load(); n != 0 {
		t.Fatalf("nono saw %d upstream requests, want 0", n)
	}
}

// TestOutwardMeteredDefaultTagsTelemetry proves a Story 2 backend that declares
// none of the new fields is served exactly as before, and its telemetry names
// its outward provider: openai-chat over nono, metered.
func TestOutwardMeteredDefaultTagsTelemetry(t *testing.T) {
	collectorURL, collected := newOTLPCollector(t)
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {"cloud": {"base_url": "https://llm.cloud.internal/v1"}},
	  "aliases": {"build": [{"backend": "cloud", "model": "cloud-build"}]}
	}`), gatewayStreamHandler("cloud-build", "100", "50"), func(m *LLMMetering) {
		m.OTLPEndpoint = collectorURL
	})
	reply := env.post(env.sortie.mintWithWorkstream("ONS-DEF", "ws-def"), GatewayChatPath,
		`{"model":"build","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if reply.Status != http.StatusOK {
		t.Fatalf("status = %d, body %s", reply.Status, reply.Body)
	}
	env.g.Close()
	if !collected.hasOneWith("llm.gateway.provider_protocol", "openai-chat", "llm.gateway.auth_mode", "nono", "llm.gateway.billing_mode", "api") {
		t.Fatalf("OTLP export lacks a default backend's outward attributes:\n%s", collected.all())
	}
	if strings.Contains(collected.all(), "egress.llm.usage.estimated") {
		t.Fatalf("a reporting backend's usage was flagged estimated:\n%s", collected.all())
	}
}

// TestOutwardFailureClasses pins the normalized classes: what fails over, what
// trips a circuit, and how a status, a nono refusal and an auth error map.
func TestOutwardFailureClasses(t *testing.T) {
	if !FailureRetryableFailover.FailsOver() || !FailureAuthConfigError.FailsOver() ||
		FailureClientError.FailsOver() || FailureQuotaOrRunawayStop.FailsOver() {
		t.Error("only a target's own failures must fail over")
	}
	if !FailureAuthConfigError.TripsCircuit() || FailureClientError.TripsCircuit() {
		t.Error("an auth error must open the circuit at once; a client error must not")
	}
	for _, c := range FailureClasses() {
		if !c.Valid() {
			t.Errorf("class %q is not valid", c)
		}
	}
	for status, want := range map[int]FailureClass{
		503: FailureRetryableFailover, 500: FailureRetryableFailover, 429: FailureRetryableFailover,
		401: FailureAuthConfigError,
		400: FailureClientError, 404: FailureClientError, 408: FailureClientError,
		200: FailureNone, 302: FailureNone,
	} {
		if got := ClassifyStatus(status); got != want {
			t.Errorf("ClassifyStatus(%d) = %q, want %q", status, got, want)
		}
	}
	for status, want := range map[int]FailureClass{
		407: FailureAuthConfigError, 502: FailureRetryableFailover, 429: FailureRetryableFailover, 403: FailureAuthConfigError,
	} {
		if got := ClassifyError(&nonoConnectError{status: status}); got != want {
			t.Errorf("ClassifyError(nono %d) = %q, want %q", status, got, want)
		}
	}
	if got := ClassifyError(&AuthConfigError{Backend: "b", Detail: "no credential"}); got != FailureAuthConfigError {
		t.Errorf("ClassifyError(auth) = %q", got)
	}
	if got := ClassifyError(&GatewayError{Status: http.StatusTooManyRequests}); got != FailureQuotaOrRunawayStop {
		t.Errorf("ClassifyError(gateway 429) = %q", got)
	}
	if got := ClassifyError(io.ErrUnexpectedEOF); got != FailureRetryableFailover {
		t.Errorf("ClassifyError(transport) = %q, want retryable", got)
	}
}

// TestOutwardUsageReportCost proves the billing modes' pricing: local and
// subscription return nil CostUSD (never fake $0.0000), api (and legacy
// metered) follows the pricing table, and unknown/empty modes normalize to api.
func TestOutwardUsageReportCost(t *testing.T) {
	pricing := &PricingConfig{Default: ModelPrice{InputPerMTok: 1_000_000, OutputPerMTok: 0}}
	usage := UsageTokens{InputTokens: 2}
	if got := (UsageReport{Usage: usage, Billing: BillingSubscription}).CostUSD(pricing, "m"); got != nil {
		t.Fatalf("subscription cost = %v, want nil", *got)
	}
	if got := (UsageReport{Usage: usage, Billing: BillingLocal}).CostUSD(pricing, "m"); got != nil {
		t.Fatalf("local cost = %v, want nil", *got)
	}
	if got := (UsageReport{Usage: usage, Billing: BillingAPI}).CostUSD(pricing, "m"); got == nil || math.Abs(*got-2) > 1e-9 {
		t.Fatalf("api cost = %v, want 2", got)
	}
	if got := (UsageReport{Usage: usage, Billing: BillingMetered}).CostUSD(pricing, "m"); got == nil || math.Abs(*got-2) > 1e-9 {
		t.Fatalf("legacy metered cost = %v, want 2", got)
	}
	if got := (UsageReport{Usage: usage}).CostUSD(pricing, "m"); got == nil || math.Abs(*got-2) > 1e-9 {
		t.Fatalf("an empty mode's cost = %v, want api", got)
	}
	if GatewayBillingMode("").Normalize() != BillingAPI || GatewayBillingMode("metered").Normalize() != BillingAPI || GatewayBillingMode("bogus").Normalize() != BillingAPI {
		t.Error("empty, legacy metered, and unknown billing modes must normalize to api")
	}
}

// TestOutwardEstimateTokens proves the conservative estimate never
// under-counts: it rounds up at four bytes per token.
func TestOutwardEstimateTokens(t *testing.T) {
	for in, want := range map[int]int64{0: 0, 1: 1, 4: 1, 5: 2, 4096: 1024} {
		if got := EstimateTokens(make([]byte, in), nil).InputTokens; got != want {
			t.Errorf("EstimateTokens(%d bytes) = %d tokens, want %d", in, got, want)
		}
	}
	got := EstimateTokens(make([]byte, 8), make([]byte, 12))
	if got.InputTokens != 2 || got.OutputTokens != 3 {
		t.Fatalf("EstimateTokens = %+v", got)
	}
	// A reporting backend is counted exactly.
	if got, estimated := countedTokens(got, true, nil); estimated || got.Total() != 5 {
		t.Fatalf("reported count = %+v estimated=%v, want the exact 5", got, estimated)
	}
	// A streaming one at one token at least, so it always counts.
	if got, estimated := countedTokens(UsageTokens{}, false, nil); !estimated || got.Total() != 1 {
		t.Fatalf("streamed count = %+v estimated=%v, want at least one estimated token", got, estimated)
	}
	estimate := EstimateTokens(nil, make([]byte, 40))
	if got, estimated := countedTokens(UsageTokens{}, false, &estimate); !estimated || got.OutputTokens != 10 {
		t.Fatalf("estimated count = %+v, want the 10-token estimate", got)
	}
}

// TestOutwardRegistryRegisters proves the registries: a driver or transport
// plugs in by kind, replacing any of the same kind, and a config validates
// against the registry it was given.
func TestOutwardRegistryRegisters(t *testing.T) {
	if _, ok := testProtocols().Lookup(GatewayProtocolACPBridge); !ok {
		t.Fatal("the mock acp-bridge driver is not registered")
	}
	if _, ok := testTransports().Lookup(GatewayTransportKindNonoOAuth); !ok {
		t.Fatal("the mock nono-oauth transport is not registered")
	}
	drivers := newProtocolRegistry()
	drivers.Register(openAIChatDriver{})
	drivers.Register(acpBridgeDriver{})
	if got := drivers.Protocols(); len(got) != 2 || got[0] != GatewayProtocolACPBridge || got[1] != GatewayProtocolOpenAIChat {
		t.Fatalf("protocols = %v, want sorted", got)
	}
	drivers.Register(acpBridgeDriver{})
	if got := drivers.Protocols(); len(got) != 2 {
		t.Fatalf("protocols = %v, want one per kind", got)
	}
	transports := &transportRegistry{transports: map[GatewayTransportKind]OutwardTransport{}}
	transports.Register(directTransport{})
	transports.Register(acpBridgeTransport{})
	if got := transports.Kinds(); len(got) != 2 || got[0] != GatewayTransportKindACPEndpoint || got[1] != GatewayTransportKindDirect {
		t.Fatalf("kinds = %v, want sorted", got)
	}
}

// TestOutwardDefaultGateStillRefusesReservedKinds proves the shipped
// registries have no outward provider yet: outside a test, an acp-bridge or
// nono-oauth declaration fails closed.
func TestOutwardDefaultGateStillRefusesReservedKinds(t *testing.T) {
	if _, ok := builtinProtocols.Lookup(GatewayProtocolACPBridge); ok {
		t.Fatal("the shipped registries hold an acp-bridge driver")
	}
	if _, ok := builtinTransports.Lookup(GatewayTransportKindNonoOAuth); ok {
		t.Fatal("the shipped registries hold a nono-oauth transport")
	}
	if _, err := ParseLLMGatewayConfig([]byte(`{"backends": {"b": {"base_url": "https://b.example", "protocol": "acp-bridge"}}, "aliases": {"a": [{"backend": "b", "model": "m"}]}}`)); err == nil || !strings.Contains(err.Error(), "no registered protocol driver") {
		t.Fatalf("the default gate accepted an acp-bridge driver: %v", err)
	}
}

// TestOutwardStreamOptionsInjectedOnlyWhenSupported proves an openai-chat
// backend declaring supports_stream_options: false (such as a local llama-swap
// server) still serves normal streaming requests without stream_options being
// injected by the gateway, while a target with supports_stream_options: true
// receives stream_options: {"include_usage": true}.
func TestOutwardStreamOptionsInjectedOnlyWhenSupported(t *testing.T) {
	var localSawStreamOpts atomic.Bool
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if _, ok := body["stream_options"]; ok {
			localSawStreamOpts.Store(true)
			http.Error(w, "stream_options not supported", http.StatusBadRequest)
			return
		}
		gatewayStreamHandler("local-llama", "0", "0")(w, r)
	}))
	t.Cleanup(local.Close)

	var cloudSawStreamOpts atomic.Bool
	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {
	    "local-gpu": {"base_url": "`+local.URL+`", "transport": "direct", "allow_http": true,
	               "billing_mode": "local", "capabilities": {"supports_stream_options": false, "supports_usage_reporting": false}},
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"}
	  },
	  "aliases": {
	    "local": [{"backend": "local-gpu", "model": "local-llama"}],
	    "build": [{"backend": "cloud", "model": "cloud-build"}]
	  }
	}`), func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if opts, ok := body["stream_options"].(map[string]any); ok && opts["include_usage"] == true {
			cloudSawStreamOpts.Store(true)
		}
		gatewayStreamHandler("cloud-build", "10", "5")(w, r)
	}, nil)

	tok := env.sortie.mintWithWorkstream("ONS-SOPT", "ws-sopt")
	localReply := env.post(tok, GatewayChatPath, `{"model":"local","stream":true,"messages":[{"role":"user","content":"`+strings.Repeat("a", 80)+`"}]}`)
	if localReply.Status != http.StatusOK {
		t.Fatalf("local stream status = %d, want 200 (body %s)", localReply.Status, localReply.Body)
	}
	if localSawStreamOpts.Load() {
		t.Fatal("gateway injected stream_options into a backend with supports_stream_options: false")
	}
	_, snap := env.getUsage(t)
	if got := snap.Jobs["ONS-SOPT"]; got.CostUSD != nil || got.TotalTokens < 20 {
		t.Fatalf("local streaming estimate = %+v, want nil CostUSD and request+response token estimate >= 20", got)
	}

	cloudReply := env.post(tok, GatewayChatPath, `{"model":"build","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if cloudReply.Status != http.StatusOK {
		t.Fatalf("cloud stream status = %d, want 200 (body %s)", cloudReply.Status, cloudReply.Body)
	}
	if !cloudSawStreamOpts.Load() {
		t.Fatal("gateway did not inject stream_options.include_usage for a backend with supports_stream_options: true")
	}
}

// TestOutwardUpstream401OpensCircuitAndFailsOver proves an upstream HTTP 401
// classifies as FailureAuthConfigError, opens the primary's circuit at once,
// and fails over to the next compatible target.
func TestOutwardUpstream401OpensCircuitAndFailsOver(t *testing.T) {
	var primaryHits atomic.Int64
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryHits.Add(1)
		http.Error(w, "invalid api key", http.StatusUnauthorized)
	}))
	t.Cleanup(primary.Close)

	fallback := httptest.NewServer(gatewayStreamHandler("fallback-model", "10", "5"))
	t.Cleanup(fallback.Close)

	env := newGatewayEnv(t, mustParseGateway(t, `{
	  "backends": {
	    "primary": {"base_url": "`+primary.URL+`", "transport": "direct", "allow_http": true},
	    "fallback": {"base_url": "`+fallback.URL+`", "transport": "direct", "allow_http": true}
	  },
	  "aliases": {"build": [{"backend": "primary", "model": "m1"}, {"backend": "fallback", "model": "fallback-model"}]}
	}`), nil, nil)

	tok := env.sortie.mintWithWorkstream("ONS-401", "ws-401")
	for i := range 2 {
		reply := env.post(tok, GatewayChatPath, `{"model":"build","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
		if reply.Status != http.StatusOK || !strings.Contains(reply.Body, "fallback-model") {
			t.Fatalf("request %d: status = %d, body %s; want fallback", i, reply.Status, reply.Body)
		}
	}
	if got := primaryHits.Load(); got != 1 {
		t.Fatalf("primary saw %d requests across 2 calls, want 1 (401 must open circuit immediately)", got)
	}
}

// TestGatewayOnlyStartsWithoutMITMCA proves a gateway-only cp-egress instance
// (no -llm-hosts TLS interception, as in compose.yaml) starts cleanly without a
// MITM CA keypair and serves its configured gateway aliases.
func TestGatewayOnlyStartsWithoutMITMCA(t *testing.T) {
	dir := t.TempDir()
	ctrlFile := filepath.Join(dir, "ctrl")
	passFile := filepath.Join(dir, "pass")
	if err := os.WriteFile(ctrlFile, []byte(controlToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(passFile, []byte("nono-pass\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	local := httptest.NewServer(gatewayStreamHandler("local-model", "10", "5"))
	t.Cleanup(local.Close)

	sortie := newFakeSortie(t)
	cfg := mustParseGateway(t, `{
	  "backends": {"local": {"base_url": "`+local.URL+`", "transport": "direct", "allow_http": true}},
	  "aliases": {"local": [{"backend": "local", "model": "local-model"}]}
	}`)
	g, err := New(Config{
		Sortie:           sortie.URL,
		ControlTokenFile: ctrlFile,
		Nono:             "127.0.0.1:7690",
		NonoPassFile:     passFile,
		LLMGateway:       cfg,
		LLMMetering:      &LLMMetering{},
	}, nil)
	if err != nil {
		t.Fatalf("gateway-only New() failed without MITM CA: %v", err)
	}
	t.Cleanup(g.Close)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, GatewayPath, nil)
	req.Header.Set(DefaultIdentityHeader, "worker-1")
	req.Header.Set("Authorization", "Bearer "+sortie.mint("ONS-NO-CA", Flow))
	g.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"local"`) {
		t.Fatalf("GET %s = %d %s, want 200 with local alias", GatewayPath, rec.Code, rec.Body.String())
	}
}

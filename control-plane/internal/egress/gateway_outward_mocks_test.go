package egress

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// The mocks of this file are outward providers the gateway cannot have
// implemented: their drivers and transports are registered only in tests,
// with no change to the router.

// acpBridgeDefaults is the capability profile of an isolated ACP bridge (such
// as an "agy acp" agent CLI wrapped behind its own endpoint): it streams its
// answer, but its agent brings its own tools, so it accepts no client-defined
// ones, and it reports no token usage.
func acpBridgeDefaults() BackendCapabilities {
	return BackendCapabilities{
		SupportsStreaming:      true,
		SupportsStreamOptions:  false,
		SupportsResponsesAPI:   false,
		SupportsClientTools:    false,
		SupportsUsageReporting: false,
	}
}

// acpBridgeDriver is the mock driver of the acp-bridge protocol. Its
// "protocol" is a JSON-over-HTTP bridging shape: the canonical request's
// text is sent in a "prompt" field, and the bridge answers one delta event per
// word of its text, then a final event with the stop reason; a failed type
// answers the bridge's pre-stream error with a status and a code.
type acpBridgeDriver struct{}

func (acpBridgeDriver) Protocol() GatewayProtocol { return GatewayProtocolACPBridge }

func (acpBridgeDriver) DefaultCapabilities() BackendCapabilities { return acpBridgeDefaults() }

func (acpBridgeDriver) ServicePath(string) (string, error) { return "/v1/acp/session", nil }

// EncodeRequest translates the canonical chat request to the bridge's shape.
func (acpBridgeDriver) EncodeRequest(req *CanonicalRequest, model string) ([]byte, error) {
	obj, err := acpBridgeObject(req.Body)
	if err != nil {
		return nil, err
	}
	prompt := acpBridgePrompt(obj)
	return json.Marshal(map[string]any{
		"model":  model,
		"prompt": prompt,
		"stream": req.Needs.Stream,
	})
}

// acpBridgeObject decodes an OpenAI-shaped body's object.
func acpBridgeObject(body []byte) (map[string]any, error) {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("the body is not a JSON object: %w", err)
	}
	return obj, nil
}

// Sanitize drops the OpenAI stream_options the gateway itself added, which the
// bridge's protocol has no notion of; the bridge streams whatever the request
// asks.
func (acpBridgeDriver) Sanitize(body []byte, needs RequestNeeds) ([]byte, RequestNeeds, error) {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body, needs, err
	}
	delete(obj, "stream_options")
	needs.StreamOptions = false
	out, err := json.Marshal(obj)
	return out, needs, err
}

// acpBridgePrompt extracts the prompt of an OpenAI-shaped chat request.
func acpBridgePrompt(obj map[string]any) string {
	var parts []string
	if msgs, ok := obj["messages"].([]any); ok {
		for _, raw := range msgs {
			if m, ok := raw.(map[string]any); ok {
				if content, ok := m["content"].(string); ok && content != "" {
					parts = append(parts, content)
				}
			}
		}
	}
	if p, ok := obj["prompt"].(string); ok {
		parts = append(parts, p)
	}
	return strings.Join(parts, " ")
}

// DecodeResponse translates the bridge's non-streaming answer: a "text" and a
// finish reason become one canonical chat completion JSON.
func (acpBridgeDriver) DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error) {
	var bridge struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(resp.Body, &bridge); err != nil {
		return nil, fmt.Errorf("the acp bridge's answer is not JSON: %w", err)
	}
	completion := map[string]any{
		"id":      "acp-1",
		"object":  "chat.completion",
		"model":   "acp-bridge",
		"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": bridge.Text}}},
	}
	data, err := json.Marshal(completion)
	if err != nil {
		return nil, err
	}
	return []CanonicalStreamEvent{{Data: data}}, nil
}

// DecodeStream translates the bridge's streamed answer into canonical
// chunks: one chat delta per "delta" line, then [DONE]. The bridge reports no
// usage.
func (acpBridgeDriver) DecodeStream(body io.Reader) ([]CanonicalStreamEvent, error) {
	var events []CanonicalStreamEvent
	dec := json.NewDecoder(body)
	for {
		var ev struct {
			Delta string `json:"delta"`
			Done  bool   `json:"done"`
		}
		if err := dec.Decode(&ev); err != nil {
			if err == io.EOF {
				break
			}
			return events, err
		}
		if ev.Delta != "" {
			chunk, _ := json.Marshal(map[string]any{
				"id":      "acp-1",
				"object":  "chat.completion.chunk",
				"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": ev.Delta}}},
			})
			events = append(events, CanonicalStreamEvent{Event: "message", Data: chunk, SSE: true})
		}
		if ev.Done {
			break
		}
	}
	events = append(events, CanonicalStreamEvent{Data: []byte("[DONE]"), SSE: true})
	return events, nil
}

// acpBridgeTransport is the mock acp-endpoint transport: cp-egress sends to
// an isolated endpoint on its own network, with no credential of its own; the
// endpoint's agent, not cp-egress, holds the subscription.
type acpBridgeTransport struct{}

func (acpBridgeTransport) Kind() GatewayTransportKind { return GatewayTransportKindACPEndpoint }

var (
	// acpBridgeDialed counts the acp bridge's dials, so a test can prove a
	// skipped target was never dialed.
	acpBridgeDialed atomic.Int64
	// nonoOAuthDialed counts the OAuth endpoint's dials.
	nonoOAuthDialed atomic.Int64
)

func (acpBridgeTransport) RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error) {
	acpBridgeDialed.Add(1)
	return g.directTransport().RoundTrip(out)
}

// nonoOAuthTransport is the mock nono-oauth transport: the OAuth-managed
// endpoint is reached through nono, which holds and refreshes the credential;
// cp-egress holds only the non-secret placeholder.
type nonoOAuthTransport struct{}

func (nonoOAuthTransport) Kind() GatewayTransportKind { return GatewayTransportKindNonoOAuth }

func (nonoOAuthTransport) RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error) {
	nonoOAuthDialed.Add(1)
	return g.llmTransportFor(g.cfg.Nono).RoundTrip(out)
}

// authErrorTransport is a mock nono-oauth transport whose managed credential
// the endpoint does not hold: it never reaches the network, and reports an
// AuthConfigError.
type authErrorTransport struct {
	dials *atomic.Int64
}

func (authErrorTransport) Kind() GatewayTransportKind { return GatewayTransportKindNonoOAuth }

func (a authErrorTransport) RoundTrip(context.Context, *Gate, GatewayBackend, *http.Request) (*http.Response, error) {
	a.dials.Add(1)
	return nil, &AuthConfigError{Backend: "oauth", Detail: "the OAuth credential is not held by the proxy"}
}

// testProtocols and testTransports are the registries the mock outward
// providers are registered in: each test builds its own, so no test touches the
// shipped registries another sees, and the gate's config carries them.
func testProtocols() *protocolRegistry {
	r := newProtocolRegistry(openAIChatDriver{}, openAIResponsesDriver{})
	r.Register(acpBridgeDriver{})
	return r
}

func testTransports() *transportRegistry {
	r := &transportRegistry{transports: map[GatewayTransportKind]OutwardTransport{}}
	r.Register(nonoTransport{})
	r.Register(directTransport{})
	r.Register(acpBridgeTransport{})
	r.Register(nonoOAuthTransport{})
	return r
}

// testGatewayConfig parses a config against the mocks' registries: a backend
// declaring acp-bridge, nono-oauth or acp-endpoint validates, so the tests below
// prove new outward providers plug into the router with no change to it.
func testGatewayConfig(t *testing.T, raw string) *LLMGatewayConfig {
	t.Helper()
	cfg, err := parseLLMGatewayConfig([]byte(raw), testProtocols(), testTransports())
	if err != nil {
		t.Fatalf("parseLLMGatewayConfig: %v", err)
	}
	return cfg
}

// acpBridgeServer is a mock isolated acp bridge: it answers the bridge
// protocol's requests with streamed or non-streamed deltas, or with a
// pre-stream error of the configured status and body.
type acpBridgeServer struct {
	srv       *httptest.Server
	requests  atomic.Int64
	lastModel atomic.Value
}

// url is the bridge's address.
func (s *acpBridgeServer) url() string { return s.srv.URL }

func newACPBridgeServer(t *testing.T, status int, errBody, text string) *acpBridgeServer {
	t.Helper()
	s := &acpBridgeServer{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		if r.URL.Path != "/v1/acp/session" {
			http.Error(w, "not the bridge's path", http.StatusNotFound)
			return
		}
		var body struct {
			Model  string `json:"model"`
			Prompt string `json:"prompt"`
			Stream bool   `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		s.lastModel.Store(body.Model)
		if status != 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, errBody)
			return
		}
		if !body.Stream {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"text": text})
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		fl := w.(http.Flusher)
		for word := range strings.FieldsSeq(text) {
			_ = json.NewEncoder(w).Encode(map[string]any{"delta": word + " "})
			fl.Flush()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"done": true})
	})
	s.srv = httptest.NewServer(h)
	t.Cleanup(s.srv.Close)
	return s
}

// acpBridgeJSON declares an isolated acp bridge as an alias's primary target,
// with an optional metered openai-chat/nono fallback.
func acpBridgeJSON(acpURL, fallbackHost string) string {
	fallback := ""
	fallbackTarget := ""
	if fallbackHost != "" {
		fallback = `,
		  "cloud": {"base_url": "https://` + fallbackHost + `/v1", "transport": "nono",
		            "headers": {"Authorization": "Bearer cp-egress-placeholder"}}`
		fallbackTarget = `, {"backend": "cloud", "model": "cloud-build"}`
	}
	return `{
	  "backends": {
	    "agent": {"base_url": "` + acpURL + `", "protocol": "acp-bridge", "auth": "acp-endpoint",
	              "billing_mode": "subscription", "allow_http": true}
	    ` + fallback + `
	  },
	  "aliases": {"build": [{"backend": "agent", "model": "agent-model"}` + fallbackTarget + `]}
	}`
}

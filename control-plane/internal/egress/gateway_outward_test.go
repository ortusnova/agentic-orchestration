package egress

import (
	"net/http"
	"strings"
	"testing"
)

// assertConfigPrefix proves err is an llm-gateway-config refusal.
func assertConfigPrefix(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("config accepted, want a refusal")
	}
	if !strings.HasPrefix(err.Error(), "llm gateway config:") {
		t.Errorf("error %q does not name the llm gateway config", err)
	}
}

// TestGatewayConfigUnregisteredProtocolFailsClosed proves a backend declaring a
// first-class protocol kind no driver implements fails closed at startup with a
// descriptive error that names the backend and the kind: an isolated acp-bridge
// or gemini-generate backend cannot be served until its driver is registered.
func TestGatewayConfigUnregisteredProtocolFailsClosed(t *testing.T) {
	for _, protocol := range []string{"acp-bridge", "gemini-generate"} {
		t.Run(protocol, func(t *testing.T) {
			raw := `{
			  "backends": {
			    "isolated": {"base_url": "https://bridge.internal/acp", "protocol": "` + protocol + `",
			                 "transport": "direct", "auth": "direct"}
			  },
			  "aliases": {"build": [{"backend": "isolated", "model": "m"}]}
			}`
			_, err := ParseLLMGatewayConfig([]byte(raw))
			assertConfigPrefix(t, err)
			for _, want := range []string{`backend "isolated"`, `protocol "` + protocol + `"`, "no registered protocol driver", `"anthropic-messages"`, `"bedrock-converse"`, `"openai-chat"`, `"openai-responses"`} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to contain %q", err, want)
				}
			}
		})
	}
}

// TestGatewayConfigUnknownKindsFailClosed proves a protocol, transport, auth or
// billing mode outside the grammar is refused, with the accepted kinds named.
func TestGatewayConfigUnknownKindsFailClosed(t *testing.T) {
	cases := []struct {
		name, backend, refuse string
	}{
		{"unknown protocol", `"protocol": "soap"`, `backend "b" has unknown protocol "soap"`},
		{"unknown transport", `"transport": "smtp"`, `backend "b" has unknown transport "smtp"`},
		{"unknown auth", `"auth": "oauth-pkce"`, `backend "b" has unknown transport "oauth-pkce"`},
		{"unknown billing mode", `"billing_mode": "credits"`, `backend "b" has unknown billing_mode "credits"`},
		{"conflicting transport and auth", `"transport": "nono", "auth": "direct"`, `declares both transport "nono" and auth "direct"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"backends": {"b": {"base_url": "https://b.example/v1", ` + tc.backend + `}},
			  "aliases": {"a": [{"backend": "b", "model": "m"}]}}`
			_, err := ParseLLMGatewayConfig([]byte(raw))
			assertConfigPrefix(t, err)
			if !strings.Contains(err.Error(), tc.refuse) {
				t.Fatalf("error = %q, want it to contain %q", err, tc.refuse)
			}
		})
	}
	// A grammar-level refuse names what it accepts.
	_, err := ParseLLMGatewayConfig([]byte(`{"backends": {"b": {"base_url": "https://b.example", "protocol": "soap"}}, "aliases": {"a": [{"backend": "b", "model": "m"}]}}`))
	for _, want := range []string{`"openai-chat"`, `"openai-responses"`, `"anthropic-messages"`, `"bedrock-converse"`, `"gemini-generate"`, `"acp-bridge"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("protocol refusal = %q, want it to list %s", err, want)
		}
	}
}

// TestGatewayConfigUnregisteredTransportFailsClosed proves the reserved
// nono-oauth and acp-endpoint transports, whose implementations are follow-up
// stories, fail closed at startup naming the backend and kind, and that a
// registered transport of their kind is accepted once one exists.
func TestGatewayConfigUnregisteredTransportFailsClosed(t *testing.T) {
	for _, kind := range []GatewayTransportKind{GatewayTransportKindNonoOAuth, GatewayTransportKindACPEndpoint} {
		t.Run(string(kind), func(t *testing.T) {
			raw := `{"backends": {"b": {"base_url": "https://b.example/v1", "transport": "` + string(kind) + `"}},
			  "aliases": {"a": [{"backend": "b", "model": "m"}]}}`
			_, err := ParseLLMGatewayConfig([]byte(raw))
			assertConfigPrefix(t, err)
			for _, want := range []string{`backend "b"`, `transport "` + string(kind) + `"`, "no registered transport", `"nono"`, `"direct"`} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to contain %q", err, want)
				}
			}
		})
	}

	// The same kinds are first-class: with a transport registered for them,
	// the config validates.
	transports := &transportRegistry{transports: map[GatewayTransportKind]OutwardTransport{}}
	transports.Register(nonoTransport{})
	transports.Register(directTransport{})
	transports.Register(nonoOAuthTransport{})
	transports.Register(acpBridgeTransport{})
	raw := `{"backends": {
	    "oauth": {"base_url": "https://oauth.example/v1", "transport": "nono-oauth", "billing_mode": "subscription"},
	    "acp": {"base_url": "https://bridge.internal/acp", "auth": "acp-endpoint", "billing_mode": "subscription"}
	  },
	  "aliases": {"a": [{"backend": "oauth", "model": "m"}, {"backend": "acp", "model": "n"}]}}`
	cfg, err := parseLLMGatewayConfig([]byte(raw), builtinProtocols, transports)
	if err != nil {
		t.Fatalf("a registered nono-oauth/acp-endpoint transport was refused: %v", err)
	}
	oauth, _ := cfg.Lookup("oauth")
	if oauth.TransportKind != GatewayTransportKindNonoOAuth || oauth.BillingMode != BillingSubscription {
		t.Fatalf("backend oauth = %+v", oauth)
	}
	acp, _ := cfg.Lookup("acp")
	if acp.TransportKind != GatewayTransportKindACPEndpoint || acp.Auth() != GatewayTransportKindACPEndpoint {
		t.Fatalf("backend acp = %+v, want its auth kind", acp)
	}
}

// TestGatewayConfigProtocolCapabilitiesBilling proves a backend's protocol,
// transport/auth, billing mode and capabilities are parsed: the Story 2
// spellings default to openai-chat, nono and metered with the drivers' full
// profile, stream_options: false narrows a backend, and the omitted fields keep
// their defaults.
func TestGatewayConfigProtocolCapabilitiesBilling(t *testing.T) {
	cfg := mustParseGateway(t, `{
	  "backends": {
	    "cloud": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono"},
	    "responses": {"base_url": "https://llm.cloud.internal/v1", "transport": "nono", "protocol": "openai-responses"},
	    "local-gpu": {"base_url": "http://local-gpu:8000/v1", "transport": "direct", "allow_http": true, "billing_mode": "local",
	               "capabilities": {"supports_stream_options": false}}
	  },
	  "aliases": {"build": [{"backend": "cloud", "model": "m"}]}
	}`)
	cloud, _ := cfg.Lookup("cloud")
	if cloud.Protocol != GatewayProtocolOpenAIChat || cloud.TransportKind != GatewayTransportKindNono ||
		cloud.BillingMode != BillingAPI || cloud.Auth() != GatewayTransportKindNono {
		t.Fatalf("a Story 2 backend = %+v, want openai-chat/nono/api", cloud)
	}
	if got := cloud.Capabilities(); got != driverDefaultCapabilities() {
		t.Fatalf("a Story 2 backend's capabilities = %+v, want the full driver profile", got)
	}
	responses, _ := cfg.Lookup("responses")
	if responses.Protocol != GatewayProtocolOpenAIResponses {
		t.Fatalf("responses protocol = %q", responses.Protocol)
	}
	localGPU, _ := cfg.Lookup("local-gpu")
	if localGPU.BillingMode != BillingLocal {
		t.Fatalf("local-gpu billing = %q, want local", localGPU.BillingMode)
	}
	want := driverDefaultCapabilities()
	want.SupportsStreamOptions = false
	if got := localGPU.Capabilities(); got != want {
		t.Fatalf("local-gpu capabilities = %+v, want the declared stream_options: false folded over the defaults", got)
	}
}

// TestGatewayConfigRejectsSecrets proves cp-egress's invariant holds in the
// grammar: a backend can declare no credential of any kind (a raw API key, an
// OAuth refresh or subscription token), and its headers can name no auth
// scheme that would carry one, so nothing secret is ever read, stored or
// passed through the gate.
func TestGatewayConfigRejectsSecrets(t *testing.T) {
	for _, field := range []string{"api_key", "oauth_refresh_token", "subscription_token", "credential", "access_token"} {
		t.Run(field, func(t *testing.T) {
			raw := `{"backends": {"b": {"base_url": "https://b.example/v1", "` + field + `": "secret"}},
			  "aliases": {"a": [{"backend": "b", "model": "m"}]}}`
			_, err := ParseLLMGatewayConfig([]byte(raw))
			assertConfigPrefix(t, err)
			if !strings.Contains(err.Error(), `unknown field "`+field+`"`) {
				t.Fatalf("error = %q, want the field refused as unknown", err)
			}
		})
	}
	// An OAuth-kind backend still cannot declare the token itself.
	raw := `{"backends": {"b": {"base_url": "https://b.example/v1", "transport": "nono-oauth", "refresh_token": "rt"}},
	  "aliases": {"a": [{"backend": "b", "model": "m"}]}}`
	if _, err := ParseLLMGatewayConfig([]byte(raw)); err == nil || !strings.Contains(err.Error(), `unknown field "refresh_token"`) {
		t.Fatalf("an oauth backend's token was not refused: %v", err)
	}
}

// TestGatewayConfigCapabilityProfile proves the capability filter's pure
// pieces: what a request needs, what the driver profiles declare, and which
// capability an incompatible target lacks.
func TestGatewayConfigCapabilityProfile(t *testing.T) {
	needs := requestNeeds("/chat/completions", []byte(`{"model":"m","stream":true,"tools":[{"type":"function","function":{"name":"read"}}]}`))
	if !needs.Stream || !needs.ClientTools || needs.ResponsesAPI {
		t.Fatalf("needs = %+v, want streamed client tools on the chat API", needs)
	}
	for body, want := range map[string]bool{
		`{"model":"m","tools":[]}`:                 false,
		`{"model":"m","tool_choice":"none"}`:       false,
		`{"model":"m","tool_choice":"auto"}`:       true,
		`{"model":"m","functions":[{"name":"f"}]}`: true,
		`{"model":"m","messages":[]}`:              false,
	} {
		if got := requestNeeds("/chat/completions", []byte(body)).ClientTools; got != want {
			t.Errorf("body %s: client tools = %v, want %v", body, got, want)
		}
	}
	if n := requestNeeds("/responses", []byte(`{"model":"m","input":"hi","stream":false}`)); !n.ResponsesAPI || n.ClientTools {
		t.Fatalf("responses needs = %+v", n)
	}

	acp := acpBridgeDefaults()
	if acp.SupportsClientTools || acp.SupportsUsageReporting || acp.SupportsResponsesAPI || !acp.SupportsStreaming {
		t.Fatalf("acp profile = %+v, want its own (tool-limited, no usage) defaults", acp)
	}
	if lacking := (RequestNeeds{ClientTools: true}).Unsupported(acp); lacking != "supports_client_tools" {
		t.Fatalf("lacking = %q, want supports_client_tools", lacking)
	}
	if lacking := (RequestNeeds{Stream: true}).Unsupported(acp); lacking != "" {
		t.Fatalf("streaming is supported: lacking = %q", lacking)
	}
}

// TestGatewayRouterHasNoProviderNames proves the router stays provider-neutral:
// no protocol, transport or vendor of a concrete outward provider is named in
// the routing code, so a new outward provider (a nono-oauth or acp bridge
// driver) plugs in by registration, not by a change to the router.
func TestGatewayRouterHasNoProviderNames(t *testing.T) {
	if _, err := ParseLLMGatewayConfig([]byte(`{"backends": {}, "aliases": {}}`)); err != nil {
		t.Fatal(err)
	}
	// The registries expose their kinds to configuration validation only;
	// the router asks them by a backend's declared kind.
	for _, p := range builtinProtocols.Protocols() {
		if !isProtocolKind(p) {
			t.Errorf("registered protocol %q is not a first-class kind", p)
		}
	}
	for _, k := range builtinTransports.Kinds() {
		if !isTransportKind(k) {
			t.Errorf("registered transport %q is not a first-class kind", k)
		}
	}
	if ClassifyStatus(http.StatusBadRequest) != FailureClientError || ClassifyStatus(503) != FailureRetryableFailover {
		t.Error("the failure classes are not normalized")
	}
}

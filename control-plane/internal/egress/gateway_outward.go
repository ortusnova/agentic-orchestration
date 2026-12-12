package egress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
)

// This file is the outward gateway's provider abstraction: the composable,
// Go-standard-library-only interfaces that separate a backend's protocol (the
// wire shape of its API), its auth/transport (how a request reaches it and who
// holds its credential), its capabilities (what a worker may ask of it) and
// its billing mode (how its usage is priced). The gateway's router composes
// them; a new outward provider is a registration, not a change to the router:
//
//	canonical request -> OutwardDriver (protocol) -> OutwardTransport (auth)
//	                  -> canonical stream/usage -> BillingMode (metering)
//
// cp-egress holds no real credential of any kind: a transport that needs one
// delegates to unmodified nono (which injects it) or to an isolated endpoint
// that does, never by cp-egress reading, storing or passing through a raw API
// key, an OAuth refresh token or a subscription token, and never by spawning
// an external CLI process.

// GatewayProtocol names the wire protocol a backend's driver speaks: the
// shape of the endpoint's requests and responses, independent of who holds
// its credential.
type GatewayProtocol string

const (
	// GatewayProtocolOpenAIChat is the OpenAI chat completions API.
	GatewayProtocolOpenAIChat GatewayProtocol = "openai-chat"
	// GatewayProtocolOpenAIResponses is the OpenAI responses API.
	GatewayProtocolOpenAIResponses GatewayProtocol = "openai-responses"
	// GatewayProtocolAnthropicMessages is Anthropic's messages API.
	GatewayProtocolAnthropicMessages GatewayProtocol = "anthropic-messages"
	// GatewayProtocolBedrockConverse is Amazon Bedrock Runtime's Converse /
	// ConverseStream API.
	GatewayProtocolBedrockConverse GatewayProtocol = "bedrock-converse"
	// GatewayProtocolGeminiGenerate is Gemini's generateContent API.
	GatewayProtocolGeminiGenerate GatewayProtocol = "gemini-generate"
	// GatewayProtocolACPBridge is an isolated ACP bridge endpoint (an agent
	// CLI wrapped in an ACP server behind its own endpoint, such as an
	// "agy acp" bridge): a bridging protocol declared by a driver, with no
	// CLI process in cp-egress.
	GatewayProtocolACPBridge GatewayProtocol = "acp-bridge"
)

// GatewayTransportKind names how a backend's requests reach it and who holds
// its credential. nono and direct are the kinds Story 2 shipped; nono-oauth
// and acp-endpoint are the kinds reserved for outward providers whose
// credential or process lives outside cp-egress.
type GatewayTransportKind string

// GatewayBillingMode is how an outward backend's usage is priced and
// accounted.
type GatewayBillingMode string

const (
	// BillingAPI bills an upstream API per token at the pricing table's
	// rates: the marginal USD of the call.
	BillingAPI GatewayBillingMode = "api"
	// BillingMetered is the legacy spelling of BillingAPI, accepted on input
	// and normalized to BillingAPI.
	BillingMetered GatewayBillingMode = "metered"
	// BillingLocal marks a local inference server: its own hardware cost is
	// not marginal API spend (cost_usd is omitted/null), while still enforcing
	// token, request and runaway limits.
	BillingLocal GatewayBillingMode = "local"
	// BillingSubscription marks a subscription-backed endpoint (a seat or a
	// plan's API): cost_usd is omitted/null while token, request, runaway
	// limits, and rolling per-(provider, account, model) windows are tracked.
	BillingSubscription GatewayBillingMode = "subscription"
)

// DefaultGatewayBillingMode is the mode the gateway's own OpenAI-compatible
// endpoint's usage is priced as when a backend declares none.
const DefaultGatewayBillingMode = BillingAPI

// FailureClass is an outward failure normalized to what the gateway must do
// about it, whatever the protocol that reported it.
type FailureClass string

const (
	// FailureNone is no failure: the target served.
	FailureNone FailureClass = ""
	// FailureRetryableFailover is a failure another target of the alias may
	// serve: a dial or transport error, a quota or rate limit the target
	// hit (a subscription's included), a pre-stream 5xx, and an auth or
	// configuration problem of this target's credential.
	FailureRetryableFailover FailureClass = "retryable_failover"
	// FailureAuthConfigError is a target whose credential or configuration
	// is wrong: it fails over, and unlike a transient failure it opens its
	// circuit at once, because no retry of its sends fix it.
	FailureAuthConfigError FailureClass = "auth_config_error"
	// FailureClientError is the worker's own error (a malformed request, a
	// context too long): it is served as it is, never failed over.
	FailureClientError FailureClass = "client_error"
	// FailureQuotaOrRunawayStop is the gate's own fail-closed stop (a hard
	// token/USD ceiling, a runaway loop): it is answered 429 with the
	// stop reason, never failed over.
	FailureQuotaOrRunawayStop FailureClass = "quota_or_runaway_stop"
)

// FailureClasses returns the normalized failure classes, Failover last.
func FailureClasses() []FailureClass {
	return []FailureClass{FailureRetryableFailover, FailureAuthConfigError, FailureClientError, FailureQuotaOrRunawayStop}
}

// Valid reports whether c is one of the normalized classes (or none).
func (c FailureClass) Valid() bool {
	switch c {
	case FailureNone, FailureRetryableFailover, FailureAuthConfigError, FailureClientError, FailureQuotaOrRunawayStop:
		return true
	}
	return false
}

// FailsOver reports whether a failure of class c must try the alias's next
// compatible target: the two classes a send-side problem of the target itself
// causes. The gate's own stop and the worker's own error are never retried.
func (c FailureClass) FailsOver() bool {
	return c == FailureRetryableFailover || c == FailureAuthConfigError
}

// TripsCircuit reports whether a failure of class c opens (or extends) the
// target's health circuit. An auth/config error opens it at once: the
// target's credential is wrong, and only an operator can fix it.
func (c FailureClass) TripsCircuit() bool {
	return c == FailureRetryableFailover || c == FailureAuthConfigError
}

// AuthConfigError is the error an OutwardTransport or OutwardDriver returns
// when a backend's credential or configuration is wrong, so the router
// classifies it as FailureAuthConfigError (failing over at once and opening
// the target's circuit) rather than a transient failure.
type AuthConfigError struct {
	// Backend is the backend whose credential or config is wrong.
	Backend string
	// Detail is a credential-free explanation.
	Detail string
}

func (e *AuthConfigError) Error() string {
	return fmt.Sprintf("backend %q has an auth or configuration error: %s", e.Backend, e.Detail)
}

// BackendCapabilities is what a backend can do, declared by its config and
// completable by its driver, so the router never sends a target a request it
// cannot honour (and never silently drops what the request declared).
type BackendCapabilities struct {
	// SupportsStreaming: the backend streams responses.
	SupportsStreaming bool `json:"supports_streaming"`
	// SupportsStreamOptions: the backend accepts OpenAI's stream_options
	// (such as include_usage), so the gateway asks for usage chunks.
	SupportsStreamOptions bool `json:"supports_stream_options"`
	// SupportsResponsesAPI: the backend serves the OpenAI responses API.
	SupportsResponsesAPI bool `json:"supports_responses_api"`
	// SupportsClientTools: the backend accepts client-defined tool
	// definitions (OpenAI tools, Anthropic tools, ...). A backend that
	// cannot, such as an ACP bridge whose agent brings its own, is skipped
	// for a request that declares tools.
	SupportsClientTools bool `json:"supports_client_tools"`
	// SupportsUsageReporting: the backend reports token usage, which the
	// gateway meters. Without it, the gateway conservatively estimates
	// tokens and warns.
	SupportsUsageReporting bool `json:"supports_usage_reporting"`
	// SupportsAnthropicMessages: the backend serves native Anthropic Messages
	// requests without flattening to OpenAI chat.
	SupportsAnthropicMessages bool `json:"supports_anthropic_messages,omitempty"`
	// SupportsBedrockConverse: the backend serves native Amazon Bedrock
	// Converse / ConverseStream requests without flattening to OpenAI chat.
	SupportsBedrockConverse bool `json:"supports_bedrock_converse,omitempty"`
}

// declaresCapabilities is the declarative (config) shape: each field optional,
// so an omitted one keeps the driver's default.
type declaresCapabilities struct {
	SupportsStreaming         *bool `json:"supports_streaming"`
	SupportsStreamOptions     *bool `json:"supports_stream_options"`
	SupportsResponsesAPI      *bool `json:"supports_responses_api"`
	SupportsClientTools       *bool `json:"supports_client_tools"`
	SupportsUsageReporting    *bool `json:"supports_usage_reporting"`
	SupportsAnthropicMessages *bool `json:"supports_anthropic_messages"`
	SupportsBedrockConverse   *bool `json:"supports_bedrock_converse"`
}

// driverDefaultCapabilities is the capability profile of the OpenAI-compatible
// drivers: it is exactly Story 2's behavior, where every declared backend was
// assumed to speak the OpenAI protocol, accept stream_options and report usage.
func driverDefaultCapabilities() BackendCapabilities {
	return BackendCapabilities{
		SupportsStreaming:      true,
		SupportsStreamOptions:  true,
		SupportsResponsesAPI:   true,
		SupportsClientTools:    true,
		SupportsUsageReporting: true,
	}
}

// Normalize folds the config's declared capabilities over profile: a field the
// config declares wins, a field it omits keeps the profile's value. So an
// OpenAI driver defaults to Story 2's full profile, and a driver such as an
// ACP bridge defaults to its own narrower one, while either can be narrowed or
// widened by the configuration.
func (d declaresCapabilities) Normalize(profile BackendCapabilities) BackendCapabilities {
	set := func(declared, def *bool) {
		if declared != nil {
			*def = *declared
		}
	}
	out := profile
	set(d.SupportsStreaming, &out.SupportsStreaming)
	set(d.SupportsStreamOptions, &out.SupportsStreamOptions)
	set(d.SupportsResponsesAPI, &out.SupportsResponsesAPI)
	set(d.SupportsClientTools, &out.SupportsClientTools)
	set(d.SupportsUsageReporting, &out.SupportsUsageReporting)
	set(d.SupportsAnthropicMessages, &out.SupportsAnthropicMessages)
	set(d.SupportsBedrockConverse, &out.SupportsBedrockConverse)
	return out
}

// RequestNeeds is what a worker's request requires of a backend: the
// capabilities the router filters targets by before dialing.
type RequestNeeds struct {
	// Stream: the request asks for a streamed response.
	Stream bool
	// StreamOptions: the request asks for OpenAI stream options.
	StreamOptions bool
	// ResponsesAPI: the request is an OpenAI responses API call.
	ResponsesAPI bool
	// AnthropicMessages: the request is a native Anthropic Messages API call.
	AnthropicMessages bool
	// BedrockConverse: the request is a native Amazon Bedrock Converse API call.
	BedrockConverse bool
	// ClientTools: the request declares client-defined tools.
	ClientTools bool
}

// responsesSuffix is the responses service endpoint's tail.
const responsesSuffix = "/responses"

func isAnthropicMessagesPath(p string) bool {
	return p == "/messages" || p == "/v1/messages"
}

func isBedrockConverseStreamPath(p string) bool {
	return strings.HasPrefix(p, "/model/") && strings.HasSuffix(p, "/converse-stream")
}

func isBedrockConversePath(p string) bool {
	return strings.HasPrefix(p, "/model/") && (strings.HasSuffix(p, "/converse") || strings.HasSuffix(p, "/converse-stream"))
}

// requestNeeds inspects an incoming gateway JSON request body and path for
// what it requires of a backend.
func requestNeeds(path string, body []byte) RequestNeeds {
	return requestNeedsIn(path, body, false)
}

// requestBodyNeeds inspects a JSON request body for what it requires of a
// backend that serves its own endpoint path (the TLS-MITM path).
func requestBodyNeeds(path string, body []byte) RequestNeeds {
	return requestNeedsIn(path, body, true)
}

// requestNeedsIn inspects a JSON request body and path for what it requires of
// a backend. streamOptions is true when the request declares OpenAI
// stream_options, or (addedByGateway) when the gateway's own preparation added
// them: only a declared one is the worker's requirement.
func requestNeedsIn(path string, body []byte, addedByGateway bool) RequestNeeds {
	var needs RequestNeeds
	needs.ResponsesAPI = strings.HasSuffix(path, responsesSuffix)
	needs.AnthropicMessages = isAnthropicMessagesPath(path)
	needs.BedrockConverse = isBedrockConversePath(path)
	if isBedrockConverseStreamPath(path) {
		needs.Stream = true
	}
	var obj map[string]any
	if len(body) > 0 && json.Unmarshal(body, &obj) == nil {
		if s, ok := obj["stream"].(bool); ok {
			needs.Stream = s
		}
		_, hasOptions := obj["stream_options"]
		needs.StreamOptions = hasOptions && !addedByGateway
		needs.ClientTools = declaresTools(obj)
	}
	return needs
}

// declaresTools reports whether an OpenAI, Anthropic, or Bedrock request object
// declares client-defined tools: a non-empty tools list, a tool choice,
// Bedrock toolConfig, or a Responses API's hosted-tool declarations. A "none"
// tool choice declares no tools.
func declaresTools(obj map[string]any) bool {
	if v, ok := obj["tools"]; ok && v != nil {
		if list, isList := v.([]any); !isList || len(list) > 0 {
			return true
		}
	}
	if v, ok := obj["tools"].([]map[string]any); ok && len(v) > 0 {
		return true
	}
	if choice, ok := obj["tool_choice"].(string); ok {
		return choice != "" && choice != "none"
	}
	if obj["tool_choice"] != nil {
		return true
	}
	if tc, ok := obj["toolConfig"].(map[string]any); ok {
		if tools, ok := tc["tools"].([]any); ok && len(tools) > 0 {
			return true
		}
		if tc["toolChoice"] != nil {
			return true
		}
	}
	for _, key := range []string{"functions", "web_search", "web_search_preview", "code_interpreter", "file_search", "computer_use_preview"} {
		if v, ok := obj[key]; ok && v != nil {
			return true
		}
	}
	return false
}

// Unsupported names the first capability needs requires of caps that the
// backend lacks, empty when the backend is compatible.
func (needs RequestNeeds) Unsupported(caps BackendCapabilities) string {
	switch {
	case needs.Stream && !caps.SupportsStreaming:
		return "supports_streaming"
	case needs.StreamOptions && !caps.SupportsStreamOptions:
		return "supports_stream_options"
	case needs.ResponsesAPI && !caps.SupportsResponsesAPI:
		return "supports_responses_api"
	case needs.AnthropicMessages && !caps.SupportsAnthropicMessages:
		return "supports_anthropic_messages"
	case needs.BedrockConverse && !caps.SupportsBedrockConverse:
		return "supports_bedrock_converse"
	case needs.ClientTools && !caps.SupportsClientTools:
		return "supports_client_tools"
	}
	return ""
}

// CanonicalRequest is a request the gateway forwards, independent of the
// protocol that ultimately carries it: the OpenAI-shaped body the worker sent
// (rewritten to the serving target's model), the gateway endpoint path and the
// worker's non-secret headers.
type CanonicalRequest struct {
	// Method is the HTTP method, POST for the gateway's endpoints.
	Method string
	// Path is the gateway endpoint the worker asked for, under /v1/llm.
	Path string
	// Body is the OpenAI-shaped JSON body, alias already rewritten.
	Body []byte
	// Header carries the worker's non-secret request headers.
	Header map[string][]string
	// Needs is what the worker's request requires of a backend.
	Needs RequestNeeds
}

// CanonicalStreamEvent is one event of a canonical response the worker
// receives: a chunk as its OpenAI-compatible client gets it. A non-OpenAI
// driver translates its protocol's answer into these events, and the gateway
// frames them.
type CanonicalStreamEvent struct {
	// Event is the SSE "event:" name, when the protocol frames events.
	Event string
	// Data is the chunk body.
	Data []byte
	// SSE frames Data as a server-sent "data:" line; false sends it as a
	// plain body (a non-streaming JSON answer).
	SSE bool
	// Usage, when non-nil, is the token usage the event reports.
	Usage *UsageTokens
}

// UsageReport is how a backend's usage is billed: the tokens it reports and
// the billing mode they are priced under.
type UsageReport struct {
	// Usage is the tokens of the call.
	Usage UsageTokens
	// Billing is the serving target's billing mode.
	Billing GatewayBillingMode
	// Estimated: the backend reports no usage, and the counts are the
	// gateway's conservative estimate (supports_usage_reporting: false).
	Estimated bool
}

// CostUSD returns the marginal USD of the report at the pricing table's rates
// for model: nil for a local or subscription backend (never fake $0.0000), and
// a non-nil pointer to the priced cost of the tokens for an api backend. Every
// billing mode still counts tokens.
func (r UsageReport) CostUSD(p *PricingConfig, model string) *float64 {
	if r.Billing.Normalize() != BillingAPI {
		return nil
	}
	c := p.CostUSD(model, r.Usage)
	return &c
}

// ParseBillingMode parses a declared billing_mode value ("api", "subscription",
// "local", or legacy "metered" normalized to "api").
func ParseBillingMode(raw string) (GatewayBillingMode, bool) {
	switch GatewayBillingMode(strings.TrimSpace(raw)) {
	case BillingAPI, BillingMetered:
		return BillingAPI, true
	case BillingLocal:
		return BillingLocal, true
	case BillingSubscription:
		return BillingSubscription, true
	default:
		return "", false
	}
}

// Normalize returns the canonical billing mode for b, mapping legacy "metered"
// and unknown/empty values to BillingAPI.
func (b GatewayBillingMode) Normalize() GatewayBillingMode {
	if mode, ok := ParseBillingMode(string(b)); ok {
		return mode
	}
	return DefaultGatewayBillingMode
}

// Valid reports whether b is a declared billing mode (including legacy "metered").
func (b GatewayBillingMode) Valid() bool {
	_, ok := ParseBillingMode(string(b))
	return ok
}

// BillingModes returns the canonical declared billing modes, sorted.
func BillingModes() []GatewayBillingMode {
	out := []GatewayBillingMode{BillingAPI, BillingLocal, BillingSubscription}
	slices.Sort(out)
	return out
}

// OutwardDriver is a protocol driver: it translates a canonical request to its
// protocol's shape and translates the backend's answer back. A driver is pure
// translation: it holds no credential and spawns no process.
type OutwardDriver interface {
	// Protocol is the driver's registered kind.
	Protocol() GatewayProtocol
	// DefaultCapabilities is the driver's own capability profile, which a
	// backend's declared capabilities are folded over.
	DefaultCapabilities() BackendCapabilities
	// ServicePath is the endpoint path a gateway request takes on the
	// backend, given the gateway's endpoint path.
	ServicePath(gatewayPath string) (string, error)
	// EncodeRequest returns the body the backend receives, its model
	// rewritten to the serving target's upstream model.
	EncodeRequest(req *CanonicalRequest, model string) ([]byte, error)
	// DecodeResponse translates a backend's complete non-streaming answer
	// into canonical events (typically one JSON event).
	DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error)
}

// OutwardStreamDriver is the optional interface of a protocol driver whose
// backend streams in another wire format: DecodeStream translates a streamed
// backend body into canonical events.
type OutwardStreamDriver interface {
	DecodeStream(body io.Reader) ([]CanonicalStreamEvent, error)
}

// OutwardOptionDriver is the optional interface of a driver whose protocol has
// no OpenAI request options: Sanitize drops, from a canonical request's OpenAI
// shape, the fields its protocol cannot carry (a stream_options the gateway
// itself added, say) before it is translated. The gateway never routes around
// such a backend for an option the driver can drop; it only fails closed for
// what the worker declared and the backend cannot honour (tools, streaming,
// the responses API).
type OutwardOptionDriver interface {
	Sanitize(body []byte, needs RequestNeeds) ([]byte, RequestNeeds, error)
}

// OutwardPathChecker is an optional interface of a protocol-native driver that
// declares which incoming gateway paths it can natively serve without
// flattening requests across incompatible wire protocols.
type OutwardPathChecker interface {
	SupportsGatewayPath(gatewayPath string) bool
}

// OutwardTargetPathDriver is an optional interface of a protocol driver whose
// upstream URL path embeds the resolved upstream model ID (such as Amazon
// Bedrock Converse's /model/{modelId}/converse and /converse-stream).
type OutwardTargetPathDriver interface {
	TargetPath(gatewayPath, model string) (path, rawPath string, err error)
}

// OutwardResponse is one complete backend answer, as a driver sees it after
// the router classified its status.
type OutwardResponse struct {
	// StatusCode is the backend's HTTP status.
	StatusCode int
	// ContentType is the backend's Content-Type.
	ContentType string
	// Body is the backend's complete body.
	Body []byte
}

// OutwardTransport is an auth/transport strategy: how a backend's request
// reaches it, and who holds its credential.
type OutwardTransport interface {
	// Kind is the transport's registered kind.
	Kind() GatewayTransportKind
	// RoundTrip sends out to be over this transport. A transport that needs
	// a credential never sets it itself from anything cp-egress holds: it
	// sends the request through nono, which injects it, or to an isolated
	// endpoint on the gate's own network. An AuthConfigError classifies a
	// misconfiguration.
	RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error)
}

// gatewayDriver is the driver a backend's protocol names: the registry's, or
// the OpenAI chat driver of a config that declares no protocol, which is
// exactly Story 2's behavior.
func gatewayDriver(r *protocolRegistry, be GatewayBackend) (OutwardDriver, bool) {
	return r.Lookup(be.Protocol)
}

// gatewayTransport is the transport a backend names, from r.
func gatewayTransport(r *transportRegistry, be GatewayBackend) (OutwardTransport, bool) {
	return r.Lookup(be.Auth())
}

// protocolRegistry maps protocol kinds to drivers.
type protocolRegistry struct {
	drivers map[GatewayProtocol]OutwardDriver
}

// transportRegistry maps transport kinds to transports.
type transportRegistry struct {
	transports map[GatewayTransportKind]OutwardTransport
}

// builtinProtocols is the process-wide registry of protocol drivers: native
// passthrough drivers for openai-chat, openai-responses, anthropic-messages,
// and bedrock-converse. Unimplemented kinds (gemini-generate, acp-bridge)
// continue to fail closed at startup until registered.
var builtinProtocols = func() *protocolRegistry {
	return newProtocolRegistry(
		openAIChatDriver{},
		openAIResponsesDriver{},
		anthropicMessagesDriver{},
		bedrockConverseDriver{},
	)
}()

// builtinTransports is the process-wide registry of auth/transports:
// unmodified nono (static API keys and Bedrock API keys), direct (local HTTP
// inference), Go-stdlib aws-sigv4 (Bedrock IAM/STS), and OpenBao-backed
// oauth-refresh (HTTP OAuth subscriptions). nono-oauth and acp-endpoint fail
// closed until their implementations are registered.
var builtinTransports = func() *transportRegistry {
	r := &transportRegistry{transports: map[GatewayTransportKind]OutwardTransport{}}
	r.Register(nonoTransport{})
	r.Register(directTransport{})
	r.Register(awsSigV4Transport{})
	r.Register(oauthRefreshTransport{})
	return r
}()

func newProtocolRegistry(drivers ...OutwardDriver) *protocolRegistry {
	r := &protocolRegistry{drivers: map[GatewayProtocol]OutwardDriver{}}
	for _, d := range drivers {
		r.Register(d)
	}
	return r
}

// Register adds a driver, replacing any driver of the same protocol.
func (r *protocolRegistry) Register(d OutwardDriver) {
	if d == nil {
		return
	}
	r.drivers[d.Protocol()] = d
}

// Lookup returns the driver of protocol p.
func (r *protocolRegistry) Lookup(p GatewayProtocol) (OutwardDriver, bool) {
	d, ok := r.drivers[p]
	return d, ok
}

// Protocols returns the registered protocol kinds, sorted.
func (r *protocolRegistry) Protocols() []GatewayProtocol {
	out := make([]GatewayProtocol, 0, len(r.drivers))
	for p := range r.drivers {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// Register adds a transport, replacing any transport of the same kind.
func (r *transportRegistry) Register(t OutwardTransport) {
	if t == nil {
		return
	}
	r.transports[t.Kind()] = t
}

// Lookup returns the transport of kind k.
func (r *transportRegistry) Lookup(k GatewayTransportKind) (OutwardTransport, bool) {
	t, ok := r.transports[k]
	return t, ok
}

// Kinds returns the registered transport kinds, sorted.
func (r *transportRegistry) Kinds() []GatewayTransportKind {
	out := make([]GatewayTransportKind, 0, len(r.transports))
	for k := range r.transports {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// isProtocolKind reports whether p is a first-class protocol kind the
// configuration grammar accepts, registered or not.
func isProtocolKind(p GatewayProtocol) bool {
	switch p {
	case GatewayProtocolOpenAIChat, GatewayProtocolOpenAIResponses,
		GatewayProtocolAnthropicMessages, GatewayProtocolBedrockConverse,
		GatewayProtocolGeminiGenerate, GatewayProtocolACPBridge:
		return true
	}
	return false
}

// isTransportKind reports whether k is a first-class transport kind the
// configuration grammar accepts, registered or not.
func isTransportKind(k GatewayTransportKind) bool {
	switch k {
	case GatewayTransportKindNono, GatewayTransportKindDirect,
		GatewayTransportKindAWSSigV4, GatewayTransportKindOAuthRefresh,
		GatewayTransportKindNonoOAuth, GatewayTransportKindACPEndpoint:
		return true
	}
	return false
}

// ClassifyStatus normalizes the HTTP status a backend answered before its body
// was committed to a FailureClass: 401 is an upstream auth/config error (the
// worker already authenticated to cp-egress, so an upstream 401 means the
// backend's credential or session failed); 5xx and 429 fail over; 408 is the
// worker's own timeout, as any other 4xx is the worker's error, served as it
// is.
func ClassifyStatus(status int) FailureClass {
	switch {
	case status == http.StatusUnauthorized:
		return FailureAuthConfigError
	case status == http.StatusRequestTimeout:
		return FailureClientError
	case status >= 500, status == http.StatusTooManyRequests:
		return FailureRetryableFailover
	case status >= 400:
		return FailureClientError
	}
	return FailureNone
}

// ClassifyError normalizes a transport or dial error, a driver's error or a
// stream's to its FailureClass. A nono CONNECT refusal for a gateway backend
// (such as 403 host policy or 407 proxy auth) is an auth/configuration error of
// that backend target, not the provider-blind worker's client error, so it
// opens the target's circuit and fails over without leaking nono internals.
func ClassifyError(err error) FailureClass {
	if err == nil {
		return FailureNone
	}
	if _, ok := errors.AsType[*AuthConfigError](err); ok {
		return FailureAuthConfigError
	}
	if nce, ok := errors.AsType[*nonoConnectError](err); ok {
		switch {
		case nce.status >= 500, nce.status == http.StatusTooManyRequests:
			return FailureRetryableFailover
		default:
			return FailureAuthConfigError
		}
	}
	if ge, ok := errors.AsType[*GatewayError](err); ok {
		if ge.Status == http.StatusTooManyRequests {
			return FailureQuotaOrRunawayStop
		}
		return FailureClientError
	}
	return FailureRetryableFailover
}

// EstimateTokensFromLengths conservatively estimates input and output tokens
// from byte lengths at four bytes per token, rounded up, so the estimate never
// under-counts.
func EstimateTokensFromLengths(requestBytes, responseBytes int64) UsageTokens {
	return estimateTokensFromLengths(requestBytes, responseBytes)
}

// estimateTokensFromLengths conservatively estimates input and output tokens
// from byte lengths at four bytes per token, rounded up, so the estimate never
// under-counts.
func estimateTokensFromLengths(requestBytes, responseBytes int64) UsageTokens {
	const bytesPerToken = 4
	var input, output int64
	if requestBytes > 0 {
		input = (requestBytes + bytesPerToken - 1) / bytesPerToken
	}
	if responseBytes > 0 {
		output = (responseBytes + bytesPerToken - 1) / bytesPerToken
	}
	return UsageTokens{InputTokens: input, OutputTokens: output}
}

// EstimateTokens conservatively estimates the usage of a request and its
// answer from their byte lengths, for a backend that does not report usage
// (supports_usage_reporting: false): roughly four bytes per token, rounded up,
// so the estimate never under-counts. A stream's answer length may be unknown
// in advance; an empty response is counted as the request alone.
func EstimateTokens(requestBody, responseBody []byte) UsageTokens {
	return estimateTokensFromLengths(int64(len(requestBody)), int64(len(responseBody)))
}

// countedTokens returns the tokens a served request is accounted. A backend
// that reports usage is counted exactly; one that reports none is counted at a
// conservative at-least count: the estimate when non-zero, and one token
// otherwise, so a subscription or local backend always adds to the token
// ceiling it is enforced against, and runaway loops are always visible.
func countedTokens(reported UsageTokens, supportsUsageReporting bool, estimate *UsageTokens) (UsageTokens, bool) {
	if supportsUsageReporting {
		return reported, false
	}
	if estimate != nil && estimate.Total() > 0 {
		return *estimate, true
	}
	return UsageTokens{OutputTokens: 1}, true
}

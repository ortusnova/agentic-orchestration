package egress

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

// GatewayPath is where cp-egress serves the OpenAI-compatible model catalog of
// its configured logical aliases, and where a worker checks the aliases exist.
// It never lists upstream model IDs, backend URLs or vendor names.
const GatewayPath = "/v1/llm/models"

// maxGatewayConfigBytes caps the declarative gateway configuration file.
const maxGatewayConfigBytes = 1 << 20

// GatewayTransport names how a backend's requests reach it.
type GatewayTransport string

const (
	// GatewayTransportNono sends the backend's traffic through unmodified
	// nono, which injects the backend's credential: the default.
	GatewayTransportNono GatewayTransport = "nono"
	// GatewayTransportDirect sends the backend's traffic from cp-egress
	// itself, without nono.
	GatewayTransportDirect GatewayTransport = "direct"
)

// The transport kinds are the OutwardTransport registry's kinds: the two
// Story 2 shipped, and the two reserved for outward providers whose credential
// or process lives outside cp-egress (an OAuth-managed endpoint, and an
// isolated ACP endpoint such as an "agy acp" bridge). Their transports are
// follow-up stories' implementations; declaring one before it is registered
// fails closed at startup, naming the backend.
const (
	// GatewayTransportKindNono is unmodified nono, which injects the key.
	GatewayTransportKindNono GatewayTransportKind = GatewayTransportKind(GatewayTransportNono)
	// GatewayTransportKindDirect is cp-egress's own dial to an internal
	// endpoint with no credential of the gate's.
	GatewayTransportKindDirect GatewayTransportKind = GatewayTransportKind(GatewayTransportDirect)
	// GatewayTransportKindAWSSigV4 signs upstream requests (such as Amazon
	// Bedrock Converse) with Go-stdlib AWS Signature Version 4 using IAM/STS
	// credentials managed strictly inside cp-egress.
	GatewayTransportKindAWSSigV4 GatewayTransportKind = "aws-sigv4"
	// GatewayTransportKindOAuthRefresh injects OAuth 2.0 access tokens backed
	// by OpenBao KV with automatic refresh-token rotation inside cp-egress.
	GatewayTransportKindOAuthRefresh GatewayTransportKind = "oauth-refresh"
	// GatewayTransportKindNonoOAuth is nono holding and refreshing an OAuth
	// credential; cp-egress never sees the refresh token.
	GatewayTransportKindNonoOAuth GatewayTransportKind = "nono-oauth"
	// GatewayTransportKindACPEndpoint is an isolated ACP endpoint that runs
	// its own agent process; cp-egress never spawns a CLI.
	GatewayTransportKindACPEndpoint GatewayTransportKind = "acp-endpoint"
)

// gatewayName is the shape a backend or alias name takes: lower-case letters,
// digits, '.', '_' and '-' only, so a name is never a URL, a host or a model ID
// of some vendor.
var gatewayName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// GatewayBackend is a named upstream the gateway forwards to: an external API
// or a local inference server. It carries no vendor assumption: only a base URL
// and how the traffic reaches it.
type GatewayBackend struct {
	// Name is the backend's declared name.
	Name string
	// BaseURL is the backend's base URL, e.g. "https://llm.internal/v1".
	BaseURL string
	// Protocol is the wire protocol its driver speaks: openai-chat (the
	// default) or openai-responses, or a first-class outward kind whose
	// driver a follow-up story registers.
	Protocol GatewayProtocol
	// Transport is nono (through unmodified nono, which injects the
	// credential) or direct (from cp-egress itself).
	Transport GatewayTransport
	// TransportKind is the auth/transport strategy, of which Transport is
	// the Story 2 spelling.
	TransportKind GatewayTransportKind
	// BillingMode is how its usage is priced: api (the default, accepting
	// legacy "metered" normalized to "api"), local or subscription.
	BillingMode GatewayBillingMode
	// SubscriptionWindow optionally configures the rolling token accounting
	// window duration for subscription-billed backends (e.g., 5h).
	SubscriptionWindow time.Duration
	// EstimatedWindowTokens optionally seeds an expected per-window token
	// capacity hint for subscription-billed backends.
	EstimatedWindowTokens int64
	// Account optionally labels the non-secret provider account (e.g. "work"
	// or "primary") for per-(provider, account, model) token windows.
	Account string
	// DeclaredCapabilities are the capabilities the config declares; any it
	// omits keep the driver's default.
	DeclaredCapabilities declaresCapabilities
	// UpstreamHost is the host nono's CONNECT and TLS verification use when
	// it differs from BaseURL's host, as for a name that resolves on the
	// gate but is dialed by its own name.
	UpstreamHost string
	// Headers are non-secret headers the gateway sets on every request to
	// this backend, such as the placeholder a nono route replaces with the
	// backend's real credential. They never carry a real credential.
	Headers map[string]string
	// Timeout bounds one dial to this backend, over the client request's
	// context; 0 keeps DefaultGatewayTimeout.
	Timeout time.Duration
	// AllowHTTP permits a plain-HTTP base_url. Only a direct backend on a
	// declared internal network may use one: a nono-transport backend is
	// external and must be https.
	AllowHTTP bool
	// SigV4 configures AWS SigV4 request signing when TransportKind is aws-sigv4.
	SigV4 *GatewaySigV4Config
	// OAuth configures OpenBao-backed OAuth token refresh when TransportKind is oauth-refresh.
	OAuth *GatewayOAuthConfig
	// MatryoshkaDimensions is the opt-in allowlist of Matryoshka embedding
	// dimensions this backend supports when an upstream returns full native
	// vectors without honoring the request's "dimensions" field. Empty means
	// the gateway never silently truncates embeddings for this backend.
	MatryoshkaDimensions []int
}

// Auth returns the backend's auth/transport kind: how its request reaches it,
// and who holds its credential. A backend built without one (a test's, or an
// older value) is Story 2's nono backend.
func (be GatewayBackend) Auth() GatewayTransportKind {
	if be.TransportKind == "" {
		if be.Transport == GatewayTransportDirect {
			return GatewayTransportKindDirect
		}
		return GatewayTransportKindNono
	}
	return be.TransportKind
}

// Capabilities returns the backend's effective capabilities: its driver's
// defaults, folded over by the declared fields.
func (be GatewayBackend) Capabilities() BackendCapabilities {
	return gatewayOutwardCapabilities(builtinProtocols, be)
}

// GatewayTarget is one step of an alias's ordered resolution: the backend and
// the upstream model ID there.
type GatewayTarget struct {
	// Backend names a declared backend.
	Backend string
	// Model is the upstream model ID the alias rewrites the request's model to.
	Model string
}

// GatewayAlias maps a logical model alias (build, review, fast, local, ...) to
// an ordered, non-empty list of targets. Resolution tries them in order.
type GatewayAlias struct {
	// Name is the logical alias the worker requests.
	Name string
	// Targets are the declared steps, in order.
	Targets []GatewayTarget
}

type gatewayBackendFileEntry struct {
	BaseURL               string                 `json:"base_url"`
	Protocol              string                 `json:"protocol"`
	Transport             string                 `json:"transport"`
	Auth                  string                 `json:"auth"`
	BillingMode           string                 `json:"billing_mode"`
	SubscriptionWindow    string                 `json:"subscription_window"`
	EstimatedWindowTokens int64                  `json:"estimated_window_tokens"`
	Account               string                 `json:"account"`
	Capabilities          declaresCapabilities   `json:"capabilities"`
	UpstreamHost          string                 `json:"upstream_host"`
	Headers               map[string]string      `json:"headers"`
	Timeout               string                 `json:"timeout"`
	AllowHTTP             bool                   `json:"allow_http"`
	SigV4                 *gatewaySigV4FileEntry `json:"sigv4,omitempty"`
	OAuth                 *gatewayOAuthFileEntry `json:"oauth,omitempty"`
	MatryoshkaDimensions  []int                  `json:"matryoshka_dimensions,omitempty"`
}

// gatewayConfigFile is the declarative JSON shape of a gateway configuration.
type gatewayConfigFile struct {
	Backends map[string]gatewayBackendFileEntry `json:"backends"`
	Aliases  map[string][]struct {
		Backend string `json:"backend"`
		Model   string `json:"model"`
	} `json:"aliases"`
	System struct {
		Model string `json:"model"`
	} `json:"system"`
}

// gatewaySystemSection is the configuration key of the vendor-neutral default
// backend: the backend named "system" that every alias ends with, with the
// model named by the top-level "system" object.
const gatewaySystemSection = "system"

// LLMGatewayConfig is a loaded and validated declarative gateway configuration:
// named upstream backends and the logical aliases that map onto them.
type LLMGatewayConfig struct {
	backends map[string]GatewayBackend
	aliases  map[string]GatewayAlias
	// systemModel is the upstream model of the default backend, empty
	// without one.
	systemModel string
	// protocols and transports are the registries the config was validated
	// against: the process-wide built-ins, or a test's.
	protocols  *protocolRegistry
	transports *transportRegistry
	// declaration is the file shape the config was parsed from, kept for
	// revalidation.
	declaration gatewayConfigFile
}

// LoadLLMGatewayConfig reads path, folds a repeatable JSON object into one, and
// validates it. An empty path loads nothing (nil, nil): cp-egress behaves as
// without the flag.
func LoadLLMGatewayConfig(path string) (*LLMGatewayConfig, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path) // #nosec G304 -- the configuration names the file
	if err != nil {
		return nil, fmt.Errorf("llm gateway config: %w", err)
	}
	if len(b) > maxGatewayConfigBytes {
		return nil, fmt.Errorf("llm gateway config: %s is larger than %d bytes", path, maxGatewayConfigBytes)
	}
	return ParseLLMGatewayConfig(b)
}

// ParseLLMGatewayConfig parses and validates a declarative gateway config
// against the process-wide protocol driver and transport registries: a backend
// naming a protocol or transport no driver or transport answers fails closed
// with an error naming the backend and the kind.
func ParseLLMGatewayConfig(raw []byte) (*LLMGatewayConfig, error) {
	return parseLLMGatewayConfig(raw, builtinProtocols, builtinTransports)
}

// parseLLMGatewayConfig parses and validates raw against the given registries.
func parseLLMGatewayConfig(raw []byte, protocols *protocolRegistry, transports *transportRegistry) (*LLMGatewayConfig, error) {
	if err := rejectDuplicateKeys(raw); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var f gatewayConfigFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("llm gateway config: not the JSON object it wants: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("llm gateway config: want one JSON object and nothing after it")
	}

	cfg := &LLMGatewayConfig{
		backends:    make(map[string]GatewayBackend, len(f.Backends)),
		aliases:     make(map[string]GatewayAlias, len(f.Aliases)),
		systemModel: strings.TrimSpace(f.System.Model),
		protocols:   protocols,
		transports:  transports,
		declaration: f,
	}
	// system is the configuration key of the vendor-neutral default backend:
	// it names a backend and a model, and no alias target, so the gate alone
	// places it in every alias's order.
	if _, ok := f.Backends[gatewaySystemSection]; !ok && cfg.systemModel != "" {
		return nil, fmt.Errorf("llm gateway config: system names the model %q but no backend %q is declared", cfg.systemModel, gatewaySystemSection)
	}
	if _, ok := f.Aliases[gatewaySystemSection]; ok {
		return nil, fmt.Errorf("llm gateway config: %q is reserved for the vendor-neutral default backend and cannot name an alias", gatewaySystemSection)
	}
	for name, steps := range f.Aliases {
		for i, s := range steps {
			if strings.TrimSpace(s.Backend) == gatewaySystemSection {
				return nil, fmt.Errorf("llm gateway config: alias %q target %d names backend %q: the default backend is every alias's last target", name, i+1, gatewaySystemSection)
			}
		}
	}
	for name, b := range f.Backends {
		if err := validateGatewayName("backend", name); err != nil {
			return nil, err
		}
		be, err := validateGatewayBackend(name, b, protocols, transports)
		if err != nil {
			return nil, err
		}
		cfg.backends[name] = be
	}
	for name, steps := range f.Aliases {
		if err := validateGatewayName("alias", name); err != nil {
			return nil, err
		}
		if len(steps) == 0 {
			return nil, fmt.Errorf("llm gateway config: alias %q has no targets", name)
		}
		alias := GatewayAlias{Name: name, Targets: make([]GatewayTarget, 0, len(steps))}
		for i, s := range steps {
			backend := strings.TrimSpace(s.Backend)
			if backend == "" {
				return nil, fmt.Errorf("llm gateway config: alias %q target %d names no backend", name, i+1)
			}
			if _, ok := cfg.backends[backend]; !ok {
				return nil, fmt.Errorf("llm gateway config: alias %q target %d references undefined backend %q", name, i+1, backend)
			}
			model := strings.TrimSpace(s.Model)
			if model == "" {
				return nil, fmt.Errorf("llm gateway config: alias %q target %d names no model", name, i+1)
			}
			alias.Targets = append(alias.Targets, GatewayTarget{Backend: backend, Model: model})
		}
		cfg.aliases[name] = alias
	}
	if err := cfg.appendSystemTargets(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// appendSystemTargets appends the vendor-neutral default backend to every
// alias as its last ordered target, and declares it as the alias "system", so
// a worker reaches the configured default (whatever it is, external or local)
// without naming an upstream model ID, and a harness's system model resolves
// without a story hardcoding a provider. Without a "system" declaration
// aliases keep exactly the targets they declare.
func (c *LLMGatewayConfig) appendSystemTargets() error {
	if _, ok := c.backends[gatewaySystemSection]; !ok {
		return nil
	}
	model := strings.TrimSpace(c.systemModel)
	if model == "" {
		return fmt.Errorf("llm gateway config: backend %q declares no model: the default backend names the model every alias falls back to", gatewaySystemSection)
	}
	for name, alias := range c.aliases {
		alias.Targets = append(alias.Targets, GatewayTarget{Backend: gatewaySystemSection, Model: model})
		c.aliases[name] = alias
	}
	// The default backend is also an alias of its own name, as if declared
	// last, so a harness's system call reaches it the same way.
	if _, ok := c.aliases[gatewaySystemSection]; !ok {
		c.aliases[gatewaySystemSection] = GatewayAlias{
			Name:    gatewaySystemSection,
			Targets: []GatewayTarget{{Backend: gatewaySystemSection, Model: model}},
		}
	}
	return nil
}

// rejectDuplicateKeys reports a config that names the same key twice in the top
// object, backends or aliases: encoding/json would silently keep the last, and
// a name declared twice is ambiguous. Targets are a list, so their keys repeat.
func rejectDuplicateKeys(raw []byte) error {
	var top map[string]json.RawMessage
	// The typed decoder reports malformed JSON with its own message.
	if json.Unmarshal(raw, &top) == nil {
		if err := checkDuplicateKeys(raw, ""); err != nil {
			return err
		}
		for _, section := range []string{"backends", "aliases"} {
			body, ok := top[section]
			if !ok || bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
				continue
			}
			if err := checkDuplicateKeys(body, section); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkDuplicateKeys(body []byte, section string) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	var dupErr error
	if tok, err := dec.Token(); err == nil && tok == json.Delim('{') {
		seen := map[string]bool{}
		for dec.More() {
			keyTok, keyErr := dec.Token()
			if keyErr != nil {
				break
			}
			key, _ := keyTok.(string)
			if seen[key] {
				dupErr = fmt.Errorf("llm gateway config: duplicate key %q in %s", key, orTop(section))
				break
			}
			seen[key] = true
			var skip json.RawMessage
			if dec.Decode(&skip) != nil {
				break
			}
		}
	}
	return dupErr
}

func orTop(section string) string {
	if section == "" {
		return "the config"
	}
	return section
}

// protocolKinds returns every first-class protocol kind, sorted.
func protocolKinds() []GatewayProtocol {
	out := []GatewayProtocol{
		GatewayProtocolACPBridge,
		GatewayProtocolAnthropicMessages,
		GatewayProtocolBedrockConverse,
		GatewayProtocolGeminiGenerate,
		GatewayProtocolOpenAIChat,
		GatewayProtocolOpenAIResponses,
	}
	slices.Sort(out)
	return out
}

// transportKinds returns every first-class transport kind, sorted.
func transportKinds() []GatewayTransportKind {
	out := []GatewayTransportKind{
		GatewayTransportKindACPEndpoint,
		GatewayTransportKindAWSSigV4,
		GatewayTransportKindDirect,
		GatewayTransportKindNono,
		GatewayTransportKindNonoOAuth,
		GatewayTransportKindOAuthRefresh,
	}
	slices.Sort(out)
	return out
}

// billingModeKinds returns every declared billing mode as a kind string.
func billingModeKinds() []string {
	modes := BillingModes()
	out := make([]string, 0, len(modes))
	for _, m := range modes {
		out = append(out, string(m))
	}
	return out
}

// joinKinds renders kinds as "a", "b" or "c".
func joinKinds[T ~string](kinds []T) string {
	quoted := make([]string, len(kinds))
	for i, k := range kinds {
		quoted[i] = fmt.Sprintf("%q", string(k))
	}
	if len(quoted) == 1 {
		return quoted[0]
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " or " + quoted[len(quoted)-1]
}

// unregisteredProtocolError names the backend and the protocol kind no driver
// is registered for, listing the kinds that are: the fail-closed startup error
// of an unimplemented outward protocol.
func unregisteredProtocolError(backend string, p GatewayProtocol, r *protocolRegistry) error {
	registered := r.Protocols()
	registeredText := "none"
	if len(registered) > 0 {
		registeredText = joinKinds(registered)
	}
	return fmt.Errorf("llm gateway config: backend %q declares protocol %q, which no registered protocol driver implements (registered: %s): the backend cannot be served until a driver for it is registered", backend, p, registeredText)
}

// unregisteredTransportError names the backend and the transport kind no
// transport is registered for, listing the kinds that are.
func unregisteredTransportError(backend string, k GatewayTransportKind, r *transportRegistry) error {
	registered := r.Kinds()
	registeredText := "none"
	if len(registered) > 0 {
		registeredText = joinKinds(registered)
	}
	return fmt.Errorf("llm gateway config: backend %q declares transport %q, which no registered transport implements (registered: %s): the backend cannot be served until a transport for it is registered", backend, k, registeredText)
}

func validateGatewayName(kind, name string) error {
	if !gatewayName.MatchString(name) {
		return fmt.Errorf("llm gateway config: %s name %q is not 1-64 lower-case letters, digits, '.', '_' or '-' starting with a letter or digit", kind, name)
	}
	return nil
}

// isGateLocal reports whether a transport reaches the network from the gate's
// own host — cp-egress's dial to an internal endpoint, and an isolated ACP
// endpoint, which its own bridge serves on the gate's network — and so may be
// declared a plain-http internal endpoint. A proxy transport (nono, or a
// nono-managed OAuth endpoint) is external and must be https.
func (k GatewayTransportKind) isGateLocal() bool {
	return k == GatewayTransportKindDirect || k == GatewayTransportKindACPEndpoint
}

func validGatewayHostPort(h string) bool {
	if h == "" || strings.HasSuffix(h, ":") || strings.ContainsAny(h, "/@?# \t\r\n") {
		return false
	}
	for _, r := range h {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	u, err := url.Parse("https://" + h)
	if err != nil || u.Host != h || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	if p := u.Port(); p != "" {
		port, err := strconv.Atoi(p)
		if err != nil || port < 1 || port > 65535 {
			return false
		}
	}
	return true
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') {
			continue
		}
		if strings.IndexByte("!#$%&'*+-.^_`|~", c) < 0 {
			return false
		}
	}
	return true
}

// ValidateAccountLabel trims and validates an optional non-secret account
// label, rejecting control characters or oversized values.
func ValidateAccountLabel(raw string) (string, error) {
	return billing.ValidateAccountLabel(raw)
}

func validateGatewayBackend(name string, entry gatewayBackendFileEntry, protocols *protocolRegistry, transports *transportRegistry) (GatewayBackend, error) {
	rawURL := entry.BaseURL
	protocol := entry.Protocol
	transport := entry.Transport
	auth := entry.Auth
	billingMode := entry.BillingMode
	caps := entry.Capabilities
	upstreamHost := entry.UpstreamHost
	headers := entry.Headers
	timeout := entry.Timeout
	allowHTTP := entry.AllowHTTP

	be := GatewayBackend{
		Name:          name,
		Protocol:      GatewayProtocolOpenAIChat,
		Transport:     GatewayTransportNono,
		TransportKind: GatewayTransportKindNono,
		BillingMode:   DefaultGatewayBillingMode,
	}
	if p := strings.TrimSpace(protocol); p != "" {
		if !isProtocolKind(GatewayProtocol(p)) {
			return be, fmt.Errorf("llm gateway config: backend %q has unknown protocol %q: want one of %s", name, protocol, joinKinds(protocolKinds()))
		}
		if _, ok := protocols.Lookup(GatewayProtocol(p)); !ok {
			return be, unregisteredProtocolError(name, GatewayProtocol(p), protocols)
		}
		be.Protocol = GatewayProtocol(p)
	}
	// transport and auth are two spellings of one choice: a backend names
	// exactly one of them, never two that disagree.
	t, a := strings.TrimSpace(transport), strings.TrimSpace(auth)
	switch {
	case t != "" && a != "" && !strings.EqualFold(t, a):
		return be, fmt.Errorf("llm gateway config: backend %q declares both transport %q and auth %q: declare one, or the same kind twice", name, t, a)
	case t == "" && a != "":
		t = a
	}
	switch kind := GatewayTransportKind(t); kind {
	case "":
		// An omitted transport is nono's: the declared default.
		be.TransportKind = GatewayTransportKindNono
		be.Transport = GatewayTransportNono
	default:
		if !isTransportKind(kind) {
			return be, fmt.Errorf("llm gateway config: backend %q has unknown transport %q: want one of %s", name, t, joinKinds(transportKinds()))
		}
		if _, ok := transports.Lookup(kind); !ok {
			return be, unregisteredTransportError(name, kind, transports)
		}
		be.TransportKind = kind
		// Story 2's nono/direct backends keep their spelling; any other
		// kind routes by its transport, never by the default.
		be.Transport = GatewayTransport(kind)
	}
	if bm := strings.TrimSpace(billingMode); bm == "" {
		be.BillingMode = DefaultGatewayBillingMode
	} else {
		mode, ok := ParseBillingMode(bm)
		if !ok {
			return be, fmt.Errorf("llm gateway config: backend %q has unknown billing_mode %q: want one of %s", name, billingMode, joinKinds(billingModeKinds()))
		}
		be.BillingMode = mode
	}
	if sw := strings.TrimSpace(entry.SubscriptionWindow); sw != "" {
		d, err := time.ParseDuration(sw)
		if err != nil || d <= 0 {
			return be, fmt.Errorf("llm gateway config: backend %q subscription_window %q must be a positive duration", name, entry.SubscriptionWindow)
		}
		be.SubscriptionWindow = d
	}
	if entry.EstimatedWindowTokens < 0 {
		return be, fmt.Errorf("llm gateway config: backend %q estimated_window_tokens %d must be non-negative", name, entry.EstimatedWindowTokens)
	}
	be.EstimatedWindowTokens = entry.EstimatedWindowTokens
	acct, err := ValidateAccountLabel(entry.Account)
	if err != nil {
		return be, fmt.Errorf("llm gateway config: backend %q %w", name, err)
	}
	be.Account = acct
	be.DeclaredCapabilities = caps
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return be, fmt.Errorf("llm gateway config: backend %q base_url %q is malformed: %w", name, rawURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return be, fmt.Errorf("llm gateway config: backend %q base_url %q is not an http(s) URL without user information, query or fragment", name, rawURL)
	}
	switch {
	case u.Scheme == "https":
	case allowHTTP:
		be.AllowHTTP = true
		if !be.TransportKind.isGateLocal() {
			return be, fmt.Errorf("llm gateway config: backend %q is a %q backend with a plain-http base_url: an external backend must be https", name, be.TransportKind)
		}
	default:
		return be, fmt.Errorf("llm gateway config: backend %q base_url %q is plain http: set allow_http to declare it an internal endpoint", name, rawURL)
	}
	if u.Hostname() == "" {
		return be, fmt.Errorf("llm gateway config: backend %q base_url %q names no host", name, rawURL)
	}
	be.BaseURL = strings.TrimRight(u.String(), "/")
	if strings.TrimSpace(upstreamHost) != "" {
		h := strings.TrimSpace(upstreamHost)
		if !validGatewayHostPort(h) {
			return be, fmt.Errorf("llm gateway config: backend %q upstream_host %q is not a host or host:port", name, upstreamHost)
		}
		be.UpstreamHost = h
	}
	if len(headers) > 0 {
		be.Headers = make(map[string]string, len(headers))
		for k, v := range headers {
			if strings.TrimSpace(k) == "" {
				return be, fmt.Errorf("llm gateway config: backend %q has an empty header name", name)
			}
			if !validHeaderName(k) {
				return be, fmt.Errorf("llm gateway config: backend %q header name %q is not a valid HTTP header name", name, k)
			}
			if strings.ContainsAny(v, "\r\n") {
				return be, fmt.Errorf("llm gateway config: backend %q header %q carries a line break", name, k)
			}
			if strings.EqualFold(k, "Proxy-Authorization") || strings.EqualFold(k, "Proxy-Connection") ||
				strings.EqualFold(k, "Connection") || strings.EqualFold(k, "Host") ||
				strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Transfer-Encoding") {
				return be, fmt.Errorf("llm gateway config: backend %q header %q is a reserved proxy credential or framing header", name, k)
			}
			be.Headers[http.CanonicalHeaderKey(k)] = v
		}
	}
	if strings.TrimSpace(timeout) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(timeout))
		if err != nil || d < 0 {
			return be, fmt.Errorf("llm gateway config: backend %q timeout %q is not a duration", name, timeout)
		}
		be.Timeout = d
	}
	if entry.SigV4 != nil && be.TransportKind != GatewayTransportKindAWSSigV4 {
		return be, fmt.Errorf("llm gateway config: backend %q declares sigv4 config with transport %q (want %q)", name, be.TransportKind, GatewayTransportKindAWSSigV4)
	}
	if be.TransportKind == GatewayTransportKindAWSSigV4 {
		sigCfg, err := validateGatewaySigV4Config(name, be.BaseURL, entry.SigV4)
		if err != nil {
			return be, err
		}
		be.SigV4 = sigCfg
	}
	if entry.OAuth != nil && be.TransportKind != GatewayTransportKindOAuthRefresh {
		return be, fmt.Errorf("llm gateway config: backend %q declares oauth config with transport %q (want %q)", name, be.TransportKind, GatewayTransportKindOAuthRefresh)
	}
	if be.TransportKind == GatewayTransportKindOAuthRefresh {
		oauthCfg, err := validateGatewayOAuthConfig(name, entry.OAuth)
		if err != nil {
			return be, err
		}
		be.OAuth = oauthCfg
	}
	if len(entry.MatryoshkaDimensions) > 0 {
		dims := make([]int, 0, len(entry.MatryoshkaDimensions))
		for _, d := range entry.MatryoshkaDimensions {
			if d <= 0 {
				return be, fmt.Errorf("llm gateway config: backend %q matryoshka_dimensions entries must be positive integers, got %d", name, d)
			}
			dims = append(dims, d)
		}
		slices.Sort(dims)
		be.MatryoshkaDimensions = slices.Compact(dims)
	}
	return be, nil
}

func validateGatewaySigV4Config(name, baseURL string, entry *gatewaySigV4FileEntry) (*GatewaySigV4Config, error) {
	if entry == nil {
		return nil, fmt.Errorf("llm gateway config: backend %q with transport %q requires a sigv4 configuration block", name, GatewayTransportKindAWSSigV4)
	}
	region := strings.TrimSpace(entry.Region)
	if region == "" {
		region = inferAWSRegionFromBaseURL(baseURL)
	}
	if region == "" {
		return nil, fmt.Errorf("llm gateway config: backend %q sigv4.region is required when region cannot be inferred from base_url", name)
	}
	service := strings.TrimSpace(entry.Service)
	if service == "" {
		service = DefaultSigV4Service
	}
	cfg := &GatewaySigV4Config{
		Region:               region,
		Service:              service,
		CredentialsFile:      strings.TrimSpace(entry.CredentialsFile),
		OpenBaoAddr:          strings.TrimRight(strings.TrimSpace(entry.OpenBaoAddr), "/"),
		OpenBaoTokenFile:     strings.TrimSpace(entry.OpenBaoTokenFile),
		OpenBaoPath:          strings.TrimSpace(entry.OpenBaoPath),
		OpenBaoNamespace:     strings.TrimSpace(entry.OpenBaoNamespace),
		OpenBaoCAFile:        strings.TrimSpace(entry.OpenBaoCAFile),
		AllowHTTPOpenBao:     entry.AllowHTTPOpenBao,
		RoleARN:              strings.TrimSpace(entry.RoleARN),
		WebIdentityTokenFile: strings.TrimSpace(entry.WebIdentityTokenFile),
		RoleSessionName:      strings.TrimSpace(entry.RoleSessionName),
		STSEndpoint:          strings.TrimSpace(entry.STSEndpoint),
		AllowHTTPSTS:         entry.AllowHTTPSTS,
		UseEnv:               entry.UseEnv,
	}
	if cfg.OpenBaoAddr != "" {
		if err := validateEndpointURL("openbao_addr", cfg.OpenBaoAddr, cfg.AllowHTTPOpenBao); err != nil {
			return nil, fmt.Errorf("llm gateway config: backend %q sigv4: %w", name, err)
		}
		if cfg.OpenBaoTokenFile == "" || cfg.OpenBaoPath == "" {
			return nil, fmt.Errorf("llm gateway config: backend %q sigv4 openbao requires openbao_token_file and openbao_path", name)
		}
	}
	if cfg.STSEndpoint != "" {
		if err := validateEndpointURL("sts_endpoint", cfg.STSEndpoint, cfg.AllowHTTPSTS); err != nil {
			return nil, fmt.Errorf("llm gateway config: backend %q sigv4: %w", name, err)
		}
	}
	if (cfg.RoleARN != "") != (cfg.WebIdentityTokenFile != "") {
		return nil, fmt.Errorf("llm gateway config: backend %q sigv4 requires both role_arn and web_identity_token_file", name)
	}
	sources := 0
	if cfg.CredentialsFile != "" {
		sources++
	}
	if cfg.OpenBaoAddr != "" {
		sources++
	}
	if cfg.RoleARN != "" {
		sources++
	}
	if cfg.UseEnv {
		sources++
	}
	if sources == 0 {
		return nil, fmt.Errorf("llm gateway config: backend %q sigv4 must declare a credential source (credentials_file, openbao_addr, role_arn+web_identity_token_file, or use_env)", name)
	}
	if raw := strings.TrimSpace(entry.RefreshLeeway); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("llm gateway config: backend %q sigv4.refresh_leeway %q is not a non-negative duration", name, raw)
		}
		cfg.RefreshLeeway = d
	}
	return cfg, nil
}

func validateGatewayOAuthConfig(name string, entry *gatewayOAuthFileEntry) (*GatewayOAuthConfig, error) {
	if entry == nil {
		return nil, fmt.Errorf("llm gateway config: backend %q with transport %q requires an oauth configuration block", name, GatewayTransportKindOAuthRefresh)
	}
	cfg := &GatewayOAuthConfig{
		OpenBaoAddr:       strings.TrimRight(strings.TrimSpace(entry.OpenBaoAddr), "/"),
		OpenBaoTokenFile:  strings.TrimSpace(entry.OpenBaoTokenFile),
		OpenBaoSecretPath: strings.TrimSpace(entry.OpenBaoSecretPath),
		OpenBaoNamespace:  strings.TrimSpace(entry.OpenBaoNamespace),
		OpenBaoCAFile:     strings.TrimSpace(entry.OpenBaoCAFile),
		AllowHTTPOpenBao:  entry.AllowHTTPOpenBao,
		TokenURL:          strings.TrimSpace(entry.TokenURL),
		AllowHTTPTokenURL: entry.AllowHTTPTokenURL,
		ClientID:          strings.TrimSpace(entry.ClientID),
		HeaderName:        strings.TrimSpace(entry.HeaderName),
		HeaderPrefix:      entry.HeaderPrefix,
	}
	if cfg.OpenBaoAddr == "" || cfg.OpenBaoTokenFile == "" || cfg.OpenBaoSecretPath == "" {
		return nil, fmt.Errorf("llm gateway config: backend %q oauth requires openbao_addr, openbao_token_file, and openbao_secret_path", name)
	}
	if err := validateEndpointURL("openbao_addr", cfg.OpenBaoAddr, cfg.AllowHTTPOpenBao); err != nil {
		return nil, fmt.Errorf("llm gateway config: backend %q oauth: %w", name, err)
	}
	if cfg.TokenURL != "" {
		if err := validateOAuthTokenURL(cfg.TokenURL, cfg.AllowHTTPTokenURL); err != nil {
			return nil, fmt.Errorf("llm gateway config: backend %q %w", name, err)
		}
	}
	for _, s := range entry.Scopes {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			cfg.Scopes = append(cfg.Scopes, trimmed)
		}
	}
	if cfg.HeaderName != "" {
		if !validHeaderName(cfg.HeaderName) {
			return nil, fmt.Errorf("llm gateway config: backend %q oauth.header_name %q is not a valid HTTP header name", name, cfg.HeaderName)
		}
		cfg.HeaderName = http.CanonicalHeaderKey(cfg.HeaderName)
	}
	if strings.ContainsAny(cfg.HeaderPrefix, "\r\n") {
		return nil, fmt.Errorf("llm gateway config: backend %q oauth.header_prefix carries a line break", name)
	}
	if raw := strings.TrimSpace(entry.RefreshLeeway); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("llm gateway config: backend %q oauth.refresh_leeway %q is not a non-negative duration", name, raw)
		}
		cfg.RefreshLeeway = d
	}
	return cfg, nil
}

func validateEndpointURL(field, raw string, allowHTTP bool) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s %q is not an http(s) URL without user information, query or fragment", field, raw)
	}
	if u.Scheme == "http" && !allowHTTP {
		return fmt.Errorf("%s %q is plain http: set allow_http_%s to allow plain http", field, raw, strings.TrimSuffix(field, "_addr"))
	}
	return nil
}

// Lookup returns the declared backend named name.
func (c *LLMGatewayConfig) Lookup(name string) (GatewayBackend, bool) {
	if c == nil {
		return GatewayBackend{}, false
	}
	be, ok := c.backends[name]
	return be, ok
}

// Aliases returns the declared aliases in lexicographic order: the model
// catalog's deterministic order.
func (c *LLMGatewayConfig) Aliases() []GatewayAlias {
	if c == nil {
		return nil
	}
	out := make([]GatewayAlias, 0, len(c.aliases))
	for _, a := range c.aliases {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Alias returns the declared alias named name.
func (c *LLMGatewayConfig) Alias(name string) (GatewayAlias, bool) {
	if c == nil {
		return GatewayAlias{}, false
	}
	a, ok := c.aliases[name]
	return a, ok
}

// Resolve maps a requested model to its alias's first target, failing closed
// with a *GatewayError on any undeclared alias or raw upstream model ID, before
// any upstream or nono is dialed.
func (c *LLMGatewayConfig) Resolve(model string) (GatewayAlias, GatewayTarget, error) {
	a, ok := c.Alias(model)
	if !ok || len(a.Targets) == 0 {
		return GatewayAlias{}, GatewayTarget{}, &GatewayError{
			Status: http.StatusBadRequest,
			Type:   "invalid_request_error",
			Code:   "model_not_found",
			Message: fmt.Sprintf("the model %q is not a configured alias: the gateway serves "+
				"only its configured aliases (%s)", model, strings.Join(c.aliasNames(), ", ")),
		}
	}
	return a, a.Targets[0], nil
}

func (c *LLMGatewayConfig) aliasNames() []string {
	if c == nil || len(c.aliases) == 0 {
		return nil
	}
	names := make([]string, 0, len(c.aliases))
	for name := range c.aliases {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// GatewayError is a gateway refusal in the shape of an OpenAI error: cp-egress
// answers it as HTTP status with an {"error": {...}} body and dials nothing.
type GatewayError struct {
	// Status is the HTTP status: 400 for an unknown alias.
	Status int
	// Type, Code and Message are the OpenAI error fields.
	Type    string
	Code    string
	Message string
}

func (e *GatewayError) Error() string { return e.Message }

// gatewayModelList is the OpenAI-compatible GET /v1/llm/models body.
type gatewayModelList struct {
	Object string               `json:"object"`
	Data   []gatewayModelRecord `json:"data"`
}

type gatewayModelRecord struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	OwnedBy string `json:"owned_by"`
}

// gatewayModels returns the model catalog of the configured aliases only, in
// deterministic sorted order, naming no upstream URL, host or vendor.
func (c *LLMGatewayConfig) gatewayModels() gatewayModelList {
	list := gatewayModelList{Object: "list", Data: []gatewayModelRecord{}}
	for _, a := range c.Aliases() {
		list.Data = append(list.Data, gatewayModelRecord{ID: a.Name, Object: "model", OwnedBy: "control-plane"})
	}
	return list
}

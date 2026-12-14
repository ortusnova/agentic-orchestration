// Package pomerium renders Pomerium's configuration from the worker list.
//
// Pomerium is the control plane's only door for worker hosts. It
// requires a client certificate from the control plane's CA on every
// connection and rejects any other (downstream_mtls, enforcement
// reject_connection). Each flow is a route of its own, and each route
// allows only the certificates the worker list names for that flow. On
// every route Pomerium sets Sortie's worker identity header from the
// certificate's DNS name, replacing whatever the client sent.
package pomerium

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workers"
)

// Settings are what the rendered configuration needs besides the
// worker list. The paths are inside Pomerium's container.
type Settings struct {
	// PublicURL is the https URL workers dial: the control plane's
	// host name and Pomerium's published port.
	PublicURL string
	// Address is where Pomerium listens in its container.
	Address string
	// Sortie is the base URL of Sortie on the internal network: its
	// address there, the only one it listens on.
	Sortie string
	// Egress is the base URL of the egress gate on the internal network.
	Egress string
	// ReadOnlyMCP is the optional base URL of the read-only MCP gateway
	// (serving /mcp/ro/openobserve-ro, /mcp/ro/cluster-ro, and
	// /mcp/ro/factory-state). Empty disables the route and leaves existing
	// Pomerium routes unchanged.
	ReadOnlyMCP string
	// WorkstreamMCP is the optional base URL of the policy-checked workstream
	// MCP gateway (serving /mcp/workstream). Empty disables the route and
	// leaves existing Pomerium routes unchanged.
	WorkstreamMCP string
	// Hatchet is the optional base URL of the Hatchet v1 gRPC engine upstream
	// (for example h2c://127.0.0.1:7077 or https://hatchet.internal:7077).
	// Empty disables the Hatchet gRPC routes and leaves existing Pomerium
	// routes unchanged.
	Hatchet string
	// IdentityHeader is Sortie's worker.identity_header.
	IdentityHeader string
	// CAFile is the control plane's CA certificate.
	CAFile string
	// CertFile and KeyFile are Pomerium's server certificate and key.
	CertFile, KeyFile string
}

// Defaults are the settings of the compose project.
var Defaults = Settings{
	Address:        ":8443",
	Sortie:         "http://10.89.71.10:7680",
	Egress:         "http://egress-gate:7691",
	IdentityHeader: "X-Sortie-Worker-Identity",
	CAFile:         "/pomerium/ca.crt",
	CertFile:       "/run/secrets/cp-pomerium-cert",
	KeyFile:        "/run/secrets/cp-pomerium-key",
}

// JobHeader is the header in which a worker's egress forwarder names the
// job on each CONNECT. Pomerium logs it, with the host, on its refusals.
const JobHeader = "X-Sortie-Job"

// AuthorizeLogFields are the fields of Pomerium's "authorize check" line,
// which it writes for every request it allows or refuses: Pomerium's
// defaults, and the job the request names. A revoked worker's request is
// refused here, before the egress gate, so this line is its record.
var AuthorizeLogFields = []string{
	"request-id", "check-request-id", "method", "path", "host", "ip", "route-id",
	"headers." + JobHeader,
}

// AccessLogFields are the fields of Pomerium's "http-request" line, written
// for the same request with the same request-id: Pomerium's defaults, the
// client certificate, whose DNS name is the worker's, and the job.
var AccessLogFields = []string{
	"upstream-cluster", "method", "authority", "path", "user-agent", "referer", "forwarded-for",
	"request-id", "duration", "size", "response-code", "response-code-details",
	"client-certificate", "headers." + JobHeader,
}

// IdentityValue is what Pomerium sets the identity header to: the DNS
// subject alternative name of the client certificate, the worker's name.
const IdentityValue = "${pomerium.client_cert_san_dns}"

// HatchetIdentityHeader is the gRPC metadata key carrying the worker identity
// asserted by Pomerium from the client certificate SAN DNS name.
const HatchetIdentityHeader = "x-worker-id"

// HatchetServicePrefixes are the gRPC service path prefixes worker-daemon dials
// over Pomerium downstream_mtls to reach the Hatchet v1 engine.
var HatchetServicePrefixes = []struct {
	Name   string
	Prefix string
}{
	{Name: "hatchet-dispatcher", Prefix: "/Dispatcher/"},
	{Name: "hatchet-events", Prefix: "/EventsService/"},
	{Name: "hatchet-workflows", Prefix: "/WorkflowService/"},
	{Name: "hatchet-v1-admin", Prefix: "/v1.AdminService/"},
	{Name: "hatchet-v1-dispatcher", Prefix: "/v1.V1Dispatcher/"},
}

// Route is one Pomerium route.
type Route struct {
	Name                     string            `json:"name"`
	From                     string            `json:"from"`
	To                       string            `json:"to"`
	Prefix                   string            `json:"prefix,omitempty"`
	PrefixRewrite            string            `json:"prefix_rewrite,omitempty"`
	RegexRewritePattern      string            `json:"regex_rewrite_pattern,omitempty"`
	RegexRewriteSubstitution string            `json:"regex_rewrite_substitution,omitempty"`
	Timeout                  string            `json:"timeout,omitempty"`
	IdleTimeout              string            `json:"idle_timeout,omitempty"`
	AllowUpgrades            []string          `json:"allow_upgrades,omitempty"`
	PreserveHostHeader       bool              `json:"preserve_host_header,omitempty"`
	SetRequestHeaders        map[string]string `json:"set_request_headers"`
	PassIdentityHeaders      bool              `json:"pass_identity_headers"`
	Policy                   []map[string]any  `json:"policy"`
}

// Config is Pomerium's configuration file. JSON is YAML, so Pomerium
// reads it as config.yaml.
type Config struct {
	Address            string         `json:"address"`
	CertificateFile    string         `json:"certificate_file"`
	CertificateKeyFile string         `json:"certificate_key_file"`
	DownstreamMTLS     map[string]any `json:"downstream_mtls"`
	SkipXffAppend      bool           `json:"skip_xff_append"`
	AuthorizeLogFields []string       `json:"authorize_log_fields"`
	AccessLogFields    []string       `json:"access_log_fields"`
	Routes             []Route        `json:"routes"`
}

// StdioUpgrades are the Upgrade tokens of Sortie's stdio flow. The worker
// daemon asks for sortie-stdio/2 first and falls back to sortie-stdio/1
// only on a 426; Envoy answers an upgrade a route does not allow with 403,
// so the route allows both.
var StdioUpgrades = []string{"sortie-stdio/2", "sortie-stdio/1"}

// Render builds Pomerium's configuration for the workers in l.
func Render(s Settings, l *workers.List) ([]byte, error) {
	cfg, err := Build(s, l)
	if err != nil {
		return nil, err
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return nil, err
	}
	head := "# Rendered by cpctl render from the worker list; do not edit. JSON is YAML.\n"
	return append([]byte(head), append(b, '\n')...), nil
}

// Build builds Pomerium's configuration for the workers in l.
func Build(s Settings, l *workers.List) (*Config, error) {
	if err := l.Validate(); err != nil {
		return nil, err
	}
	pub, err := url.Parse(s.PublicURL)
	if err != nil || pub.Scheme != "https" || pub.Host == "" || pub.User != nil || (pub.Path != "" && pub.Path != "/") || pub.RawQuery != "" {
		return nil, fmt.Errorf("public URL %q: want https://host[:port] with nothing after the host", s.PublicURL)
	}
	from := "https://" + pub.Host
	for _, f := range []struct{ name, v string }{
		{"address", s.Address}, {"sortie", s.Sortie}, {"egress", s.Egress}, {"identity header", s.IdentityHeader},
		{"CA file", s.CAFile}, {"certificate file", s.CertFile}, {"key file", s.KeyFile},
	} {
		if f.v == "" {
			return nil, fmt.Errorf("the %s is missing", f.name)
		}
	}
	if strings.ContainsAny(s.IdentityHeader, " \t:") {
		return nil, fmt.Errorf("identity header %q is not a header name", s.IdentityHeader)
	}
	sortie := strings.TrimRight(s.Sortie, "/")
	headers := func() map[string]string { return map[string]string{s.IdentityHeader: IdentityValue} }
	route := func(flow string) Route {
		return Route{Name: flow, From: from, To: sortie, SetRequestHeaders: headers(), Policy: policy(l.Allowed(flow))}
	}

	control := route("control")
	control.Prefix = "/api/v1/workers/"

	stdio := route("stdio")
	stdio.Prefix = "/stdio/"
	stdio.PrefixRewrite = "/api/v1/flows/stdio/"
	stdio.AllowUpgrades = slices.Clone(StdioUpgrades)
	stdio.Timeout, stdio.IdleTimeout = "0s", "0s"

	// A worker sends a tool call for the guest's /<path> to
	// /mcp/jobs/{job}/attempts/{attempt}/<path>; Sortie serves the
	// attempt's tool server, as its /mcp, at the path without <path>.
	mcp := route("mcp")
	mcp.Prefix = "/mcp/jobs/"
	mcp.RegexRewritePattern = `^/mcp/jobs/([^/]+)/attempts/([0-9]+)(?:/.*)?$`
	mcp.RegexRewriteSubstitution = `/api/v1/flows/mcp/jobs/\1/attempts/\2`
	mcp.Timeout, mcp.IdleTimeout = "0s", "0s"

	bundles := route("bundles")
	bundles.Prefix = "/bundles/"
	bundles.PrefixRewrite = "/api/v1/flows/bundles/"
	bundles.Timeout = "0s"

	usage := route("usage")
	usage.Prefix = "/usage/"
	usage.PrefixRewrite = "/api/v1/flows/usage/"

	// The egress flow is an HTTP CONNECT proxy: every CONNECT that
	// reaches Pomerium, whatever host it names, goes on as a CONNECT to
	// the egress gate, which admits it by its job token and tunnels it
	// through nono.
	egress := route("egress")
	egress.From = "tcp+https://*"
	egress.PreserveHostHeader = true
	egress.To = strings.TrimRight(s.Egress, "/")

	routes := []Route{control, stdio, mcp, bundles, usage, egress}
	if ro := strings.TrimSpace(s.ReadOnlyMCP); ro != "" {
		roURL, err := url.Parse(ro)
		if err != nil || (roURL.Scheme != "http" && roURL.Scheme != "https") || roURL.Host == "" || roURL.User != nil || (roURL.Path != "" && roURL.Path != "/") || roURL.RawQuery != "" || roURL.Fragment != "" {
			return nil, fmt.Errorf("readonly MCP URL %q: want http(s)://host[:port] with nothing after the host", s.ReadOnlyMCP)
		}
		roMCP := route("mcp")
		roMCP.Name = "mcp-ro"
		roMCP.To = strings.TrimRight(ro, "/")
		roMCP.Prefix = "/mcp/ro/"
		roMCP.Timeout = "30s"
		routes = append(routes, roMCP)
	}
	if ws := strings.TrimSpace(s.WorkstreamMCP); ws != "" {
		wsURL, err := url.Parse(ws)
		if err != nil || (wsURL.Scheme != "http" && wsURL.Scheme != "https") || wsURL.Host == "" || wsURL.User != nil || (wsURL.Path != "" && wsURL.Path != "/") || wsURL.RawQuery != "" || wsURL.Fragment != "" {
			return nil, fmt.Errorf("workstream MCP URL %q: want http(s)://host[:port] with nothing after the host", s.WorkstreamMCP)
		}
		wsMCP := route("mcp")
		wsMCP.Name = "mcp-workstream"
		wsMCP.To = strings.TrimRight(ws, "/")
		wsMCP.Prefix = "/mcp/workstream/"
		wsMCP.Timeout = "30s"
		routes = append(routes, wsMCP)
	}
	if hat := strings.TrimSpace(s.Hatchet); hat != "" {
		hatURL, err := url.Parse(hat)
		if err != nil || (hatURL.Scheme != "http" && hatURL.Scheme != "https" && hatURL.Scheme != "h2c") || hatURL.Host == "" || hatURL.User != nil || (hatURL.Path != "" && hatURL.Path != "/") || hatURL.RawQuery != "" || hatURL.Fragment != "" {
			return nil, fmt.Errorf("hatchet URL %q: want h2c(s):// or http(s)://host[:port] with nothing after the host", s.Hatchet)
		}
		hatTo := strings.TrimRight(hat, "/")
		for _, svc := range HatchetServicePrefixes {
			hr := route("control")
			hr.Name = svc.Name
			hr.To = hatTo
			hr.Prefix = svc.Prefix
			hr.Timeout = "0s"
			hr.IdleTimeout = "0s"
			hr.SetRequestHeaders[HatchetIdentityHeader] = IdentityValue
			routes = append(routes, hr)
		}
	}

	cfg := &Config{
		Address:            s.Address,
		CertificateFile:    s.CertFile,
		CertificateKeyFile: s.KeyFile,
		DownstreamMTLS:     map[string]any{"ca_file": s.CAFile, "enforcement": "reject_connection"},
		SkipXffAppend:      true,
		AuthorizeLogFields: slices.Clone(AuthorizeLogFields),
		AccessLogFields:    slices.Clone(AccessLogFields),
		Routes:             routes,
	}
	return cfg, nil
}

// policy allows only the certificates with the given fingerprints, and
// denies everything when there are none.
func policy(fingerprints []string) []map[string]any {
	if len(fingerprints) == 0 {
		return []map[string]any{{"deny": map[string]any{"or": []any{map[string]any{"accept": true}}}}}
	}
	fps := make([]any, len(fingerprints))
	for i, f := range fingerprints {
		fps[i] = f
	}
	return []map[string]any{{"allow": map[string]any{"or": []any{
		map[string]any{"client_certificate": map[string]any{"fingerprint": fps}},
	}}}}
}

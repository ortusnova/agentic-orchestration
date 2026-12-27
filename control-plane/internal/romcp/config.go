package romcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// DefaultRoutePrefix is the URL path prefix under which read-only MCP servers
// are mounted behind Pomerium and cp-egress when enabled.
const DefaultRoutePrefix = "/mcp/ro"

// Config configures the unified read-only MCP router (openobserve-ro,
// cluster-ro, and factory-state). All backend URLs are optional: unconfigured
// backends degrade gracefully while auth and security invariants remain active.
type Config struct {
	RoutePrefix      string             `json:"route_prefix,omitempty"`
	AllowedFlows     []string           `json:"allowed_flows,omitempty"`
	MaxRequestBytes  int64              `json:"max_request_bytes,omitempty"`
	MaxResponseBytes int                `json:"max_response_bytes,omitempty"`
	RequestTimeout   time.Duration      `json:"-"`
	TimeoutSeconds   int                `json:"timeout_seconds,omitempty"`
	OpenObserve      OpenObserveConfig  `json:"openobserve"`
	Cluster          ClusterConfig      `json:"cluster"`
	FactoryState     FactoryStateConfig `json:"factory_state"`

	// Runtime wiring supplied by the host (e.g., cp-egress Gate).
	Authenticator Authenticator `json:"-"`
	Logger        *slog.Logger  `json:"-"`
}

// LoadConfig reads a JSON configuration file for the read-only MCP servers.
// Unknown fields are rejected so misconfigured flags fail fast at startup.
func LoadConfig(file string) (*Config, error) {
	if strings.TrimSpace(file) == "" {
		return nil, nil
	}
	b, err := os.ReadFile(file) // #nosec G304 -- operator-configured config file
	if err != nil {
		return nil, fmt.Errorf("readonly mcp config %q: %w", file, err)
	}
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("readonly mcp config %q: %w", file, err)
	}
	if cfg.TimeoutSeconds > 0 && cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = time.Duration(cfg.TimeoutSeconds) * time.Second
	}
	return &cfg, nil
}

// ApplyEnv overlays CP_* environment variables onto cfg for any field that is
// still empty/zero, returning whether CP_READONLY_MCP_ENABLE explicitly opted in.
func (c *Config) ApplyEnv(getenv func(string) string) (enabled bool, err error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if v := strings.TrimSpace(getenv("CP_READONLY_MCP_ENABLE")); v != "" {
		b, parseErr := strconv.ParseBool(v)
		if parseErr != nil {
			return false, fmt.Errorf("CP_READONLY_MCP_ENABLE=%q: %w", v, parseErr)
		}
		enabled = b
	}
	setIfEmpty := func(dst *string, envKey string) {
		if strings.TrimSpace(*dst) == "" {
			if v := strings.TrimSpace(getenv(envKey)); v != "" {
				*dst = v
			}
		}
	}
	setIfEmpty(&c.RoutePrefix, "CP_READONLY_MCP_PREFIX")
	if c.MaxResponseBytes <= 0 {
		if v := strings.TrimSpace(getenv("CP_READONLY_MCP_MAX_RESPONSE_BYTES")); v != "" {
			n, parseErr := strconv.Atoi(v)
			if parseErr != nil || n <= 0 {
				return enabled, fmt.Errorf("CP_READONLY_MCP_MAX_RESPONSE_BYTES=%q: want positive integer", v)
			}
			c.MaxResponseBytes = n
		}
	}
	if c.RequestTimeout <= 0 {
		if v := strings.TrimSpace(getenv("CP_READONLY_MCP_TIMEOUT")); v != "" {
			d, parseErr := time.ParseDuration(v)
			if parseErr != nil || d <= 0 {
				return enabled, fmt.Errorf("CP_READONLY_MCP_TIMEOUT=%q: want positive duration", v)
			}
			c.RequestTimeout = d
		}
	}
	if len(c.AllowedFlows) == 0 {
		if v := strings.TrimSpace(getenv("CP_READONLY_MCP_ALLOWED_FLOWS")); v != "" {
			for f := range strings.SplitSeq(v, ",") {
				if f = strings.TrimSpace(f); f != "" {
					c.AllowedFlows = append(c.AllowedFlows, f)
				}
			}
		}
	}

	// OpenObserve
	setIfEmpty(&c.OpenObserve.BaseURL, "CP_OPENOBSERVE_URL")
	setIfEmpty(&c.OpenObserve.Org, "CP_OPENOBSERVE_ORG")
	setIfEmpty(&c.OpenObserve.LogsStream, "CP_OPENOBSERVE_LOGS_STREAM")
	setIfEmpty(&c.OpenObserve.TracesStream, "CP_OPENOBSERVE_TRACES_STREAM")
	setIfEmpty(&c.OpenObserve.TokenFile, "CP_OPENOBSERVE_TOKEN_FILE")
	setIfEmpty(&c.OpenObserve.Username, "CP_OPENOBSERVE_USER")
	setIfEmpty(&c.OpenObserve.PasswordFile, "CP_OPENOBSERVE_PASSWORD_FILE")
	if len(c.OpenObserve.TenantOrgs) == 0 {
		if raw := strings.TrimSpace(getenv("CP_OPENOBSERVE_TENANT_ORGS")); raw != "" {
			parsed, parseErr := parseTenantListMapEnv("CP_OPENOBSERVE_TENANT_ORGS", raw)
			if parseErr != nil {
				return enabled, parseErr
			}
			c.OpenObserve.TenantOrgs = parsed
		}
	}
	if !c.OpenObserve.EnforceTenantFilter {
		if v := strings.TrimSpace(getenv("CP_OPENOBSERVE_ENFORCE_TENANT_FILTER")); v != "" {
			b, parseErr := strconv.ParseBool(v)
			if parseErr != nil {
				return enabled, fmt.Errorf("CP_OPENOBSERVE_ENFORCE_TENANT_FILTER=%q: %w", v, parseErr)
			}
			c.OpenObserve.EnforceTenantFilter = b
		}
	}

	// Kubernetes cluster-ro
	setIfEmpty(&c.Cluster.APIServerURL, "CP_K8S_API_URL")
	setIfEmpty(&c.Cluster.TokenFile, "CP_K8S_TOKEN_FILE")
	setIfEmpty(&c.Cluster.CAFile, "CP_K8S_CA_FILE")
	setIfEmpty(&c.Cluster.DefaultNamespace, "CP_K8S_DEFAULT_NAMESPACE")
	if len(c.Cluster.TenantNamespaces) == 0 {
		if raw := strings.TrimSpace(getenv("CP_K8S_TENANT_NAMESPACES")); raw != "" {
			parsed, parseErr := parseTenantListMapEnv("CP_K8S_TENANT_NAMESPACES", raw)
			if parseErr != nil {
				return enabled, parseErr
			}
			c.Cluster.TenantNamespaces = parsed
		}
	}

	// Factory state
	setIfEmpty(&c.FactoryState.PlanningStore, "CP_PLANNING_STORE")
	setIfEmpty(&c.FactoryState.PlanningStoreTokenFile, "CP_PLANNING_STORE_TOKEN_FILE")
	setIfEmpty(&c.FactoryState.ForgeURL, "CP_FORGE_URL")
	setIfEmpty(&c.FactoryState.ForgeKind, "CP_FORGE_KIND")
	setIfEmpty(&c.FactoryState.ForgeDefaultRepo, "CP_FORGE_REPO")
	setIfEmpty(&c.FactoryState.ForgeTokenFile, "CP_FORGE_TOKEN_FILE")
	setIfEmpty(&c.FactoryState.ZotURL, "CP_ZOT_URL")
	setIfEmpty(&c.FactoryState.ZotTokenFile, "CP_ZOT_TOKEN_FILE")
	setIfEmpty(&c.FactoryState.ZotUsername, "CP_ZOT_USER")
	setIfEmpty(&c.FactoryState.ZotPasswordFile, "CP_ZOT_PASSWORD_FILE")
	setIfEmpty(&c.FactoryState.HatchetURL, "CP_HATCHET_URL")
	setIfEmpty(&c.FactoryState.HatchetTenant, "CP_HATCHET_TENANT")
	setIfEmpty(&c.FactoryState.HatchetTokenFile, "CP_HATCHET_TOKEN_FILE")
	setIfEmpty(&c.FactoryState.EgressUsageURL, "CP_EGRESS_USAGE_URL")
	setIfEmpty(&c.FactoryState.EgressUsageTokenFile, "CP_EGRESS_USAGE_TOKEN_FILE")

	return enabled, nil
}

// parseTenantListMapEnv parses a tenant-to-values mapping from either a JSON
// object (`{"default":["homelab","observability"]}`) or semicolon-delimited
// `tenant=v1,v2;tenant2=v3` syntax.
func parseTenantListMapEnv(envKey, raw string) (map[string][]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		var parsed map[string][]string
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			return nil, fmt.Errorf("%s: invalid JSON map: %w", envKey, err)
		}
		out := make(map[string][]string, len(parsed))
		for tid, vals := range parsed {
			cleanTID := strings.TrimSpace(tid)
			if cleanTID == "" {
				return nil, fmt.Errorf("%s: empty tenant key", envKey)
			}
			var cleaned []string
			for _, v := range vals {
				if sv := strings.TrimSpace(v); sv != "" {
					cleaned = append(cleaned, sv)
				}
			}
			if len(cleaned) == 0 {
				return nil, fmt.Errorf("%s: tenant %q has empty value list", envKey, cleanTID)
			}
			out[cleanTID] = cleaned
		}
		return out, nil
	}
	out := make(map[string][]string)
	for entry := range strings.SplitSeq(trimmed, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		tid, valsCSV, ok := strings.Cut(entry, "=")
		tid = strings.TrimSpace(tid)
		if !ok || tid == "" {
			return nil, fmt.Errorf("%s: entry %q must be in tenant=val1,val2 format", envKey, entry)
		}
		var vals []string
		for v := range strings.SplitSeq(valsCSV, ",") {
			if sv := strings.TrimSpace(v); sv != "" {
				vals = append(vals, sv)
			}
		}
		if len(vals) == 0 {
			return nil, fmt.Errorf("%s: tenant %q has empty value list", envKey, tid)
		}
		out[tid] = vals
	}
	return out, nil
}

// Router mounts openobserve-ro, cluster-ro, and factory-state under a shared
// authenticated path prefix (default /mcp/ro).
type Router struct {
	prefix  string
	servers map[string]*Server
}

// NewRouter initializes all three read-only MCP servers behind one HTTP router.
func NewRouter(cfg Config) (*Router, error) {
	prefix := strings.TrimRight(strings.TrimSpace(cfg.RoutePrefix), "/")
	if prefix == "" {
		prefix = DefaultRoutePrefix
	}
	if !strings.HasPrefix(prefix, "/") {
		return nil, fmt.Errorf("readonly mcp route_prefix %q must start with /", cfg.RoutePrefix)
	}
	if cfg.TimeoutSeconds > 0 && cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = time.Duration(cfg.TimeoutSeconds) * time.Second
	}

	ooCfg := cfg.OpenObserve
	applyShared(&ooCfg.MaxRequestBytes, &ooCfg.MaxResponseBytes, &ooCfg.RequestTimeout, &ooCfg.Authenticator, &ooCfg.Logger, cfg)
	ooSrv, err := NewOpenObserveServer(ooCfg)
	if err != nil {
		return nil, err
	}

	clCfg := cfg.Cluster
	applyShared(&clCfg.MaxRequestBytes, &clCfg.MaxResponseBytes, &clCfg.RequestTimeout, &clCfg.Authenticator, &clCfg.Logger, cfg)
	clSrv, err := NewClusterServer(clCfg)
	if err != nil {
		return nil, err
	}

	fsCfg := cfg.FactoryState
	applyShared(&fsCfg.MaxRequestBytes, &fsCfg.MaxResponseBytes, &fsCfg.RequestTimeout, &fsCfg.Authenticator, &fsCfg.Logger, cfg)
	fsSrv, err := NewFactoryStateServer(fsCfg)
	if err != nil {
		return nil, err
	}

	return &Router{
		prefix: prefix,
		servers: map[string]*Server{
			ServerNameOpenObserve:  ooSrv,
			ServerNameCluster:      clSrv,
			ServerNameFactoryState: fsSrv,
		},
	}, nil
}

func applyShared(maxReq *int64, maxResp *int, timeout *time.Duration, auth *Authenticator, logger **slog.Logger, cfg Config) {
	if *maxReq <= 0 {
		*maxReq = cfg.MaxRequestBytes
	}
	if *maxResp <= 0 {
		*maxResp = cfg.MaxResponseBytes
	}
	if *timeout <= 0 {
		*timeout = cfg.RequestTimeout
	}
	if *auth == nil {
		*auth = cfg.Authenticator
	}
	if *logger == nil {
		*logger = cfg.Logger
	}
}

// Prefix returns the mounted route prefix (e.g. "/mcp/ro").
func (rt *Router) Prefix() string { return rt.prefix }

// Server returns one of the three mounted MCP servers by name.
func (rt *Router) Server(name string) *Server { return rt.servers[name] }

// MatchesPath reports whether path falls under this router's prefix.
func (rt *Router) MatchesPath(path string) bool {
	if rt == nil {
		return false
	}
	return path == rt.prefix || strings.HasPrefix(path, rt.prefix+"/")
}

// ServeHTTP dispatches /mcp/ro/<server> (or /mcp/ro/<server>/mcp) to the
// matching read-only MCP server.
func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !rt.MatchesPath(r.URL.Path) {
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, rt.prefix)
	rest = strings.Trim(rest, "/")
	if rest == "" {
		http.NotFound(w, r)
		return
	}
	name, tail, hasTail := strings.Cut(rest, "/")
	if hasTail && tail != "mcp" {
		http.NotFound(w, r)
		return
	}
	srv, ok := rt.servers[name]
	if !ok {
		http.NotFound(w, r)
		return
	}
	srv.ServeHTTP(w, r)
}

// --- Shared helpers ---

func resolveSecret(inline secret.Secret, file string) (string, error) {
	if s := strings.TrimSpace(inline.Expose()); s != "" {
		return s, nil
	}
	file = strings.TrimSpace(file)
	if file == "" {
		return "", nil
	}
	b, err := os.ReadFile(file) // #nosec G304 -- operator-configured secret file path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("secret file %q is empty", file)
	}
	return s, nil
}

func parseHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not a valid http(s) URL", raw)
	}
	if u.User != nil {
		return nil, errors.New("credentials must not be embedded in URL; use token_file/password_file instead")
	}
	return u, nil
}

func splitNonEmpty(p string) []string {
	var out []string
	for seg := range strings.SplitSeq(p, "/") {
		if seg != "" {
			out = append(out, seg)
		}
	}
	return out
}

// sameOriginCheckRedirect allows bounded same-origin redirects (e.g. renamed
// GitHub repositories) while refusing cross-host, scheme-downgrading, or
// credential-bearing redirects fail-closed to prevent SSRF and secret leakage.
func sameOriginCheckRedirect(req *http.Request, via []*http.Request) error {
	if err := httpx.SameOriginCheckRedirect(5)(req, via); err != nil {
		return fmt.Errorf("%w: %w", ErrForbidden, err)
	}
	return nil
}

var defaultROTransport = newDefaultTransport()

func newDefaultTransport() *http.Transport {
	return httpx.NewOutboundTransport(httpx.OutboundPolicy{
		AllowPrivateNetworks:  true,
		AllowLoopback:         false,
		ProxyFromEnv:          true,
		DialTimeout:           30 * time.Second,
		KeepAlive:             30 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		MaxIdleConns:          100,
	})
}

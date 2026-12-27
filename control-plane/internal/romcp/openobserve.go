package romcp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// ServerNameOpenObserve is the canonical MCP server name for OpenObserve read-only tools.
const ServerNameOpenObserve = "openobserve-ro"

// OpenObserveConfig configures the openobserve-ro MCP server.
type OpenObserveConfig struct {
	BaseURL             string              `json:"base_url,omitempty"`
	Org                 string              `json:"org,omitempty"`
	LogsStream          string              `json:"logs_stream,omitempty"`
	TracesStream        string              `json:"traces_stream,omitempty"`
	TenantOrgs          map[string][]string `json:"tenant_orgs,omitempty"`
	TenantStreams       map[string][]string `json:"tenant_streams,omitempty"`
	TenantLabelField    string              `json:"tenant_label_field,omitempty"`
	EnforceTenantFilter bool                `json:"enforce_tenant_filter,omitempty"`
	Token               secret.Secret       `json:"-"`
	TokenFile           string              `json:"token_file,omitempty"`
	Username            string              `json:"username,omitempty"`
	Password            secret.Secret       `json:"-"`
	PasswordFile        string              `json:"password_file,omitempty"`
	MaxRequestBytes     int64               `json:"-"`
	MaxResponseBytes    int                 `json:"-"`
	RequestTimeout      time.Duration
	Authenticator       Authenticator
	Logger              *slog.Logger
	HTTPClient          *http.Client
}

type openObserveClient struct {
	baseURL             *url.URL
	org                 string
	logsStream          string
	tracesStream        string
	tenantOrgs          map[string][]string
	tenantStreams       map[string][]string
	tenantLabelField    string
	enforceTenantFilter bool
	authHeader          secret.Secret
	httpClient          *http.Client
	redactor            *Redactor
	maxReadBytes        int64
}

var (
	reSQLMutate = regexp.MustCompile(`(?i)\b(insert|update|delete|drop|alter|truncate|create|replace|merge|grant|revoke|exec|execute|copy|attach|detach|pragma|vacuum|into)\b`)
	reSafeIdent = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

// forbiddenOpenObserveSegments are path segments that belong to mutating,
// ingestion, delete, or administrative OpenObserve APIs.
var forbiddenOpenObserveSegments = map[string]bool{
	"admin":            true,
	"delete":           true,
	"_delete":          true,
	"_json":            true,
	"_multi":           true,
	"_bulk":            true,
	"users":            true,
	"roles":            true,
	"tokens":           true,
	"keys":             true,
	"pipelines":        true,
	"functions":        true,
	"destinations":     true,
	"templates":        true,
	"settings":         true,
	"kv":               true,
	"organization":     true,
	"organizations":    true,
	"passcode":         true,
	"service_accounts": true,
}

// openObserveGuardTransport enforces strict read-only endpoint and verb
// allowlisting at the HTTP transport layer so mutating/delete/admin requests
// can never be dialed upstream.
type openObserveGuardTransport struct {
	base     http.RoundTripper
	basePath string
}

func (t *openObserveGuardTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := validateOpenObserveHTTPRequestWithBase(req.Method, req.URL, t.basePath); err != nil {
		return nil, err
	}
	base := t.base
	if base == nil {
		base = defaultROTransport
	}
	return base.RoundTrip(req)
}

func validateOpenObserveHTTPRequestWithBase(method string, u *url.URL, basePath string) error {
	if u == nil {
		return fmt.Errorf("%w: empty OpenObserve request URL", ErrForbidden)
	}
	upperMethod := strings.ToUpper(method)
	switch upperMethod {
	case http.MethodDelete, http.MethodPut, http.MethodPatch:
		return fmt.Errorf("%w: mutating HTTP method %s is forbidden on openobserve-ro", ErrForbidden, upperMethod)
	}
	rawPath := u.EscapedPath()
	decoded, err := url.PathUnescape(rawPath)
	if err != nil {
		return fmt.Errorf("%w: malformed OpenObserve path", ErrForbidden)
	}
	if strings.Contains(decoded, "..") || strings.Contains(rawPath, "..") {
		return fmt.Errorf("%w: path traversal is forbidden on openobserve-ro", ErrForbidden)
	}
	relPath := decoded
	if bp := strings.TrimRight(strings.TrimSpace(basePath), "/"); bp != "" {
		if strings.HasPrefix(relPath, bp+"/") {
			relPath = strings.TrimPrefix(relPath, bp)
		}
	}
	segs := splitNonEmpty(relPath)
	for _, seg := range segs {
		if forbiddenOpenObserveSegments[strings.ToLower(seg)] {
			return fmt.Errorf("%w: OpenObserve admin/mutating endpoint segment %q is forbidden", ErrForbidden, seg)
		}
	}
	// Exact allowlisted OpenObserve read-only API shapes:
	//   GET  /api/<org>/prometheus/api/v1/query
	//   GET  /api/<org>/prometheus/api/v1/query_range
	//   GET  /api/<org>/alerts
	//   GET  /api/v2/<org>/alerts
	//   POST /api/<org>/_search
	if len(segs) >= 3 && segs[0] == "api" {
		if len(segs) == 4 && segs[1] == "v2" && segs[3] == "alerts" && upperMethod == http.MethodGet {
			return nil
		}
		rest := strings.Join(segs[2:], "/")
		switch {
		case upperMethod == http.MethodGet && (rest == "prometheus/api/v1/query" || rest == "prometheus/api/v1/query_range" || rest == "alerts"):
			return nil
		case upperMethod == http.MethodPost && rest == "_search":
			return nil
		}
	}
	return fmt.Errorf("%w: OpenObserve endpoint %s %s is not in read-only allowlist", ErrForbidden, upperMethod, decoded)
}

func validateOpenObserveEndpointArg(args map[string]any) error {
	for _, key := range []string{"endpoint", "path", "url"} {
		val, err := optString(args, key)
		if err != nil {
			return err
		}
		if val == "" {
			continue
		}
		lower := strings.ToLower(val)
		if strings.Contains(lower, "..") {
			return fmt.Errorf("%w: path traversal in %q is forbidden", ErrForbidden, key)
		}
		for seg := range forbiddenOpenObserveSegments {
			if strings.Contains(lower, seg) {
				return fmt.Errorf("%w: admin/mutating OpenObserve endpoint %q is forbidden", ErrForbidden, val)
			}
		}
		return fmt.Errorf("%w: custom OpenObserve %q override is not allowed", ErrForbidden, key)
	}
	return nil
}

func validateReadOnlySQL(sql string) error {
	trimmed := strings.TrimSpace(sql)
	if trimmed == "" {
		return fmt.Errorf("%w: sql must not be empty", ErrBadArgs)
	}
	if strings.Contains(trimmed, ";") {
		return fmt.Errorf("%w: multi-statement SQL is forbidden on openobserve-ro", ErrForbidden)
	}
	if strings.Contains(trimmed, "--") || strings.Contains(trimmed, "/*") {
		return fmt.Errorf("%w: SQL comments are forbidden on openobserve-ro", ErrForbidden)
	}
	upper := strings.ToUpper(trimmed)
	if !strings.HasPrefix(upper, "SELECT ") && !strings.HasPrefix(upper, "SELECT\t") && !strings.HasPrefix(upper, "SELECT\n") && !strings.HasPrefix(upper, "SELECT\r") {
		return fmt.Errorf("%w: only read-only SELECT queries are permitted on openobserve-ro", ErrForbidden)
	}
	if m := reSQLMutate.FindString(trimmed); m != "" {
		return fmt.Errorf("%w: mutating SQL keyword %q is forbidden on openobserve-ro", ErrForbidden, strings.ToUpper(m))
	}
	return nil
}

func validateSafeIdentifier(name, label string) error {
	if name == "" {
		return nil
	}
	lower := strings.ToLower(name)
	if strings.Contains(name, "..") || strings.ContainsAny(name, `/\?#%`+" \t\r\n") {
		return fmt.Errorf("%w: invalid %s %q", ErrForbidden, label, name)
	}
	if forbiddenOpenObserveSegments[lower] {
		return fmt.Errorf("%w: forbidden %s %q", ErrForbidden, label, name)
	}
	if !reSafeIdent.MatchString(name) {
		return fmt.Errorf("%w: %s %q contains disallowed characters", ErrBadArgs, label, name)
	}
	return nil
}

// NewOpenObserveServer constructs the read-only openobserve-ro MCP server.
func NewOpenObserveServer(cfg OpenObserveConfig) (*Server, error) {
	token, err := resolveSecret(cfg.Token, cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("openobserve token: %w", err)
	}
	password, err := resolveSecret(cfg.Password, cfg.PasswordFile)
	if err != nil {
		return nil, fmt.Errorf("openobserve password: %w", err)
	}
	var baseURL *url.URL
	if strings.TrimSpace(cfg.BaseURL) != "" {
		u, err := parseHTTPURL(cfg.BaseURL)
		if err != nil {
			return nil, fmt.Errorf("openobserve base_url: %w", err)
		}
		baseURL = u
	}
	org := strings.TrimSpace(cfg.Org)
	if org == "" {
		org = "default"
	}
	logsStream := strings.TrimSpace(cfg.LogsStream)
	if logsStream == "" {
		logsStream = "default"
	}
	tracesStream := strings.TrimSpace(cfg.TracesStream)
	if tracesStream == "" {
		tracesStream = "default"
	}
	authHeader := ""
	basicB64 := ""
	if token != "" {
		authHeader = "Bearer " + token
	} else if strings.TrimSpace(cfg.Username) != "" {
		raw := strings.TrimSpace(cfg.Username) + ":" + password
		basicB64 = base64.StdEncoding.EncodeToString([]byte(raw))
		authHeader = "Basic " + basicB64
	}
	redactor := NewRedactor(token, password, basicB64, authHeader)

	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	var baseTransport http.RoundTripper
	if cfg.HTTPClient != nil && cfg.HTTPClient.Transport != nil {
		baseTransport = cfg.HTTPClient.Transport
	}
	basePath := ""
	if baseURL != nil {
		basePath = strings.TrimRight(baseURL.Path, "/")
	}
	httpClient := &http.Client{
		Timeout:       timeout,
		Transport:     &openObserveGuardTransport{base: baseTransport, basePath: basePath},
		CheckRedirect: sameOriginCheckRedirect,
	}

	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxResponseBytes
	}
	maxRead := max(int64(maxResp)*4, DefaultMaxUpstreamReadBytes)

	tenantLabelField := strings.TrimSpace(cfg.TenantLabelField)
	if tenantLabelField == "" {
		tenantLabelField = "tenant_id"
	}
	if err := validateSafeIdentifier(tenantLabelField, "tenant_label_field"); err != nil {
		return nil, err
	}

	oc := &openObserveClient{
		baseURL:             baseURL,
		org:                 org,
		logsStream:          logsStream,
		tracesStream:        tracesStream,
		tenantOrgs:          cloneStringSliceMap(cfg.TenantOrgs),
		tenantStreams:       cloneStringSliceMap(cfg.TenantStreams),
		tenantLabelField:    tenantLabelField,
		enforceTenantFilter: cfg.EnforceTenantFilter,
		authHeader:          secret.New(authHeader),
		httpClient:          httpClient,
		redactor:            redactor,
		maxReadBytes:        maxRead,
	}

	tools := []Tool{
		{
			Descriptor: ToolDescriptor{
				Name:        "query_promql",
				Description: "Execute a read-only PromQL instant or range query against OpenObserve.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"query":   map[string]any{"type": "string", "description": "PromQL expression to evaluate."},
						"org":     map[string]any{"type": "string", "description": "Optional OpenObserve organization override."},
						"time":    map[string]any{"type": "string", "description": "Optional evaluation timestamp (RFC3339 or Unix seconds) for instant queries."},
						"start":   map[string]any{"type": "string", "description": "Optional start timestamp for range queries."},
						"end":     map[string]any{"type": "string", "description": "Optional end timestamp for range queries."},
						"step":    map[string]any{"type": "string", "description": "Optional step duration for range queries (default 60s)."},
						"timeout": map[string]any{"type": "string", "description": "Optional PromQL query timeout (e.g. 10s)."},
					},
					"required": []string{"query"},
				},
			},
			Handler: oc.queryPromQL,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "search_logs",
				Description: "Execute a bounded read-only SQL log search against OpenObserve.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"sql":        map[string]any{"type": "string", "description": "Read-only SELECT SQL query. If omitted, queries the configured logs stream."},
						"stream":     map[string]any{"type": "string", "description": "Log stream name when sql is omitted."},
						"org":        map[string]any{"type": "string", "description": "Optional OpenObserve organization override."},
						"start_time": map[string]any{"type": "integer", "description": "Start timestamp in Unix microseconds (or seconds if < 1e12)."},
						"end_time":   map[string]any{"type": "integer", "description": "End timestamp in Unix microseconds (or seconds if < 1e12)."},
						"limit":      map[string]any{"type": "integer", "description": "Maximum log rows to return (default 100, max 500)."},
						"from":       map[string]any{"type": "integer", "description": "Pagination offset (default 0)."},
					},
				},
			},
			Handler: oc.searchLogs,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "search_traces",
				Description: "Execute a bounded read-only trace search against OpenObserve.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"sql":             map[string]any{"type": "string", "description": "Read-only SELECT SQL query over traces."},
						"stream":          map[string]any{"type": "string", "description": "Trace stream name when sql is omitted."},
						"org":             map[string]any{"type": "string", "description": "Optional OpenObserve organization override."},
						"service":         map[string]any{"type": "string", "description": "Filter by service_name when sql is omitted."},
						"trace_id":        map[string]any{"type": "string", "description": "Filter by trace_id when sql is omitted."},
						"operation":       map[string]any{"type": "string", "description": "Filter by operation_name when sql is omitted."},
						"min_duration_ms": map[string]any{"type": "number", "description": "Minimum span duration in milliseconds when sql is omitted."},
						"start_time":      map[string]any{"type": "integer", "description": "Start timestamp in Unix microseconds (or seconds if < 1e12)."},
						"end_time":        map[string]any{"type": "integer", "description": "End timestamp in Unix microseconds (or seconds if < 1e12)."},
						"limit":           map[string]any{"type": "integer", "description": "Maximum trace spans to return (default 100, max 500)."},
					},
				},
			},
			Handler: oc.searchTraces,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "list_alerts",
				Description: "List configured OpenObserve alerts (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"org":         map[string]any{"type": "string", "description": "Optional OpenObserve organization override."},
						"stream":      map[string]any{"type": "string", "description": "Optional stream filter."},
						"stream_type": map[string]any{"type": "string", "description": "Optional stream type (logs, metrics, traces)."},
						"limit":       map[string]any{"type": "integer", "description": "Maximum alerts to return (default 100, max 500)."},
					},
				},
			},
			Handler: oc.listAlerts,
		},
	}

	return NewServer(ServerOptions{
		Name:             ServerNameOpenObserve,
		Version:          "1",
		Instructions:     "Read-only OpenObserve observability server (PromQL, logs, traces, alerts). Mutating, delete, and admin endpoints are strictly prohibited.",
		Authenticator:    cfg.Authenticator,
		Redactor:         redactor,
		MaxRequestBytes:  cfg.MaxRequestBytes,
		MaxResponseBytes: maxResp,
		RequestTimeout:   timeout,
		Logger:           cfg.Logger,
	}, tools), nil
}

func cloneStringSliceMap(in map[string][]string) map[string][]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string][]string, len(in))
	for k, vals := range in {
		cleanKey := strings.TrimSpace(k)
		if cleanKey == "" {
			continue
		}
		cleaned := make([]string, 0, len(vals))
		for _, v := range vals {
			if cv := strings.TrimSpace(v); cv != "" {
				cleaned = append(cleaned, cv)
			}
		}
		if len(cleaned) > 0 {
			out[cleanKey] = cleaned
		}
	}
	return out
}

func containsCaseFold(items []string, target string) bool {
	for _, it := range items {
		if strings.EqualFold(it, target) {
			return true
		}
	}
	return false
}

func (c *openObserveClient) requireTenantScope(id Identity) (string, error) {
	tid := strings.TrimSpace(id.TenantID)
	if tid == "" {
		return "", fmt.Errorf("%w: verified tenant_id is required on openobserve-ro", ErrForbidden)
	}
	if err := validateSafeIdentifier(tid, "tenant_id"); err != nil {
		return "", err
	}
	if len(c.tenantOrgs[tid]) == 0 && !c.enforceTenantFilter {
		return "", fmt.Errorf("%w: openobserve-ro tenant isolation mapping/filter is not configured for tenant %q", ErrForbidden, tid)
	}
	return tid, nil
}

// needsRowTenantFilter reports whether queries for tid must inject a row-level
// tenant_id SQL/PromQL filter. Shared-org tenants (no dedicated TenantOrgs
// mapping) and explicit EnforceTenantFilter deployments always require it;
// dedicated per-tenant OpenObserve orgs without EnforceTenantFilter isolate at
// the org boundary so standard OTel/K8s streams without a tenant_id column work.
func (c *openObserveClient) needsRowTenantFilter(tid string) bool {
	return c.enforceTenantFilter || len(c.tenantOrgs[tid]) == 0
}

func (c *openObserveClient) resolveOrg(id Identity, args map[string]any) (string, error) {
	org, err := optString(args, "org")
	if err != nil {
		return "", err
	}
	tid, err := c.requireTenantScope(id)
	if err != nil {
		return "", err
	}
	if allowed := c.tenantOrgs[tid]; len(allowed) > 0 {
		if org == "" {
			org = allowed[0]
		} else if !containsCaseFold(allowed, org) {
			return "", fmt.Errorf("%w: org %q is not allowed for tenant %q", ErrForbidden, org, tid)
		}
	} else {
		if org != "" && !strings.EqualFold(org, c.org) {
			return "", fmt.Errorf("%w: org override %q is forbidden for tenant %q", ErrForbidden, org, tid)
		}
		org = c.org
	}
	if err := validateSafeIdentifier(org, "org"); err != nil {
		return "", err
	}
	return org, nil
}

func (c *openObserveClient) resolveStream(id Identity, defaultStream string, args map[string]any) (string, error) {
	stream, err := optString(args, "stream")
	if err != nil {
		return "", err
	}
	tid, err := c.requireTenantScope(id)
	if err != nil {
		return "", err
	}
	if allowed := c.tenantStreams[tid]; len(allowed) > 0 {
		if stream == "" {
			stream = allowed[0]
		} else if !containsCaseFold(allowed, stream) {
			return "", fmt.Errorf("%w: stream %q is not allowed for tenant %q", ErrForbidden, stream, tid)
		}
	}
	if stream == "" {
		stream = defaultStream
	}
	if err := validateSafeIdentifier(stream, "stream"); err != nil {
		return "", err
	}
	return stream, nil
}

// enforcePromQLTenantPredicate parses and rewrites PromQL queries so EVERY
// vector selector (metric{...}, {...}, and bare metric names) is bound to
// exact `<tenantLabelField>="<tenantID>"` and any conflicting/cross-tenant/
// regex/negated matcher (including single-quoted and backtick strings) is
// rejected fail-closed.
func (c *openObserveClient) enforcePromQLTenantPredicate(query, tenantID string) (string, error) {
	if strings.TrimSpace(tenantID) == "" {
		return "", fmt.Errorf("%w: verified tenant_id is required for PromQL", ErrForbidden)
	}
	tokens, err := tokenizePromQL(query)
	if err != nil {
		return "", fmt.Errorf("%w: invalid PromQL: %w", ErrForbidden, err)
	}
	if len(tokens) == 0 {
		return "", fmt.Errorf("%w: empty PromQL query", ErrBadArgs)
	}

	type promEdit struct {
		start int
		end   int
		text  string
	}
	var edits []promEdit
	selectorCount := 0
	parenDepth := 0
	matcherText := fmt.Sprintf(`%s="%s"`, c.tenantLabelField, tenantID)

	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		switch tok.kind {
		case promTokLParen:
			parenDepth++
		case promTokRParen:
			parenDepth--
			if parenDepth < 0 {
				return "", fmt.Errorf("%w: unbalanced ')' in PromQL query", ErrForbidden)
			}
		case promTokLBrack:
			// Range vector or subquery duration: [5m] or [30m:1m]. Only durations,
			// numbers, and ':' are allowed inside brackets.
			j := i + 1
			for j < len(tokens) && tokens[j].kind != promTokRBrack {
				if tokens[j].kind != promTokNumber && (tokens[j].kind != promTokOp || tokens[j].raw != ":") {
					return "", fmt.Errorf("%w: unsupported token %q inside PromQL range/subquery brackets", ErrForbidden, tokens[j].raw)
				}
				j++
			}
			if j >= len(tokens) {
				return "", fmt.Errorf("%w: unclosed '[' in PromQL query", ErrForbidden)
			}
			i = j
		case promTokRBrack:
			return "", fmt.Errorf("%w: unexpected ']' in PromQL query", ErrForbidden)
		case promTokRBrace:
			return "", fmt.Errorf("%w: unexpected '}' in PromQL query", ErrForbidden)
		case promTokLBrace:
			endIdx := i + 1
			for endIdx < len(tokens) && tokens[endIdx].kind != promTokRBrace {
				if tokens[endIdx].kind == promTokLBrace {
					return "", fmt.Errorf("%w: nested '{' inside PromQL selector", ErrForbidden)
				}
				endIdx++
			}
			if endIdx >= len(tokens) {
				return "", fmt.Errorf("%w: unclosed '{' in PromQL selector", ErrForbidden)
			}
			inner := tokens[i+1 : endIdx]
			hasExactTenant, matcherCount, err := validatePromQLLabelMatchers(inner, c.tenantLabelField, tenantID)
			if err != nil {
				return "", err
			}
			selectorCount++
			if !hasExactTenant {
				if matcherCount == 0 {
					edits = append(edits, promEdit{start: tok.start, end: tok.end, text: "{" + matcherText})
				} else {
					edits = append(edits, promEdit{start: tok.start, end: tok.end, text: "{" + matcherText + ","})
				}
			}
			i = endIdx
		case promTokIdent:
			lower := strings.ToLower(tok.raw)
			// Skip modifier clauses that carry a parenthesized label list:
			// by (...), without (...), on (...), ignoring (...), group_left (...), group_right (...).
			if isPromQLModifierKeyword(lower) {
				if i+1 < len(tokens) && tokens[i+1].kind == promTokLParen {
					j := i + 2
					for j < len(tokens) && tokens[j].kind != promTokRParen {
						if tokens[j].kind != promTokIdent && tokens[j].kind != promTokComma {
							return "", fmt.Errorf("%w: invalid token %q inside PromQL %s(...) label list", ErrForbidden, tokens[j].raw, lower)
						}
						j++
					}
					if j >= len(tokens) {
						return "", fmt.Errorf("%w: unclosed '(' in PromQL %s(...) label list", ErrForbidden, lower)
					}
					i = j
				}
				continue
			}
			if isPromQLKeyword(lower) {
				continue
			}
			// Aggregation operator followed by "by"/"without" (e.g. "sum by (job) (...)").
			if isPromQLAggOperator(lower) && i+1 < len(tokens) && tokens[i+1].kind == promTokIdent {
				nextLower := strings.ToLower(tokens[i+1].raw)
				if nextLower == "by" || nextLower == "without" {
					continue
				}
			}
			// Function or aggregation call: ident(...)
			if i+1 < len(tokens) && tokens[i+1].kind == promTokLParen {
				continue
			}
			// Metric name with explicit brace selector: ident{...} (handled on next token).
			if i+1 < len(tokens) && tokens[i+1].kind == promTokLBrace {
				continue
			}
			// Bare metric vector selector: rewrite ident -> ident{tenant_id="<tid>"}.
			selectorCount++
			edits = append(edits, promEdit{
				start: tok.start,
				end:   tok.end,
				text:  tok.raw + "{" + matcherText + "}",
			})
		case promTokString, promTokNumber, promTokComma, promTokOp:
			// Non-selector tokens do not require tenant matcher injection.
		}
	}
	if parenDepth != 0 {
		return "", fmt.Errorf("%w: unbalanced '(' in PromQL query", ErrForbidden)
	}
	if selectorCount == 0 {
		return "", fmt.Errorf("%w: PromQL query in multi-tenant mode must include at least one metric selector scoped to %s", ErrForbidden, matcherText)
	}
	if len(edits) == 0 {
		return query, nil
	}
	var b strings.Builder
	cursor := 0
	for _, ed := range edits {
		b.WriteString(query[cursor:ed.start])
		b.WriteString(ed.text)
		cursor = ed.end
	}
	b.WriteString(query[cursor:])
	return b.String(), nil
}

type promTokenKind int

const (
	promTokIdent promTokenKind = iota
	promTokString
	promTokNumber
	promTokLBrace
	promTokRBrace
	promTokLParen
	promTokRParen
	promTokLBrack
	promTokRBrack
	promTokComma
	promTokOp
)

type promToken struct {
	kind  promTokenKind
	raw   string
	val   string
	start int
	end   int
}

func tokenizePromQL(src string) ([]promToken, error) {
	var out []promToken
	n := len(src)
	i := 0
	for i < n {
		ch := src[i]
		// Skip whitespace.
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			i++
			continue
		}
		// Skip PromQL line comments (# ...).
		if ch == '#' {
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}
		// Double-quoted string literal.
		if ch == '"' {
			start := i
			i++
			escaped := false
			closed := false
			for i < n {
				c := src[i]
				i++
				if escaped {
					escaped = false
					continue
				}
				if c == '\\' {
					escaped = true
					continue
				}
				if c == '"' {
					closed = true
					break
				}
			}
			if !closed {
				return nil, fmt.Errorf("unterminated double-quoted string at offset %d", start)
			}
			raw := src[start:i]
			val, err := strconv.Unquote(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid double-quoted string at offset %d: %w", start, err)
			}
			out = append(out, promToken{kind: promTokString, raw: raw, val: val, start: start, end: i})
			continue
		}
		// Single-quoted string literal.
		if ch == '\'' {
			start := i
			i++
			escaped := false
			closed := false
			for i < n {
				c := src[i]
				i++
				if escaped {
					escaped = false
					continue
				}
				if c == '\\' {
					escaped = true
					continue
				}
				if c == '\'' {
					closed = true
					break
				}
			}
			if !closed {
				return nil, fmt.Errorf("unterminated single-quoted string at offset %d", start)
			}
			raw := src[start:i]
			val, err := unquotePromSingleString(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid single-quoted string at offset %d: %w", start, err)
			}
			out = append(out, promToken{kind: promTokString, raw: raw, val: val, start: start, end: i})
			continue
		}
		// Backtick raw string literal (no escape processing).
		if ch == '`' {
			start := i
			i++
			closed := false
			for i < n {
				if src[i] == '`' {
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated backtick string at offset %d", start)
			}
			raw := src[start:i]
			out = append(out, promToken{kind: promTokString, raw: raw, val: raw[1 : len(raw)-1], start: start, end: i})
			continue
		}
		// Number or duration literal (starts with digit, or '.' followed by digit).
		if (ch >= '0' && ch <= '9') || (ch == '.' && i+1 < n && src[i+1] >= '0' && src[i+1] <= '9') {
			start := i
			if ch == '0' && i+1 < n && (src[i+1] == 'x' || src[i+1] == 'X') {
				i += 2
				for i < n && isHexDigit(src[i]) {
					i++
				}
			} else {
				for i < n && ((src[i] >= '0' && src[i] <= '9') || src[i] == '.' || src[i] == '_') {
					i++
				}
				if i < n && (src[i] == 'e' || src[i] == 'E') {
					i++
					if i < n && (src[i] == '+' || src[i] == '-') {
						i++
					}
					for i < n && src[i] >= '0' && src[i] <= '9' {
						i++
					}
				} else {
					// Optional compound PromQL duration suffix such as 5m, 1h30m, 500ms.
					for i < n && ((src[i] >= '0' && src[i] <= '9') || (src[i] >= 'a' && src[i] <= 'z') || (src[i] >= 'A' && src[i] <= 'Z')) {
						i++
					}
				}
			}
			out = append(out, promToken{kind: promTokNumber, raw: src[start:i], start: start, end: i})
			continue
		}
		// Identifier / metric name (may include ':' for recording rules, except
		// standalone ':' or ':1m' subquery step where ':' is an operator).
		if isPromIdentStart(ch) {
			start := i
			if ch == ':' && (i+1 >= n || !isPromIdentStart(src[i+1])) {
				i++
				out = append(out, promToken{kind: promTokOp, raw: ":", start: start, end: i})
				continue
			}
			i++
			for i < n && isPromIdentContinue(src[i]) {
				i++
			}
			out = append(out, promToken{kind: promTokIdent, raw: src[start:i], start: start, end: i})
			continue
		}
		// Two-character operators.
		if i+1 < n {
			two := src[i : i+2]
			switch two {
			case "=~", "!~", "!=", "==", "<=", ">=":
				out = append(out, promToken{kind: promTokOp, raw: two, start: i, end: i + 2})
				i += 2
				continue
			}
		}
		// Single-character delimiters and operators.
		start := i
		i++
		switch ch {
		case '{':
			out = append(out, promToken{kind: promTokLBrace, raw: "{", start: start, end: i})
		case '}':
			out = append(out, promToken{kind: promTokRBrace, raw: "}", start: start, end: i})
		case '(':
			out = append(out, promToken{kind: promTokLParen, raw: "(", start: start, end: i})
		case ')':
			out = append(out, promToken{kind: promTokRParen, raw: ")", start: start, end: i})
		case '[':
			out = append(out, promToken{kind: promTokLBrack, raw: "[", start: start, end: i})
		case ']':
			out = append(out, promToken{kind: promTokRBrack, raw: "]", start: start, end: i})
		case ',':
			out = append(out, promToken{kind: promTokComma, raw: ",", start: start, end: i})
		case '=', '<', '>', '+', '-', '*', '/', '%', '^', '@':
			out = append(out, promToken{kind: promTokOp, raw: string(ch), start: start, end: i})
		default:
			return nil, fmt.Errorf("unexpected character %q at offset %d", ch, start)
		}
	}
	return out, nil
}

func unquotePromSingleString(raw string) (string, error) {
	if len(raw) < 2 || raw[0] != '\'' || raw[len(raw)-1] != '\'' {
		return "", fmt.Errorf("malformed single-quoted string")
	}
	inner := raw[1 : len(raw)-1]
	// Convert single-quoted PromQL literal to Go double-quoted literal so
	// strconv.Unquote decodes all escapes (\n, \xNN, \uNNNN, \UNNNNNNNN, octal)
	// identically to PromQL.
	var b strings.Builder
	b.Grow(len(inner) + 2)
	b.WriteByte('"')
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '\\' && i+1 < len(inner) {
			next := inner[i+1]
			if next == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			b.WriteByte('\\')
			b.WriteByte(next)
			i++
			continue
		}
		if c == '"' {
			b.WriteString(`\"`)
			continue
		}
		b.WriteByte(c)
	}
	b.WriteByte('"')
	return strconv.Unquote(b.String())
}

func isPromIdentStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == ':'
}

func isPromIdentContinue(ch byte) bool {
	return isPromIdentStart(ch) || (ch >= '0' && ch <= '9')
}

func isHexDigit(ch byte) bool {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
}

func isPromQLModifierKeyword(lower string) bool {
	switch lower {
	case "by", "without", "on", "ignoring", "group_left", "group_right":
		return true
	default:
		return false
	}
}

func isPromQLKeyword(lower string) bool {
	switch lower {
	case "and", "or", "unless", "bool", "offset", "atan2", "inf", "nan":
		return true
	default:
		return false
	}
}

func isPromQLAggOperator(lower string) bool {
	switch lower {
	case "sum", "min", "max", "avg", "group", "stddev", "stdvar", "count",
		"count_values", "bottomk", "topk", "quantile", "limitk", "limit_ratio":
		return true
	default:
		return false
	}
}

func validatePromQLLabelMatchers(inner []promToken, tenantLabelField, tenantID string) (hasExactTenant bool, matcherCount int, err error) {
	i := 0
	for i < len(inner) {
		if inner[i].kind != promTokIdent || strings.Contains(inner[i].raw, ":") {
			return false, 0, fmt.Errorf("%w: unsupported PromQL label matcher starting with %q", ErrForbidden, inner[i].raw)
		}
		if i+2 >= len(inner) {
			return false, 0, fmt.Errorf("%w: incomplete PromQL label matcher for %q", ErrForbidden, inner[i].raw)
		}
		labelName := inner[i].raw
		opTok := inner[i+1]
		valTok := inner[i+2]
		if opTok.kind != promTokOp || (opTok.raw != "=" && opTok.raw != "!=" && opTok.raw != "=~" && opTok.raw != "!~") {
			return false, 0, fmt.Errorf("%w: unsupported PromQL matcher operator %q", ErrForbidden, opTok.raw)
		}
		if valTok.kind != promTokString {
			return false, 0, fmt.Errorf("%w: PromQL matcher value for %q must be a string literal", ErrForbidden, labelName)
		}
		if strings.EqualFold(labelName, tenantLabelField) {
			if opTok.raw != "=" || valTok.val != tenantID {
				return false, 0, fmt.Errorf("%w: PromQL query attempts to select %s outside tenant %q", ErrForbidden, tenantLabelField, tenantID)
			}
			hasExactTenant = true
		}
		matcherCount++
		i += 3
		if i < len(inner) {
			if inner[i].kind != promTokComma {
				return false, 0, fmt.Errorf("%w: expected ',' between PromQL label matchers, got %q", ErrForbidden, inner[i].raw)
			}
			i++
		}
	}
	return hasExactTenant, matcherCount, nil
}

func (c *openObserveClient) enforceSQLTenantPredicate(sqlQuery, tenantID string) (string, error) {
	if strings.TrimSpace(tenantID) == "" {
		return "", fmt.Errorf("%w: verified tenant_id is required for SQL search", ErrForbidden)
	}
	// In multi-tenant shared-org mode, arbitrary raw SQL cannot be safely
	// isolated via subquery wrapping (e.g. alias spoofing `SELECT 'tenant-a' AS
	// tenant_id, * FROM default` or parenthesis breakouts). Fail closed and
	// require structured search parameters or dedicated per-tenant OpenObserve
	// orgs configured via TenantOrgs.
	if len(c.tenantOrgs[tenantID]) == 0 {
		return "", fmt.Errorf("%w: raw SQL queries are forbidden in multi-tenant shared-org mode; use structured search parameters or configure dedicated per-tenant orgs", ErrForbidden)
	}
	if regexp.MustCompile(`(?i)\bunion\b`).MatchString(sqlQuery) {
		return "", fmt.Errorf("%w: UNION SQL queries are forbidden in multi-tenant mode", ErrForbidden)
	}
	if !c.needsRowTenantFilter(tenantID) {
		return strings.TrimSpace(sqlQuery), nil
	}
	// Wrap the read-only SELECT inside the tenant's dedicated org so the tenant
	// predicate filters results consistently.
	return fmt.Sprintf(`SELECT * FROM (%s) AS _ao_tenant_scope WHERE "%s" = '%s'`,
		strings.TrimSpace(sqlQuery),
		strings.ReplaceAll(c.tenantLabelField, `"`, `""`),
		escapeSQLString(tenantID),
	), nil
}

func (c *openObserveClient) unconfiguredResult() map[string]any {
	return map[string]any{
		"configured": false,
		"available":  false,
		"backend":    "openobserve",
		"message":    "openobserve backend is not configured",
	}
}

func (c *openObserveClient) doJSON(ctx context.Context, method, fullURL string, reqBody []byte) (any, error) {
	var bodyReader *bytes.Reader
	if reqBody != nil {
		bodyReader = bytes.NewReader(reqBody)
	} else {
		bodyReader = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if !c.authHeader.IsEmpty() {
		req.Header.Set("Authorization", c.authHeader.Expose())
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			return nil, err
		}
		return nil, fmt.Errorf("openobserve request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, truncated, err := readBoundedBody(resp.Body, c.maxReadBytes)
	if err != nil {
		return nil, fmt.Errorf("read openobserve response: %w", err)
	}
	if resp.StatusCode >= 400 {
		snippet := strings.TrimSpace(string(raw))
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return nil, fmt.Errorf("openobserve returned HTTP %d: %s", resp.StatusCode, c.redactor.String(snippet))
	}
	if truncated {
		return map[string]any{
			"truncated": true,
			"preview":   c.redactor.String(string(raw)),
		}, nil
	}
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("openobserve returned invalid JSON: %w", err)
	}
	return parsed, nil
}

func (c *openObserveClient) queryPromQL(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	if err := validateOpenObserveEndpointArg(args); err != nil {
		return nil, err
	}
	query, err := reqString(args, "query")
	if err != nil {
		return nil, err
	}
	tid, err := c.requireTenantScope(id)
	if err != nil {
		return nil, err
	}
	org, err := c.resolveOrg(id, args)
	if err != nil {
		return nil, err
	}
	if c.needsRowTenantFilter(tid) {
		scopedQuery, err := c.enforcePromQLTenantPredicate(query, tid)
		if err != nil {
			return nil, err
		}
		query = scopedQuery
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}
	tVal, err := optString(args, "time")
	if err != nil {
		return nil, err
	}
	startVal, err := optString(args, "start")
	if err != nil {
		return nil, err
	}
	endVal, err := optString(args, "end")
	if err != nil {
		return nil, err
	}
	stepVal, err := optString(args, "step")
	if err != nil {
		return nil, err
	}
	timeoutVal, err := optString(args, "timeout")
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("query", query)
	if timeoutVal != "" {
		q.Set("timeout", timeoutVal)
	}
	endpoint := "query"
	queryType := "instant"
	if startVal != "" || endVal != "" {
		if startVal == "" || endVal == "" {
			return nil, fmt.Errorf("%w: range query requires both start and end", ErrBadArgs)
		}
		endpoint = "query_range"
		queryType = "range"
		q.Set("start", startVal)
		q.Set("end", endVal)
		if stepVal == "" {
			stepVal = "60s"
		}
		q.Set("step", stepVal)
	} else if tVal != "" {
		q.Set("time", tVal)
	}

	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/" + url.PathEscape(org) + "/prometheus/api/v1/" + endpoint
	u.RawQuery = q.Encode()

	data, err := c.doJSON(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"org":        org,
		"query":      query,
		"query_type": queryType,
		"data":       data,
	}, nil
}

func (c *openObserveClient) searchLogs(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet, http.MethodPost); err != nil {
		return nil, err
	}
	if err := validateOpenObserveEndpointArg(args); err != nil {
		return nil, err
	}
	return c.executeSearch(ctx, id, "logs", c.logsStream, args)
}

func (c *openObserveClient) searchTraces(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet, http.MethodPost); err != nil {
		return nil, err
	}
	if err := validateOpenObserveEndpointArg(args); err != nil {
		return nil, err
	}
	return c.executeSearch(ctx, id, "traces", c.tracesStream, args)
}

func (c *openObserveClient) executeSearch(ctx context.Context, id Identity, searchType, defaultStream string, args map[string]any) (any, error) {
	tid, err := c.requireTenantScope(id)
	if err != nil {
		return nil, err
	}
	org, err := c.resolveOrg(id, args)
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	from, err := optInt(args, "from", 0, 0, 10000)
	if err != nil {
		return nil, err
	}
	sqlQuery, err := optString(args, "sql")
	if err != nil {
		return nil, err
	}
	stream, err := c.resolveStream(id, defaultStream, args)
	if err != nil {
		return nil, err
	}
	if sqlQuery != "" {
		if err := validateReadOnlySQL(sqlQuery); err != nil {
			return nil, err
		}
		sqlQuery, err = c.enforceSQLTenantPredicate(sqlQuery, tid)
		if err != nil {
			return nil, err
		}
	} else {
		var tenantFilter string
		if c.needsRowTenantFilter(tid) {
			tenantFilter = fmt.Sprintf(`"%s" = '%s'`, strings.ReplaceAll(c.tenantLabelField, `"`, `""`), escapeSQLString(tid))
		}
		sqlQuery, err = buildSafeSearchSQL(searchType, stream, args, limit, tenantFilter)
		if err != nil {
			return nil, err
		}
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	now := time.Now().UTC()
	endTS := now.UnixMicro()
	startTS := now.Add(-15 * time.Minute).UnixMicro()
	if s, ok, err := optInt64(args, "start_time"); err != nil {
		return nil, err
	} else if ok {
		startTS = normalizeMicros(s)
	}
	if e, ok, err := optInt64(args, "end_time"); err != nil {
		return nil, err
	} else if ok {
		endTS = normalizeMicros(e)
	}
	if endTS < startTS {
		return nil, fmt.Errorf("%w: end_time must be >= start_time", ErrBadArgs)
	}

	payload := map[string]any{
		"query": map[string]any{
			"sql":        sqlQuery,
			"start_time": startTS,
			"end_time":   endTS,
			"from":       from,
			"size":       limit,
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/" + url.PathEscape(org) + "/_search"
	q := url.Values{}
	q.Set("type", searchType)
	u.RawQuery = q.Encode()

	parsed, err := c.doJSON(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return nil, err
	}
	respMap := map[string]any{
		"configured": true,
		"available":  true,
		"org":        org,
		"type":       searchType,
		"stream":     stream,
	}
	if obj, ok := parsed.(map[string]any); ok {
		if hits, ok := obj["hits"].([]any); ok {
			if len(hits) > limit {
				hits = hits[:limit]
				respMap["truncated"] = true
			}
			respMap["hits"] = hits
			respMap["returned_count"] = len(hits)
		} else {
			respMap["hits"] = []any{}
		}
		if total, ok := obj["total"]; ok {
			respMap["total"] = total
		}
		if took, ok := obj["took"]; ok {
			respMap["took"] = took
		}
		if trunc, ok := obj["truncated"]; ok {
			respMap["truncated"] = trunc
		}
	} else {
		respMap["data"] = parsed
	}
	return respMap, nil
}

func buildSafeSearchSQL(searchType, stream string, args map[string]any, limit int, extraClauses ...string) (string, error) {
	var clauses []string
	for _, extra := range extraClauses {
		if strings.TrimSpace(extra) != "" {
			clauses = append(clauses, extra)
		}
	}
	if searchType == "traces" {
		if svc, err := optString(args, "service"); err != nil {
			return "", err
		} else if svc != "" {
			clauses = append(clauses, fmt.Sprintf("service_name = '%s'", escapeSQLString(svc)))
		}
		if tid, err := optString(args, "trace_id"); err != nil {
			return "", err
		} else if tid != "" {
			clauses = append(clauses, fmt.Sprintf("trace_id = '%s'", escapeSQLString(tid)))
		}
		if op, err := optString(args, "operation"); err != nil {
			return "", err
		} else if op != "" {
			clauses = append(clauses, fmt.Sprintf("operation_name = '%s'", escapeSQLString(op)))
		}
		if dur, ok, err := optFloat(args, "min_duration_ms"); err != nil {
			return "", err
		} else if ok && dur > 0 {
			clauses = append(clauses, fmt.Sprintf("duration >= %s", strconv.FormatFloat(dur*1000, 'f', -1, 64)))
		}
	}
	quotedStream := strings.ReplaceAll(stream, `"`, `""`)
	q := fmt.Sprintf(`SELECT * FROM "%s"`, quotedStream)
	if len(clauses) > 0 {
		q += " WHERE " + strings.Join(clauses, " AND ")
	}
	q += fmt.Sprintf(" LIMIT %d", limit)
	return q, nil
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

func normalizeMicros(ts int64) int64 {
	if ts > 0 && ts < 1_000_000_000_000 {
		return ts * 1_000_000
	}
	return ts
}

func (c *openObserveClient) listAlerts(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	if err := validateOpenObserveEndpointArg(args); err != nil {
		return nil, err
	}
	tid, err := c.requireTenantScope(id)
	if err != nil {
		return nil, err
	}
	org, err := c.resolveOrg(id, args)
	if err != nil {
		return nil, err
	}
	stream, err := optString(args, "stream")
	if err != nil {
		return nil, err
	}
	if allowed := c.tenantStreams[tid]; len(allowed) > 0 && stream != "" && !containsCaseFold(allowed, stream) {
		return nil, fmt.Errorf("%w: stream %q is not allowed for tenant %q", ErrForbidden, stream, tid)
	}
	if err := validateSafeIdentifier(stream, "stream"); err != nil {
		return nil, err
	}
	streamType, err := optString(args, "stream_type")
	if err != nil {
		return nil, err
	}
	if streamType != "" {
		switch strings.ToLower(streamType) {
		case "logs", "metrics", "traces":
			streamType = strings.ToLower(streamType)
		default:
			return nil, fmt.Errorf("%w: stream_type must be logs, metrics, or traces", ErrBadArgs)
		}
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v2/" + url.PathEscape(org) + "/alerts"
	q := url.Values{}
	if stream != "" {
		q.Set("stream", stream)
	}
	if streamType != "" {
		q.Set("type", streamType)
	}
	u.RawQuery = q.Encode()

	parsed, err := c.doJSON(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	var list []any
	switch v := parsed.(type) {
	case map[string]any:
		if arr, ok := v["list"].([]any); ok {
			list = arr
		} else if arr, ok := v["alerts"].([]any); ok {
			list = arr
		}
	case []any:
		list = v
	}
	if len(c.tenantOrgs[tid]) == 0 {
		// Shared org: filter alerts to those belonging to tid.
		filtered := make([]any, 0, len(list))
		for _, item := range list {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if alertMatchesTenant(m, c.tenantLabelField, tid) {
				filtered = append(filtered, item)
			}
		}
		list = filtered
	}
	truncated := false
	total := len(list)
	if len(list) > limit {
		list = list[:limit]
		truncated = true
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"org":        org,
		"alerts":     list,
		"total":      total,
		"truncated":  truncated,
	}, nil
}

func alertMatchesTenant(m map[string]any, field, tenantID string) bool {
	if v, ok := m[field].(string); ok && strings.EqualFold(strings.TrimSpace(v), tenantID) {
		return true
	}
	if v, ok := m["tenant_id"].(string); ok && strings.EqualFold(strings.TrimSpace(v), tenantID) {
		return true
	}
	if labels, ok := m["labels"].(map[string]any); ok {
		if v, ok := labels[field].(string); ok && strings.EqualFold(strings.TrimSpace(v), tenantID) {
			return true
		}
		if v, ok := labels["tenant_id"].(string); ok && strings.EqualFold(strings.TrimSpace(v), tenantID) {
			return true
		}
	}
	return false
}

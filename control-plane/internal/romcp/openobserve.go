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
	Token               string              `json:"-"`
	TokenFile           string              `json:"token_file,omitempty"`
	Username            string              `json:"username,omitempty"`
	Password            string              `json:"-"`
	PasswordFile        string              `json:"password_file,omitempty"`
	MaxRequestBytes     int64               `json:"-"`
	MaxResponseBytes    int                 `json:"-"`
	RequestTimeout      time.Duration
	Authenticator       Authenticator
	MultiTenant         bool   `json:"-"`
	DefaultTenantID     string `json:"-"`
	Logger              *slog.Logger
	HTTPClient          *http.Client
}

type openObserveClient struct {
	baseURL             *url.URL
	org                 string
	logsStream          string
	tracesStream        string
	multiTenant         bool
	tenantOrgs          map[string][]string
	tenantStreams       map[string][]string
	tenantLabelField    string
	enforceTenantFilter bool
	authHeader          string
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
		base = http.DefaultTransport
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
	maxRead := max(int64(maxResp)*4, 512<<10)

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
		multiTenant:         cfg.MultiTenant,
		tenantOrgs:          cloneStringSliceMap(cfg.TenantOrgs),
		tenantStreams:       cloneStringSliceMap(cfg.TenantStreams),
		tenantLabelField:    tenantLabelField,
		enforceTenantFilter: cfg.EnforceTenantFilter,
		authHeader:          authHeader,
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
		MultiTenant:      cfg.MultiTenant,
		DefaultTenantID:  cfg.DefaultTenantID,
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
	if !c.multiTenant {
		return strings.TrimSpace(id.TenantID), nil
	}
	tid := strings.TrimSpace(id.TenantID)
	if tid == "" {
		return "", fmt.Errorf("%w: verified tenant_id is required on openobserve-ro in multi-tenant mode", ErrForbidden)
	}
	if err := validateSafeIdentifier(tid, "tenant_id"); err != nil {
		return "", err
	}
	if len(c.tenantOrgs[tid]) == 0 && !c.enforceTenantFilter {
		return "", fmt.Errorf("%w: openobserve-ro tenant isolation mapping/filter is not configured for tenant %q", ErrForbidden, tid)
	}
	return tid, nil
}

func (c *openObserveClient) resolveOrg(id Identity, args map[string]any) (string, error) {
	org, err := optString(args, "org")
	if err != nil {
		return "", err
	}
	if c.multiTenant {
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
	} else if org == "" {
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
	if c.multiTenant {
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
	}
	if stream == "" {
		stream = defaultStream
	}
	if err := validateSafeIdentifier(stream, "stream"); err != nil {
		return "", err
	}
	return stream, nil
}

// enforcePromQLTenantPredicate injects or enforces a tenant label predicate on
// PromQL queries in multi-tenant mode, rejecting explicit cross-tenant label
// selectors fail-closed.
func (c *openObserveClient) enforcePromQLTenantPredicate(query, tenantID string) (string, error) {
	if !c.multiTenant || tenantID == "" {
		return query, nil
	}
	// Reject any existing tenant label matcher targeting another tenant or regex negation.
	reExistingTenant := regexp.MustCompile(`(?i)\b` + regexp.QuoteMeta(c.tenantLabelField) + `\s*(=~|!=|!~|=)\s*"([^"]*)"`)
	matches := reExistingTenant.FindAllStringSubmatch(query, -1)
	for _, m := range matches {
		op, val := m[1], m[2]
		if op != "=" || val != tenantID {
			return "", fmt.Errorf("%w: PromQL query attempts to select %s outside tenant %q", ErrForbidden, c.tenantLabelField, tenantID)
		}
	}
	if len(matches) > 0 {
		return query, nil
	}
	// Inject tenant matcher into the first selector block if present, or wrap
	// bare metric name selectors with {tenant_id="<tid>"}.
	matcher := fmt.Sprintf(`%s="%s"`, c.tenantLabelField, tenantID)
	if idx := strings.IndexByte(query, '{'); idx >= 0 {
		if idx+1 < len(query) && query[idx+1] == '}' {
			return query[:idx+1] + matcher + query[idx+1:], nil
		}
		return query[:idx+1] + matcher + "," + query[idx+1:], nil
	}
	if reSafeIdent.MatchString(strings.TrimSpace(query)) {
		return strings.TrimSpace(query) + "{" + matcher + "}", nil
	}
	return "", fmt.Errorf("%w: PromQL query in multi-tenant mode must include %s selector", ErrForbidden, matcher)
}

func (c *openObserveClient) enforceSQLTenantPredicate(sqlQuery, tenantID string) (string, error) {
	if !c.multiTenant || tenantID == "" {
		return sqlQuery, nil
	}
	if regexp.MustCompile(`(?i)\bunion\b`).MatchString(sqlQuery) {
		return "", fmt.Errorf("%w: UNION SQL queries are forbidden in multi-tenant mode", ErrForbidden)
	}
	// Wrap the read-only SELECT so the tenant predicate ALWAYS filters the
	// result set even if caller SQL contains complex OR clauses.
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
	if c.authHeader != "" {
		req.Header.Set("Authorization", c.authHeader)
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
	scopedQuery, err := c.enforcePromQLTenantPredicate(query, tid)
	if err != nil {
		return nil, err
	}
	query = scopedQuery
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
		tenantFilter := ""
		if c.multiTenant {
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
	if c.multiTenant {
		if allowed := c.tenantStreams[tid]; len(allowed) > 0 && stream != "" && !containsCaseFold(allowed, stream) {
			return nil, fmt.Errorf("%w: stream %q is not allowed for tenant %q", ErrForbidden, stream, tid)
		}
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
	if c.multiTenant && len(c.tenantOrgs[tid]) == 0 {
		// Shared org in multi-tenant mode: filter alerts to those belonging to tid.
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

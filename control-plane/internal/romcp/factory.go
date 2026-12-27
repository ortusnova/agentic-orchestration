package romcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ServerNameFactoryState is the canonical MCP server name for read-only factory state tools.
const ServerNameFactoryState = "factory-state"

// EgressUsageProvider returns a live spend/quota snapshot in-process (for example
// directly from cp-egress's LLM metering store) without an extra HTTP round trip.
type EgressUsageProvider func(ctx context.Context, job, workstreamID string) (any, error)

// TenantEgressUsageProvider returns a live tenant-isolated spend/quota snapshot
// in-process (bound strictly to the verified tenantID).
type TenantEgressUsageProvider func(ctx context.Context, tenantID, job, workstreamID string) (any, error)

// TenantRepoAllowFunc reports whether repo (owner/name) belongs to tenantID.
type TenantRepoAllowFunc func(ctx context.Context, tenantID, repo string) (bool, error)

// PlanningStateProvider returns read-only factory goals and OpenSpec plan
// status in-process (for example in ao-control --role=all or --role=control)
// without coupling romcp to control-plane persistence or HTTP packages.
type PlanningStateProvider interface {
	GetGoals(ctx context.Context, statusFilter string, limit int) (any, error)
	GetPlanStatus(ctx context.Context, changeFilter, storyFilter string, limit int) (any, error)
}

// FactoryStateConfig configures the factory-state MCP server. Every backend is
// optional; unconfigured backends degrade gracefully without breaking the rest.
type FactoryStateConfig struct {
	// PlanningStore is an optional http(s) URL serving read-only /api/v1/goals
	// and /api/v1/plan/status (used when PlanningProvider is nil).
	PlanningStore          string                `json:"planning_store,omitempty"`
	PlanningStoreToken     string                `json:"-"`
	PlanningStoreTokenFile string                `json:"planning_store_token_file,omitempty"`
	PlanningProvider       PlanningStateProvider `json:"-"`

	// Forge configures GitHub or Forgejo/Gitea read-only PR and CI inspection.
	ForgeURL          string              `json:"forge_url,omitempty"`
	ForgeKind         string              `json:"forge_kind,omitempty"` // "github", "forgejo", or "" (auto)
	ForgeDefaultRepo  string              `json:"forge_default_repo,omitempty"`
	ForgeToken        string              `json:"-"`
	ForgeTokenFile    string              `json:"forge_token_file,omitempty"`
	TenantRepos       map[string][]string `json:"tenant_repos,omitempty"`
	TenantRepoAllowFn TenantRepoAllowFunc `json:"-"`
	// ListPRsFn optionally delegates open PR listing to the control plane's
	// canonical ports.ForgeProvider adapter instead of direct HTTP calls.
	ListPRsFn func(ctx context.Context, owner, repo, state string, limit int) (any, error) `json:"-"`

	// Zot configures an OCI Distribution / zot registry for image digest inspection.
	ZotURL            string              `json:"zot_url,omitempty"`
	ZotToken          string              `json:"-"`
	ZotTokenFile      string              `json:"zot_token_file,omitempty"`
	ZotUsername       string              `json:"zot_username,omitempty"`
	ZotPassword       string              `json:"-"`
	ZotPasswordFile   string              `json:"zot_password_file,omitempty"`
	TenantZotPrefixes map[string][]string `json:"tenant_zot_prefixes,omitempty"`

	// Hatchet configures Hatchet read-only workflow run inspection.
	HatchetURL       string            `json:"hatchet_url,omitempty"`
	HatchetTenant    string            `json:"hatchet_tenant,omitempty"`
	HatchetToken     string            `json:"-"`
	HatchetTokenFile string            `json:"hatchet_token_file,omitempty"`
	TenantHatchetMap map[string]string `json:"tenant_hatchet_map,omitempty"`
	// ListHatchetRunsFn optionally delegates Hatchet run listing to the control
	// plane's canonical ports.Orchestrator adapter.
	ListHatchetRunsFn func(ctx context.Context, hatchetTenant, tenantID, status, workflowID string, limit int) (any, error) `json:"-"`

	// EgressUsage configures read-only spend queries via HTTP or in-process callback.
	EgressUsageURL            string `json:"egress_usage_url,omitempty"`
	EgressUsageToken          string `json:"-"`
	EgressUsageTokenFile      string `json:"egress_usage_token_file,omitempty"`
	EgressUsageProvider       EgressUsageProvider
	TenantEgressUsageProvider TenantEgressUsageProvider

	MaxRequestBytes  int64
	MaxResponseBytes int
	RequestTimeout   time.Duration
	Authenticator    Authenticator
	MultiTenant      bool   `json:"-"`
	DefaultTenantID  string `json:"-"`
	Logger           *slog.Logger
	HTTPClient       *http.Client
}

type factoryClient struct {
	multiTenant        bool
	planningProvider   PlanningStateProvider
	planningStoreURL   *url.URL
	planningStoreToken string

	forgeURL          *url.URL
	forgeKind         string
	forgeDefaultRepo  string
	forgeToken        string
	tenantRepos       map[string][]string
	tenantRepoAllowFn TenantRepoAllowFunc
	listPRsFn         func(ctx context.Context, owner, repo, state string, limit int) (any, error)

	zotURL            *url.URL
	zotAuth           string
	tenantZotPrefixes map[string][]string

	hatchetURL        *url.URL
	hatchetTenant     string
	hatchetToken      string
	tenantHatchetMap  map[string]string
	listHatchetRunsFn func(ctx context.Context, hatchetTenant, tenantID, status, workflowID string, limit int) (any, error)

	egressUsageURL            *url.URL
	egressUsageToken          string
	egressUsageProvider       EgressUsageProvider
	tenantEgressUsageProvider TenantEgressUsageProvider

	httpClient   *http.Client
	redactor     *Redactor
	maxReadBytes int64
}

var (
	reForgeRepo = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
	reGitRef    = regexp.MustCompile(`^[A-Za-z0-9._/@-]+$`)
	reOCIRepo   = regexp.MustCompile(`^[a-z0-9]+(?:[._/-][a-z0-9]+)*$`)
	reOCITag    = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
)

// factoryReadOnlyTransport enforces strictly GET/HEAD against all factory-state backends.
type factoryReadOnlyTransport struct {
	base http.RoundTripper
}

func (t *factoryReadOnlyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	switch strings.ToUpper(req.Method) {
	case http.MethodGet, http.MethodHead:
	default:
		return nil, fmt.Errorf("%w: factory-state permits strictly GET/HEAD upstream (got %s)", ErrForbidden, req.Method)
	}
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

// NewFactoryStateServer constructs the read-only factory-state MCP server.
func NewFactoryStateServer(cfg FactoryStateConfig) (*Server, error) {
	planToken, err := resolveSecret(cfg.PlanningStoreToken, cfg.PlanningStoreTokenFile)
	if err != nil {
		return nil, fmt.Errorf("planning_store token: %w", err)
	}
	forgeToken, err := resolveSecret(cfg.ForgeToken, cfg.ForgeTokenFile)
	if err != nil {
		return nil, fmt.Errorf("forge token: %w", err)
	}
	zotToken, err := resolveSecret(cfg.ZotToken, cfg.ZotTokenFile)
	if err != nil {
		return nil, fmt.Errorf("zot token: %w", err)
	}
	zotPass, err := resolveSecret(cfg.ZotPassword, cfg.ZotPasswordFile)
	if err != nil {
		return nil, fmt.Errorf("zot password: %w", err)
	}
	hatchetToken, err := resolveSecret(cfg.HatchetToken, cfg.HatchetTokenFile)
	if err != nil {
		return nil, fmt.Errorf("hatchet token: %w", err)
	}
	egressToken, err := resolveSecret(cfg.EgressUsageToken, cfg.EgressUsageTokenFile)
	if err != nil {
		return nil, fmt.Errorf("egress usage token: %w", err)
	}

	fc := &factoryClient{
		multiTenant:               cfg.MultiTenant,
		planningProvider:          cfg.PlanningProvider,
		planningStoreToken:        planToken,
		forgeDefaultRepo:          strings.TrimSpace(cfg.ForgeDefaultRepo),
		forgeToken:                forgeToken,
		tenantRepos:               cloneStringSliceMap(cfg.TenantRepos),
		tenantRepoAllowFn:         cfg.TenantRepoAllowFn,
		listPRsFn:                 cfg.ListPRsFn,
		tenantZotPrefixes:         cloneStringSliceMap(cfg.TenantZotPrefixes),
		hatchetTenant:             strings.TrimSpace(cfg.HatchetTenant),
		hatchetToken:              hatchetToken,
		tenantHatchetMap:          cloneStringMap(cfg.TenantHatchetMap),
		listHatchetRunsFn:         cfg.ListHatchetRunsFn,
		egressUsageToken:          egressToken,
		egressUsageProvider:       cfg.EgressUsageProvider,
		tenantEgressUsageProvider: cfg.TenantEgressUsageProvider,
	}

	if ps := strings.TrimSpace(cfg.PlanningStore); ps != "" {
		u, err := parseHTTPURL(ps)
		if err != nil {
			return nil, fmt.Errorf("planning_store URL: %w", err)
		}
		fc.planningStoreURL = u
	}
	if strings.TrimSpace(cfg.ForgeURL) != "" {
		u, err := parseHTTPURL(cfg.ForgeURL)
		if err != nil {
			return nil, fmt.Errorf("forge_url: %w", err)
		}
		fc.forgeURL = u
		kind := strings.ToLower(strings.TrimSpace(cfg.ForgeKind))
		if kind == "" {
			if strings.Contains(strings.ToLower(u.Host), "github.com") {
				kind = "github"
			} else {
				kind = "forgejo"
			}
		}
		switch kind {
		case "github", "forgejo":
			fc.forgeKind = kind
		default:
			return nil, fmt.Errorf("forge_kind %q: want github or forgejo", cfg.ForgeKind)
		}
	}
	var zotBasicB64 string
	if strings.TrimSpace(cfg.ZotURL) != "" {
		u, err := parseHTTPURL(cfg.ZotURL)
		if err != nil {
			return nil, fmt.Errorf("zot_url: %w", err)
		}
		fc.zotURL = u
		if zotToken != "" {
			fc.zotAuth = "Bearer " + zotToken
		} else if strings.TrimSpace(cfg.ZotUsername) != "" {
			zotBasicB64 = base64.StdEncoding.EncodeToString([]byte(strings.TrimSpace(cfg.ZotUsername) + ":" + zotPass))
			fc.zotAuth = "Basic " + zotBasicB64
		}
	}
	if strings.TrimSpace(cfg.HatchetURL) != "" {
		u, err := parseHTTPURL(cfg.HatchetURL)
		if err != nil {
			return nil, fmt.Errorf("hatchet_url: %w", err)
		}
		fc.hatchetURL = u
	}
	if strings.TrimSpace(cfg.EgressUsageURL) != "" {
		u, err := parseHTTPURL(cfg.EgressUsageURL)
		if err != nil {
			return nil, fmt.Errorf("egress_usage_url: %w", err)
		}
		fc.egressUsageURL = u
	}

	redactor := NewRedactor(
		planToken,
		forgeToken,
		zotToken,
		zotPass,
		zotBasicB64,
		fc.zotAuth,
		hatchetToken,
		egressToken,
	)

	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	var baseTransport http.RoundTripper
	if cfg.HTTPClient != nil && cfg.HTTPClient.Transport != nil {
		baseTransport = cfg.HTTPClient.Transport
	}
	fc.httpClient = &http.Client{
		Timeout:       timeout,
		Transport:     &factoryReadOnlyTransport{base: baseTransport},
		CheckRedirect: sameOriginCheckRedirect,
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxResponseBytes
	}
	maxRead := max(int64(maxResp)*4, DefaultMaxUpstreamReadBytes)
	fc.redactor = redactor
	fc.maxReadBytes = maxRead

	tools := []Tool{
		{
			Descriptor: ToolDescriptor{
				Name:        "get_goals",
				Description: "Read factory goals and milestones from the configured planning_store (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"status": map[string]any{"type": "string", "description": "Optional status filter."},
						"limit":  map[string]any{"type": "integer", "description": "Maximum goals to return (default 100, max 500)."},
					},
				},
			},
			Handler: fc.getGoals,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "get_plan_status",
				Description: "Read OpenSpec plan changes and deliverables from planning_store (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"change":   map[string]any{"type": "string", "description": "Optional change name filter."},
						"story_id": map[string]any{"type": "string", "description": "Optional deliverable/story ID filter."},
						"limit":    map[string]any{"type": "integer", "description": "Maximum items to return (default 100, max 500)."},
					},
				},
			},
			Handler: fc.getPlanStatus,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "list_prs",
				Description: "List pull requests from the configured Forgejo or GitHub backend (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"repo":  map[string]any{"type": "string", "description": "Repository in owner/repo format (defaults to configured forge_default_repo)."},
						"state": map[string]any{"type": "string", "description": "Pull request state: open, closed, or all (default open)."},
						"limit": map[string]any{"type": "integer", "description": "Maximum pull requests to return (default 30, max 100)."},
					},
				},
			},
			Handler: fc.listPRs,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "get_ci_status",
				Description: "Get CI check runs and commit status for a Git ref from the configured Forgejo or GitHub backend (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"repo": map[string]any{"type": "string", "description": "Repository in owner/repo format (defaults to configured forge_default_repo)."},
						"ref":  map[string]any{"type": "string", "description": "Git commit SHA, branch, or tag."},
					},
					"required": []string{"ref"},
				},
			},
			Handler: fc.getCIStatus,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "list_zot_digests",
				Description: "List repositories, tags, and OCI image digests from the configured zot registry (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"repository": map[string]any{"type": "string", "description": "Optional OCI repository path (omit to list catalog repositories)."},
						"tag":        map[string]any{"type": "string", "description": "Optional specific tag to resolve its digest."},
						"limit":      map[string]any{"type": "integer", "description": "Maximum repositories or tags to inspect (default 20, max 50)."},
					},
				},
			},
			Handler: fc.listZotDigests,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "list_hatchet_runs",
				Description: "List recent Hatchet workflow runs from the configured Hatchet backend (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"tenant":      map[string]any{"type": "string", "description": "Optional Hatchet tenant ID override."},
						"workflow_id": map[string]any{"type": "string", "description": "Optional workflow ID filter."},
						"status":      map[string]any{"type": "string", "description": "Optional run status filter (e.g. RUNNING, COMPLETED, FAILED)."},
						"limit":       map[string]any{"type": "integer", "description": "Maximum runs to return (default 50, max 200)."},
					},
				},
			},
			Handler: fc.listHatchetRuns,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "get_egress_spend",
				Description: "Inspect live LLM and egress spend, token usage, and quota ceilings from the control plane (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"job":           map[string]any{"type": "string", "description": "Optional job identifier filter."},
						"workstream_id": map[string]any{"type": "string", "description": "Optional workstream identifier filter."},
					},
				},
			},
			Handler: fc.getEgressSpend,
		},
	}

	return NewServer(ServerOptions{
		Name:             ServerNameFactoryState,
		Version:          "1",
		Instructions:     "Read-only factory state server spanning planning_store, Forgejo/GitHub, zot, Hatchet, and egress spend. All upstream credentials stay on the control plane.",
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

func unconfiguredBackend(backend, msg string) map[string]any {
	return map[string]any{
		"configured": false,
		"available":  false,
		"backend":    backend,
		"message":    msg,
	}
}

func (c *factoryClient) doGetJSON(ctx context.Context, fullURL, authHeader string, extraHeaders map[string]string) (int, any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			return 0, nil, err
		}
		return 0, nil, fmt.Errorf("upstream GET failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, truncated, err := readBoundedBody(resp.Body, c.maxReadBytes)
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read upstream response: %w", err)
	}
	if resp.StatusCode >= 400 {
		snippet := strings.TrimSpace(string(raw))
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return resp.StatusCode, nil, fmt.Errorf("upstream returned HTTP %d: %s", resp.StatusCode, c.redactor.String(snippet))
	}
	if truncated {
		return resp.StatusCode, map[string]any{"truncated": true, "preview": c.redactor.String(string(raw))}, nil
	}
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return resp.StatusCode, nil, fmt.Errorf("upstream returned invalid JSON: %w", err)
	}
	return resp.StatusCode, parsed, nil
}

// --- 1. get_goals ---

func (c *factoryClient) getGoals(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	tid, err := c.requireVerifiedTenant(id)
	if err != nil {
		return nil, err
	}
	if tid != "" {
		ctx = ContextWithTenantID(ctx, tid)
	}
	statusFilter, err := optString(args, "status")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.planningProvider == nil && c.planningStoreURL == nil {
		return unconfiguredBackend("planning_store", "planning_store is not configured"), nil
	}

	if c.planningProvider != nil {
		data, err := c.planningProvider.GetGoals(ctx, statusFilter, limit)
		if err != nil {
			return nil, fmt.Errorf("planning_store goals: %w", err)
		}
		return map[string]any{
			"configured": true,
			"available":  true,
			"source":     "in_process",
			"data":       data,
		}, nil
	}

	auth := ""
	if c.planningStoreToken != "" {
		auth = "Bearer " + c.planningStoreToken
	}
	headers := tenantHTTPHeaders(tid)
	u := *c.planningStoreURL
	u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/api/v1/goals"
	q := url.Values{}
	if statusFilter != "" {
		q.Set("status", statusFilter)
	}
	q.Set("limit", strconv.Itoa(limit))
	u.RawQuery = q.Encode()
	status, data, err := c.doGetJSON(ctx, u.String(), auth, headers)
	if err != nil && status == http.StatusNotFound {
		u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/goals"
		_, data, err = c.doGetJSON(ctx, u.String(), auth, headers)
	}
	if err != nil {
		return nil, fmt.Errorf("planning_store goals: %w", err)
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"source":     "http",
		"data":       data,
	}, nil
}

// --- 2. get_plan_status ---

func (c *factoryClient) getPlanStatus(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	tid, err := c.requireVerifiedTenant(id)
	if err != nil {
		return nil, err
	}
	if tid != "" {
		ctx = ContextWithTenantID(ctx, tid)
	}
	changeFilter, err := optString(args, "change")
	if err != nil {
		return nil, err
	}
	storyFilter, err := optString(args, "story_id")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.planningProvider == nil && c.planningStoreURL == nil {
		return unconfiguredBackend("planning_store", "planning_store is not configured"), nil
	}

	result := map[string]any{
		"configured": true,
		"available":  true,
	}

	if c.planningProvider != nil {
		data, err := c.planningProvider.GetPlanStatus(ctx, changeFilter, storyFilter, limit)
		if err != nil {
			return nil, fmt.Errorf("planning_store plan status: %w", err)
		}
		result["source"] = "in_process"
		result["plan"] = data
	} else if c.planningStoreURL != nil {
		auth := ""
		if c.planningStoreToken != "" {
			auth = "Bearer " + c.planningStoreToken
		}
		headers := tenantHTTPHeaders(tid)
		u := *c.planningStoreURL
		u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/api/v1/plan/status"
		q := url.Values{}
		if changeFilter != "" {
			q.Set("change", changeFilter)
		}
		if storyFilter != "" {
			q.Set("story_id", storyFilter)
		}
		q.Set("limit", strconv.Itoa(limit))
		u.RawQuery = q.Encode()
		status, data, err := c.doGetJSON(ctx, u.String(), auth, headers)
		if err != nil && status == http.StatusNotFound {
			u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/plan/status"
			_, data, err = c.doGetJSON(ctx, u.String(), auth, headers)
		}
		if err != nil {
			return nil, fmt.Errorf("planning_store plan status: %w", err)
		}
		result["source"] = "http"
		result["plan"] = data
	}

	return result, nil
}

// --- 3. list_prs ---

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		ck, cv := strings.TrimSpace(k), strings.TrimSpace(v)
		if ck != "" && cv != "" {
			out[ck] = cv
		}
	}
	return out
}

func tenantHTTPHeaders(tid string) map[string]string {
	if strings.TrimSpace(tid) == "" {
		return nil
	}
	return map[string]string{"X-Tenant-ID": strings.TrimSpace(tid)}
}

func (c *factoryClient) requireVerifiedTenant(id Identity) (string, error) {
	tid := strings.TrimSpace(id.TenantID)
	if c.multiTenant && tid == "" {
		return "", fmt.Errorf("%w: verified tenant_id is required on factory-state in multi-tenant mode", ErrForbidden)
	}
	return tid, nil
}

func (c *factoryClient) resolveForgeRepo(ctx context.Context, id Identity, args map[string]any) (string, string, error) {
	tid, err := c.requireVerifiedTenant(id)
	if err != nil {
		return "", "", err
	}
	repo, err := optString(args, "repo")
	if err != nil {
		return "", "", err
	}
	if repo == "" {
		if c.multiTenant && len(c.tenantRepos[tid]) > 0 {
			repo = c.tenantRepos[tid][0]
		} else if !c.multiTenant {
			repo = c.forgeDefaultRepo
		}
	}
	if repo == "" {
		return "", "", fmt.Errorf("%w: missing required %q (owner/repo)", ErrBadArgs, "repo")
	}
	if strings.Contains(repo, "..") || !reForgeRepo.MatchString(repo) {
		return "", "", fmt.Errorf("%w: repo %q must match owner/repo", ErrBadArgs, repo)
	}
	if c.multiTenant {
		allowed, err := c.isTenantRepoAllowed(ctx, tid, repo)
		if err != nil {
			return "", "", fmt.Errorf("verify tenant repository ownership: %w", err)
		}
		if !allowed {
			return "", "", fmt.Errorf("%w: repository %q is not owned by tenant %q", ErrForbidden, repo, tid)
		}
	}
	owner, name, _ := strings.Cut(repo, "/")
	return owner, name, nil
}

func (c *factoryClient) isTenantRepoAllowed(ctx context.Context, tenantID, repo string) (bool, error) {
	if containsCaseFold(c.tenantRepos[tenantID], repo) {
		return true, nil
	}
	if c.tenantRepoAllowFn != nil {
		return c.tenantRepoAllowFn(ctx, tenantID, repo)
	}
	return false, nil
}

func ociRepoMatchesPrefix(repo, prefix string) bool {
	p := strings.Trim(strings.TrimSpace(prefix), "/")
	if p == "" {
		return false
	}
	return repo == p || strings.HasPrefix(repo, p+"/")
}

func ociRepoAllowed(repo string, prefixes []string) bool {
	for _, p := range prefixes {
		if ociRepoMatchesPrefix(repo, p) {
			return true
		}
	}
	return false
}

func (c *factoryClient) forgeAuthAndHeaders() (string, map[string]string) {
	if c.forgeKind == "github" {
		auth := ""
		if c.forgeToken != "" {
			auth = "Bearer " + c.forgeToken
		}
		return auth, map[string]string{
			"Accept":               "application/vnd.github+json",
			"X-GitHub-Api-Version": "2022-11-28",
		}
	}
	auth := ""
	if c.forgeToken != "" {
		auth = "token " + c.forgeToken
	}
	return auth, nil
}

func (c *factoryClient) listPRs(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	if c.forgeURL == nil && c.listPRsFn == nil {
		return unconfiguredBackend("forge", "forge backend is not configured"), nil
	}
	owner, repo, err := c.resolveForgeRepo(ctx, id, args)
	if err != nil {
		return nil, err
	}
	state, err := optString(args, "state")
	if err != nil {
		return nil, err
	}
	if state == "" {
		state = "open"
	}
	switch strings.ToLower(state) {
	case "open", "closed", "all":
		state = strings.ToLower(state)
	default:
		return nil, fmt.Errorf("%w: state must be open, closed, or all", ErrBadArgs)
	}
	limit, err := optInt(args, "limit", 30, 1, 100)
	if err != nil {
		return nil, err
	}
	if c.listPRsFn != nil && state == "open" {
		return c.listPRsFn(ctx, owner, repo, state, limit)
	}

	u := *c.forgeURL
	q := url.Values{}
	q.Set("state", state)
	if c.forgeKind == "github" {
		u.Path = strings.TrimRight(c.forgeURL.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/pulls"
		q.Set("per_page", strconv.Itoa(limit))
	} else {
		u.Path = strings.TrimRight(c.forgeURL.Path, "/") + "/api/v1/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/pulls"
		q.Set("limit", strconv.Itoa(limit))
	}
	u.RawQuery = q.Encode()

	auth, headers := c.forgeAuthAndHeaders()
	_, data, err := c.doGetJSON(ctx, u.String(), auth, headers)
	if err != nil {
		return nil, fmt.Errorf("forge list_prs: %w", err)
	}
	arr, _ := data.([]any)
	prs := make([]map[string]any, 0, len(arr))
	for _, rawItem := range arr {
		if len(prs) >= limit {
			break
		}
		m, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		prs = append(prs, normalizePR(m))
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"forge_kind": c.forgeKind,
		"repo":       owner + "/" + repo,
		"state":      state,
		"prs":        prs,
		"total":      len(arr),
		"truncated":  len(arr) > len(prs),
	}, nil
}

func normalizePR(m map[string]any) map[string]any {
	author := ""
	if u, ok := m["user"].(map[string]any); ok {
		author, _ = u["login"].(string)
	}
	headRef := ""
	if h, ok := m["head"].(map[string]any); ok {
		headRef, _ = h["ref"].(string)
	}
	baseRef := ""
	if b, ok := m["base"].(map[string]any); ok {
		baseRef, _ = b["ref"].(string)
	}
	return map[string]any{
		"number":     m["number"],
		"title":      m["title"],
		"state":      m["state"],
		"draft":      m["draft"],
		"author":     author,
		"head_ref":   headRef,
		"base_ref":   baseRef,
		"html_url":   m["html_url"],
		"created_at": m["created_at"],
		"updated_at": m["updated_at"],
		"mergeable":  m["mergeable"],
	}
}

// --- 4. get_ci_status ---

func (c *factoryClient) getCIStatus(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	ref, err := reqString(args, "ref")
	if err != nil {
		return nil, err
	}
	if strings.Contains(ref, "..") || !reGitRef.MatchString(ref) {
		return nil, fmt.Errorf("%w: invalid git ref %q", ErrBadArgs, ref)
	}
	if c.forgeURL == nil {
		return unconfiguredBackend("forge", "forge backend is not configured"), nil
	}
	owner, repo, err := c.resolveForgeRepo(ctx, id, args)
	if err != nil {
		return nil, err
	}

	auth, headers := c.forgeAuthAndHeaders()
	checks := make([]map[string]any, 0)
	overallState := "unknown"

	if c.forgeKind == "github" {
		// Query GitHub check-runs and commit status (allowing either to 404).
		checkURL := *c.forgeURL
		checkURL.Path = strings.TrimRight(c.forgeURL.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/commits/" + url.PathEscape(ref) + "/check-runs"
		crStatus, crData, crErr := c.doGetJSON(ctx, checkURL.String(), auth, headers)
		if crErr == nil {
			if obj, ok := crData.(map[string]any); ok {
				if runs, ok := obj["check_runs"].([]any); ok {
					for _, raw := range runs {
						if m, ok := raw.(map[string]any); ok {
							checks = append(checks, map[string]any{
								"name":       m["name"],
								"status":     m["status"],
								"conclusion": m["conclusion"],
								"details":    m["html_url"],
							})
						}
					}
				}
			}
		} else if crStatus != http.StatusNotFound {
			return nil, fmt.Errorf("github check-runs: %w", crErr)
		}

		stURL := *c.forgeURL
		stURL.Path = strings.TrimRight(c.forgeURL.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/commits/" + url.PathEscape(ref) + "/status"
		stStatus, stData, stErr := c.doGetJSON(ctx, stURL.String(), auth, headers)
		if stErr == nil {
			if obj, ok := stData.(map[string]any); ok {
				if s, ok := obj["state"].(string); ok && s != "" {
					overallState = s
				}
				if statuses, ok := obj["statuses"].([]any); ok {
					for _, raw := range statuses {
						if m, ok := raw.(map[string]any); ok {
							checks = append(checks, map[string]any{
								"name":        m["context"],
								"status":      m["state"],
								"description": m["description"],
								"target_url":  m["target_url"],
							})
						}
					}
				}
			}
		} else if stStatus != http.StatusNotFound && crErr != nil {
			return nil, fmt.Errorf("github commit status: %w", stErr)
		}
		if overallState == "unknown" && len(checks) > 0 {
			overallState = deriveOverallState(checks)
		}
	} else {
		stURL := *c.forgeURL
		stURL.Path = strings.TrimRight(c.forgeURL.Path, "/") + "/api/v1/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/commits/" + url.PathEscape(ref) + "/status"
		_, stData, err := c.doGetJSON(ctx, stURL.String(), auth, headers)
		if err != nil {
			return nil, fmt.Errorf("forgejo commit status: %w", err)
		}
		if obj, ok := stData.(map[string]any); ok {
			if s, ok := obj["state"].(string); ok && s != "" {
				overallState = s
			}
			if statuses, ok := obj["statuses"].([]any); ok {
				for _, raw := range statuses {
					if m, ok := raw.(map[string]any); ok {
						checks = append(checks, map[string]any{
							"name":        m["context"],
							"status":      m["status"],
							"description": m["description"],
							"target_url":  m["target_url"],
						})
					}
				}
			}
		}
	}

	return map[string]any{
		"configured":  true,
		"available":   true,
		"forge_kind":  c.forgeKind,
		"repo":        owner + "/" + repo,
		"ref":         ref,
		"state":       overallState,
		"checks":      checks,
		"total_count": len(checks),
	}, nil
}

func deriveOverallState(checks []map[string]any) string {
	hasPending := false
	for _, ch := range checks {
		concl := strings.ToLower(fmt.Sprint(ch["conclusion"]))
		status := strings.ToLower(fmt.Sprint(ch["status"]))
		switch concl {
		case "failure", "timed_out", "cancelled", "action_required":
			return "failure"
		}
		if status == "failure" || status == "error" {
			return "failure"
		}
		if status == "pending" || status == "in_progress" || status == "queued" {
			hasPending = true
		}
	}
	if hasPending {
		return "pending"
	}
	return "success"
}

// --- 5. list_zot_digests ---

const ociManifestAccept = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json"

func (c *factoryClient) listZotDigests(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet, http.MethodHead); err != nil {
		return nil, err
	}
	tid, err := c.requireVerifiedTenant(id)
	if err != nil {
		return nil, err
	}
	var allowedPrefixes []string
	if c.multiTenant {
		allowedPrefixes = c.tenantZotPrefixes[tid]
		if len(allowedPrefixes) == 0 {
			return nil, fmt.Errorf("%w: zot registry access is not configured for tenant %q", ErrForbidden, tid)
		}
	}
	repo, err := optString(args, "repository")
	if err != nil {
		return nil, err
	}
	if repo != "" {
		if strings.Contains(repo, "..") || !reOCIRepo.MatchString(repo) {
			return nil, fmt.Errorf("%w: invalid OCI repository %q", ErrBadArgs, repo)
		}
		if c.multiTenant && !ociRepoAllowed(repo, allowedPrefixes) {
			return nil, fmt.Errorf("%w: OCI repository %q is outside tenant %q allowed prefixes", ErrForbidden, repo, tid)
		}
	}
	tag, err := optString(args, "tag")
	if err != nil {
		return nil, err
	}
	if tag != "" {
		if repo == "" {
			return nil, fmt.Errorf("%w: tag requires repository", ErrBadArgs)
		}
		if !reOCITag.MatchString(tag) {
			return nil, fmt.Errorf("%w: invalid OCI tag %q", ErrBadArgs, tag)
		}
	}
	limit, err := optInt(args, "limit", 20, 1, 50)
	if err != nil {
		return nil, err
	}
	if c.zotURL == nil {
		return unconfiguredBackend("zot", "zot registry backend is not configured"), nil
	}

	if repo == "" {
		u := *c.zotURL
		u.Path = strings.TrimRight(c.zotURL.Path, "/") + "/v2/_catalog"
		q := url.Values{}
		q.Set("n", strconv.Itoa(limit))
		u.RawQuery = q.Encode()
		_, data, err := c.doGetJSON(ctx, u.String(), c.zotAuth, nil)
		if err != nil {
			return nil, fmt.Errorf("zot catalog: %w", err)
		}
		var repos []any
		if obj, ok := data.(map[string]any); ok {
			repos, _ = obj["repositories"].([]any)
		}
		if c.multiTenant {
			filtered := make([]any, 0, len(repos))
			for _, rawRepo := range repos {
				if s, ok := rawRepo.(string); ok && ociRepoAllowed(s, allowedPrefixes) {
					filtered = append(filtered, s)
				}
			}
			repos = filtered
		}
		truncated := false
		if len(repos) > limit {
			repos = repos[:limit]
			truncated = true
		}
		return map[string]any{
			"configured":   true,
			"available":    true,
			"repositories": repos,
			"total":        len(repos),
			"truncated":    truncated,
		}, nil
	}

	var tags []string
	truncated := false
	if tag != "" {
		tags = []string{tag}
	} else {
		u := *c.zotURL
		u.Path = strings.TrimRight(c.zotURL.Path, "/") + "/v2/" + repo + "/tags/list"
		q := url.Values{}
		q.Set("n", strconv.Itoa(limit))
		u.RawQuery = q.Encode()
		_, data, err := c.doGetJSON(ctx, u.String(), c.zotAuth, nil)
		if err != nil {
			return nil, fmt.Errorf("zot tags/list: %w", err)
		}
		if obj, ok := data.(map[string]any); ok {
			if rawTags, ok := obj["tags"].([]any); ok {
				for _, rt := range rawTags {
					if s, ok := rt.(string); ok && reOCITag.MatchString(s) {
						tags = append(tags, s)
					}
				}
			}
		}
		sort.Strings(tags)
		if len(tags) > limit {
			tags = tags[:limit]
			truncated = true
		}
	}

	digests := make([]map[string]any, 0, len(tags))
	for _, t := range tags {
		entry, err := c.headZotManifest(ctx, repo, t)
		if err != nil {
			digests = append(digests, map[string]any{
				"repository": repo,
				"tag":        t,
				"error":      c.redactor.String(err.Error()),
			})
			continue
		}
		digests = append(digests, entry)
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"repository": repo,
		"digests":    digests,
		"total":      len(digests),
		"truncated":  truncated,
	}, nil
}

func (c *factoryClient) headZotManifest(ctx context.Context, repo, tag string) (map[string]any, error) {
	u := *c.zotURL
	u.Path = strings.TrimRight(c.zotURL.Path, "/") + "/v2/" + repo + "/manifests/" + url.PathEscape(tag)

	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", ociManifestAccept)
	if c.zotAuth != "" {
		req.Header.Set("Authorization", c.zotAuth)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("manifest HEAD returned HTTP %d", resp.StatusCode)
	}
	return map[string]any{
		"repository":     repo,
		"tag":            tag,
		"digest":         resp.Header.Get("Docker-Content-Digest"),
		"media_type":     resp.Header.Get("Content-Type"),
		"content_length": resp.ContentLength,
	}, nil
}

// --- 6. list_hatchet_runs ---

func (c *factoryClient) listHatchetRuns(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	tid, err := c.requireVerifiedTenant(id)
	if err != nil {
		return nil, err
	}
	callerTenant, err := optString(args, "tenant")
	if err != nil {
		return nil, err
	}
	// Never allow caller-supplied tenant overrides to pivot across tenants.
	var hatchetTenant string
	if c.multiTenant {
		if callerTenant != "" && callerTenant != tid && callerTenant != c.tenantHatchetMap[tid] {
			return nil, fmt.Errorf("%w: tenant override %q is forbidden in multi-tenant mode", ErrForbidden, callerTenant)
		}
		if mapped := c.tenantHatchetMap[tid]; mapped != "" {
			hatchetTenant = mapped
		} else {
			hatchetTenant = c.hatchetTenant
		}
	} else {
		if callerTenant != "" && c.hatchetTenant != "" && callerTenant != c.hatchetTenant {
			return nil, fmt.Errorf("%w: tenant override %q does not match configured hatchet_tenant", ErrForbidden, callerTenant)
		}
		hatchetTenant = c.hatchetTenant
		if hatchetTenant == "" {
			hatchetTenant = callerTenant
		}
	}
	workflowID, err := optString(args, "workflow_id")
	if err != nil {
		return nil, err
	}
	statusFilter, err := optString(args, "status")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 50, 1, 200)
	if err != nil {
		return nil, err
	}
	if c.listHatchetRunsFn != nil {
		if hatchetTenant == "" {
			return nil, fmt.Errorf("%w: hatchet_tenant is not configured", ErrBadArgs)
		}
		if strings.Contains(hatchetTenant, "..") || strings.ContainsAny(hatchetTenant, `/\?#%`+" \t\r\n") {
			return nil, fmt.Errorf("%w: invalid tenant %q", ErrBadArgs, hatchetTenant)
		}
		return c.listHatchetRunsFn(ctx, hatchetTenant, tid, statusFilter, workflowID, limit)
	}
	if c.hatchetURL == nil {
		return unconfiguredBackend("hatchet", "hatchet backend is not configured"), nil
	}
	if hatchetTenant == "" {
		return nil, fmt.Errorf("%w: hatchet_tenant is not configured", ErrBadArgs)
	}
	if strings.Contains(hatchetTenant, "..") || strings.ContainsAny(hatchetTenant, `/\?#%`+" \t\r\n") {
		return nil, fmt.Errorf("%w: invalid tenant %q", ErrBadArgs, hatchetTenant)
	}

	u := *c.hatchetURL
	u.Path = strings.TrimRight(c.hatchetURL.Path, "/") + "/api/v1/stable/tenants/" + url.PathEscape(hatchetTenant) + "/workflow-runs"
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("since", time.Now().UTC().Add(-7*24*time.Hour).Format(time.RFC3339))
	q.Set("only_tasks", "false")
	if c.multiTenant {
		q.Add("additional_metadata", "tenant_id:"+tid)
	}
	if workflowID != "" {
		q.Set("workflow_ids", workflowID)
	}
	if statusFilter != "" {
		q.Set("statuses", statusFilter)
	}
	u.RawQuery = q.Encode()

	auth := ""
	if c.hatchetToken != "" {
		auth = "Bearer " + c.hatchetToken
	}
	_, data, err := c.doGetJSON(ctx, u.String(), auth, nil)
	if err != nil {
		return nil, fmt.Errorf("hatchet workflow-runs: %w", err)
	}

	var rawRuns []any
	switch v := data.(type) {
	case map[string]any:
		if arr, ok := v["rows"].([]any); ok {
			rawRuns = arr
		} else if arr, ok := v["runs"].([]any); ok {
			rawRuns = arr
		}
	case []any:
		rawRuns = v
	}

	runs := make([]map[string]any, 0, len(rawRuns))
	for _, raw := range rawRuns {
		if len(runs) >= limit {
			break
		}
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if c.multiTenant && c.tenantHatchetMap[tid] == "" {
			// Defense in depth when sharing one Hatchet tenant: drop any run
			// whose additionalMetadata does not match the caller's verified tenant.
			if !hatchetRunMatchesTenant(m, tid) {
				continue
			}
		}
		runID := m["id"]
		if runID == nil {
			if meta, ok := m["metadata"].(map[string]any); ok {
				runID = meta["id"]
			}
		}
		wfName := m["workflowName"]
		if wfName == nil {
			if wf, ok := m["workflow"].(map[string]any); ok {
				wfName = wf["name"]
			}
		}
		runs = append(runs, map[string]any{
			"id":            runID,
			"workflow_id":   m["workflowId"],
			"workflow_name": wfName,
			"status":        m["status"],
			"created_at":    m["createdAt"],
			"started_at":    m["startedAt"],
			"finished_at":   m["finishedAt"],
			"error":         m["error"],
		})
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"tenant":     hatchetTenant,
		"runs":       runs,
		"total":      len(runs),
		"truncated":  len(rawRuns) > len(runs),
	}, nil
}

func hatchetRunMatchesTenant(m map[string]any, tid string) bool {
	if am, ok := m["additionalMetadata"].(map[string]any); ok {
		if v, ok := am["tenant_id"].(string); ok && strings.EqualFold(strings.TrimSpace(v), tid) {
			return true
		}
	}
	if inp, ok := m["input"].(map[string]any); ok {
		if v, ok := inp["tenant_id"].(string); ok && strings.EqualFold(strings.TrimSpace(v), tid) {
			return true
		}
	}
	return false
}

// --- 7. get_egress_spend ---

func (c *factoryClient) getEgressSpend(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	tid, err := c.requireVerifiedTenant(id)
	if err != nil {
		return nil, err
	}
	if tid != "" {
		ctx = ContextWithTenantID(ctx, tid)
	}
	job, err := optString(args, "job")
	if err != nil {
		return nil, err
	}
	workstreamID, err := optString(args, "workstream_id")
	if err != nil {
		return nil, err
	}

	if c.tenantEgressUsageProvider != nil {
		snap, err := c.tenantEgressUsageProvider(ctx, tid, job, workstreamID)
		if err != nil {
			return nil, fmt.Errorf("egress usage snapshot: %w", err)
		}
		return map[string]any{
			"configured": true,
			"available":  true,
			"source":     "in_process",
			"tenant_id":  tid,
			"usage":      snap,
		}, nil
	}
	if c.egressUsageProvider != nil {
		snap, err := c.egressUsageProvider(ctx, job, workstreamID)
		if err != nil {
			return nil, fmt.Errorf("egress usage snapshot: %w", err)
		}
		return map[string]any{
			"configured": true,
			"available":  true,
			"source":     "in_process",
			"tenant_id":  tid,
			"usage":      snap,
		}, nil
	}
	if c.egressUsageURL == nil {
		return unconfiguredBackend("egress_usage", "egress spend backend is not configured"), nil
	}

	u := *c.egressUsageURL
	if !strings.HasSuffix(u.Path, "/v1/usage") {
		u.Path = strings.TrimRight(u.Path, "/") + "/v1/usage"
	}
	q := url.Values{}
	if tid != "" {
		q.Set("tenant_id", tid)
	}
	if job != "" {
		q.Set("job", job)
	}
	if workstreamID != "" {
		q.Set("workstream_id", workstreamID)
	}
	u.RawQuery = q.Encode()

	auth := ""
	if c.egressUsageToken != "" {
		auth = "Bearer " + c.egressUsageToken
	}
	_, data, err := c.doGetJSON(ctx, u.String(), auth, tenantHTTPHeaders(tid))
	if err != nil {
		return nil, fmt.Errorf("egress spend query: %w", err)
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"source":     "http",
		"tenant_id":  tid,
		"usage":      data,
	}, nil
}

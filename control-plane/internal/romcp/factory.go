package romcp

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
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

// FactoryStateConfig configures the factory-state MCP server. Every backend is
// optional; unconfigured backends degrade gracefully without breaking the rest.
type FactoryStateConfig struct {
	// PlanningStore is either a local filesystem directory (containing openspec/)
	// or an http(s) URL serving read-only /api/v1/goals and /api/v1/plan/status.
	PlanningStore          string `json:"planning_store,omitempty"`
	PlanningStoreToken     string `json:"-"`
	PlanningStoreTokenFile string `json:"planning_store_token_file,omitempty"`

	// SortieURL optionally enriches get_plan_status with live Sortie state.
	SortieURL              string `json:"sortie_url,omitempty"`
	SortieControlToken     string `json:"-"`
	SortieControlTokenFile string `json:"sortie_control_token_file,omitempty"`

	// Forge configures GitHub or Forgejo/Gitea read-only PR and CI inspection.
	ForgeURL         string `json:"forge_url,omitempty"`
	ForgeKind        string `json:"forge_kind,omitempty"` // "github", "forgejo", or "" (auto)
	ForgeDefaultRepo string `json:"forge_default_repo,omitempty"`
	ForgeToken       string `json:"-"`
	ForgeTokenFile   string `json:"forge_token_file,omitempty"`

	// Zot configures an OCI Distribution / zot registry for image digest inspection.
	ZotURL          string `json:"zot_url,omitempty"`
	ZotToken        string `json:"-"`
	ZotTokenFile    string `json:"zot_token_file,omitempty"`
	ZotUsername     string `json:"zot_username,omitempty"`
	ZotPassword     string `json:"-"`
	ZotPasswordFile string `json:"zot_password_file,omitempty"`

	// Hatchet configures Hatchet read-only workflow run inspection.
	HatchetURL       string `json:"hatchet_url,omitempty"`
	HatchetTenant    string `json:"hatchet_tenant,omitempty"`
	HatchetToken     string `json:"-"`
	HatchetTokenFile string `json:"hatchet_token_file,omitempty"`

	// EgressUsage configures read-only spend queries via HTTP or in-process callback.
	EgressUsageURL       string `json:"egress_usage_url,omitempty"`
	EgressUsageToken     string `json:"-"`
	EgressUsageTokenFile string `json:"egress_usage_token_file,omitempty"`
	EgressUsageProvider  EgressUsageProvider

	MaxRequestBytes  int64
	MaxResponseBytes int
	RequestTimeout   time.Duration
	Authenticator    Authenticator
	Logger           *slog.Logger
	HTTPClient       *http.Client
}

type factoryClient struct {
	planningStoreDir   string
	planningStoreURL   *url.URL
	planningStoreToken string

	sortieURL   *url.URL
	sortieToken string

	forgeURL         *url.URL
	forgeKind        string
	forgeDefaultRepo string
	forgeToken       string

	zotURL  *url.URL
	zotAuth string

	hatchetURL    *url.URL
	hatchetTenant string
	hatchetToken  string

	egressUsageURL      *url.URL
	egressUsageToken    string
	egressUsageProvider EgressUsageProvider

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
	sortieToken, err := resolveSecret(cfg.SortieControlToken, cfg.SortieControlTokenFile)
	if err != nil {
		return nil, fmt.Errorf("sortie control token: %w", err)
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
		planningStoreToken:  planToken,
		sortieToken:         sortieToken,
		forgeDefaultRepo:    strings.TrimSpace(cfg.ForgeDefaultRepo),
		forgeToken:          forgeToken,
		hatchetTenant:       strings.TrimSpace(cfg.HatchetTenant),
		hatchetToken:        hatchetToken,
		egressUsageToken:    egressToken,
		egressUsageProvider: cfg.EgressUsageProvider,
	}

	if ps := strings.TrimSpace(cfg.PlanningStore); ps != "" {
		if strings.HasPrefix(ps, "http://") || strings.HasPrefix(ps, "https://") {
			u, err := parseHTTPURL(ps)
			if err != nil {
				return nil, fmt.Errorf("planning_store URL: %w", err)
			}
			fc.planningStoreURL = u
		} else {
			fc.planningStoreDir = filepath.Clean(ps)
		}
	}
	if strings.TrimSpace(cfg.SortieURL) != "" {
		u, err := parseHTTPURL(cfg.SortieURL)
		if err != nil {
			return nil, fmt.Errorf("sortie_url: %w", err)
		}
		fc.sortieURL = u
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
		sortieToken,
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
	maxRead := max(int64(maxResp)*4, 512<<10)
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
				Description: "Read OpenSpec plan changes, deliverables, and optional live Sortie plan status from planning_store (read-only).",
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
		{
			Descriptor: ToolDescriptor{
				Name:        "list_pending_builds",
				Description: "List merged builds pending release promotion for a deploy/target environment (read-only; returns empty list when no promotion queue backend is wired).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"deploy_env":         map[string]any{"type": "string", "description": "Optional deploy environment filter (e.g. prod, dev)."},
						"target_environment": map[string]any{"type": "string", "description": "Optional target environment filter (e.g. metal-prod, vm-rehearsal)."},
					},
				},
			},
			Handler: fc.listPendingBuilds,
		},
	}

	return NewServer(ServerOptions{
		Name:             ServerNameFactoryState,
		Version:          "1",
		Instructions:     "Read-only factory state server spanning planning_store, Forgejo/GitHub, zot, Hatchet, and egress spend. All upstream credentials stay on the control plane.",
		Authenticator:    cfg.Authenticator,
		Redactor:         redactor,
		MaxRequestBytes:  cfg.MaxRequestBytes,
		MaxResponseBytes: maxResp,
		RequestTimeout:   timeout,
		Logger:           cfg.Logger,
	}, tools), nil
}

func (c *factoryClient) listPendingBuilds(_ context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	deployEnv, err := optString(args, "deploy_env")
	if err != nil {
		return nil, err
	}
	targetEnv, err := optString(args, "target_environment")
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"configured":         false,
		"available":          true,
		"deploy_env":         deployEnv,
		"target_environment": targetEnv,
		"builds":             []any{},
	}, nil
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

func (c *factoryClient) getGoals(ctx context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	statusFilter, err := optString(args, "status")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.planningStoreURL == nil && c.planningStoreDir == "" {
		return unconfiguredBackend("planning_store", "planning_store is not configured"), nil
	}

	if c.planningStoreURL != nil {
		auth := ""
		if c.planningStoreToken != "" {
			auth = "Bearer " + c.planningStoreToken
		}
		u := *c.planningStoreURL
		u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/api/v1/goals"
		if statusFilter != "" {
			q := url.Values{}
			q.Set("status", statusFilter)
			u.RawQuery = q.Encode()
		}
		status, data, err := c.doGetJSON(ctx, u.String(), auth, nil)
		if err != nil && status == http.StatusNotFound {
			u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/goals"
			_, data, err = c.doGetJSON(ctx, u.String(), auth, nil)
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

	goals, sourceFile, err := loadGoalsFromDir(c.planningStoreDir, statusFilter, limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"configured":  true,
		"available":   true,
		"source":      "filesystem",
		"source_file": sourceFile,
		"goals":       goals,
		"total":       len(goals),
	}, nil
}

// --- 2. get_plan_status ---

func (c *factoryClient) getPlanStatus(ctx context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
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
	if c.planningStoreURL == nil && c.planningStoreDir == "" && c.sortieURL == nil {
		return unconfiguredBackend("planning_store", "planning_store is not configured"), nil
	}

	result := map[string]any{
		"configured": true,
		"available":  true,
	}

	if c.planningStoreURL != nil {
		auth := ""
		if c.planningStoreToken != "" {
			auth = "Bearer " + c.planningStoreToken
		}
		u := *c.planningStoreURL
		u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/api/v1/plan/status"
		q := url.Values{}
		if changeFilter != "" {
			q.Set("change", changeFilter)
		}
		if storyFilter != "" {
			q.Set("story_id", storyFilter)
		}
		u.RawQuery = q.Encode()
		status, data, err := c.doGetJSON(ctx, u.String(), auth, nil)
		if err != nil && status == http.StatusNotFound {
			u.Path = strings.TrimRight(c.planningStoreURL.Path, "/") + "/plan/status"
			_, data, err = c.doGetJSON(ctx, u.String(), auth, nil)
		}
		if err != nil {
			return nil, fmt.Errorf("planning_store plan status: %w", err)
		}
		result["source"] = "http"
		result["plan"] = data
	} else if c.planningStoreDir != "" {
		changes, deliverables, err := loadPlanFromDir(c.planningStoreDir, changeFilter, storyFilter, limit)
		if err != nil {
			return nil, err
		}
		result["source"] = "filesystem"
		result["changes"] = changes
		result["deliverables"] = deliverables
		result["change_count"] = len(changes)
		result["deliverable_count"] = len(deliverables)
	}

	if c.sortieURL != nil {
		auth := ""
		if c.sortieToken != "" {
			auth = "Bearer " + c.sortieToken
		}
		u := *c.sortieURL
		u.Path = strings.TrimRight(c.sortieURL.Path, "/") + "/api/v1/state"
		_, sortieData, err := c.doGetJSON(ctx, u.String(), auth, nil)
		if err != nil {
			result["sortie_available"] = false
			result["sortie_warning"] = c.redactor.String(err.Error())
		} else {
			result["sortie_available"] = true
			result["sortie_state"] = sortieData
		}
	}

	return result, nil
}

// --- 3. list_prs ---

func (c *factoryClient) resolveForgeRepo(args map[string]any) (string, string, error) {
	repo, err := optString(args, "repo")
	if err != nil {
		return "", "", err
	}
	if repo == "" {
		repo = c.forgeDefaultRepo
	}
	if repo == "" {
		return "", "", fmt.Errorf("%w: missing required %q (owner/repo)", ErrBadArgs, "repo")
	}
	if strings.Contains(repo, "..") || !reForgeRepo.MatchString(repo) {
		return "", "", fmt.Errorf("%w: repo %q must match owner/repo", ErrBadArgs, repo)
	}
	owner, name, _ := strings.Cut(repo, "/")
	return owner, name, nil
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

func (c *factoryClient) listPRs(ctx context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	if c.forgeURL == nil {
		return unconfiguredBackend("forge", "forge backend is not configured"), nil
	}
	owner, repo, err := c.resolveForgeRepo(args)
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

func (c *factoryClient) getCIStatus(ctx context.Context, _ Identity, args map[string]any) (any, error) {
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
	owner, repo, err := c.resolveForgeRepo(args)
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

func (c *factoryClient) listZotDigests(ctx context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet, http.MethodHead); err != nil {
		return nil, err
	}
	repo, err := optString(args, "repository")
	if err != nil {
		return nil, err
	}
	if repo != "" {
		if strings.Contains(repo, "..") || !reOCIRepo.MatchString(repo) {
			return nil, fmt.Errorf("%w: invalid OCI repository %q", ErrBadArgs, repo)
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

func (c *factoryClient) listHatchetRuns(ctx context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	tenant, err := optString(args, "tenant")
	if err != nil {
		return nil, err
	}
	if tenant == "" {
		tenant = c.hatchetTenant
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
	if c.hatchetURL == nil {
		return unconfiguredBackend("hatchet", "hatchet backend is not configured"), nil
	}
	if tenant == "" {
		return nil, fmt.Errorf("%w: missing required %q (or configure hatchet_tenant)", ErrBadArgs, "tenant")
	}
	if strings.Contains(tenant, "..") || strings.ContainsAny(tenant, `/\?#%`+" \t\r\n") {
		return nil, fmt.Errorf("%w: invalid tenant %q", ErrBadArgs, tenant)
	}

	u := *c.hatchetURL
	u.Path = strings.TrimRight(c.hatchetURL.Path, "/") + "/api/v1/stable/tenants/" + url.PathEscape(tenant) + "/workflow-runs"
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	q.Set("since", time.Now().UTC().Add(-7*24*time.Hour).Format(time.RFC3339))
	q.Set("only_tasks", "false")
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
		"tenant":     tenant,
		"runs":       runs,
		"total":      len(rawRuns),
		"truncated":  len(rawRuns) > len(runs),
	}, nil
}

// --- 7. get_egress_spend ---

func (c *factoryClient) getEgressSpend(ctx context.Context, _ Identity, args map[string]any) (any, error) {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return nil, err
	}
	job, err := optString(args, "job")
	if err != nil {
		return nil, err
	}
	workstreamID, err := optString(args, "workstream_id")
	if err != nil {
		return nil, err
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
	_, data, err := c.doGetJSON(ctx, u.String(), auth, nil)
	if err != nil {
		return nil, fmt.Errorf("egress spend query: %w", err)
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"source":     "http",
		"usage":      data,
	}, nil
}

// --- Stdlib local planning_store readers (JSON + OpenSpec YAML subset) ---

func loadGoalsFromDir(root, statusFilter string, limit int) ([]map[string]any, string, error) {
	// 1. Check JSON goal manifests first.
	for _, rel := range []string{"openspec/goals.json", "goals.json"} {
		p := filepath.Join(root, rel)
		if b, err := os.ReadFile(p); err == nil { // #nosec G304 -- configured planning_store path
			var doc any
			if err := json.Unmarshal(b, &doc); err != nil {
				return nil, rel, fmt.Errorf("parse %s: %w", rel, err)
			}
			goals := extractGoalsJSON(doc, statusFilter, limit)
			return goals, rel, nil
		}
	}
	// 2. Check OpenSpec milestones.yaml (canonical goals/milestones file).
	for _, rel := range []string{"openspec/milestones.yaml", "milestones.yaml", "openspec/goals.yaml"} {
		p := filepath.Join(root, rel)
		if b, err := os.ReadFile(p); err == nil { // #nosec G304 -- configured planning_store path
			goals := parseSimpleYAMLList(string(b), []string{"milestones", "goals"}, statusFilter, limit)
			return goals, rel, nil
		}
	}
	// 3. Fallback: derive top-level planned changes from openspec/plan.yaml.
	planPath := filepath.Join(root, "openspec", "plan.yaml")
	if b, err := os.ReadFile(planPath); err == nil { // #nosec G304 -- configured planning_store path
		changes := parseSimpleYAMLList(string(b), []string{"changes"}, statusFilter, limit)
		return changes, "openspec/plan.yaml", nil
	}
	return nil, "", fmt.Errorf("planning_store %q has no goals.json, milestones.yaml, or openspec/plan.yaml", root)
}

func extractGoalsJSON(doc any, statusFilter string, limit int) []map[string]any {
	var rawList []any
	switch v := doc.(type) {
	case []any:
		rawList = v
	case map[string]any:
		if arr, ok := v["goals"].([]any); ok {
			rawList = arr
		} else if arr, ok := v["milestones"].([]any); ok {
			rawList = arr
		}
	}
	out := make([]map[string]any, 0, len(rawList))
	for _, item := range rawList {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if statusFilter != "" && !strings.EqualFold(fmt.Sprint(m["status"]), statusFilter) {
			continue
		}
		out = append(out, m)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func loadPlanFromDir(root, changeFilter, storyFilter string, limit int) ([]map[string]any, []map[string]any, error) {
	planPath := filepath.Join(root, "openspec", "plan.yaml")
	planBytes, err := os.ReadFile(planPath) // #nosec G304 -- configured planning_store path
	if err != nil {
		return nil, nil, fmt.Errorf("read openspec/plan.yaml: %w", err)
	}
	rawChanges := parseSimpleYAMLList(string(planBytes), []string{"changes"}, "", 500)
	changes := make([]map[string]any, 0, len(rawChanges))
	deliverables := make([]map[string]any, 0)

	for _, ch := range rawChanges {
		name := fmt.Sprint(ch["name"])
		if changeFilter != "" && name != changeFilter {
			continue
		}
		changes = append(changes, ch)
		if name == "" || strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) {
			continue
		}
		bdPath := filepath.Join(root, "openspec", "changes", name, "breakdown.yaml")
		bdBytes, err := os.ReadFile(bdPath) // #nosec G304 -- path derived from plan.yaml change name
		if err != nil {
			continue
		}
		items := parseSimpleYAMLList(string(bdBytes), []string{"deliverables"}, "", 500)
		for _, d := range items {
			d["change"] = name
			id := fmt.Sprint(d["id"])
			if storyFilter != "" && id != storyFilter && (name+"/"+id) != storyFilter {
				continue
			}
			deliverables = append(deliverables, d)
			if len(deliverables) >= limit {
				break
			}
		}
		if len(deliverables) >= limit {
			break
		}
	}
	if len(changes) > limit {
		changes = changes[:limit]
	}
	return changes, deliverables, nil
}

// parseSimpleYAMLList parses flat/list-of-objects YAML sections used by
// OpenSpec plan.yaml, milestones.yaml, and breakdown.yaml using Go stdlib only.
func parseSimpleYAMLList(text string, sectionKeys []string, statusFilter string, limit int) []map[string]any {
	var out []map[string]any
	var cur map[string]any
	inSection := false
	itemIndent := -1
	listKey := ""

	flush := func() {
		if cur == nil {
			return
		}
		if statusFilter == "" || strings.EqualFold(fmt.Sprint(cur["status"]), statusFilter) {
			if len(out) < limit {
				out = append(out, cur)
			}
		}
		cur = nil
		listKey = ""
	}

	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		raw := sc.Text()
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(raw) - len(strings.TrimLeft(raw, " "))
		if indent == 0 {
			flush()
			inSection = false
			itemIndent = -1
			for _, key := range sectionKeys {
				if strings.HasPrefix(trimmed, key+":") {
					inSection = true
					break
				}
			}
			continue
		}
		if !inSection {
			continue
		}
		if strings.HasPrefix(trimmed, "- ") && (itemIndent == -1 || indent == itemIndent) {
			flush()
			itemIndent = indent
			cur = map[string]any{}
			rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "- "))
			if k, v, ok := splitYAMLKV(rest); ok {
				cur[k] = parseYAMLScalarOrInlineList(v)
				if v == "" {
					listKey = k
				}
			}
			continue
		}
		if cur == nil {
			continue
		}
		if strings.HasPrefix(trimmed, "- ") && listKey != "" {
			val := strings.TrimSpace(strings.TrimPrefix(trimmed, "- "))
			val = trimYAMLQuotes(val)
			existing, _ := cur[listKey].([]any)
			cur[listKey] = append(existing, val)
			continue
		}
		if indent > itemIndent {
			if k, v, ok := splitYAMLKV(trimmed); ok {
				if v == "" {
					listKey = k
					cur[k] = []any{}
				} else {
					listKey = ""
					cur[k] = parseYAMLScalarOrInlineList(v)
				}
			}
		}
	}
	flush()
	return out
}

func splitYAMLKV(line string) (string, string, bool) {
	k, v, ok := strings.Cut(line, ":")
	if !ok {
		return "", "", false
	}
	k = strings.TrimSpace(k)
	v = strings.TrimSpace(v)
	if k == "" {
		return "", "", false
	}
	return k, v, true
}

func parseYAMLScalarOrInlineList(v string) any {
	if strings.HasPrefix(v, "[") && strings.HasSuffix(v, "]") {
		inner := strings.TrimSpace(v[1 : len(v)-1])
		if inner == "" {
			return []any{}
		}
		parts := strings.Split(inner, ",")
		out := make([]any, 0, len(parts))
		for _, p := range parts {
			if s := trimYAMLQuotes(strings.TrimSpace(p)); s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	if v == "true" {
		return true
	}
	if v == "false" {
		return false
	}
	if i, err := strconv.Atoi(v); err == nil {
		return i
	}
	return trimYAMLQuotes(v)
}

func trimYAMLQuotes(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

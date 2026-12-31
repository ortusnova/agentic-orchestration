package aocli

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// CLI exit codes matching the Python ao CLI contract.
const (
	ExitOK          = 0
	ExitError       = 1
	ExitUsage       = 2
	ExitAuth        = 3
	ExitInterrupted = 130
)

const (
	// DefaultTimeout is the default HTTP timeout for control-plane RPCs.
	DefaultTimeout = 15 * time.Second
	// DefaultStreamDialTimeout bounds connection setup for SSE streams.
	DefaultStreamDialTimeout = 30 * time.Second
)

// ControlPlaneError represents a structured HTTP or transport error returned by
// the control plane.
type ControlPlaneError struct {
	Message string
	Status  int
	Code    string
	Detail  map[string]any
}

func (e *ControlPlaneError) Error() string {
	return e.Message
}

// AuthError represents a 401 or 403 authentication/authorization error.
type AuthError struct {
	ControlPlaneError
}

// SignedDecisionHandoff indicates the control plane refused server-side
// signing and handed off a local signed-decision command.
type SignedDecisionHandoff struct {
	ControlPlaneError
	Command  string
	GateID   string
	Decision string
}

// Redact replaces any occurrence of non-empty secrets in text with <redacted>.
func Redact(text string, secrets ...string) string {
	out := text
	for _, s := range secrets {
		s = strings.TrimSpace(s)
		if s != "" {
			out = strings.ReplaceAll(out, s, "<redacted>")
		}
	}
	return out
}

// ClientConfig configures a ControlPlaneClient.
type ClientConfig struct {
	BaseURL      string
	Token        secret.Secret
	Cookie       string
	Headers      map[string]string
	Timeout      time.Duration
	HTTPClient   *http.Client
	StreamClient *http.Client
}

// ControlPlaneClient is a thin authenticated HTTP/SSE client for ao-control.
type ControlPlaneClient struct {
	baseURL      string
	token        secret.Secret
	cookie       string
	headers      map[string]string
	secrets      []string
	httpClient   *http.Client
	streamClient *http.Client
}

var errRedirectBlocked = errors.New("aocli: HTTP redirects are not allowed")

func rejectRedirect(_ *http.Request, _ []*http.Request) error {
	return errRedirectBlocked
}

// NewControlPlaneClient validates cfg and creates a thin control-plane client.
func NewControlPlaneClient(cfg ClientConfig) (*ControlPlaneClient, error) {
	cleanURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if !strings.HasPrefix(cleanURL, "http://") && !strings.HasPrefix(cleanURL, "https://") {
		return nil, fmt.Errorf("invalid control-plane URL %q: expected http:// or https://", cfg.BaseURL)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
				ResponseHeaderTimeout: timeout,
			},
			CheckRedirect: rejectRedirect,
		}
	}
	sc := cfg.StreamClient
	if sc == nil {
		tr := hc.Transport
		if tr == nil {
			tr = &http.Transport{
				TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
				ResponseHeaderTimeout: timeout,
			}
		}
		sc = &http.Client{
			Transport:     tr,
			CheckRedirect: rejectRedirect,
		}
	}
	tok := strings.TrimSpace(cfg.Token.Expose())
	ck := strings.TrimSpace(cfg.Cookie)
	var secrets []string
	if tok != "" {
		secrets = append(secrets, tok)
	}
	if ck != "" {
		secrets = append(secrets, ck)
	}
	hdrs := make(map[string]string, len(cfg.Headers))
	maps.Copy(hdrs, cfg.Headers)
	return &ControlPlaneClient{
		baseURL:      cleanURL,
		token:        secret.New(tok),
		cookie:       ck,
		headers:      hdrs,
		secrets:      secrets,
		httpClient:   hc,
		streamClient: sc,
	}, nil
}

// BaseURL returns the normalized control-plane base URL.
func (c *ControlPlaneClient) BaseURL() string {
	return c.baseURL
}

func (c *ControlPlaneClient) applyHeaders(req *http.Request, accept string) {
	req.Header.Set("Accept", accept)
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	if tok := c.token.Expose(); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if c.cookie != "" {
		req.Header.Add("Cookie", "workbench_session="+c.cookie)
	}
}

func extractError(status int, bodyBytes []byte) (string, string, map[string]any) {
	defaultCode := fmt.Sprintf("http_%d", status)
	defaultMsg := fmt.Sprintf("control plane returned HTTP %d", status)
	var body map[string]any
	if err := json.Unmarshal(bodyBytes, &body); err != nil || body == nil {
		text := strings.TrimSpace(string(bodyBytes))
		if text != "" {
			return defaultCode, text, map[string]any{}
		}
		return defaultCode, defaultMsg, map[string]any{}
	}
	if errMap, ok := body["error"].(map[string]any); ok {
		code := stringField(errMap, "code", defaultCode)
		msg := stringField(errMap, "message", defaultMsg)
		return code, msg, errMap
	}
	if detailMap, ok := body["detail"].(map[string]any); ok {
		code := stringField(detailMap, "code", defaultCode)
		msg := stringField(detailMap, "message", defaultMsg)
		return code, msg, detailMap
	}
	if detailStr, ok := body["detail"].(string); ok && strings.TrimSpace(detailStr) != "" {
		return defaultCode, strings.TrimSpace(detailStr), body
	}
	if msgStr, ok := body["message"].(string); ok && strings.TrimSpace(msgStr) != "" {
		return stringField(body, "code", defaultCode), strings.TrimSpace(msgStr), body
	}
	if errStr, ok := body["error"].(string); ok && strings.TrimSpace(errStr) != "" {
		return defaultCode, strings.TrimSpace(errStr), body
	}
	return defaultCode, defaultMsg, map[string]any{}
}

func (c *ControlPlaneClient) checkResponseError(status int, bodyBytes []byte) error {
	if status < 400 {
		return nil
	}
	code, msg, detail := extractError(status, bodyBytes)
	safeMsg := Redact(msg, c.secrets...)
	base := ControlPlaneError{
		Message: safeMsg,
		Status:  status,
		Code:    code,
		Detail:  detail,
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return &AuthError{ControlPlaneError: base}
	}
	if status == http.StatusConflict && code == "signed_decisions" {
		if cmd := strings.TrimSpace(stringField(detail, "command", "")); cmd != "" {
			return &SignedDecisionHandoff{
				ControlPlaneError: base,
				Command:           cmd,
				GateID:            stringField(detail, "gate_id", ""),
				Decision:          stringField(detail, "decision", ""),
			}
		}
	}
	return &base
}

func (c *ControlPlaneClient) doJSON(
	ctx context.Context,
	method string,
	path string,
	query url.Values,
	payload any,
) (map[string]any, error) {
	fullURL := c.baseURL + path
	if len(query) > 0 {
		fullURL += "?" + query.Encode()
	}
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("encode request body: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, &ControlPlaneError{
			Message: Redact(fmt.Sprintf("build request failed: %v", err), c.secrets...),
			Code:    "request_error",
		}
	}
	c.applyHeaders(req, "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		return nil, &ControlPlaneError{
			Message: Redact(fmt.Sprintf("cannot reach control plane: %v", err), c.secrets...),
			Code:    "unreachable",
		}
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, &ControlPlaneError{
			Message: Redact(fmt.Sprintf("read control-plane response: %v", err), c.secrets...),
			Status:  resp.StatusCode,
			Code:    "read_error",
		}
	}
	if err := c.checkResponseError(resp.StatusCode, respBytes); err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(respBytes)) == 0 {
		return map[string]any{}, nil
	}
	var decoded any
	if err := json.Unmarshal(respBytes, &decoded); err != nil {
		return nil, &ControlPlaneError{
			Message: "control plane returned non-JSON response",
			Status:  resp.StatusCode,
			Code:    "invalid_json",
		}
	}
	if m, ok := decoded.(map[string]any); ok {
		return m, nil
	}
	return map[string]any{"data": decoded}, nil
}

// AuthMode fetches GET /api/auth/mode for OIDC discovery.
func (c *ControlPlaneClient) AuthMode(ctx context.Context) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/auth/mode", nil, nil)
}

// Me fetches GET /api/me for verified operator identity, tenant, and roles.
func (c *ControlPlaneClient) Me(ctx context.Context) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/me", nil, nil)
}

// OnboardingStatus fetches GET /api/v1/onboarding/status for tenant readiness.
func (c *ControlPlaneClient) OnboardingStatus(ctx context.Context) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/onboarding/status", nil, nil)
}

// Goals

func (c *ControlPlaneClient) ListGoals(ctx context.Context, status, project string) (map[string]any, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if project != "" {
		q.Set("project", project)
	}
	return c.doJSON(ctx, http.MethodGet, "/api/ao/goals", q, nil)
}

func (c *ControlPlaneClient) AddGoal(ctx context.Context, title, description string, priority int, project string, tags []string) (map[string]any, error) {
	if tags == nil {
		tags = []string{}
	}
	payload := map[string]any{
		"title":       title,
		"description": description,
		"priority":    priority,
		"project":     project,
		"tags":        tags,
	}
	return c.doJSON(ctx, http.MethodPost, "/api/ao/goals", nil, payload)
}

func (c *ControlPlaneClient) PauseGoal(ctx context.Context, goalID, reason string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/ao/goals/"+url.PathEscape(goalID)+"/pause", nil, map[string]any{"reason": reason})
}

func (c *ControlPlaneClient) ResumeGoal(ctx context.Context, goalID, reason string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/ao/goals/"+url.PathEscape(goalID)+"/resume", nil, map[string]any{"reason": reason})
}

func (c *ControlPlaneClient) ReprioritizeGoal(ctx context.Context, goalID string, priority int, reason string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/ao/goals/"+url.PathEscape(goalID)+"/reprioritize", nil, map[string]any{
		"priority": priority,
		"reason":   reason,
	})
}

// Inbox & Spec PRs

func (c *ControlPlaneClient) ListInbox(ctx context.Context, kind, category, severity, project string, includeResolved bool) (map[string]any, error) {
	q := url.Values{}
	if kind != "" {
		q.Set("kind", kind)
	}
	if category != "" {
		q.Set("category", category)
	}
	if severity != "" {
		q.Set("severity", severity)
	}
	if project != "" {
		q.Set("project", project)
	}
	if includeResolved {
		q.Set("include_resolved", "true")
	}
	res, err := c.doJSON(ctx, http.MethodGet, "/api/v1/inbox", q, nil)
	if err != nil {
		var cpErr *ControlPlaneError
		if errors.As(err, &cpErr) && cpErr.Status == http.StatusNotFound {
			legacyQ := url.Values{}
			for k, v := range q {
				if k != "category" {
					legacyQ[k] = v
				}
			}
			return c.doJSON(ctx, http.MethodGet, "/api/ao/inbox", legacyQ, nil)
		}
		return nil, err
	}
	return res, nil
}

func (c *ControlPlaneClient) ListSpecPRs(ctx context.Context, project string, limit int) (map[string]any, error) {
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	if project != "" {
		q.Set("project", project)
	}
	return c.doJSON(ctx, http.MethodGet, "/api/v1/spec-prs", q, nil)
}

// Usage & Quotas

func (c *ControlPlaneClient) EgressUsage(ctx context.Context, project, job, workstreamID string) (map[string]any, error) {
	q := url.Values{}
	if job != "" {
		q.Set("job", job)
	}
	if workstreamID != "" {
		q.Set("workstream_id", workstreamID)
	}
	path := "/api/egress/usage"
	if project != "" {
		path = "/api/projects/" + url.PathEscape(project) + "/egress/usage"
	}
	return c.doJSON(ctx, http.MethodGet, path, q, nil)
}

// Gate & Story Approvals / Rejections

func (c *ControlPlaneClient) DecideGate(ctx context.Context, gateID, decision, reason, comment string) (map[string]any, error) {
	body, err := c.doJSON(ctx, http.MethodPost, "/api/ao/gates/"+url.PathEscape(gateID)+"/decision", nil, map[string]any{
		"decision": decision,
		"reason":   reason,
		"comment":  comment,
	})
	if err != nil {
		return nil, err
	}
	requiresSigned, _ := body["requires_signed_decision"].(bool)
	if stringField(body, "status", "") == "handoff_required" || requiresSigned {
		if cmd := strings.TrimSpace(stringField(body, "command", "")); cmd != "" {
			msg := stringField(body, "message", "this decision requires a local signed commit")
			return nil, &SignedDecisionHandoff{
				ControlPlaneError: ControlPlaneError{
					Message: Redact(msg, c.secrets...),
					Status:  http.StatusConflict,
					Code:    "signed_decisions",
					Detail:  body,
				},
				Command:  cmd,
				GateID:   gateID,
				Decision: decision,
			}
		}
	}
	return body, nil
}

func (c *ControlPlaneClient) DecideStory(ctx context.Context, storyID, decision, reason, comment string) (map[string]any, error) {
	action := strings.ToLower(strings.TrimSpace(decision))
	if action != "approve" && action != "reject" {
		return nil, fmt.Errorf("invalid story decision %q: expected approve or reject", decision)
	}
	payload := map[string]any{
		"reason":  reason,
		"comment": comment,
	}
	return c.doJSON(ctx, http.MethodPost, "/api/v1/stories/"+url.PathEscape(storyID)+"/"+action, nil, payload)
}

// Workstream Attach & Steer

func (c *ControlPlaneClient) SendWorkstreamCommand(ctx context.Context, workstreamID string, cmd map[string]any, project string) (map[string]any, error) {
	q := url.Values{}
	if project != "" {
		q.Set("project", project)
	}
	return c.doJSON(ctx, http.MethodPost, "/api/ao/workstreams/"+url.PathEscape(workstreamID)+"/commands", q, cmd)
}

func (c *ControlPlaneClient) StreamWorkstreamEvents(
	ctx context.Context,
	workstreamID string,
	lastEventID string,
	project string,
	handle func(SSEEvent) error,
) error {
	q := url.Values{}
	if project != "" {
		q.Set("project", project)
	}
	path := "/api/ao/workstreams/" + url.PathEscape(workstreamID) + "/events"
	return c.streamSSE(ctx, path, q, lastEventID, "workstream stream failed", handle)
}

// Interactive Sessions & Models

// ForgeRepoSpec declares one opt-in zero-credential GitHub repository grant
// for an interactive sandbox session (enforced by ao-egress -> nono).
type ForgeRepoSpec struct {
	Repository string `json:"repository"`
	Access     string `json:"access"`
}

type CreateSessionRequest struct {
	Profile            string           `json:"profile"`
	WorkspaceURI       string           `json:"workspace_uri,omitempty"`
	SeedCheckpointRef  string           `json:"seed_checkpoint_ref,omitempty"`
	LocalCoWHost       string           `json:"local_cow_host,omitempty"`
	Bindings           []map[string]any `json:"bindings,omitempty"`
	ForgeRepos         []ForgeRepoSpec  `json:"forge_repos,omitempty"`
	Model              string           `json:"model,omitempty"`
	Nested             *bool            `json:"nested,omitempty"`
	IdleTimeoutSeconds *int             `json:"idle_timeout_seconds,omitempty"`
	RequestedScopes    []string         `json:"requested_scopes,omitempty"`
	Metadata           map[string]any   `json:"metadata,omitempty"`
}

func (c *ControlPlaneClient) CreateSession(ctx context.Context, req CreateSessionRequest) (map[string]any, error) {
	if req.Profile == "" {
		req.Profile = "standard"
	}
	return c.doJSON(ctx, http.MethodPost, "/api/v1/sessions", nil, req)
}

func (c *ControlPlaneClient) ListSessions(ctx context.Context, status, profile string, includeAll bool) (map[string]any, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if profile != "" {
		q.Set("profile", profile)
	}
	if includeAll {
		q.Set("all", "true")
	}
	return c.doJSON(ctx, http.MethodGet, "/api/v1/sessions", q, nil)
}

func (c *ControlPlaneClient) GetSession(ctx context.Context, sessionID string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/sessions/"+url.PathEscape(sessionID), nil, nil)
}

func (c *ControlPlaneClient) DeleteSession(ctx context.Context, sessionID string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/sessions/"+url.PathEscape(sessionID), nil, nil)
}

func (c *ControlPlaneClient) CheckpointSession(ctx context.Context, sessionID string, hibernate bool) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/sessions/"+url.PathEscape(sessionID)+"/checkpoint", nil, map[string]any{
		"hibernate": hibernate,
	})
}

func (c *ControlPlaneClient) StopSession(ctx context.Context, sessionID, reason string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/sessions/"+url.PathEscape(sessionID)+"/stop", nil, map[string]any{
		"reason": reason,
	})
}

func (c *ControlPlaneClient) GrantSession(ctx context.Context, sessionID, grantKind, target string, ttlSeconds int, reason string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/sessions/"+url.PathEscape(sessionID)+"/grant", nil, map[string]any{
		"grant_kind":  grantKind,
		"target":      target,
		"ttl_seconds": ttlSeconds,
		"reason":      reason,
	})
}

func (c *ControlPlaneClient) SendSessionCommand(ctx context.Context, sessionID string, cmd map[string]any) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/sessions/"+url.PathEscape(sessionID)+"/commands", nil, cmd)
}

func (c *ControlPlaneClient) StreamSessionEvents(
	ctx context.Context,
	sessionID string,
	lastEventID string,
	follow bool,
	handle func(SSEEvent) error,
) error {
	q := url.Values{}
	if follow {
		q.Set("follow", "true")
	} else {
		q.Set("follow", "false")
	}
	path := "/api/v1/sessions/" + url.PathEscape(sessionID) + "/events"
	return c.streamSSE(ctx, path, q, lastEventID, "session stream failed", handle)
}

func (c *ControlPlaneClient) ListModels(ctx context.Context, profile string) (map[string]any, error) {
	q := url.Values{}
	if profile != "" {
		q.Set("profile", profile)
	}
	return c.doJSON(ctx, http.MethodGet, "/api/v1/models", q, nil)
}

func (c *ControlPlaneClient) ListSupportedProviders(ctx context.Context) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/providers/supported", nil, nil)
}

// Per-User Provider Custody (OpenBao via acp-gateway)

func (c *ControlPlaneClient) ListAuthProviders(ctx context.Context, includeRevoked bool) (map[string]any, error) {
	q := url.Values{}
	if includeRevoked {
		q.Set("include_revoked", "true")
	}
	return c.doJSON(ctx, http.MethodGet, "/api/v1/auth/providers", q, nil)
}

func (c *ControlPlaneClient) ConnectAuthProvider(
	ctx context.Context,
	provider string,
	credential string,
	account string,
	optInAutonomous bool,
	scopes []string,
) (map[string]any, error) {
	return c.ConnectAuthProviderWithFiles(ctx, provider, credential, account, optInAutonomous, scopes, nil, nil)
}

func (c *ControlPlaneClient) ConnectAuthProviderWithFiles(
	ctx context.Context,
	provider string,
	credential string,
	account string,
	optInAutonomous bool,
	scopes []string,
	files map[string]string,
	env map[string]string,
) (map[string]any, error) {
	if scopes == nil {
		scopes = []string{}
	}
	payload := map[string]any{
		"provider":          provider,
		"account":           account,
		"opt_in_autonomous": optInAutonomous,
		"scopes":            scopes,
	}
	if strings.TrimSpace(credential) != "" {
		payload["credential"] = credential
	}
	if len(files) > 0 {
		payload["files"] = files
	}
	if len(env) > 0 {
		payload["env"] = env
	}
	// Ensure uploaded raw provider credentials/files/env values are scrubbed
	// from any client error output if an upstream proxy or gateway echoes them.
	redactedClient := *c
	extraSecrets := make([]string, 0, len(c.secrets)+1+len(files)+len(env))
	extraSecrets = append(extraSecrets, c.secrets...)
	if s := strings.TrimSpace(credential); s != "" {
		extraSecrets = append(extraSecrets, s)
	}
	for _, v := range files {
		if s := strings.TrimSpace(v); s != "" {
			extraSecrets = append(extraSecrets, s)
		}
	}
	for _, v := range env {
		if s := strings.TrimSpace(v); s != "" {
			extraSecrets = append(extraSecrets, s)
		}
	}
	redactedClient.secrets = extraSecrets
	return redactedClient.doJSON(ctx, http.MethodPost, "/api/v1/auth/connect", nil, payload)
}

func (c *ControlPlaneClient) RevokeAuthProvider(ctx context.Context, provider string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/auth/revoke", nil, map[string]any{
		"provider": provider,
	})
}

// Logout calls POST /api/logout on the control plane to clear any server-side session.
func (c *ControlPlaneClient) Logout(ctx context.Context) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/logout", nil, map[string]any{})
}

// Workstreams / Remote Tasks

func (c *ControlPlaneClient) ListRemoteTasks(ctx context.Context, query url.Values) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/remote-tasks", query, nil)
}

func (c *ControlPlaneClient) ListPersistedWorkstreams(ctx context.Context, query url.Values) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/workstreams", query, nil)
}

func (c *ControlPlaneClient) ListWorkstreams(ctx context.Context, status, project string) (map[string]any, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if project != "" {
		q.Set("project", project)
	}
	return c.ListRemoteTasks(ctx, q)
}

func (c *ControlPlaneClient) GetWorkstream(ctx context.Context, taskID string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodGet, "/api/v1/remote-tasks/"+url.PathEscape(taskID), nil, nil)
}

func (c *ControlPlaneClient) CreateWorkstream(ctx context.Context, payload map[string]any) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/remote-tasks", nil, payload)
}

func (c *ControlPlaneClient) CancelWorkstream(ctx context.Context, taskID, reason string) (map[string]any, error) {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/remote-tasks/"+url.PathEscape(taskID)+"/cancel", nil, map[string]any{
		"reason": reason,
	})
}

// Budget Overrides

func (c *ControlPlaneClient) ApplyBudgetOverride(ctx context.Context, project string, payload map[string]any) (map[string]any, error) {
	path := "/api/egress/budget-override"
	if project != "" {
		path = "/api/projects/" + url.PathEscape(project) + "/egress/budget-override"
	}
	return c.doJSON(ctx, http.MethodPost, path, nil, payload)
}

// Tenant Catalog (flows, workclasses, projects, repositories, quotas)

type catalogResourceSpec struct {
	basePath      string
	createMethod  string
	supportsGet   bool
	supportsPutID bool
	supportsDel   bool
}

func catalogResourceEndpoints(resource string) (catalogResourceSpec, bool) {
	switch strings.ToLower(strings.TrimSpace(resource)) {
	case "flows", "flow":
		return catalogResourceSpec{
			basePath:      "/api/v1/flows",
			createMethod:  http.MethodPost,
			supportsGet:   true,
			supportsPutID: true,
			supportsDel:   true,
		}, true
	case "workclasses", "workclass":
		return catalogResourceSpec{
			basePath:     "/api/v1/catalog/workclasses",
			createMethod: http.MethodPost,
			supportsGet:  true,
			supportsDel:  true,
		}, true
	case "projects", "project":
		return catalogResourceSpec{
			basePath:     "/api/v1/catalog/projects",
			createMethod: http.MethodPost,
			supportsGet:  true,
			supportsDel:  true,
		}, true
	case "repos", "repo", "repositories", "repository":
		return catalogResourceSpec{
			basePath:     "/api/v1/catalog/repositories",
			createMethod: http.MethodPost,
			supportsGet:  true,
			supportsDel:  true,
		}, true
	case "quotas", "quota":
		// catalog_routes.go mounts only GET and PUT on /api/v1/metering/quotas.
		return catalogResourceSpec{
			basePath:     "/api/v1/metering/quotas",
			createMethod: http.MethodPut,
		}, true
	case "provider-routes", "provider-route", "routes":
		return catalogResourceSpec{
			basePath:     "/api/v1/catalog/provider-routes",
			createMethod: http.MethodPost,
			supportsDel:  true,
		}, true
	default:
		return catalogResourceSpec{}, false
	}
}

func (c *ControlPlaneClient) ListCatalog(ctx context.Context, resource string, query url.Values) (map[string]any, error) {
	spec, ok := catalogResourceEndpoints(resource)
	if !ok {
		return nil, fmt.Errorf("unknown catalog resource %q", resource)
	}
	return c.doJSON(ctx, http.MethodGet, spec.basePath, query, nil)
}

func (c *ControlPlaneClient) GetCatalog(ctx context.Context, resource, id string) (map[string]any, error) {
	spec, ok := catalogResourceEndpoints(resource)
	if !ok {
		return nil, fmt.Errorf("unknown catalog resource %q", resource)
	}
	if !spec.supportsGet {
		return nil, fmt.Errorf("catalog resource %q does not support get by id", resource)
	}
	return c.doJSON(ctx, http.MethodGet, spec.basePath+"/"+url.PathEscape(id), nil, nil)
}

func (c *ControlPlaneClient) CreateCatalog(ctx context.Context, resource string, payload map[string]any) (map[string]any, error) {
	spec, ok := catalogResourceEndpoints(resource)
	if !ok {
		return nil, fmt.Errorf("unknown catalog resource %q", resource)
	}
	return c.doJSON(ctx, spec.createMethod, spec.basePath, nil, payload)
}

func (c *ControlPlaneClient) UpdateCatalog(ctx context.Context, resource, id string, payload map[string]any) (map[string]any, error) {
	spec, ok := catalogResourceEndpoints(resource)
	if !ok {
		return nil, fmt.Errorf("unknown catalog resource %q", resource)
	}
	if !spec.supportsPutID {
		return nil, fmt.Errorf("catalog resource %q does not support update by id", resource)
	}
	return c.doJSON(ctx, http.MethodPut, spec.basePath+"/"+url.PathEscape(id), nil, payload)
}

func (c *ControlPlaneClient) DeleteCatalog(ctx context.Context, resource, id string) (map[string]any, error) {
	spec, ok := catalogResourceEndpoints(resource)
	if !ok {
		return nil, fmt.Errorf("unknown catalog resource %q", resource)
	}
	if !spec.supportsDel {
		return nil, fmt.Errorf("catalog resource %q does not support delete by id", resource)
	}
	return c.doJSON(ctx, http.MethodDelete, spec.basePath+"/"+url.PathEscape(id), nil, nil)
}

func (c *ControlPlaneClient) streamSSE(
	ctx context.Context,
	path string,
	query url.Values,
	lastEventID string,
	errPrefix string,
	handle func(SSEEvent) error,
) error {
	fullURL := c.baseURL + path
	if len(query) > 0 {
		fullURL += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return &ControlPlaneError{
			Message: Redact(fmt.Sprintf("%s: %v", errPrefix, err), c.secrets...),
			Code:    "stream_error",
		}
	}
	c.applyHeaders(req, "text/event-stream")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}

	resp, err := c.streamClient.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return err
		}
		return &ControlPlaneError{
			Message: Redact(fmt.Sprintf("%s: %v", errPrefix, err), c.secrets...),
			Code:    "stream_error",
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 400 {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return c.checkResponseError(resp.StatusCode, bodyBytes)
	}

	if err := ParseSSE(resp.Body, handle); err != nil {
		if errors.Is(err, ErrStopStream) {
			return nil
		}
		if errors.Is(err, context.Canceled) {
			return err
		}
		return &ControlPlaneError{
			Message: Redact(fmt.Sprintf("%s: %v", errPrefix, err), c.secrets...),
			Code:    "stream_error",
		}
	}
	return nil
}

func stringField(m map[string]any, key, fallback string) string {
	if m == nil {
		return fallback
	}
	v, ok := m[key]
	if !ok || v == nil {
		return fallback
	}
	s, ok := v.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}

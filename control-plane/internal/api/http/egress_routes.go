package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

// BudgetOverrideRequest carries a validated operator budget override sent to
// the egress metering plane (`POST /v1/budget-override`).
type BudgetOverrideRequest struct {
	TenantID     string  `json:"tenant_id,omitempty"`
	Job          string  `json:"job,omitempty"`
	WorkstreamID string  `json:"workstream_id,omitempty"`
	AddUSD       float64 `json:"add_usd,omitempty"`
	AddTokens    int64   `json:"add_tokens,omitempty"`
	ResetRunaway bool    `json:"reset_runaway,omitempty"`
	Operator     string  `json:"operator"`
	Reason       string  `json:"reason"`
}

// EgressUsageClient abstracts egress metering queries and budget overrides so
// api_http never imports cp_egress internals. In split-role mode,
// HTTPEgressUsageClient calls `--role=egress` over HTTP; in `--role=all` mode,
// cmd/ao-control may supply an in-process adapter.
type EgressUsageClient interface {
	Usage(ctx context.Context, job, workstreamID string) (map[string]any, error)
	BudgetOverride(ctx context.Context, req BudgetOverrideRequest) (map[string]any, error)
}

// ACPStatusClient abstracts ACP gateway status queries so api_http never
// imports acp_gateway internals.
type ACPStatusClient interface {
	Status(ctx context.Context) (map[string]any, error)
}

// UpstreamClientError captures an HTTP or transport failure from `--role=egress`
// or `--role=acp`.
type UpstreamClientError struct {
	Status  int
	Code    string
	Message string
	Body    map[string]any
}

// Error implements error.
func (e *UpstreamClientError) Error() string {
	if e == nil {
		return ""
	}
	return e.Code + ": " + e.Message
}

// ProjectAccessChecker optionally validates project existence and writeability
// for `/api/projects/{slug}/egress/*`.
type ProjectAccessChecker func(ctx context.Context, slug string) (exists bool, readOnly bool, err error)

// EgressRouteDeps groups dependencies for RegisterEgressRoutes.
type EgressRouteDeps struct {
	Egress       EgressUsageClient
	ACP          ACPStatusClient
	CheckProject ProjectAccessChecker
	// RequireApproverForOverrides is retained for backwards compatibility;
	// budget overrides ALWAYS require RoleApprover fail-closed.
	RequireApproverForOverrides bool
	RequireMFA                  bool
	Redactor                    *SecretRedactor
	Logger                      *slog.Logger
}

// RegisterEgressRoutes mounts merged egress + ACP usage and budget override
// endpoints on mux:
//   - GET  /api/egress/usage
//   - POST /api/egress/budget-override
//   - GET  /api/projects/{slug}/egress/usage
//   - POST /api/projects/{slug}/egress/budget-override
func RegisterEgressRoutes(mux *http.ServeMux, auth *Authenticator, deps EgressRouteDeps) {
	redactor := deps.Redactor
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &egressHandler{
		egress:       deps.Egress,
		acp:          deps.ACP,
		checkProject: deps.CheckProject,
		redactor:     redactor,
		log:          log,
	}

	// Fail closed by default: budget overrides always require RoleApprover
	// (and MFA step-up when deps.RequireMFA is enabled).
	tr := NewTypedRouter(mux, auth)
	tr.HandleTenantFunc("GET /api/egress/usage", RouteSecurity{Role: domain.RoleOperator, AuditAction: "egress.usage.global"}, h.handleGlobalUsage)
	tr.HandleTenantFunc("POST /api/egress/budget-override", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "egress.budget_override.global"}, h.handleGlobalOverride)
	tr.HandleTenantFunc("GET /api/projects/{slug}/egress/usage", RouteSecurity{Role: domain.RoleOperator, AuditAction: "egress.usage.project"}, h.handleProjectUsage)
	tr.HandleTenantFunc("POST /api/projects/{slug}/egress/budget-override", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "egress.budget_override.project"}, h.handleProjectOverride)
}

// ---------------------------------------------------------------------------
// Standard-library split-role HTTP client adapters
// ---------------------------------------------------------------------------

// HTTPEgressUsageClient talks to `--role=egress` (`/v1/usage`,
// `/v1/budget-override`) over HTTP using only the standard library.
type HTTPEgressUsageClient struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewHTTPEgressUsageClient validates baseURL and builds an HTTPEgressUsageClient.
func NewHTTPEgressUsageClient(baseURL, bearerToken string, httpClient *http.Client) (*HTTPEgressUsageClient, error) {
	clean, err := validateUpstreamBaseURL(baseURL)
	if err != nil {
		return nil, err
	}
	hc := httpClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPEgressUsageClient{
		baseURL: clean,
		token:   strings.TrimSpace(bearerToken),
		client:  hc,
	}, nil
}

// Usage queries GET /v1/usage on the egress server.
func (c *HTTPEgressUsageClient) Usage(ctx context.Context, job, workstreamID string) (map[string]any, error) {
	q := url.Values{}
	if tid, err := tenantIDFromContext(ctx); err == nil && !tid.IsEmpty() {
		q.Set("tenant_id", string(tid))
	}
	if j := strings.TrimSpace(job); j != "" {
		q.Set("job", j)
	}
	if ws := strings.TrimSpace(workstreamID); ws != "" {
		q.Set("workstream_id", ws)
	}
	target := c.baseURL + "/v1/usage"
	if len(q) > 0 {
		target += "?" + q.Encode()
	}
	return doUpstreamJSON(ctx, c.client, http.MethodGet, target, c.token, nil, "cp-egress", "egress_unreachable", "egress_error")
}

// BudgetOverride submits POST /v1/budget-override on the egress server.
func (c *HTTPEgressUsageClient) BudgetOverride(ctx context.Context, req BudgetOverrideRequest) (map[string]any, error) {
	if strings.TrimSpace(req.TenantID) == "" {
		if tid, err := tenantIDFromContext(ctx); err == nil && !tid.IsEmpty() {
			req.TenantID = string(tid)
		}
	}
	return doUpstreamJSON(ctx, c.client, http.MethodPost, c.baseURL+"/v1/budget-override", c.token, req, "cp-egress", "egress_unreachable", "egress_error")
}

// HTTPACPStatusClient talks to `--role=acp` (`/v1/acp/status`) over HTTP using
// only the standard library.
type HTTPACPStatusClient struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewHTTPACPStatusClient validates baseURL and builds an HTTPACPStatusClient.
func NewHTTPACPStatusClient(baseURL, bearerToken string, httpClient *http.Client) (*HTTPACPStatusClient, error) {
	clean, err := validateUpstreamBaseURL(baseURL)
	if err != nil {
		return nil, err
	}
	hc := httpClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPACPStatusClient{
		baseURL: clean,
		token:   strings.TrimSpace(bearerToken),
		client:  hc,
	}, nil
}

// Status queries GET /v1/acp/status on the ACP gateway server.
func (c *HTTPACPStatusClient) Status(ctx context.Context) (map[string]any, error) {
	return doUpstreamJSON(ctx, c.client, http.MethodGet, c.baseURL+"/v1/acp/status", c.token, nil, "acp-gateway", "acp_gateway_unreachable", "acp_gateway_error")
}

func validateUpstreamBaseURL(raw string) (string, error) {
	clean := strings.TrimRight(strings.TrimSpace(raw), "/")
	u, err := url.Parse(clean)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("invalid upstream base URL %q: expected http:// or https://", raw)
	}
	return clean, nil
}

func doUpstreamJSON(
	ctx context.Context,
	client *http.Client,
	method string,
	targetURL string,
	bearerToken string,
	payload any,
	serviceName string,
	unreachableCode string,
	errorCode string,
) (map[string]any, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("marshal %s payload: %w", serviceName, err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	//nolint:gosec // G704: upstream role base URL is server-configured and scheme-validated at startup.
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		return nil, &UpstreamClientError{Status: 0, Code: unreachableCode, Message: fmt.Sprintf("cannot build %s request: %v", serviceName, err)}
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	if tid, err := tenantIDFromContext(ctx); err == nil && !tid.IsEmpty() {
		req.Header.Set("X-Tenant-ID", string(tid))
		req.Header.Set("X-Ortus-Tenant-ID", string(tid))
	}
	//nolint:gosec // G704: upstream role base URL is server-configured and scheme-validated at startup.
	resp, err := client.Do(req)
	if err != nil {
		return nil, &UpstreamClientError{Status: 0, Code: unreachableCode, Message: fmt.Sprintf("cannot reach %s: %v", serviceName, err)}
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, &UpstreamClientError{Status: resp.StatusCode, Code: errorCode, Message: fmt.Sprintf("failed reading %s response: %v", serviceName, err)}
	}
	var parsed map[string]any
	if len(bytes.TrimSpace(respBytes)) > 0 {
		_ = json.Unmarshal(respBytes, &parsed)
	}
	if resp.StatusCode >= 400 {
		msg := strings.TrimSpace(string(respBytes))
		if msg == "" {
			msg = fmt.Sprintf("%s returned HTTP %d", serviceName, resp.StatusCode)
		}
		if parsed != nil {
			switch errVal := parsed["error"].(type) {
			case map[string]any:
				if m := stringArg(errVal, "message"); m != "" {
					msg = m
				}
			case string:
				if strings.TrimSpace(errVal) != "" {
					msg = strings.TrimSpace(errVal)
				}
			}
		}
		return nil, &UpstreamClientError{
			Status:  resp.StatusCode,
			Code:    errorCode,
			Message: msg,
			Body:    parsed,
		}
	}
	if parsed == nil {
		parsed = map[string]any{}
	}
	return parsed, nil
}

// ---------------------------------------------------------------------------
// Route handlers
// ---------------------------------------------------------------------------

type egressHandler struct {
	egress       EgressUsageClient
	acp          ACPStatusClient
	checkProject ProjectAccessChecker
	redactor     *SecretRedactor
	log          *slog.Logger
}

func (h *egressHandler) handleGlobalUsage(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	ctx := ContextWithTenantID(r.Context(), tenantID)
	q := r.URL.Query()
	doc, err := h.fetchUsage(ctx, strings.TrimSpace(q.Get("job")), strings.TrimSpace(q.Get("workstream_id")))
	if err != nil {
		h.writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (h *egressHandler) handleProjectUsage(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	ctx := ContextWithTenantID(r.Context(), tenantID)
	slug := strings.TrimSpace(r.PathValue("slug"))
	if slug == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "project slug is required")
		return
	}
	if h.checkProject != nil {
		exists, _, err := h.checkProject(ctx, slug)
		if err != nil {
			writeDomainErrorWithRedactor(w, err, h.redactor)
			return
		}
		if !exists {
			writeError(w, http.StatusNotFound, "project_not_found", fmt.Sprintf("project %q not found", slug))
			return
		}
	}
	q := r.URL.Query()
	doc, err := h.fetchUsage(ctx, strings.TrimSpace(q.Get("job")), strings.TrimSpace(q.Get("workstream_id")))
	if err != nil {
		h.writeUpstreamError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (h *egressHandler) handleGlobalOverride(w http.ResponseWriter, r *http.Request) {
	h.applyOverrideRequest(w, r, "")
}

func (h *egressHandler) handleProjectOverride(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	ctx := ContextWithTenantID(r.Context(), tenantID)
	slug := strings.TrimSpace(r.PathValue("slug"))
	if slug == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "project slug is required")
		return
	}
	if h.checkProject != nil {
		exists, readOnly, err := h.checkProject(ctx, slug)
		if err != nil {
			writeDomainErrorWithRedactor(w, err, h.redactor)
			return
		}
		if !exists {
			writeError(w, http.StatusNotFound, "project_not_found", fmt.Sprintf("project %q not found", slug))
			return
		}
		if readOnly {
			writeError(w, http.StatusConflict, "sync_disabled", "this project is read-only")
			return
		}
	}
	h.applyOverrideRequest(w, r, slug)
}

func (h *egressHandler) applyOverrideRequest(w http.ResponseWriter, r *http.Request, projectSlug string) {
	if h.egress == nil {
		writeError(w, http.StatusNotImplemented, "egress_unconfigured", "egress metering backend is not configured")
		return
	}
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	ctx := ContextWithTenantID(r.Context(), tenantID)
	raw, err := readLimitedBody(w, r, maxJSONBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read budget override payload")
		return
	}
	var body struct {
		Job          string  `json:"job"`
		WorkstreamID string  `json:"workstream_id"`
		AddUSD       float64 `json:"add_usd"`
		AddTokens    int64   `json:"add_tokens"`
		ResetRunaway bool    `json:"reset_runaway"`
		Reason       string  `json:"reason"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON payload")
		return
	}
	job := strings.TrimSpace(body.Job)
	ws := strings.TrimSpace(body.WorkstreamID)
	reason := strings.TrimSpace(body.Reason)
	if (job == "" && ws == "") || (job != "" && ws != "") {
		writeError(w, http.StatusBadRequest, "invalid_override", "specify exactly one of job or workstream_id")
		return
	}
	if reason == "" {
		writeError(w, http.StatusBadRequest, "invalid_override", "reason is required")
		return
	}
	if math.IsNaN(body.AddUSD) || math.IsInf(body.AddUSD, 0) || body.AddUSD < 0 || body.AddTokens < 0 {
		writeError(w, http.StatusBadRequest, "invalid_override", "add_usd and add_tokens must be non-negative")
		return
	}
	if body.AddUSD == 0 && body.AddTokens == 0 && !body.ResetRunaway {
		writeError(w, http.StatusBadRequest, "invalid_override", "specify add_usd, add_tokens, or reset_runaway")
		return
	}

	operator := firstNonEmpty(principal.DisplayName(), principal.Email, principal.Key())
	res, err := h.egress.BudgetOverride(ctx, BudgetOverrideRequest{
		TenantID:     string(tenantID),
		Job:          job,
		WorkstreamID: ws,
		AddUSD:       body.AddUSD,
		AddTokens:    body.AddTokens,
		ResetRunaway: body.ResetRunaway,
		Operator:     operator,
		Reason:       reason,
	})
	if err != nil {
		h.writeUpstreamError(w, err)
		return
	}

	out := cloneMap(res)
	if subj, ok := out["subject"].(map[string]any); ok {
		scope := "job"
		defaultID := job
		if job == "" {
			scope = "workstream"
			defaultID = ws
		}
		out["subject"] = normalizeSubjectUsageMap(subj, defaultID, scope)
	}
	out["ok"] = true
	out["by"] = map[string]any{
		"id":       principal.Key(),
		"name":     principal.DisplayName(),
		"email":    principal.Email,
		"username": principal.Username,
		"roles":    domain.NormalizeRoles(principal.Roles),
	}
	if projectSlug != "" {
		out["project"] = projectSlug
	}

	h.log.Info("egress budget override applied",
		slog.String("actor", principal.Key()),
		slog.String("target", firstNonEmpty(job, ws)),
		slog.Float64("add_usd", body.AddUSD),
		slog.Int64("add_tokens", body.AddTokens),
		slog.Bool("reset_runaway", body.ResetRunaway))

	writeJSON(w, http.StatusOK, h.redactor.ScrubValue(out))
}

func (h *egressHandler) fetchUsage(ctx context.Context, job, workstreamID string) (map[string]any, error) {
	if h.egress == nil && h.acp == nil {
		return map[string]any{
			"configured":          false,
			"jobs":                map[string]any{},
			"workstreams":         map[string]any{},
			"overrides":           []any{},
			"subscription_quotas": []map[string]any{},
			"billing_modes":       map[string]map[string]any{},
		}, nil
	}

	var (
		egressData map[string]any
		egressErr  error
		acpData    map[string]any
		warnings   []string
	)

	if h.egress != nil {
		egressData, egressErr = h.egress.Usage(ctx, job, workstreamID)
		if egressErr != nil {
			if h.acp == nil {
				return nil, egressErr
			}
			warnings = append(warnings, "cp-egress: "+h.redactor.Scrub(egressErr.Error()))
		}
	}

	if h.acp != nil {
		var acpErr error
		acpData, acpErr = h.acp.Status(ctx)
		if acpErr != nil {
			if h.egress == nil || egressErr != nil {
				if egressErr != nil {
					return nil, egressErr
				}
				return nil, acpErr
			}
			warnings = append(warnings, "acp-gateway: "+h.redactor.Scrub(acpErr.Error()))
		}
	}

	normalized := map[string]any{}
	if egressData != nil {
		maps.Copy(normalized, egressData)
	}
	normalized["jobs"] = normalizeUsageSubjectsMap(normalized["jobs"], "job")
	normalized["workstreams"] = normalizeUsageSubjectsMap(normalized["workstreams"], "workstream")
	if overrides, ok := normalized["overrides"].([]any); ok {
		normalized["overrides"] = overrides
	} else {
		normalized["overrides"] = []any{}
	}

	egressQuotas := extractSubscriptionQuotas(egressData, "cp-egress")
	if h.acp == nil {
		normalized["configured"] = true
		normalized["subscription_quotas"] = egressQuotas
		normalized["billing_modes"] = extractBillingModes(normalized)
		return normalized, nil
	}

	acpQuotas := extractSubscriptionQuotas(acpData, "acp-gateway")
	quotas := make([]map[string]any, 0, len(egressQuotas)+len(acpQuotas))
	quotas = append(quotas, egressQuotas...)
	quotas = append(quotas, acpQuotas...)
	sortSubscriptionQuotas(quotas)

	var egressModes map[string]map[string]any
	if egressData != nil {
		egressModes = extractBillingModes(normalized)
	}
	acpModes := extractBillingModes(acpData)
	mergedModes := mergeBillingModes(egressModes, acpModes)

	normalized["configured"] = h.egress != nil
	normalized["acp_gateway_configured"] = true
	normalized["subscription_quotas"] = quotas
	normalized["billing_modes"] = mergedModes
	if acpData != nil {
		if breaker, ok := acpData["breaker"].(map[string]any); ok {
			normalized["acp_breaker"] = breaker
		}
	}
	if len(warnings) > 0 {
		normalized["warnings"] = warnings
	}
	return normalized, nil
}

func (h *egressHandler) writeUpstreamError(w http.ResponseWriter, err error) {
	if ue, ok := errors.AsType[*UpstreamClientError](err); ok {
		if ue.Status >= 400 && ue.Status < 500 {
			writeError(w, ue.Status, ue.Code, h.redactor.Scrub(ue.Message))
			return
		}
		slog.Error("egress upstream error", slog.String("code", ue.Code), slog.String("error", h.redactor.Scrub(ue.Message)))
		writeError(w, http.StatusBadGateway, ue.Code, "upstream service unavailable")
		return
	}
	slog.Error("egress upstream request failed", slog.String("error", h.redactor.Scrub(err.Error())))
	writeError(w, http.StatusBadGateway, "upstream_error", "upstream service unavailable")
}

// ---------------------------------------------------------------------------
// Billing mode & subscription quota normalization helpers (canonical billing)
// ---------------------------------------------------------------------------

func normalizeUsageSubjectsMap(raw any, defaultScope string) map[string]any {
	m, ok := raw.(map[string]any)
	if !ok || len(m) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if entry, ok := v.(map[string]any); ok {
			out[k] = normalizeSubjectUsageMap(entry, k, defaultScope)
		}
	}
	return out
}

func normalizeSubjectUsageMap(entry map[string]any, defaultID, defaultScope string) map[string]any {
	out := cloneMap(entry)
	mode := billing.Mode(stringArg(entry, "billing_mode")).Normalize()
	inTok := max(int64(0), asNonNegInt64(entry["input_tokens"]))
	outTok := max(int64(0), asNonNegInt64(entry["output_tokens"]))
	crTok := max(int64(0), asNonNegInt64(entry["cache_read_tokens"]))
	cwTok := max(int64(0), asNonNegInt64(entry["cache_write_tokens"]))
	totalTok := asNonNegInt64(entry["total_tokens"])
	if totalTok == 0 {
		totalTok = inTok + outTok + crTok + cwTok
	}

	var costUSD any
	if mode == billing.ModeAPI {
		if c, ok := asOptFloat64(entry["cost_usd"]); ok {
			costUSD = c
		}
	}

	out["id"] = firstNonEmpty(stringArg(entry, "id"), defaultID)
	out["scope"] = firstNonEmpty(stringArg(entry, "scope"), defaultScope)
	out["billing_mode"] = string(mode)
	out["input_tokens"] = inTok
	out["output_tokens"] = outTok
	out["cache_read_tokens"] = crTok
	out["cache_write_tokens"] = cwTok
	out["total_tokens"] = totalTok
	out["cost_usd"] = costUSD
	out["requests"] = max(int64(0), asNonNegInt64(entry["requests"]))

	if mode == billing.ModeSubscription {
		if pct, ok := asOptFloat64(entry["estimated_quota_used_pct"]); ok {
			out["estimated_quota_used_pct"] = roundFloat(pct, 2)
		} else if _, present := entry["estimated_quota_used_pct"]; present {
			out["estimated_quota_used_pct"] = nil
		}
		if _, present := entry["calibration_samples"]; present {
			samples := int(max(int64(0), asNonNegInt64(entry["calibration_samples"])))
			out["calibration_samples"] = samples
			out["confidence"] = normalizeQuotaConfidence(stringArg(entry, "confidence"), samples)
		}
	}
	return out
}

func extractSubscriptionQuotas(payload map[string]any, source string) []map[string]any {
	if payload == nil {
		return []map[string]any{}
	}
	usageObj, _ := payload["usage"].(map[string]any)
	candidates := []any{
		payload["subscription_quotas"],
	}
	if usageObj != nil {
		candidates = append(candidates, usageObj["subscription_quotas"])
	}
	candidates = append(candidates, payload["subscription_windows"])
	if usageObj != nil {
		candidates = append(candidates, usageObj["subscription_windows"])
	}

	var rawList []any
	for _, cand := range candidates {
		if arr, ok := cand.([]any); ok && len(arr) > 0 {
			rawList = arr
			break
		}
	}
	if len(rawList) == 0 {
		return []map[string]any{}
	}

	out := make([]map[string]any, 0, len(rawList))
	for _, elem := range rawList {
		m, ok := elem.(map[string]any)
		if !ok {
			continue
		}
		out = append(out, normalizeSubscriptionQuotaMap(m, source))
	}
	sortSubscriptionQuotas(out)
	return out
}

func normalizeSubscriptionQuotaMap(entry map[string]any, source string) map[string]any {
	provider := firstNonEmpty(stringArg(entry, "provider"), "default")
	account := firstNonEmpty(stringArg(entry, "account"), billing.DefaultAccountLabel)
	model := firstNonEmpty(stringArg(entry, "model"), "unknown")
	mode := billing.Mode(stringArg(entry, "billing_mode"))
	if !mode.Valid() {
		mode = billing.ModeSubscription
	} else {
		mode = mode.Normalize()
	}

	inTok := max(int64(0), asNonNegInt64(entry["input_tokens"]))
	outTok := max(int64(0), asNonNegInt64(entry["output_tokens"]))
	crTok := max(int64(0), asNonNegInt64(entry["cache_read_tokens"]))
	cwTok := max(int64(0), asNonNegInt64(entry["cache_write_tokens"]))
	totalTok := asNonNegInt64(entry["total_tokens"])
	if totalTok == 0 {
		totalTok = inTok + outTok + crTok + cwTok
	}

	tokensConsumed := totalTok
	if _, ok := entry["tokens_consumed_in_window"]; ok && entry["tokens_consumed_in_window"] != nil {
		tokensConsumed = max(int64(0), asNonNegInt64(entry["tokens_consumed_in_window"]))
	} else if _, ok := entry["window_tokens_used"]; ok && entry["window_tokens_used"] != nil {
		tokensConsumed = max(int64(0), asNonNegInt64(entry["window_tokens_used"]))
	}

	samples := int(max(int64(0), asNonNegInt64(entry["calibration_samples"])))
	confidence := normalizeQuotaConfidence(stringArg(entry, "confidence"), samples)

	seedTokens, hasSeed := asPosInt64(entry["estimated_window_tokens"])
	capTokens, hasCap := asPosInt64(entry["estimated_window_capacity_tokens"])
	if !hasCap && samples == 0 && hasSeed {
		capTokens = seedTokens
		hasCap = true
	}

	var usedPct any
	if pct, ok := asOptFloat64(entry["estimated_quota_used_pct"]); ok {
		usedPct = roundFloat(pct, 2)
	} else if hasCap && capTokens > 0 {
		usedPct = roundFloat((float64(tokensConsumed)/float64(capTokens))*100.0, 2)
	}

	var seedVal, capVal any
	if hasSeed {
		seedVal = seedTokens
	}
	if hasCap {
		capVal = capTokens
	}

	var lastTripAt any
	if lt := stringArg(entry, "last_trip_at"); lt != "" {
		lastTripAt = lt
	}

	recentTrips := []map[string]any{}
	if rawTrips, ok := entry["recent_trips"].([]any); ok {
		for _, rt := range rawTrips {
			tm, ok := rt.(map[string]any)
			if !ok {
				continue
			}
			recentTrips = append(recentTrips, map[string]any{
				"tokens_consumed_in_window": max(int64(0), asNonNegInt64(tm["tokens_consumed_in_window"])),
				"window_elapsed":            stringArg(tm, "window_elapsed"),
				"window_elapsed_seconds":    max(int64(0), asNonNegInt64(tm["window_elapsed_seconds"])),
				"observed_cooldown":         stringArg(tm, "observed_cooldown"),
				"observed_cooldown_seconds": max(int64(0), asNonNegInt64(tm["observed_cooldown_seconds"])),
				"timestamp":                 stringArg(tm, "timestamp"),
			})
		}
	}

	out := map[string]any{
		"provider":                         provider,
		"account":                          account,
		"model":                            model,
		"billing_mode":                     string(mode),
		"window":                           stringArg(entry, "window"),
		"window_seconds":                   max(int64(0), asNonNegInt64(entry["window_seconds"])),
		"window_started_at":                stringArg(entry, "window_started_at"),
		"window_resets_at":                 stringArg(entry, "window_resets_at"),
		"window_elapsed_seconds":           max(int64(0), asNonNegInt64(entry["window_elapsed_seconds"])),
		"active":                           boolMeta(entry, "active"),
		"input_tokens":                     inTok,
		"output_tokens":                    outTok,
		"cache_read_tokens":                crTok,
		"cache_write_tokens":               cwTok,
		"tokens_consumed_in_window":        tokensConsumed,
		"window_tokens_used":               tokensConsumed,
		"total_tokens":                     totalTok,
		"requests":                         max(int64(0), asNonNegInt64(entry["requests"])),
		"estimated_window_tokens":          seedVal,
		"estimated_window_capacity_tokens": capVal,
		"estimated_quota_used_pct":         usedPct,
		"calibration_samples":              samples,
		"confidence":                       confidence,
		"trip_count":                       max(int64(0), asNonNegInt64(entry["trip_count"])),
		"last_trip_at":                     lastTripAt,
		"last_observed_cooldown":           stringArg(entry, "last_observed_cooldown"),
		"last_observed_cooldown_seconds":   max(int64(0), asNonNegInt64(entry["last_observed_cooldown_seconds"])),
		"recent_trips":                     recentTrips,
		"updated_at":                       stringArg(entry, "updated_at"),
	}
	if src := firstNonEmpty(source, stringArg(entry, "source")); src != "" {
		out["source"] = src
	}
	return out
}

func sortSubscriptionQuotas(quotas []map[string]any) {
	sort.Slice(quotas, func(i, j int) bool {
		keys := []string{"source", "provider", "account", "model"}
		for _, k := range keys {
			a, b := stringArg(quotas[i], k), stringArg(quotas[j], k)
			if a != b {
				return a < b
			}
		}
		return false
	})
}

func extractBillingModes(payload map[string]any) map[string]map[string]any {
	if payload == nil {
		return map[string]map[string]any{}
	}
	usageObj, _ := payload["usage"].(map[string]any)
	rawModes, ok := payload["billing_modes"].(map[string]any)
	if (!ok || len(rawModes) == 0) && usageObj != nil {
		rawModes, ok = usageObj["billing_modes"].(map[string]any)
	}
	if ok && len(rawModes) > 0 {
		out := map[string]map[string]any{}
		for rawKey, val := range rawModes {
			entry, ok := val.(map[string]any)
			if !ok {
				continue
			}
			mode := billing.Mode(firstNonEmpty(stringArg(entry, "billing_mode"), rawKey)).Normalize()
			accumulateBillingMode(out, mode, entry, false)
		}
		return out
	}

	// Fallback: aggregate from jobs when older upstream omits billing_modes.
	jobs, ok := payload["jobs"].(map[string]any)
	if (!ok || len(jobs) == 0) && usageObj != nil {
		jobs, ok = usageObj["jobs"].(map[string]any)
	}
	if !ok || len(jobs) == 0 {
		return map[string]map[string]any{}
	}
	out := map[string]map[string]any{}
	for _, val := range jobs {
		entry, ok := val.(map[string]any)
		if !ok {
			continue
		}
		mode := billing.Mode(stringArg(entry, "billing_mode")).Normalize()
		accumulateBillingMode(out, mode, entry, true)
	}
	return out
}

func mergeBillingModes(summaries ...map[string]map[string]any) map[string]map[string]any {
	merged := map[string]map[string]any{}
	for _, summary := range summaries {
		for rawKey, entry := range summary {
			mode := billing.Mode(firstNonEmpty(stringArg(entry, "billing_mode"), rawKey)).Normalize()
			accumulateBillingMode(merged, mode, entry, false)
		}
	}
	return merged
}

func accumulateBillingMode(dst map[string]map[string]any, mode billing.Mode, entry map[string]any, perJob bool) {
	key := string(mode)
	cur, ok := dst[key]
	if !ok {
		cur = map[string]any{
			"billing_mode":       key,
			"input_tokens":       int64(0),
			"output_tokens":      int64(0),
			"cache_read_tokens":  int64(0),
			"cache_write_tokens": int64(0),
			"total_tokens":       int64(0),
			"requests":           int64(0),
			"job_count":          int64(0),
			"cost_usd":           nil,
		}
		dst[key] = cur
	}
	cur["input_tokens"] = asNonNegInt64(cur["input_tokens"]) + max(int64(0), asNonNegInt64(entry["input_tokens"]))
	cur["output_tokens"] = asNonNegInt64(cur["output_tokens"]) + max(int64(0), asNonNegInt64(entry["output_tokens"]))
	cur["cache_read_tokens"] = asNonNegInt64(cur["cache_read_tokens"]) + max(int64(0), asNonNegInt64(entry["cache_read_tokens"]))
	cur["cache_write_tokens"] = asNonNegInt64(cur["cache_write_tokens"]) + max(int64(0), asNonNegInt64(entry["cache_write_tokens"]))
	cur["total_tokens"] = asNonNegInt64(cur["total_tokens"]) + max(int64(0), asNonNegInt64(entry["total_tokens"]))
	cur["requests"] = asNonNegInt64(cur["requests"]) + max(int64(0), asNonNegInt64(entry["requests"]))
	if perJob {
		cur["job_count"] = asNonNegInt64(cur["job_count"]) + 1
	} else {
		cur["job_count"] = asNonNegInt64(cur["job_count"]) + max(int64(0), asNonNegInt64(entry["job_count"]))
	}
	if mode == billing.ModeAPI {
		if cost, hasCost := asOptFloat64(entry["cost_usd"]); hasCost {
			prev := 0.0
			if cur["cost_usd"] != nil {
				prev, _ = cur["cost_usd"].(float64)
			}
			cur["cost_usd"] = roundFloat(prev+cost, 6)
		}
	}
}

func normalizeQuotaConfidence(raw string, samples int) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(billing.QuotaConfidenceUncalibrated),
		string(billing.QuotaConfidenceLow),
		string(billing.QuotaConfidenceMedium),
		string(billing.QuotaConfidenceHigh):
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return string(billing.QuotaConfidenceForSamples(samples))
	}
}

func asNonNegInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0
		}
		return int64(x)
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n
		}
		if f, err := x.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return int64(f)
		}
	}
	return 0
}

func asPosInt64(v any) (int64, bool) {
	n := asNonNegInt64(v)
	if n > 0 {
		return n, true
	}
	return 0, false
}

func asOptFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func roundFloat(v float64, places int) float64 {
	pow := math.Pow(10, float64(places))
	return math.Round(v*pow) / pow
}

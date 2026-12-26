package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/dispatcher"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ---------------------------------------------------------------------------
// In-process egress adapters (used in --role=all; zero loopback HTTP hops)
// ---------------------------------------------------------------------------

type inProcessEgressClient struct {
	gate            *egress.Gate
	multiTenant     bool
	defaultTenantID domain.TenantID
}

func resolveEgressTenant(ctx context.Context, explicit string, multiTenant bool, defaultTenant domain.TenantID) (string, error) {
	if tid := strings.TrimSpace(explicit); tid != "" {
		return tid, nil
	}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return string(p.TenantID.Normalized()), nil
	}
	if tid := strings.TrimSpace(workstream.TenantIDFromContext(ctx)); tid != "" {
		return tid, nil
	}
	if multiTenant {
		return "", &apihttp.UpstreamClientError{Status: http.StatusForbidden, Code: "tenant_required", Message: "verified tenant context is required"}
	}
	if !defaultTenant.IsEmpty() {
		return string(defaultTenant.Normalized()), nil
	}
	return string(domain.DefaultTenantID), nil
}

func (c *inProcessEgressClient) Usage(ctx context.Context, job, workstreamID string) (map[string]any, error) {
	if c == nil || c.gate == nil {
		return nil, &apihttp.UpstreamClientError{Status: http.StatusServiceUnavailable, Code: "egress_unavailable", Message: "egress gate is not active"}
	}
	tenantID, err := resolveEgressTenant(ctx, "", c.multiTenant, c.defaultTenantID)
	if err != nil {
		return nil, err
	}
	snap := c.gate.UsageSnapshotForTenant(tenantID, job, workstreamID)
	raw, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *inProcessEgressClient) BudgetOverride(ctx context.Context, req apihttp.BudgetOverrideRequest) (map[string]any, error) {
	if c == nil || c.gate == nil {
		return nil, &apihttp.UpstreamClientError{Status: http.StatusServiceUnavailable, Code: "egress_unavailable", Message: "egress gate is not active"}
	}
	tenantID, err := resolveEgressTenant(ctx, req.TenantID, c.multiTenant, c.defaultTenantID)
	if err != nil {
		return nil, err
	}
	usage, rec, err := c.gate.ApplyBudgetOverrideForTenant(tenantID, egress.BudgetOverrideRequest{
		TenantID:     tenantID,
		Job:          req.Job,
		WorkstreamID: req.WorkstreamID,
		AddUSD:       req.AddUSD,
		AddTokens:    req.AddTokens,
		ResetRunaway: req.ResetRunaway,
		Operator:     req.Operator,
		Reason:       req.Reason,
	})
	if err != nil {
		return nil, &apihttp.UpstreamClientError{Status: http.StatusBadRequest, Code: "invalid_override", Message: err.Error()}
	}
	raw, err := json.Marshal(map[string]any{
		"subject":  usage,
		"usage":    usage,
		"override": rec,
	})
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

type inProcessBudgetProvider struct {
	gate            *egress.Gate
	store           *store.Store
	multiTenant     bool
	defaultTenantID domain.TenantID
}

func (p *inProcessBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	tenantID, err := resolveEgressTenant(ctx, "", p.multiTenant, p.defaultTenantID)
	if err != nil {
		return workstream.BudgetSnapshot{}, err
	}
	out := workstream.BudgetSnapshot{WorkstreamID: workstreamID}
	if p != nil && p.gate != nil {
		out = budgetSnapshotFromEgress(p.gate.UsageSnapshotForTenant(tenantID, job, workstreamID), workstreamID, job)
	}
	if p != nil && p.store != nil {
		if qErr := applyQuotaWindowsToBudget(ctx, p.store, domain.TenantID(tenantID), workstreamID, job, &out); qErr != nil {
			return workstream.BudgetSnapshot{}, qErr
		}
	}
	return out, nil
}

// httpBudgetProvider queries `--role=egress` GET /v1/usage over HTTP when
// running in split `--role=control` mode, and checks DB QuotaWindow caps.
type httpBudgetProvider struct {
	baseURL         string
	token           string
	store           *store.Store
	multiTenant     bool
	defaultTenantID domain.TenantID
	client          *http.Client
}

func (p *httpBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	tenantID, err := resolveEgressTenant(ctx, "", p.multiTenant, p.defaultTenantID)
	if err != nil {
		return workstream.BudgetSnapshot{}, err
	}
	out := workstream.BudgetSnapshot{WorkstreamID: workstreamID}
	if p != nil && strings.TrimSpace(p.baseURL) != "" {
		u, err := url.Parse(strings.TrimRight(p.baseURL, "/") + egress.UsagePath)
		if err != nil {
			return workstream.BudgetSnapshot{}, err
		}
		q := u.Query()
		if tenantID != "" {
			q.Set("tenant_id", tenantID)
		}
		if job != "" {
			q.Set("job", job)
		}
		if workstreamID != "" {
			q.Set("workstream_id", workstreamID)
		}
		u.RawQuery = q.Encode()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil) // #nosec G704 -- operator-configured split-role egress URL
		if err != nil {
			return workstream.BudgetSnapshot{}, err
		}
		if p.token != "" {
			req.Header.Set("Authorization", "Bearer "+p.token)
		}
		if tenantID != "" {
			req.Header.Set("X-Tenant-ID", tenantID)
			req.Header.Set("X-Ortus-Tenant-ID", tenantID)
		}
		cl := p.client
		if cl == nil {
			cl = &http.Client{Timeout: 10 * time.Second}
		}
		resp, err := cl.Do(req) // #nosec G704 -- operator-configured split-role egress URL
		if err != nil {
			return workstream.BudgetSnapshot{}, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return workstream.BudgetSnapshot{}, fmt.Errorf("egress usage answered %s", resp.Status)
		}
		var snap egress.UsageSnapshot
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&snap); err != nil {
			return workstream.BudgetSnapshot{}, err
		}
		out = budgetSnapshotFromEgress(snap, workstreamID, job)
	}
	if p != nil && p.store != nil {
		if qErr := applyQuotaWindowsToBudget(ctx, p.store, domain.TenantID(tenantID), workstreamID, job, &out); qErr != nil {
			return workstream.BudgetSnapshot{}, qErr
		}
	}
	return out, nil
}

// applyQuotaWindowsToBudget enforces active tenant/workstream/job QuotaWindow
// rows from Postgres fail-closed on workstream spawns and prompt turns.
func applyQuotaWindowsToBudget(ctx context.Context, st *store.Store, tenantID domain.TenantID, workstreamID, job string, snap *workstream.BudgetSnapshot) error {
	if st == nil || tenantID.IsEmpty() || snap == nil {
		return nil
	}
	now := time.Now().UTC()
	var windows []domain.QuotaWindow
	if err := st.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		windows, listErr = repos.Metering.ListQuotaWindows(ctx, store.QuotaWindowFilter{})
		return listErr
	}); err != nil {
		return err
	}
	eval := domain.EvaluateQuotaWindows(windows, tenantID, workstreamID, job, now)
	if eval.Blocked {
		snap.Blocked = true
		snap.StopReason = eval.StopReason
	}
	if eval.LimitUSD > 0 && (snap.LimitUSD == 0 || eval.LimitUSD-eval.SpentUSD < snap.LimitUSD-snap.SpentUSD) {
		snap.LimitUSD = eval.LimitUSD
		if eval.SpentUSD > snap.SpentUSD {
			snap.SpentUSD = eval.SpentUSD
		}
	}
	if eval.LimitTokens > 0 && (snap.LimitTokens == 0 || eval.LimitTokens-eval.SpentTokens < snap.LimitTokens-snap.TotalTokens) {
		snap.LimitTokens = eval.LimitTokens
		if eval.SpentTokens > snap.TotalTokens {
			snap.TotalTokens = eval.SpentTokens
		}
	}
	if snap.LimitUSD > 0 {
		rem := snap.LimitUSD - snap.SpentUSD
		if rem < 0 {
			rem = 0
		}
		snap.RemainingUSD = rem
	}
	return nil
}

func budgetSnapshotFromEgress(snap egress.UsageSnapshot, workstreamID, job string) workstream.BudgetSnapshot {
	out := workstream.BudgetSnapshot{WorkstreamID: workstreamID}
	wsUsage, hasWS := snap.Workstreams[workstreamID]
	jobUsage, hasJob := snap.Jobs[job]
	defaults := snap.Defaults

	if hasWS {
		out.SpentUSD = wsUsage.CostUSDValue()
		out.LimitUSD = wsUsage.LimitUSD
		out.TotalTokens = wsUsage.TotalTokens
		out.LimitTokens = wsUsage.LimitTokens
		if wsUsage.Blocked {
			out.Blocked = true
			out.StopReason = wsUsage.StopReason
		}
	} else {
		if defaults.WorkstreamMaxUSD > 0 {
			out.LimitUSD = defaults.WorkstreamMaxUSD
		}
		if defaults.WorkstreamMaxTokens > 0 {
			out.LimitTokens = defaults.WorkstreamMaxTokens
		}
	}
	if hasJob {
		if jobUsage.Blocked {
			out.Blocked = true
			if out.StopReason == "" {
				out.StopReason = jobUsage.StopReason
			}
		}
		jobCost := jobUsage.CostUSDValue()
		if jobCost > out.SpentUSD {
			out.SpentUSD = jobCost
		}
		if jobUsage.TotalTokens > out.TotalTokens {
			out.TotalTokens = jobUsage.TotalTokens
		}
		if jobUsage.LimitUSD > 0 && (out.LimitUSD == 0 || jobUsage.LimitUSD-jobCost < out.LimitUSD-out.SpentUSD) {
			out.LimitUSD = jobUsage.LimitUSD
			out.SpentUSD = jobCost
		}
		if jobUsage.LimitTokens > 0 && (out.LimitTokens == 0 || jobUsage.LimitTokens-jobUsage.TotalTokens < out.LimitTokens-out.TotalTokens) {
			out.LimitTokens = jobUsage.LimitTokens
			out.TotalTokens = jobUsage.TotalTokens
		}
	} else if out.LimitUSD == 0 && defaults.JobMaxUSD > 0 {
		out.LimitUSD = defaults.JobMaxUSD
	}
	if out.LimitUSD > 0 {
		rem := out.LimitUSD - out.SpentUSD
		if rem < 0 {
			rem = 0
		}
		out.RemainingUSD = rem
	}
	return out
}

// ---------------------------------------------------------------------------
// In-process ACP gateway adapters (used in --role=all; zero loopback hops)
// ---------------------------------------------------------------------------

type memResponseWriter struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func newMemResponseWriter() *memResponseWriter {
	return &memResponseWriter{header: make(http.Header), code: http.StatusOK}
}

func (w *memResponseWriter) Header() http.Header         { return w.header }
func (w *memResponseWriter) WriteHeader(statusCode int)  { w.code = statusCode }
func (w *memResponseWriter) Write(p []byte) (int, error) { return w.body.Write(p) }

type inProcessACPClient struct {
	gw           *acpgateway.Gateway
	controlToken string
}

func (c *inProcessACPClient) doJSON(ctx context.Context, method, path string, headers map[string]string, body any) (int, []byte, error) {
	if c == nil || c.gw == nil {
		return http.StatusServiceUnavailable, nil, &apihttp.UpstreamClientError{
			Status:  http.StatusServiceUnavailable,
			Code:    "acp_unavailable",
			Message: "acp-gateway is not active",
		}
	}
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://in-process"+path, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.controlToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.controlToken)
	}
	for k, v := range headers {
		if strings.TrimSpace(v) != "" {
			req.Header.Set(k, v)
		}
	}
	rec := newMemResponseWriter()
	c.gw.ServeHTTP(rec, req)
	return rec.code, rec.body.Bytes(), nil
}

func (c *inProcessACPClient) Status(ctx context.Context) (map[string]any, error) {
	hdrs := map[string]string{}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := string(p.TenantID.Normalized())
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	code, raw, err := c.doJSON(ctx, http.MethodGet, acpgateway.PathACPStatus, hdrs, nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, &apihttp.UpstreamClientError{Status: code, Code: "acp_status_error", Message: strings.TrimSpace(string(raw))}
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *inProcessACPClient) ListProviders(ctx context.Context, req apihttp.GatewayProvidersRequest) (apihttp.GatewayCatalogResponse, error) {
	hdrs := map[string]string{
		"X-Ortus-Principal":    req.Principal,
		"X-Ortus-Groups":       strings.Join(req.Groups, ","),
		"X-Ortus-Session-Mode": req.SessionMode,
	}
	if d := strings.TrimSpace(req.DelegatedBy); d != "" {
		hdrs["X-Ortus-Delegated-By"] = d
	}
	tid := strings.TrimSpace(req.TenantID)
	if tid == "" {
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tid = string(p.TenantID.Normalized())
		}
	}
	if tid != "" {
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	code, raw, err := c.doJSON(ctx, http.MethodGet, acpgateway.PathProviders, hdrs, nil)
	if err != nil {
		return apihttp.GatewayCatalogResponse{}, err
	}
	if code != http.StatusOK {
		return apihttp.GatewayCatalogResponse{}, &apihttp.UpstreamClientError{Status: code, Code: "acp_providers_error", Message: strings.TrimSpace(string(raw))}
	}
	var out apihttp.GatewayCatalogResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return apihttp.GatewayCatalogResponse{}, err
	}
	return out, nil
}

func (c *inProcessACPClient) ConnectProvider(ctx context.Context, req apihttp.GatewayConnectProviderRequest) (map[string]any, error) {
	hdrs := map[string]string{
		"X-Ortus-Principal": req.Principal,
	}
	tid := strings.TrimSpace(req.TenantID)
	if tid == "" {
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tid = string(p.TenantID.Normalized())
		}
	}
	if tid != "" {
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	path := acpgateway.PathAuthProvidersPrefix + url.PathEscape(req.Provider) + "/connect"
	code, raw, err := c.doJSON(ctx, http.MethodPost, path, hdrs, req)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if code < 200 || code >= 300 {
		return nil, &apihttp.UpstreamClientError{Status: code, Code: "acp_connect_error", Message: strings.TrimSpace(string(raw)), Body: out}
	}
	return out, nil
}

func (c *inProcessACPClient) RevokeProvider(ctx context.Context, req apihttp.GatewayRevokeProviderRequest) (map[string]any, error) {
	hdrs := map[string]string{
		"X-Ortus-Principal": req.Principal,
	}
	tid := strings.TrimSpace(req.TenantID)
	if tid == "" {
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tid = string(p.TenantID.Normalized())
		}
	}
	if tid != "" {
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	path := acpgateway.PathAuthProvidersPrefix + url.PathEscape(req.Provider) + "/revoke"
	code, raw, err := c.doJSON(ctx, http.MethodPost, path, hdrs, req)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if code < 200 || code >= 300 {
		return nil, &apihttp.UpstreamClientError{Status: code, Code: "acp_revoke_error", Message: strings.TrimSpace(string(raw)), Body: out}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// In-process tokens -> egress hydration & introspection adapter (--role=all)
// ---------------------------------------------------------------------------

func inProcessIntrospectFn(svc *tokens.Service) func(ctx context.Context, token string) (*egress.Grant, error) {
	return func(ctx context.Context, rawToken string) (*egress.Grant, error) {
		g, err := svc.Introspect(ctx, rawToken)
		if err != nil || g == nil {
			return nil, err
		}
		out := &egress.Grant{
			TenantID:           g.TenantID,
			Job:                g.Job,
			Attempt:            g.Attempt,
			Flow:               g.Flow,
			WorkstreamID:       g.WorkstreamID,
			WorkClass:          g.WorkClass,
			SpawnDepth:         g.SpawnDepth,
			AllowedMCP:         g.AllowedMCP,
			Principal:          g.Principal,
			DelegatedBy:        g.DelegatedBy,
			SessionID:          g.SessionID,
			SessionMode:        g.SessionMode,
			SessionMaxUSD:      g.SessionMaxUSD,
			SessionMaxTokens:   g.SessionMaxTokens,
			PrincipalMaxUSD:    g.PrincipalMaxUSD,
			PrincipalMaxTokens: g.PrincipalMaxTokens,
			ExpiresAt:          g.ExpiresAt,
		}
		if g.Forge != nil && len(g.Forge.Repositories) > 0 {
			repos := make([]egress.ForgeRepository, 0, len(g.Forge.Repositories))
			for _, r := range g.Forge.Repositories {
				repos = append(repos, egress.ForgeRepository{
					Repository:  r.Repository,
					Access:      r.Access,
					Permissions: r.Permissions,
				})
			}
			out.Forge = &egress.GrantForge{Repositories: repos}
		}
		return out, nil
	}
}

func inProcessForgeTokenFn(svc *tokens.Service) func(ctx context.Context, rawToken string) (*egress.ForgeRegistration, time.Time, bool, error) {
	return func(ctx context.Context, rawToken string) (*egress.ForgeRegistration, time.Time, bool, error) {
		resp, err := svc.ForgeTokens(ctx, rawToken)
		if err != nil {
			if errors.Is(err, tokens.ErrTokenNotFound) {
				return nil, time.Time{}, false, nil
			}
			if errors.Is(err, tokens.ErrNoForgeGrant) {
				return nil, time.Time{}, true, nil
			}
			return nil, time.Time{}, false, err
		}
		if resp == nil {
			return nil, time.Time{}, true, nil
		}
		repos := make([]egress.ForgeRepository, 0, len(resp.Repositories))
		for _, r := range resp.Repositories {
			repos = append(repos, egress.ForgeRepository{
				Repository:  r.Repository,
				Access:      r.Access,
				Permissions: r.Permissions,
				Token:       r.Token,
			})
		}
		return &egress.ForgeRegistration{
			Job:          resp.Job,
			Attempt:      resp.Attempt,
			Repositories: repos,
		}, resp.ExpiresAt.UTC(), true, nil
	}
}

func inProcessEgressProviderRouteLookup(st *store.Store) func(ctx context.Context, tenantID, alias string) ([]egress.TenantProviderRoute, error) {
	return func(ctx context.Context, tenantID, alias string) ([]egress.TenantProviderRoute, error) {
		if st == nil {
			return nil, nil
		}
		tid := domain.TenantID(tenantID).Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		var rows []domain.ProviderRoute
		if err := st.Read(ctx, tid, func(repos store.Repos) error {
			var err error
			rows, err = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{
				Alias:       strings.TrimSpace(alias),
				EnabledOnly: true,
			})
			return err
		}); err != nil {
			return nil, err
		}
		out := make([]egress.TenantProviderRoute, 0, len(rows))
		for _, r := range rows {
			out = append(out, egress.TenantProviderRoute{
				Alias:         r.Alias,
				Provider:      r.Provider,
				Model:         r.Model,
				BillingMode:   r.BillingMode,
				Priority:      r.Priority,
				Enabled:       r.Enabled,
				FallbackAlias: r.FallbackAlias,
			})
		}
		return out, nil
	}
}

func inProcessACPProviderRouteLookup(st *store.Store) func(ctx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
	return func(ctx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
		if st == nil {
			return nil, nil
		}
		tid := domain.TenantID(tenantID).Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		var rows []domain.ProviderRoute
		if err := st.Read(ctx, tid, func(repos store.Repos) error {
			var err error
			rows, err = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{EnabledOnly: true})
			return err
		}); err != nil {
			return nil, err
		}
		out := make([]acpgateway.TenantProviderRoute, 0, len(rows))
		for _, r := range rows {
			out = append(out, acpgateway.TenantProviderRoute{
				Alias:         r.Alias,
				Provider:      r.Provider,
				Model:         r.Model,
				BillingMode:   r.BillingMode,
				Priority:      r.Priority,
				Enabled:       r.Enabled,
				FallbackAlias: r.FallbackAlias,
			})
		}
		return out, nil
	}
}

// ---------------------------------------------------------------------------
// romcp PlanningStateProvider tenant-context adapter
// ---------------------------------------------------------------------------

var _ romcp.PlanningStateProvider = (*romcpPlanningStateAdapter)(nil)

type romcpPlanningStateAdapter struct {
	provider        romcp.PlanningStateProvider
	multiTenant     bool
	defaultTenantID domain.TenantID
}

func (a *romcpPlanningStateAdapter) scopedContext(ctx context.Context) (context.Context, error) {
	if a == nil || a.provider == nil {
		return nil, errors.New("planning state provider unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tid := domain.TenantID(romcp.TenantIDFromContext(ctx)).Normalized()
	if tid.IsEmpty() {
		if a.multiTenant {
			return nil, domain.NewError(domain.ErrCodeForbidden, "tenant context is required")
		}
		tid = a.defaultTenantID.Normalized()
		if tid.IsEmpty() {
			tid = domain.DefaultTenantID
		}
	}
	if err := tid.Validate(); err != nil {
		return nil, err
	}
	return apihttp.ContextWithTenantID(ctx, tid), nil
}

func (a *romcpPlanningStateAdapter) GetGoals(ctx context.Context, statusFilter string, limit int) (any, error) {
	scopedCtx, err := a.scopedContext(ctx)
	if err != nil {
		return nil, err
	}
	return a.provider.GetGoals(scopedCtx, statusFilter, limit)
}

func (a *romcpPlanningStateAdapter) GetPlanStatus(ctx context.Context, changeFilter, storyFilter string, limit int) (any, error) {
	scopedCtx, err := a.scopedContext(ctx)
	if err != nil {
		return nil, err
	}
	return a.provider.GetPlanStatus(scopedCtx, changeFilter, storyFilter, limit)
}

// ---------------------------------------------------------------------------
// Interactive session callback token verifier backed by tokens.Service
// ---------------------------------------------------------------------------

var _ apihttp.CallbackTokenVerifier = (*sessionCallbackTokenVerifier)(nil)

type sessionCallbackTokenVerifier struct {
	tokens          *tokens.Service
	sharedToken     string
	multiTenant     bool
	defaultTenantID domain.TenantID
}

func (v *sessionCallbackTokenVerifier) VerifySessionCallbackToken(ctx context.Context, sessionID, rawToken string) (apihttp.SessionCallbackIdentity, bool) {
	if v == nil {
		return apihttp.SessionCallbackIdentity{}, false
	}
	cand := strings.TrimSpace(rawToken)
	if cand == "" {
		return apihttp.SessionCallbackIdentity{}, false
	}
	if v.tokens != nil {
		if grant, err := v.tokens.Introspect(ctx, cand); err == nil && grant != nil {
			if sid := strings.TrimSpace(grant.SessionID); sid != "" && sid != sessionID {
				return apihttp.SessionCallbackIdentity{}, false
			}
			tid := domain.TenantID(grant.TenantID).Normalized()
			if tid.IsEmpty() {
				if v.multiTenant {
					return apihttp.SessionCallbackIdentity{}, false
				}
				tid = v.defaultTenantID.Normalized()
				if tid.IsEmpty() {
					tid = domain.DefaultTenantID
				}
			}
			if err := tid.Validate(); err != nil {
				return apihttp.SessionCallbackIdentity{}, false
			}
			return apihttp.SessionCallbackIdentity{
				TenantID:  tid,
				SessionID: sessionID,
				WorkerID:  strings.TrimSpace(grant.Job),
			}, true
		}
	}
	// Static unscoped shared tokens are permitted only in single-tenant mode.
	if v.multiTenant || strings.TrimSpace(v.sharedToken) == "" {
		return apihttp.SessionCallbackIdentity{}, false
	}
	tid := v.defaultTenantID.Normalized()
	if tid.IsEmpty() {
		tid = domain.DefaultTenantID
	}
	return apihttp.StaticCallbackTokenVerifier{
		TenantID:    tid,
		SharedToken: v.sharedToken,
	}.VerifySessionCallbackToken(ctx, sessionID, cand)
}

// ---------------------------------------------------------------------------
// Durable Postgres/SQLite HITL approval adapter replacing InMemoryApprovalStore
// ---------------------------------------------------------------------------

var _ workstream.PendingApprovalStore = (*storeApprovalAdapter)(nil)

type storeApprovalAdapter struct {
	store           *store.Store
	multiTenant     bool
	defaultTenantID domain.TenantID
}

func (a *storeApprovalAdapter) resolveTenant(ctx context.Context, explicit string) (domain.TenantID, error) {
	ctxTid := domain.TenantID(workstream.TenantIDFromContext(ctx)).Normalized()
	expTid := domain.TenantID(explicit).Normalized()
	if !ctxTid.IsEmpty() && !expTid.IsEmpty() && ctxTid != expTid {
		return "", domain.NewError(domain.ErrCodeForbidden, "tenant context mismatch")
	}
	tid := ctxTid
	if tid.IsEmpty() {
		tid = expTid
	}
	if tid.IsEmpty() {
		if a != nil && a.multiTenant {
			return "", domain.NewError(domain.ErrCodeForbidden, "tenant context is required")
		}
		tid = domain.DefaultTenantID
		if a != nil && !a.defaultTenantID.IsEmpty() {
			tid = a.defaultTenantID.Normalized()
		}
	}
	if err := tid.Validate(); err != nil {
		return "", err
	}
	return tid, nil
}

func (a *storeApprovalAdapter) Create(ctx context.Context, item workstream.PendingApproval) (workstream.PendingApproval, error) {
	if a == nil || a.store == nil {
		return workstream.PendingApproval{}, errors.New("hitl approval store unavailable")
	}
	tenantID, err := a.resolveTenant(ctx, item.TenantID)
	if err != nil {
		return workstream.PendingApproval{}, err
	}
	violations := make([]map[string]any, 0, len(item.Violations))
	for _, v := range item.Violations {
		violations = append(violations, map[string]any{
			"raw_path":       v.RawPath,
			"canonical_path": v.CanonicalPath,
			"pattern":        v.Pattern,
			"reason":         string(v.Reason),
			"message":        v.Message,
		})
	}
	var corr map[string]any
	if raw, err := json.Marshal(item.Correlation); err == nil {
		_ = json.Unmarshal(raw, &corr)
	}
	var created domain.HITLApproval
	if err := a.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var createErr error
		created, createErr = repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 item.ID,
			Status:             domain.HITLApprovalStatus(item.Status),
			RequestedWorkClass: item.RequestedWorkClass,
			CallerWorkClass:    item.CallerWorkClass,
			CallerWorker:       item.CallerWorker,
			CallerJob:          item.CallerJob,
			ParentWorkstreamID: item.ParentWorkstreamID,
			ChildSpawnDepth:    item.ChildSpawnDepth,
			Repository:         item.Repo,
			Title:              item.Title,
			Description:        item.Description,
			TargetPaths:        item.TargetPaths,
			DenialReason:       string(item.Reason),
			Message:            item.Message,
			Violations:         violations,
			Correlation:        corr,
			CreatedAt:          item.CreatedAt,
		})
		return createErr
	}); err != nil {
		return workstream.PendingApproval{}, err
	}
	item.ID = created.ID
	item.TenantID = string(tenantID)
	item.Status = workstream.PendingApprovalStatus(created.Status)
	item.CreatedAt = created.CreatedAt
	return item, nil
}

func (a *storeApprovalAdapter) List(ctx context.Context) []workstream.PendingApproval {
	if a == nil || a.store == nil {
		return nil
	}
	tenantID, err := a.resolveTenant(ctx, "")
	if err != nil {
		return nil
	}
	readCtx := ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	if _, hasDeadline := readCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithTimeout(readCtx, 5*time.Second)
		defer cancel()
	}
	var rows []domain.HITLApproval
	if err := a.store.Read(readCtx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Approvals.ListHITLApprovals(readCtx, store.HITLApprovalFilter{})
		return listErr
	}); err != nil {
		return nil
	}
	out := make([]workstream.PendingApproval, 0, len(rows))
	for _, r := range rows {
		out = append(out, hitlToWorkstreamApproval(tenantID, r))
	}
	return out
}

func (a *storeApprovalAdapter) Get(ctx context.Context, id string) (workstream.PendingApproval, bool) {
	if a == nil || a.store == nil {
		return workstream.PendingApproval{}, false
	}
	tenantID, err := a.resolveTenant(ctx, "")
	if err != nil {
		return workstream.PendingApproval{}, false
	}
	readCtx := ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	if _, hasDeadline := readCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithTimeout(readCtx, 5*time.Second)
		defer cancel()
	}
	var row domain.HITLApproval
	if err := a.store.Read(readCtx, tenantID, func(repos store.Repos) error {
		var getErr error
		row, getErr = repos.Approvals.GetHITLApproval(readCtx, id)
		return getErr
	}); err != nil {
		return workstream.PendingApproval{}, false
	}
	return hitlToWorkstreamApproval(tenantID, row), true
}

func hitlToWorkstreamApproval(tenantID domain.TenantID, r domain.HITLApproval) workstream.PendingApproval {
	violations := make([]workclass.PathViolation, 0, len(r.Violations))
	for _, m := range r.Violations {
		rawPath, _ := m["raw_path"].(string)
		canonPath, _ := m["canonical_path"].(string)
		pat, _ := m["pattern"].(string)
		reason, _ := m["reason"].(string)
		msg, _ := m["message"].(string)
		violations = append(violations, workclass.PathViolation{
			RawPath:       rawPath,
			CanonicalPath: canonPath,
			Pattern:       pat,
			Reason:        workclass.DenialReason(reason),
			Message:       msg,
		})
	}
	var corr workstream.CorrelationMeta
	if len(r.Correlation) > 0 {
		if raw, err := json.Marshal(r.Correlation); err == nil {
			_ = json.Unmarshal(raw, &corr)
		}
	}
	return workstream.PendingApproval{
		ID:                 r.ID,
		TenantID:           string(tenantID),
		Status:             workstream.PendingApprovalStatus(r.Status),
		RequestedWorkClass: r.RequestedWorkClass,
		CallerWorkClass:    r.CallerWorkClass,
		CallerWorker:       r.CallerWorker,
		CallerJob:          r.CallerJob,
		ParentWorkstreamID: r.ParentWorkstreamID,
		ChildSpawnDepth:    r.ChildSpawnDepth,
		Repo:               r.Repository,
		Title:              r.Title,
		Description:        r.Description,
		TargetPaths:        r.TargetPaths,
		Reason:             workclass.DenialReason(r.DenialReason),
		Message:            r.Message,
		Violations:         violations,
		Correlation:        corr,
		CreatedAt:          r.CreatedAt,
	}
}

// ---------------------------------------------------------------------------
// StoryLedger adapter connecting *store.Store -> internal/dispatcher
// ---------------------------------------------------------------------------

type storeStoryLedgerAdapter struct {
	store           *store.Store
	multiTenant     bool
	defaultTenantID domain.TenantID

	mu             sync.RWMutex
	storyTenantMap map[string]domain.TenantID
}

func newStoreStoryLedgerAdapter(st *store.Store, multiTenant bool, defaultTenantID domain.TenantID) *storeStoryLedgerAdapter {
	return &storeStoryLedgerAdapter{
		store:           st,
		multiTenant:     multiTenant,
		defaultTenantID: defaultTenantID.Normalized(),
		storyTenantMap:  make(map[string]domain.TenantID),
	}
}

func (a *storeStoryLedgerAdapter) effectiveDefaultTenant() domain.TenantID {
	if a != nil && !a.defaultTenantID.IsEmpty() {
		return a.defaultTenantID
	}
	return domain.DefaultTenantID
}

func (a *storeStoryLedgerAdapter) rememberStoryTenant(storyID string, tenantID domain.TenantID) {
	if a == nil || storyID == "" || tenantID.IsEmpty() {
		return
	}
	a.mu.Lock()
	if a.storyTenantMap == nil {
		a.storyTenantMap = make(map[string]domain.TenantID)
	}
	a.storyTenantMap[storyID] = tenantID.Normalized()
	a.mu.Unlock()
}

func (a *storeStoryLedgerAdapter) lookupStoryTenant(storyID string) (domain.TenantID, bool) {
	if a == nil || storyID == "" {
		return "", false
	}
	a.mu.RLock()
	tid, ok := a.storyTenantMap[storyID]
	a.mu.RUnlock()
	return tid, ok
}

func (a *storeStoryLedgerAdapter) tenantsToScan(ctx context.Context) ([]domain.TenantID, error) {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		return []domain.TenantID{tid}, nil
	}
	if !a.multiTenant {
		tid := a.effectiveDefaultTenant()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		return []domain.TenantID{tid}, nil
	}
	var tenants []domain.Tenant
	if err := a.store.System(ctx, func(sys system.Repos) error {
		var listErr error
		tenants, listErr = sys.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		return nil, err
	}
	out := make([]domain.TenantID, 0, len(tenants))
	for _, t := range tenants {
		if t.Status == domain.TenantStatusActive {
			out = append(out, t.ID)
		}
	}
	return out, nil
}

func (a *storeStoryLedgerAdapter) resolveStoryTenant(ctx context.Context, storyID string) (domain.TenantID, error) {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if err := tid.Validate(); err != nil {
			return "", err
		}
		return tid, nil
	}
	if tid, ok := a.lookupStoryTenant(storyID); ok && !tid.IsEmpty() {
		return tid, nil
	}
	if !a.multiTenant {
		return a.effectiveDefaultTenant(), nil
	}
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return "", err
	}
	for _, tid := range tenants {
		found := false
		if err := a.store.Read(ctx, tid, func(repos store.Repos) error {
			if _, getErr := repos.Work.GetStory(ctx, storyID); getErr == nil {
				found = true
				return nil
			} else {
				var de *domain.Error
				if errors.As(getErr, &de) && de.Code == domain.ErrCodeNotFound {
					return nil
				}
				return getErr
			}
		}); err != nil {
			return "", err
		}
		if found {
			a.rememberStoryTenant(storyID, tid)
			return tid, nil
		}
	}
	return "", domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("story %q not found", storyID))
}

func (a *storeStoryLedgerAdapter) ListDispatchable(ctx context.Context) ([]dispatcher.StoryRecord, error) {
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return nil, err
	}
	var out []dispatcher.StoryRecord
	for _, tid := range tenants {
		if err := a.store.Read(ctx, tid, func(repos store.Repos) error {
			stories, listErr := repos.Work.ListStories(ctx, store.StoryFilter{Status: domain.StoryStatusApproved})
			if listErr != nil {
				return listErr
			}
			for _, st := range stories {
				if st.NeedsReapproval {
					continue
				}
				var audits []domain.ApprovalRecord
				if st.Status == domain.StoryStatusApproved {
					audits, _ = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{
						StoryID: st.ID,
						Limit:   1,
					})
				}
				a.rememberStoryTenant(st.ID, tid)
				out = append(out, domainStoryToDispatcherRecord(tid, st, audits))
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (a *storeStoryLedgerAdapter) GetStoryForTenant(ctx context.Context, tenantID, storyID string) (dispatcher.StoryRecord, bool, error) {
	tid := domain.TenantID(tenantID).Normalized()
	if tid.IsEmpty() {
		if a.multiTenant {
			return dispatcher.StoryRecord{}, false, nil
		}
		tid = a.effectiveDefaultTenant()
	}
	var (
		st     domain.Story
		audits []domain.ApprovalRecord
		found  bool
	)
	err := a.store.Read(ctx, tid, func(repos store.Repos) error {
		got, getErr := repos.Work.GetStory(ctx, storyID)
		if getErr != nil {
			var de *domain.Error
			if errors.As(getErr, &de) && de.Code == domain.ErrCodeNotFound {
				return nil
			}
			return getErr
		}
		st = got
		found = true
		if st.Status == domain.StoryStatusApproved && !st.NeedsReapproval {
			audits, _ = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{
				StoryID: st.ID,
				Limit:   1,
			})
		}
		return nil
	})
	if err != nil || !found {
		return dispatcher.StoryRecord{}, false, err
	}
	a.rememberStoryTenant(st.ID, tid)
	return domainStoryToDispatcherRecord(tid, st, audits), true, nil
}

func (a *storeStoryLedgerAdapter) GetStory(ctx context.Context, storyID string) (dispatcher.StoryRecord, bool, error) {
	if tid := strings.TrimSpace(dispatcher.TenantIDFromContext(ctx)); tid != "" {
		return a.GetStoryForTenant(ctx, tid, storyID)
	}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return a.GetStoryForTenant(ctx, string(p.TenantID.Normalized()), storyID)
	}
	if tid, ok := a.lookupStoryTenant(storyID); ok && !tid.IsEmpty() {
		rec, found, err := a.GetStoryForTenant(ctx, string(tid), storyID)
		if err != nil || found {
			return rec, found, err
		}
	}
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return dispatcher.StoryRecord{}, false, err
	}
	for _, tid := range tenants {
		rec, found, err := a.GetStoryForTenant(ctx, string(tid), storyID)
		if err != nil || found {
			return rec, found, err
		}
	}
	return dispatcher.StoryRecord{}, false, nil
}

func (a *storeStoryLedgerAdapter) MarkDispatched(ctx context.Context, storyID, _ string, _ int) error {
	var tid domain.TenantID
	if ctxTid := strings.TrimSpace(dispatcher.TenantIDFromContext(ctx)); ctxTid != "" {
		tid = domain.TenantID(ctxTid).Normalized()
	} else {
		var err error
		tid, err = a.resolveStoryTenant(ctx, storyID)
		if err != nil {
			return err
		}
	}
	return a.store.WithTx(ctx, tid, func(repos store.Repos) error {
		_, updErr := repos.Work.UpdateStoryStatus(ctx, storyID, domain.StoryStatusRunning)
		return updErr
	})
}

func (a *storeStoryLedgerAdapter) RecordDispatchFailure(ctx context.Context, storyID, reason string) error {
	var tid domain.TenantID
	if ctxTid := strings.TrimSpace(dispatcher.TenantIDFromContext(ctx)); ctxTid != "" {
		tid = domain.TenantID(ctxTid).Normalized()
	} else {
		var err error
		tid, err = a.resolveStoryTenant(ctx, storyID)
		if err != nil {
			return err
		}
	}
	return a.store.WithTx(ctx, tid, func(repos store.Repos) error {
		_, _, createErr := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			Kind:     domain.AttentionKindEscalation,
			Category: domain.AttentionCategoryRuntime,
			Source:   "story-dispatcher",
			Severity: domain.SeverityMedium,
			Title:    "Story dispatch refused: " + storyID,
			Summary:  reason,
			DedupKey: "dispatch-failure:" + storyID,
		})
		return createErr
	})
}

func domainStoryToDispatcherRecord(tenantID domain.TenantID, s domain.Story, audits []domain.ApprovalRecord) dispatcher.StoryRecord {
	wcID := workclass.PresetAutonomousFeature
	if rawWC, ok := s.Metadata["workclass"].(string); ok && strings.TrimSpace(rawWC) != "" {
		wcID = strings.TrimSpace(rawWC)
	}
	rec := dispatcher.StoryRecord{
		TenantID:           string(tenantID),
		StoryID:            s.ID,
		Title:              s.Title,
		Repository:         s.Repository,
		AcceptanceCriteria: strings.Join(s.AcceptanceCriteria, "\n"),
		ReviewMode:         s.ReviewMode,
		WorkClassID:        wcID,
		Status:             string(s.Status),
		GoalID:             s.EpicID,
		ChangeID:           s.ChangeName,
		Labels:             map[string]string{"tenant_id": string(tenantID)},
	}
	if s.Status == domain.StoryStatusApproved && !s.NeedsReapproval && len(audits) > 0 && audits[0].Decision == domain.DecisionApprove {
		roles := make([]string, 0, len(audits[0].Roles))
		for _, r := range audits[0].Roles {
			roles = append(roles, string(r))
		}
		rec.HumanApproved = true
		rec.Approval = &dispatcher.ApprovalAttestation{
			ApprovedBy: audits[0].Principal,
			Roles:      roles,
			AuthMethod: string(audits[0].AuthMethod),
			AuditID:    fmt.Sprintf("%d", audits[0].ID),
			Status:     "approved",
		}
	}
	return rec
}

// tenantAwareTokenMinter binds dispatcher story attempt tokens to the owning
// story's verified TenantID so multi-tenant token mint/revoke stays fail-closed.
type tenantAwareTokenMinter struct {
	tokens          dispatcher.TokenMinter
	ledger          *storeStoryLedgerAdapter
	multiTenant     bool
	defaultTenantID domain.TenantID
}

func (m *tenantAwareTokenMinter) resolveTenantForJob(ctx context.Context, job string) string {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return string(p.TenantID.Normalized())
	}
	if m.ledger != nil && strings.TrimSpace(job) != "" {
		if tid, ok := m.ledger.lookupStoryTenant(job); ok && !tid.IsEmpty() {
			return string(tid)
		}
	}
	if !m.multiTenant {
		if !m.defaultTenantID.IsEmpty() {
			return string(m.defaultTenantID)
		}
		return string(domain.DefaultTenantID)
	}
	return ""
}

func (m *tenantAwareTokenMinter) Mint(ctx context.Context, req tokens.MintRequest) (tokens.MintResponse, error) {
	if strings.TrimSpace(req.TenantID) == "" {
		req.TenantID = m.resolveTenantForJob(ctx, req.Job)
	}
	return m.tokens.Mint(ctx, req)
}

func (m *tenantAwareTokenMinter) Revoke(ctx context.Context, req tokens.RevokeRequest) (tokens.RevokeResponse, error) {
	if strings.TrimSpace(req.TenantID) == "" {
		req.TenantID = m.resolveTenantForJob(ctx, req.Job)
	}
	return m.tokens.Revoke(ctx, req)
}

// ---------------------------------------------------------------------------
// Canonical Hatchet v1 REST adapters (backed by internal/orchestrator via apihttp)
// ---------------------------------------------------------------------------

func newHTTPHatchetTaskDispatcher(baseURL, tenant, token string) apihttp.TaskDispatcher {
	d, err := apihttp.NewHatchetTaskDispatcher(apihttp.HatchetClientConfig{
		BaseURL: baseURL,
		Tenant:  tenant,
		Token:   token,
	})
	if err != nil {
		return nil
	}
	return d
}

func newHTTPHatchetReader(baseURL, tenant, token string) apihttp.HatchetReader {
	r, err := apihttp.NewHatchetReader(apihttp.HatchetClientConfig{
		BaseURL: baseURL,
		Tenant:  tenant,
		Token:   token,
	})
	if err != nil {
		return nil
	}
	return r
}

// canonicalCIRehearsalHatchetAdapter implements cirehearsal's Hatchet interfaces
// by delegating transport to apihttp.OrchestratorBridge (orchestrator.HatchetClient).
type canonicalCIRehearsalHatchetAdapter struct {
	bridge       *apihttp.OrchestratorBridge
	runURLBase   string
	pollInterval time.Duration
}

func newCanonicalCIRehearsalHatchetAdapter(cfg Config) (*canonicalCIRehearsalHatchetAdapter, error) {
	bridge, err := apihttp.NewOrchestratorBridge(apihttp.HatchetClientConfig{
		BaseURL:   cfg.HatchetURL,
		Tenant:    cfg.HatchetTenant,
		Token:     cfg.HatchetToken,
		TokenFile: cfg.HatchetTokenFile,
	})
	if err != nil {
		return nil, err
	}
	return &canonicalCIRehearsalHatchetAdapter{
		bridge:       bridge,
		runURLBase:   strings.TrimRight(strings.TrimSpace(cfg.CIRehearsalRunURLBase), "/"),
		pollInterval: 5 * time.Second,
	}, nil
}

func (a *canonicalCIRehearsalHatchetAdapter) DispatchCIRehearsal(ctx context.Context, req cirehearsal.DispatchRequest) (cirehearsal.DispatchReceipt, error) {
	if len(req.DesiredWorkerLabels) == 0 {
		return cirehearsal.DispatchReceipt{}, fmt.Errorf("%w: desired_worker_labels is required", cirehearsal.ErrInvalidRequest)
	}
	baselineReq := firstNonEmpty(req.Baseline, cirehearsal.DefaultBaselineName)
	if req.BaselineCompatHash != "" {
		baselineReq = baselineReq + "=" + req.BaselineCompatHash
	}
	pack := firstNonEmpty(req.Pack, cirehearsal.DefaultPackName)
	input := map[string]any{
		"deploy_env":            req.DeployEnv,
		"workstream_id":         req.WorkstreamID,
		"repository":            req.Repository,
		"pr_number":             req.PRNumber,
		"head_sha":              req.HeadSHA,
		"base_ref":              req.BaseRef,
		"head_ref":              req.HeadRef,
		"check_run_id":          req.CheckRunID,
		"changed_files":         req.ChangedFiles,
		"target_env":            "vm",
		"pack":                  pack,
		"baseline":              req.Baseline,
		"baseline_compat_hash":  req.BaselineCompatHash,
		"target_os_layer_hash":  req.TargetOSLayerHash,
		"requested_by":          req.RequestedBy,
		"desired_worker_labels": req.DesiredWorkerLabels,
		"requires": map[string]any{
			"deploy_env":         req.DeployEnv,
			"workstream_id":      req.WorkstreamID,
			"nested":             true,
			"backend":            cirehearsal.DefaultBackendName,
			"required_packs":     []string{pack},
			"required_baselines": []string{baselineReq},
		},
	}
	meta := map[string]string{
		"deploy_env":   req.DeployEnv,
		"repository":   req.Repository,
		"head_sha":     req.HeadSHA,
		"check_run_id": strconv.FormatInt(req.CheckRunID, 10),
		"pr_number":    strconv.Itoa(req.PRNumber),
	}
	runID, raw, err := a.bridge.TriggerWorkflow(ctx, "", cirehearsal.WorkflowName, input, meta)
	if err != nil {
		return cirehearsal.DispatchReceipt{}, err
	}
	if runID == "" {
		return cirehearsal.DispatchReceipt{}, errors.New("cirehearsal: hatchet trigger response omitted workflow_run_id")
	}
	runURL := mapString(raw, "run_url")
	if runURL == "" && a.runURLBase != "" {
		runURL = a.runURLBase + "/workflow-runs/" + url.PathEscape(runID)
	}
	return cirehearsal.DispatchReceipt{WorkflowRunID: runID, RunURL: runURL, Accepted: true}, nil
}

func (a *canonicalCIRehearsalHatchetAdapter) ListWorkers(ctx context.Context) ([]cirehearsal.WorkerInfo, error) {
	rows, err := a.bridge.ListWorkersRaw(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]cirehearsal.WorkerInfo, 0, len(rows))
	for _, row := range rows {
		id := mapString(row, "id")
		if id == "" {
			if meta, ok := row["metadata"].(map[string]any); ok {
				id = mapString(meta, "id")
			}
		}
		w := cirehearsal.WorkerInfo{
			ID:        id,
			Name:      mapString(row, "name"),
			Status:    mapString(row, "status"),
			Labels:    make(map[string]string),
			IntLabels: make(map[string]int64),
		}
		if rawLabels, ok := row["labels"].([]any); ok {
			for _, rl := range rawLabels {
				lm, ok := rl.(map[string]any)
				if !ok {
					continue
				}
				k := mapString(lm, "key")
				if k == "" {
					continue
				}
				switch v := lm["value"].(type) {
				case string:
					w.Labels[k] = v
				case float64:
					w.IntLabels[k] = int64(v)
					w.Labels[k] = strconv.FormatInt(int64(v), 10)
				case nil:
				default:
					w.Labels[k] = fmt.Sprint(v)
				}
			}
		}
		out = append(out, w)
	}
	return out, nil
}

func (a *canonicalCIRehearsalHatchetAdapter) DispatchBaselineRefresh(ctx context.Context, req cirehearsal.BaselineRefreshRequest) (cirehearsal.DispatchReceipt, error) {
	if strings.TrimSpace(req.DeployEnv) == "" || strings.TrimSpace(req.TargetOSLayerHash) == "" {
		return cirehearsal.DispatchReceipt{}, fmt.Errorf("%w: deploy_env and target_os_layer_hash are required for baseline refresh", cirehearsal.ErrInvalidRequest)
	}
	baseline := firstNonEmpty(req.Baseline, cirehearsal.DefaultBaselineName)
	input := map[string]any{
		"deploy_env":           req.DeployEnv,
		"worker_id":            req.WorkerID,
		"target_os_layer_hash": req.TargetOSLayerHash,
		"baseline":             baseline,
		"mode":                 req.Mode,
		"force":                req.Force,
	}
	meta := map[string]string{
		"deploy_env":           req.DeployEnv,
		"worker_id":            req.WorkerID,
		"target_os_layer_hash": req.TargetOSLayerHash,
		"baseline":             baseline,
		"mode":                 req.Mode,
	}
	runID, raw, err := a.bridge.TriggerWorkflow(ctx, "", cirehearsal.RefreshWorkflowName, input, meta)
	if err != nil {
		return cirehearsal.DispatchReceipt{}, err
	}
	runURL := mapString(raw, "run_url")
	if runURL == "" && a.runURLBase != "" {
		runURL = a.runURLBase + "/workflow-runs/" + url.PathEscape(runID)
	}
	return cirehearsal.DispatchReceipt{WorkflowRunID: runID, RunURL: runURL, Accepted: true}, nil
}

func (a *canonicalCIRehearsalHatchetAdapter) WaitCIRehearsal(ctx context.Context, workflowRunID string) (cirehearsal.RehearsalOutcome, error) {
	return a.WaitCIRehearsalWithProgress(ctx, workflowRunID, nil)
}

func (a *canonicalCIRehearsalHatchetAdapter) WaitCIRehearsalWithProgress(
	ctx context.Context,
	workflowRunID string,
	onProgress func(cirehearsal.RehearsalProgress),
) (cirehearsal.RehearsalOutcome, error) {
	started := time.Now()
	ticker := time.NewTicker(a.pollInterval)
	defer ticker.Stop()
	for {
		raw, err := a.bridge.GetRunRaw(ctx, workflowRunID)
		if err != nil {
			return cirehearsal.RehearsalOutcome{}, err
		}
		runObj, _ := raw["run"].(map[string]any)
		status := strings.ToUpper(firstNonEmpty(mapString(runObj, "status"), mapString(raw, "status")))
		runURL := ""
		if a.runURLBase != "" {
			runURL = a.runURLBase + "/workflow-runs/" + url.PathEscape(workflowRunID)
		}
		var taskID, taskWorker, taskErr string
		outMap, _ := runObj["output"].(map[string]any)
		if tasks, ok := raw["tasks"].([]any); ok {
			for _, rt := range tasks {
				tm, ok := rt.(map[string]any)
				if !ok {
					continue
				}
				if taskID == "" {
					taskID = mapString(tm, "taskExternalId")
					if taskID == "" {
						if m, ok := tm["metadata"].(map[string]any); ok {
							taskID = mapString(m, "id")
						}
					}
				}
				if taskWorker == "" {
					taskWorker = mapString(tm, "workerId")
				}
				if taskErr == "" {
					taskErr = mapString(tm, "errorMessage")
				}
				if len(outMap) == 0 {
					if to, ok := tm["output"].(map[string]any); ok {
						outMap = to
					}
				}
			}
		}
		switch status {
		case "", "QUEUED", "RUNNING", "PENDING":
			if onProgress != nil {
				var logTail string
				if taskID != "" {
					logTail = a.bridge.GetTaskLogTail(ctx, taskID, 12*1024)
				}
				onProgress(cirehearsal.RehearsalProgress{
					Status:         firstNonEmpty(status, "RUNNING"),
					WorkerID:       taskWorker,
					TaskExternalID: taskID,
					Elapsed:        time.Since(started),
					LogTail:        logTail,
					RunURL:         runURL,
				})
			}
			select {
			case <-ctx.Done():
				return cirehearsal.RehearsalOutcome{}, ctx.Err()
			case <-ticker.C:
			}
			continue
		}
		outcome := cirehearsal.RehearsalOutcome{
			Conclusion:   cirehearsal.ConclusionFailure,
			Summary:      mapString(outMap, "summary"),
			DetailsText:  mapString(outMap, "details_text"),
			RunURL:       firstNonEmpty(mapString(outMap, "run_url"), runURL),
			WorkerID:     firstNonEmpty(mapString(outMap, "worker_id"), taskWorker),
			BaselineHash: mapString(outMap, "baseline_hash"),
			Error:        firstNonEmpty(mapString(outMap, "error"), mapString(runObj, "errorMessage"), taskErr),
		}
		if status == "COMPLETED" {
			conc := strings.ToLower(mapString(outMap, "conclusion"))
			if (conc == "" || conc == cirehearsal.ConclusionSuccess) && outcome.Error == "" {
				outcome.Conclusion = cirehearsal.ConclusionSuccess
				if outcome.Summary == "" {
					outcome.Summary = "warm-vm rehearsal succeeded"
				}
			} else if outcome.Summary == "" {
				outcome.Summary = "warm-vm rehearsal failed"
			}
		} else if outcome.Summary == "" {
			outcome.Summary = fmt.Sprintf("Hatchet ci-rehearsal ended with status %s; failing closed.", status)
		}
		return outcome, nil
	}
}

// ---------------------------------------------------------------------------
// HITL OnGateResolved workstream resume & WorkstreamFlow stage advancement
// ---------------------------------------------------------------------------

func newOnGateResolvedHandler(
	st *store.Store,
	multiTenant bool,
	defaultTenantID domain.TenantID,
	log *slog.Logger,
) func(ctx context.Context, res store.GateResolution) {
	return func(ctx context.Context, res store.GateResolution) {
		if st == nil || res.Decision != domain.DecisionApprove {
			return
		}
		var tenantID domain.TenantID
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tenantID = p.TenantID.Normalized()
		} else if !multiTenant {
			tenantID = defaultTenantID.Normalized()
			if tenantID.IsEmpty() {
				tenantID = domain.DefaultTenantID
			}
		}
		if tenantID.IsEmpty() {
			return
		}
		now := time.Now().UTC()

		// 1. If a deferred HITLApproval was settled as approved, create/resume
		//    the deferred child workstream and record an execution attempt.
		if res.HITLSettled && res.GateID != "" {
			if err := st.WithTx(ctx, tenantID, func(repos store.Repos) error {
				hitl, err := repos.Approvals.GetHITLApproval(ctx, res.GateID)
				if err != nil {
					return err
				}
				childWSID := "ws-resumed-" + hitl.ID
				kind := firstNonEmpty(hitl.RequestedWorkClass, "engineering")
				meta := map[string]any{
					"resumed_from_hitl_id": hitl.ID,
					"workclass_id":         hitl.RequestedWorkClass,
					"caller_workclass":     hitl.CallerWorkClass,
					"title":                hitl.Title,
					"target_paths":         hitl.TargetPaths,
					"approved_by":          res.Approval.Principal,
					"approval_audit_id":    res.ApprovalAuditID,
					"gate_audit_id":        res.GateAuditID,
				}
				_, err = repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
					ID:                 childWSID,
					Kind:               kind,
					Status:             domain.WorkstreamStatusQueued,
					Repository:         hitl.Repository,
					ParentWorkstreamID: hitl.ParentWorkstreamID,
					CurrentStage:       "execute",
					Metadata:           meta,
				})
				if err != nil {
					return err
				}
				_, err = repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
					WorkstreamID:  childWSID,
					AttemptNumber: 1,
					WorkClass:     hitl.RequestedWorkClass,
					Status:        domain.ExecutionAttemptQueued,
					StartedAt:     now,
					Metadata: map[string]any{
						"resumed_from_hitl_id": hitl.ID,
						"approved_by":          res.Approval.Principal,
					},
				})
				return err
			}); err != nil && log != nil {
				log.Warn("failed to resume HITL-approved workstream",
					slog.String("tenant_id", string(tenantID)),
					slog.String("gate_id", res.GateID),
					slog.String("error", err.Error()),
				)
			}
		}

		// 2. If the gate is attached to a workstream executing a WorkstreamFlow,
		//    advance current_stage to the next step (or mark completed).
		wsID := strings.TrimSpace(res.Item.WorkstreamID)
		if wsID == "" {
			return
		}
		if err := st.WithTx(ctx, tenantID, func(repos store.Repos) error {
			ws, err := repos.Execution.GetWorkstream(ctx, wsID)
			if err != nil {
				if domain.IsCode(err, domain.ErrCodeNotFound) {
					return nil
				}
				return err
			}
			if strings.TrimSpace(ws.FlowID) == "" {
				return nil
			}
			flow, err := repos.Catalog.GetFlow(ctx, ws.FlowID)
			if err != nil {
				if domain.IsCode(err, domain.ErrCodeNotFound) {
					return nil
				}
				return err
			}
			nextStage := ""
			nextStatus := domain.WorkstreamStatusRunning
			nextWC := flow.WorkClass
			if len(flow.Steps) > 0 {
				curIdx := -1
				for i, step := range flow.Steps {
					if step.ID == ws.CurrentStage || step.Name == ws.CurrentStage {
						curIdx = i
						break
					}
				}
				if curIdx+1 < len(flow.Steps) {
					step := flow.Steps[curIdx+1]
					nextStage = step.ID
					if step.WorkClass != "" {
						nextWC = step.WorkClass
					}
				} else {
					nextStage = ws.CurrentStage
					nextStatus = domain.WorkstreamStatusCompleted
				}
			}
			ws.CurrentStage = nextStage
			ws.Status = nextStatus
			if ws.Metadata == nil {
				ws.Metadata = map[string]any{}
			}
			ws.Metadata["last_gate_approved_id"] = res.GateID
			ws.Metadata["last_gate_approved_by"] = res.Approval.Principal
			if nextStatus == domain.WorkstreamStatusCompleted {
				ws.CompletedAt = &now
			}
			if _, err := repos.Execution.UpsertWorkstream(ctx, ws); err != nil {
				return err
			}
			if nextStatus == domain.WorkstreamStatusRunning {
				existing, _ := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: ws.ID})
				_, err = repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
					WorkstreamID:  ws.ID,
					StoryID:       ws.StoryID,
					AttemptNumber: len(existing) + 1,
					WorkClass:     nextWC,
					Status:        domain.ExecutionAttemptQueued,
					StartedAt:     now,
					Metadata: map[string]any{
						"flow_id":       ws.FlowID,
						"current_stage": nextStage,
						"gate_id":       res.GateID,
					},
				})
				return err
			}
			return nil
		}); err != nil && log != nil {
			log.Warn("failed to advance workstream flow after gate approval",
				slog.String("tenant_id", string(tenantID)),
				slog.String("workstream_id", wsID),
				slog.String("error", err.Error()),
			)
		}
	}
}

func mapString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	default:
		return ""
	}
}

// ---------------------------------------------------------------------------
// Production apihttp.WorkstreamRelay forwarding SSE/commands to acp-broker
// ---------------------------------------------------------------------------

type httpWorkstreamRelay struct {
	store           *store.Store
	multiTenant     bool
	defaultTenantID domain.TenantID
	client          *http.Client
}

func newHTTPWorkstreamRelay(st *store.Store, multiTenant bool, defaultTenantID domain.TenantID) *httpWorkstreamRelay {
	return &httpWorkstreamRelay{
		store:           st,
		multiTenant:     multiTenant,
		defaultTenantID: defaultTenantID.Normalized(),
		client:          &http.Client{Timeout: 30 * time.Second},
	}
}

func (r *httpWorkstreamRelay) resolveTenantID(ctx context.Context) (domain.TenantID, bool) {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if tid.Validate() == nil {
			return tid, true
		}
	}
	if r != nil && !r.multiTenant {
		tid := r.defaultTenantID.Normalized()
		if tid.IsEmpty() {
			tid = domain.DefaultTenantID
		}
		if tid.Validate() == nil {
			return tid, true
		}
	}
	return "", false
}

func (r *httpWorkstreamRelay) resolveBrokerURL(ctx context.Context, ws domain.Workstream) string {
	for _, key := range []string{"broker_url", "acp_broker_url", "http_url"} {
		if u := strings.TrimSpace(mapString(ws.Metadata, key)); u != "" {
			return u
		}
	}
	if r != nil && r.store != nil {
		tenantID, ok := r.resolveTenantID(ctx)
		if !ok {
			return ""
		}
		for _, sid := range []string{mapString(ws.Metadata, "session_id"), ws.ID} {
			if sid == "" {
				continue
			}
			var sess domain.Session
			if err := r.store.Read(ctx, tenantID, func(repos store.Repos) error {
				var getErr error
				sess, getErr = repos.Sessions.GetSession(ctx, sid)
				return getErr
			}); err == nil {
				if u := strings.TrimSpace(sess.BrokerURL); u != "" {
					return u
				}
			}
		}
	}
	return ""
}

func validateBrokerHTTPURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return "", fmt.Errorf("invalid acp-broker url %q", raw)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func (r *httpWorkstreamRelay) StreamEvents(
	ctx context.Context,
	ws domain.Workstream,
	lastEventID string,
	emit func(apihttp.TaskEvent) error,
) error {
	rawURL := r.resolveBrokerURL(ctx, ws)
	if rawURL == "" {
		return errors.New("no active acp-broker url for workstream")
	}
	base, err := validateBrokerHTTPURL(rawURL)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/events", nil) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if strings.TrimSpace(lastEventID) != "" {
		req.Header.Set("Last-Event-ID", strings.TrimSpace(lastEventID))
	}
	streamClient := &http.Client{}
	resp, err := streamClient.Do(req) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("acp-broker /events returned HTTP %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var evType, evID string
	var dataLines []string
	flush := func() error {
		if len(dataLines) == 0 {
			evType = ""
			evID = ""
			return nil
		}
		rawData := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		payload := map[string]any{}
		if err := json.Unmarshal([]byte(rawData), &payload); err != nil {
			payload = map[string]any{"raw": rawData}
		}
		var seq int64
		if evID != "" {
			if n, err := strconv.ParseInt(evID, 10, 64); err == nil {
				seq = n
			}
		}
		ev := apihttp.TaskEvent{
			ID:    evID,
			Seq:   seq,
			Event: firstNonEmpty(evType, "message"),
			Data:  payload,
		}
		evType = ""
		evID = ""
		return emit(ev)
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			evType = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "id:"); ok {
			evID = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(after))
		}
	}
	if err := flush(); err != nil {
		return err
	}
	return scanner.Err()
}

func (r *httpWorkstreamRelay) SendCommand(
	ctx context.Context,
	ws domain.Workstream,
	cmd map[string]any,
	caller domain.Principal,
) (int, map[string]any, error) {
	rawURL := r.resolveBrokerURL(ctx, ws)
	if rawURL == "" {
		return http.StatusConflict, map[string]any{
			"error": map[string]any{
				"code":    "broker_unavailable",
				"message": "workstream does not have an active acp-broker endpoint",
			},
		}, nil
	}
	base, err := validateBrokerHTTPURL(rawURL)
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	encoded, err := json.Marshal(cmd)
	if err != nil {
		return http.StatusBadRequest, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/commands", bytes.NewReader(encoded)) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if key := strings.TrimSpace(caller.Key()); key != "" {
		req.Header.Set("X-AO-Principal", key)
	}
	resp, err := r.client.Do(req) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	body := map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &body); err != nil {
			body = map[string]any{"raw": strings.TrimSpace(string(raw))}
		}
	}
	return resp.StatusCode, body, nil
}

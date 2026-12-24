package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
	gate *egress.Gate
}

func (c *inProcessEgressClient) Usage(_ context.Context, job, workstreamID string) (map[string]any, error) {
	if c == nil || c.gate == nil {
		return nil, &apihttp.UpstreamClientError{Status: http.StatusServiceUnavailable, Code: "egress_unavailable", Message: "egress gate is not active"}
	}
	snap := c.gate.UsageSnapshot(job, workstreamID)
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

func (c *inProcessEgressClient) BudgetOverride(_ context.Context, req apihttp.BudgetOverrideRequest) (map[string]any, error) {
	if c == nil || c.gate == nil {
		return nil, &apihttp.UpstreamClientError{Status: http.StatusServiceUnavailable, Code: "egress_unavailable", Message: "egress gate is not active"}
	}
	usage, rec, err := c.gate.ApplyBudgetOverride(egress.BudgetOverrideRequest{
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
	gate *egress.Gate
}

func (p *inProcessBudgetProvider) WorkstreamBudget(_ context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	if p == nil || p.gate == nil {
		return workstream.BudgetSnapshot{WorkstreamID: workstreamID}, nil
	}
	return budgetSnapshotFromEgress(p.gate.UsageSnapshot(job, workstreamID), workstreamID, job), nil
}

// httpBudgetProvider queries `--role=egress` GET /v1/usage over HTTP when
// running in split `--role=control` mode.
type httpBudgetProvider struct {
	baseURL string
	token   string
	client  *http.Client
}

func (p *httpBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	if p == nil || strings.TrimSpace(p.baseURL) == "" {
		return workstream.BudgetSnapshot{WorkstreamID: workstreamID}, nil
	}
	u, err := url.Parse(strings.TrimRight(p.baseURL, "/") + egress.UsagePath)
	if err != nil {
		return workstream.BudgetSnapshot{}, err
	}
	q := u.Query()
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
	return budgetSnapshotFromEgress(snap, workstreamID, job), nil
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
	code, raw, err := c.doJSON(ctx, http.MethodGet, acpgateway.PathACPStatus, nil, nil)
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
	path := acpgateway.PathAuthProvidersPrefix + url.PathEscape(req.Provider) + "/connect"
	code, raw, err := c.doJSON(ctx, http.MethodPost, path, nil, req)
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
	path := acpgateway.PathAuthProvidersPrefix + url.PathEscape(req.Provider) + "/revoke"
	code, raw, err := c.doJSON(ctx, http.MethodPost, path, nil, req)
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

func (a *storeStoryLedgerAdapter) GetStory(ctx context.Context, storyID string) (dispatcher.StoryRecord, bool, error) {
	readInTenant := func(tid domain.TenantID) (dispatcher.StoryRecord, bool, error) {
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

	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return readInTenant(p.TenantID.Normalized())
	}
	if tid, ok := a.lookupStoryTenant(storyID); ok && !tid.IsEmpty() {
		rec, found, err := readInTenant(tid)
		if err != nil || found {
			return rec, found, err
		}
	}
	tenants, err := a.tenantsToScan(ctx)
	if err != nil {
		return dispatcher.StoryRecord{}, false, err
	}
	for _, tid := range tenants {
		rec, found, err := readInTenant(tid)
		if err != nil || found {
			return rec, found, err
		}
	}
	return dispatcher.StoryRecord{}, false, nil
}

func (a *storeStoryLedgerAdapter) MarkDispatched(ctx context.Context, storyID, _ string, _ int) error {
	tid, err := a.resolveStoryTenant(ctx, storyID)
	if err != nil {
		return err
	}
	return a.store.WithTx(ctx, tid, func(repos store.Repos) error {
		_, updErr := repos.Work.UpdateStoryStatus(ctx, storyID, domain.StoryStatusRunning)
		return updErr
	})
}

func (a *storeStoryLedgerAdapter) RecordDispatchFailure(ctx context.Context, storyID, reason string) error {
	tid, err := a.resolveStoryTenant(ctx, storyID)
	if err != nil {
		return err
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
// Hatchet v1 REST TaskDispatcher adapter (wires RemoteTaskService & /mcp/remote)
// ---------------------------------------------------------------------------

type httpHatchetTaskDispatcher struct {
	baseURL string
	tenant  string
	token   string
	client  *http.Client
}

func newHTTPHatchetTaskDispatcher(baseURL, tenant, token string) apihttp.TaskDispatcher {
	u := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if u == "" || strings.TrimSpace(tenant) == "" {
		return nil
	}
	return &httpHatchetTaskDispatcher{
		baseURL: u,
		tenant:  strings.TrimSpace(tenant),
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 15 * time.Second},
	}
}

func (d *httpHatchetTaskDispatcher) doHatchetJSON(ctx context.Context, method, path string, body any, trace apihttp.TraceContext) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, d.baseURL+path, rdr) // #nosec G704 -- operator-configured Hatchet control-plane URL
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if d.token != "" {
		req.Header.Set("Authorization", "Bearer "+d.token)
	}
	if tp := trace.Traceparent(); tp != "" {
		req.Header.Set("traceparent", tp)
	}
	if trace.RequestID != "" {
		req.Header.Set("X-Request-ID", trace.RequestID)
	}
	resp, err := d.client.Do(req) // #nosec G704 -- operator-configured Hatchet control-plane URL
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

func resolveTaskWorkflowName(req apihttp.TaskDispatchRequest) string {
	wf := strings.TrimSpace(req.WorkflowName)
	useSmolvm := req.Nested || req.RequiresKVM || strings.EqualFold(strings.TrimSpace(req.Routing.Backend), "smolvm")
	backendSuffix := "gvisor"
	if useSmolvm {
		backendSuffix = "smolvm"
	}
	switch strings.ToLower(wf) {
	case "", "deliverable:execute", "engineering", "research", "planning", "ops":
		return "engineering-" + backendSuffix
	default:
		return wf
	}
}

func buildRemoteTaskHatchetInput(req apihttp.TaskDispatchRequest) map[string]any {
	input := map[string]any{}
	maps.Copy(input, req.Input)
	backend := strings.TrimSpace(req.Routing.Backend)
	if backend == "" {
		if req.Nested || req.RequiresKVM {
			backend = "smolvm"
		} else {
			backend = "gvisor"
		}
	}
	input["task_id"] = req.TaskID
	input["story_id"] = req.TaskID
	input["workstream_id"] = req.WorkstreamID
	input["work_class_id"] = req.WorkClassID
	input["deploy_env"] = req.DeployEnv
	input["nested"] = req.Nested
	input["requires_kvm"] = req.RequiresKVM
	input["backend"] = backend
	if len(req.DesiredWorkerLabels) > 0 {
		input["desired_worker_labels"] = req.DesiredWorkerLabels
	}
	if _, hasNestedSpec := input["input"]; !hasNestedSpec {
		baseBranch := strings.TrimSpace(req.Branch)
		if baseBranch == "" {
			baseBranch = "main"
		}
		desc := firstNonEmpty(req.Prompt, req.Description, req.Title)
		input["input"] = map[string]any{
			"story_id":            req.TaskID,
			"repository":          req.Repository,
			"base_branch":         baseBranch,
			"branch":              "ao/" + req.TaskID,
			"title":               req.Title,
			"description":         desc,
			"acceptance_criteria": desc,
			"prompt":              req.Prompt,
			"project":             req.Project,
			"plan_key":            req.PlanKey,
			"target_paths":        req.TargetPaths,
			"workclass":           req.WorkClassID,
			"work_class_id":       req.WorkClassID,
		}
	}
	return input
}

func (d *httpHatchetTaskDispatcher) DispatchTask(ctx context.Context, req apihttp.TaskDispatchRequest) (apihttp.TaskDispatchReceipt, error) {
	workflowName := resolveTaskWorkflowName(req)
	payload := map[string]any{
		"workflowName": workflowName,
		"input":        buildRemoteTaskHatchetInput(req),
		"additionalMetadata": map[string]any{
			"task_id":       req.TaskID,
			"workstream_id": req.WorkstreamID,
			"workclass":     req.WorkClassID,
			"deploy_env":    req.DeployEnv,
		},
	}
	if len(req.DesiredWorkerLabels) > 0 {
		payload["desiredWorkerLabels"] = req.DesiredWorkerLabels
	}
	path := fmt.Sprintf("/api/v1/stable/tenants/%s/workflow-runs/trigger", url.PathEscape(d.tenant))
	code, raw, err := d.doHatchetJSON(ctx, http.MethodPost, path, payload, req.Trace)
	if err != nil {
		return apihttp.TaskDispatchReceipt{}, err
	}
	if (code == http.StatusNotFound || code >= http.StatusInternalServerError) && workflowName == "engineering-smolvm" {
		payload["workflowName"] = "engineering"
		code, raw, err = d.doHatchetJSON(ctx, http.MethodPost, path, payload, req.Trace)
		if err != nil {
			return apihttp.TaskDispatchReceipt{}, err
		}
	}
	if code < 200 || code >= 300 {
		return apihttp.TaskDispatchReceipt{}, fmt.Errorf("hatchet trigger returned %d: %s", code, strings.TrimSpace(string(raw)))
	}
	var parsed struct {
		Run struct {
			Metadata struct {
				ID string `json:"id"`
			} `json:"metadata"`
			Status   string `json:"status"`
			WorkerID string `json:"workerId"`
		} `json:"run"`
		WorkflowRunID string `json:"workflowRunId"`
		Metadata      struct {
			ID string `json:"id"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(raw, &parsed)
	runID := firstNonEmpty(parsed.Run.Metadata.ID, parsed.WorkflowRunID, parsed.Metadata.ID)
	if runID == "" {
		runID = req.TaskID
	}
	return apihttp.TaskDispatchReceipt{
		WorkflowRunID:   runID,
		HatchetStatus:   firstNonEmpty(parsed.Run.Status, "QUEUED"),
		Status:          domain.WorkstreamStatusQueued,
		DispatchBackend: "hatchet",
		WorkerHost:      parsed.Run.WorkerID,
	}, nil
}

func (d *httpHatchetTaskDispatcher) GetTaskStatus(ctx context.Context, _, workflowRunID string, trace apihttp.TraceContext) (apihttp.TaskLiveStatus, error) {
	if strings.TrimSpace(workflowRunID) == "" {
		return apihttp.TaskLiveStatus{}, nil
	}
	path := fmt.Sprintf("/api/v1/stable/workflow-runs/%s", url.PathEscape(workflowRunID))
	code, raw, err := d.doHatchetJSON(ctx, http.MethodGet, path, nil, trace)
	if err != nil {
		return apihttp.TaskLiveStatus{}, err
	}
	if code == http.StatusNotFound {
		return apihttp.TaskLiveStatus{}, nil
	}
	if code < 200 || code >= 300 {
		return apihttp.TaskLiveStatus{}, fmt.Errorf("hatchet status returned %d: %s", code, strings.TrimSpace(string(raw)))
	}
	var parsed struct {
		Run struct {
			Status       string `json:"status"`
			WorkerID     string `json:"workerId"`
			Output       any    `json:"output"`
			ErrorMessage string `json:"errorMessage"`
		} `json:"run"`
		Tasks []struct {
			Status       string `json:"status"`
			ErrorMessage string `json:"errorMessage"`
			WorkerID     string `json:"workerId"`
		} `json:"tasks"`
	}
	_ = json.Unmarshal(raw, &parsed)
	errMsg := strings.TrimSpace(parsed.Run.ErrorMessage)
	workerHost := strings.TrimSpace(parsed.Run.WorkerID)
	for _, task := range parsed.Tasks {
		if workerHost == "" && strings.TrimSpace(task.WorkerID) != "" {
			workerHost = strings.TrimSpace(task.WorkerID)
		}
		if errMsg == "" && strings.TrimSpace(task.ErrorMessage) != "" {
			errMsg = strings.TrimSpace(task.ErrorMessage)
		}
	}
	return apihttp.TaskLiveStatus{
		Status:        mapHatchetRunToWorkstreamStatus(parsed.Run.Status),
		HatchetStatus: parsed.Run.Status,
		WorkerHost:    workerHost,
		Output:        parsed.Run.Output,
		Error:         errMsg,
	}, nil
}

func mapHatchetRunToWorkstreamStatus(hatchetStatus string) domain.WorkstreamStatus {
	switch strings.ToUpper(strings.TrimSpace(hatchetStatus)) {
	case "QUEUED", "PENDING":
		return domain.WorkstreamStatusQueued
	case "RUNNING":
		return domain.WorkstreamStatusRunning
	case "COMPLETED", "SUCCEEDED":
		return domain.WorkstreamStatusCompleted
	case "FAILED":
		return domain.WorkstreamStatusFailed
	case "CANCELLED", "CANCELED":
		return domain.WorkstreamStatusCancelled
	default:
		return ""
	}
}

func (d *httpHatchetTaskDispatcher) CancelTask(ctx context.Context, _, workflowRunID, _ string, trace apihttp.TraceContext) error {
	if strings.TrimSpace(workflowRunID) == "" {
		return nil
	}
	path := fmt.Sprintf("/api/v1/stable/tenants/%s/tasks/cancel", url.PathEscape(d.tenant))
	code, raw, err := d.doHatchetJSON(ctx, http.MethodPost, path, map[string]any{"externalIds": []string{workflowRunID}}, trace)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		return nil
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("hatchet cancel returned %d: %s", code, strings.TrimSpace(string(raw)))
	}
	return nil
}

// ---------------------------------------------------------------------------
// Production apihttp.HatchetReader over Hatchet v1 REST API
// ---------------------------------------------------------------------------

type httpHatchetReader struct {
	baseURL string
	tenant  string
	token   string
	client  *http.Client
}

func newHTTPHatchetReader(baseURL, tenant, token string) *httpHatchetReader {
	return &httpHatchetReader{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		tenant:  strings.TrimSpace(tenant),
		token:   strings.TrimSpace(token),
		client:  &http.Client{Timeout: 10 * time.Second},
	}
}

func (h *httpHatchetReader) doGetJSON(ctx context.Context, fullURL string) (any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil) // #nosec G704 -- operator-configured Hatchet API URL
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := h.client.Do(req) // #nosec G704 -- operator-configured Hatchet API URL
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("hatchet returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out any
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (h *httpHatchetReader) ListWorkers(ctx context.Context) ([]apihttp.HatchetWorker, error) {
	if h == nil || h.baseURL == "" || h.tenant == "" {
		return nil, nil
	}
	endpoint := fmt.Sprintf("%s/api/v1/tenants/%s/worker", h.baseURL, url.PathEscape(h.tenant))
	data, err := h.doGetJSON(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	var rawRows []any
	if m, ok := data.(map[string]any); ok {
		if rows, ok := m["rows"].([]any); ok {
			rawRows = rows
		}
	} else if rows, ok := data.([]any); ok {
		rawRows = rows
	}

	out := make([]apihttp.HatchetWorker, 0, len(rawRows))
	for _, item := range rawRows {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		status := strings.ToUpper(strings.TrimSpace(mapString(m, "status")))
		if status == "INACTIVE" {
			continue
		}
		id := mapString(m, "id")
		if id == "" {
			if meta, ok := m["metadata"].(map[string]any); ok {
				id = mapString(meta, "id")
			}
		}
		name := firstNonEmpty(mapString(m, "name"), id)
		maxRuns := mapInt(m, "maxRuns")
		availRuns := mapInt(m, "availableRuns")
		active := max(0, maxRuns-availRuns)
		if sc, ok := m["slotConfig"].(map[string]any); ok {
			if def, ok := sc["default"].(map[string]any); ok {
				if lim := mapInt(def, "limit"); lim > 0 {
					maxRuns = lim
				}
				if av := mapInt(def, "available"); av >= 0 && maxRuns >= av {
					active = maxRuns - av
				}
			}
		}
		var labels []string
		if rawLabels, ok := m["labels"].([]any); ok {
			for _, rl := range rawLabels {
				lm, ok := rl.(map[string]any)
				if !ok {
					continue
				}
				k := strings.TrimSpace(mapString(lm, "key"))
				v := strings.TrimSpace(mapString(lm, "value"))
				if k != "" {
					if v != "" {
						labels = append(labels, k+"="+v)
					} else {
						labels = append(labels, k)
					}
				}
			}
		}
		var lastSeen *float64
		if ts := parseRFC3339Epoch(mapString(m, "lastHeartbeatAt")); ts != nil {
			lastSeen = ts
		}
		out = append(out, apihttp.HatchetWorker{
			ID:       id,
			Name:     name,
			Status:   firstNonEmpty(status, "ACTIVE"),
			Slots:    maxRuns,
			Active:   active,
			Labels:   labels,
			LastSeen: lastSeen,
		})
	}
	return out, nil
}

func (h *httpHatchetReader) ListRuns(ctx context.Context, limit int) ([]apihttp.HatchetRun, error) {
	if h == nil || h.baseURL == "" || h.tenant == "" {
		return nil, nil
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	u, err := url.Parse(fmt.Sprintf("%s/api/v1/stable/tenants/%s/workflow-runs", h.baseURL, url.PathEscape(h.tenant)))
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("limit", strconv.Itoa(limit))
	q.Set("since", time.Now().UTC().Add(-24*time.Hour).Format(time.RFC3339))
	q.Set("only_tasks", "false")
	u.RawQuery = q.Encode()

	data, err := h.doGetJSON(ctx, u.String())
	if err != nil {
		return nil, err
	}
	var rawRuns []any
	if m, ok := data.(map[string]any); ok {
		if rows, ok := m["rows"].([]any); ok {
			rawRuns = rows
		} else if rows, ok := m["runs"].([]any); ok {
			rawRuns = rows
		}
	} else if rows, ok := data.([]any); ok {
		rawRuns = rows
	}

	out := make([]apihttp.HatchetRun, 0, len(rawRuns))
	for _, item := range rawRuns {
		if len(out) >= limit {
			break
		}
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id := mapString(m, "id")
		if id == "" {
			if meta, ok := m["metadata"].(map[string]any); ok {
				id = mapString(meta, "id")
			}
		}
		wfName := firstNonEmpty(mapString(m, "workflowName"), mapString(m, "displayName"))
		wfID := mapString(m, "workflowId")
		status := strings.ToUpper(strings.TrimSpace(mapString(m, "status")))
		planKey := mapString(m, "planKey")
		if meta, ok := m["additionalMetadata"].(map[string]any); ok {
			if planKey == "" {
				planKey = firstNonEmpty(mapString(meta, "plan_key"), mapString(meta, "story_id"))
			}
		}
		out = append(out, apihttp.HatchetRun{
			ID:           id,
			WorkflowID:   wfID,
			WorkflowName: wfName,
			Status:       status,
			PlanKey:      planKey,
			WorkerID:     mapString(m, "workerId"),
			WorkerName:   mapString(m, "workerName"),
			StartedAt:    parseRFC3339Epoch(firstNonEmpty(mapString(m, "startedAt"), mapString(m, "createdAt"))),
			FinishedAt:   parseRFC3339Epoch(mapString(m, "finishedAt")),
			Error:        mapString(m, "errorMessage"),
		})
	}
	return out, nil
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

func mapInt(m map[string]any, key string) int {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch t := v.(type) {
	case float64:
		return int(t)
	case int:
		return t
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(t))
		return n
	default:
		return 0
	}
}

func parseRFC3339Epoch(raw string) *float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, raw); err == nil {
			sec := float64(t.UnixNano()) / 1e9
			return &sec
		}
	}
	return nil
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

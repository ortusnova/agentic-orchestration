package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/dispatcher"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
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
// Durable Postgres/SQLite HITL approval adapter replacing InMemoryApprovalStore
// ---------------------------------------------------------------------------

type storeApprovalAdapter struct {
	store *store.Store
}

func (a *storeApprovalAdapter) Create(ctx context.Context, item workstream.PendingApproval) (workstream.PendingApproval, error) {
	if a == nil || a.store == nil {
		return workstream.PendingApproval{}, errors.New("hitl approval store unavailable")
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
	created, err := a.store.CreateHITLApproval(ctx, domain.HITLApproval{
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
	if err != nil {
		return workstream.PendingApproval{}, err
	}
	item.ID = created.ID
	item.Status = workstream.PendingApprovalStatus(created.Status)
	item.CreatedAt = created.CreatedAt
	return item, nil
}

func (a *storeApprovalAdapter) List() []workstream.PendingApproval {
	if a == nil || a.store == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := a.store.ListHITLApprovals(ctx, store.HITLApprovalFilter{})
	if err != nil {
		return nil
	}
	out := make([]workstream.PendingApproval, 0, len(rows))
	for _, r := range rows {
		out = append(out, hitlToWorkstreamApproval(r))
	}
	return out
}

func (a *storeApprovalAdapter) Get(id string) (workstream.PendingApproval, bool) {
	if a == nil || a.store == nil {
		return workstream.PendingApproval{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	row, err := a.store.GetHITLApproval(ctx, id)
	if err != nil {
		return workstream.PendingApproval{}, false
	}
	return hitlToWorkstreamApproval(row), true
}

func hitlToWorkstreamApproval(r domain.HITLApproval) workstream.PendingApproval {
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
	store *store.Store
}

func (a *storeStoryLedgerAdapter) ListDispatchable(ctx context.Context) ([]dispatcher.StoryRecord, error) {
	stories, err := a.store.ListStories(ctx, store.StoryFilter{Status: domain.StoryStatusApproved})
	if err != nil {
		return nil, err
	}
	out := make([]dispatcher.StoryRecord, 0, len(stories))
	for _, st := range stories {
		if st.NeedsReapproval {
			continue
		}
		out = append(out, domainStoryToDispatcherRecord(ctx, a.store, st))
	}
	return out, nil
}

func (a *storeStoryLedgerAdapter) GetStory(ctx context.Context, storyID string) (dispatcher.StoryRecord, bool, error) {
	st, err := a.store.GetStory(ctx, storyID)
	if err != nil {
		var de *domain.Error
		if errors.As(err, &de) && de.Code == domain.ErrCodeNotFound {
			return dispatcher.StoryRecord{}, false, nil
		}
		return dispatcher.StoryRecord{}, false, err
	}
	return domainStoryToDispatcherRecord(ctx, a.store, st), true, nil
}

func (a *storeStoryLedgerAdapter) MarkDispatched(ctx context.Context, storyID, _ string, _ int) error {
	_, err := a.store.UpdateStoryStatus(ctx, storyID, domain.StoryStatusRunning)
	return err
}

func (a *storeStoryLedgerAdapter) RecordDispatchFailure(ctx context.Context, storyID, reason string) error {
	_, _, err := a.store.CreateAttentionItem(ctx, domain.AttentionItem{
		Kind:     domain.AttentionKindEscalation,
		Category: domain.AttentionCategoryRuntime,
		Source:   "story-dispatcher",
		Severity: domain.SeverityMedium,
		Title:    "Story dispatch refused: " + storyID,
		Summary:  reason,
		DedupKey: "dispatch-failure:" + storyID,
	})
	return err
}

func domainStoryToDispatcherRecord(ctx context.Context, st *store.Store, s domain.Story) dispatcher.StoryRecord {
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
	}
	if s.Status == domain.StoryStatusApproved && !s.NeedsReapproval {
		audits, err := st.ListApprovalAudit(ctx, store.ApprovalAuditFilter{
			StoryID: s.ID,
			Limit:   1,
		})
		if err == nil && len(audits) > 0 && audits[0].Decision == domain.DecisionApprove {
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
	}
	return rec
}

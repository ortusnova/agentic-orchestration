package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

// ---------------------------------------------------------------------------
// In-process egress & budget adapters (used in --role=all; zero loopback hops)
// ---------------------------------------------------------------------------

type inProcessEgressClient struct {
	gate *egress.Gate
}

func resolveEgressTenant(ctx context.Context, explicit string) (string, error) {
	if tid := strings.TrimSpace(explicit); tid != "" {
		return tid, nil
	}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		return string(p.TenantID.Normalized()), nil
	}
	if tid := strings.TrimSpace(workstream.TenantIDFromContext(ctx)); tid != "" {
		return tid, nil
	}
	return "", &apihttp.UpstreamClientError{Status: http.StatusForbidden, Code: "tenant_required", Message: "verified tenant context is required"}
}

func (c *inProcessEgressClient) Usage(ctx context.Context, job, workstreamID string) (map[string]any, error) {
	if c == nil || c.gate == nil {
		return nil, &apihttp.UpstreamClientError{Status: http.StatusServiceUnavailable, Code: "egress_unavailable", Message: "egress gate is not active"}
	}
	tenantID, err := resolveEgressTenant(ctx, "")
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
	tenantID, err := resolveEgressTenant(ctx, req.TenantID)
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
	gate  *egress.Gate
	store *store.Store
}

func (p *inProcessBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	tenantID, err := resolveEgressTenant(ctx, "")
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
	baseURL string
	token   string
	store   *store.Store
	client  *http.Client
}

func (p *httpBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	tenantID, err := resolveEgressTenant(ctx, "")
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

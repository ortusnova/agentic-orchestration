package apihttp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/forge"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/orchestrator"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

// HatchetClientConfig configures canonical Hatchet v1 REST adapters exposed
// through apihttp so cmd/ao-control wires TaskDispatcher, HatchetReader,
// romcp, and ci-rehearsal onto a single orchestrator.HatchetClient transport.
type HatchetClientConfig struct {
	BaseURL    string
	Tenant     string
	Token      string
	TokenFile  string
	HTTPClient *http.Client
	Timeout    time.Duration
}

func newCanonicalHatchetClient(cfg HatchetClientConfig) (*orchestrator.HatchetClient, error) {
	return orchestrator.NewHatchetClient(orchestrator.HatchetConfig{
		BaseURL:    cfg.BaseURL,
		Tenant:     cfg.Tenant,
		Token:      cfg.Token,
		TokenFile:  cfg.TokenFile,
		HTTPClient: cfg.HTTPClient,
		Timeout:    cfg.Timeout,
	})
}

// NewHatchetReader returns a HatchetReader backed by the canonical
// orchestrator.HatchetClient adapter.
func NewHatchetReader(cfg HatchetClientConfig) (HatchetReader, error) {
	cl, err := newCanonicalHatchetClient(cfg)
	if err != nil {
		return nil, err
	}
	return &canonicalHatchetReader{client: cl}, nil
}

type canonicalHatchetReader struct {
	client *orchestrator.HatchetClient
}

func (r *canonicalHatchetReader) ListWorkers(ctx context.Context) ([]HatchetWorker, error) {
	rows, err := r.client.ListWorkers(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]HatchetWorker, 0, len(rows))
	for _, w := range rows {
		out = append(out, HatchetWorker{
			ID:       w.ID,
			Name:     w.Name,
			Status:   w.Status,
			Slots:    w.Slots,
			Active:   w.Active,
			Labels:   w.Labels,
			LastSeen: w.LastSeen,
		})
	}
	return out, nil
}

func (r *canonicalHatchetReader) ListRuns(ctx context.Context, limit int) ([]HatchetRun, error) {
	tid, _ := tenantIDFromContext(ctx, "")
	rows, err := r.client.ListRunsFiltered(ctx, orchestrator.RunListOptions{
		TenantID: string(tid),
		Limit:    limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]HatchetRun, 0, len(rows))
	for _, run := range rows {
		out = append(out, HatchetRun{
			ID:           run.ID,
			WorkflowID:   run.WorkflowID,
			WorkflowName: run.WorkflowName,
			Status:       run.Status,
			PlanKey:      run.PlanKey,
			WorkerID:     run.WorkerID,
			WorkerName:   run.WorkerName,
			StartedAt:    run.StartedAt,
			FinishedAt:   run.FinishedAt,
			Error:        run.Error,
		})
	}
	return out, nil
}

// NewHatchetTaskDispatcher returns a TaskDispatcher backed by the canonical
// orchestrator.HatchetClient adapter, stamping tenant_id into Hatchet input
// and additionalMetadata and forwarding W3C traceparent.
func NewHatchetTaskDispatcher(cfg HatchetClientConfig) (TaskDispatcher, error) {
	cl, err := newCanonicalHatchetClient(cfg)
	if err != nil {
		return nil, err
	}
	return &canonicalHatchetTaskDispatcher{client: cl}, nil
}

type canonicalHatchetTaskDispatcher struct {
	client *orchestrator.HatchetClient
}

func resolveCanonicalTaskWorkflowName(req TaskDispatchRequest) string {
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

func buildCanonicalTaskHatchetInput(req TaskDispatchRequest) map[string]any {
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
	if !req.TenantID.IsEmpty() {
		input["tenant_id"] = string(req.TenantID)
	}
	input["task_id"] = req.TaskID
	input["story_id"] = req.TaskID
	input["workstream_id"] = req.WorkstreamID
	input["work_class_id"] = req.WorkClassID
	input["deploy_env"] = req.DeployEnv
	input["nested"] = req.Nested
	input["requires_kvm"] = req.RequiresKVM
	input["backend"] = backend
	if prov := strings.TrimSpace(req.Provider); prov != "" {
		input["provider"] = prov
	}
	if mod := strings.TrimSpace(req.Model); mod != "" {
		input["model"] = mod
	}
	if pol := strings.TrimSpace(req.ACPPolicy); pol != "" {
		input["acp_policy"] = pol
	}
	if p := strings.TrimSpace(req.Principal); p != "" {
		input["principal"] = p
	}
	if d := strings.TrimSpace(req.DelegatedBy); d != "" {
		input["delegated_by"] = d
	}
	if len(req.PrincipalGroups) > 0 {
		input["principal_groups"] = req.PrincipalGroups
	}
	if len(req.DesiredWorkerLabels) > 0 {
		input["desired_worker_labels"] = req.DesiredWorkerLabels
	}
	if _, hasNestedSpec := input["input"]; !hasNestedSpec {
		baseBranch := strings.TrimSpace(req.Branch)
		if baseBranch == "" {
			baseBranch = "main"
		}
		desc := firstNonEmpty(req.Prompt, req.Description, req.Title)
		nested := map[string]any{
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
		if !req.TenantID.IsEmpty() {
			nested["tenant_id"] = string(req.TenantID)
		}
		if prov := strings.TrimSpace(req.Provider); prov != "" {
			nested["provider"] = prov
		}
		if mod := strings.TrimSpace(req.Model); mod != "" {
			nested["model"] = mod
		}
		if pol := strings.TrimSpace(req.ACPPolicy); pol != "" {
			nested["acp_policy"] = pol
		}
		if p := strings.TrimSpace(req.Principal); p != "" {
			nested["principal"] = p
		}
		if d := strings.TrimSpace(req.DelegatedBy); d != "" {
			nested["delegated_by"] = d
		}
		if len(req.PrincipalGroups) > 0 {
			nested["principal_groups"] = req.PrincipalGroups
		}
		input["input"] = nested
	}
	return input
}

func (d *canonicalHatchetTaskDispatcher) DispatchTask(ctx context.Context, req TaskDispatchRequest) (TaskDispatchReceipt, error) {
	wfName := resolveCanonicalTaskWorkflowName(req)
	tenantStr := string(req.TenantID.Normalized())
	if tenantStr == "" {
		if tid, err := tenantIDFromContext(ctx, ""); err == nil && !tid.IsEmpty() {
			tenantStr = string(tid)
		}
	}
	meta := map[string]string{
		"task_id":       req.TaskID,
		"workstream_id": req.WorkstreamID,
		"workclass":     req.WorkClassID,
		"deploy_env":    req.DeployEnv,
	}
	if tenantStr != "" {
		meta["tenant_id"] = tenantStr
	}
	if prov := strings.TrimSpace(req.Provider); prov != "" {
		meta["provider"] = prov
	}
	if mod := strings.TrimSpace(req.Model); mod != "" {
		meta["model"] = mod
	}
	if pol := strings.TrimSpace(req.ACPPolicy); pol != "" {
		meta["acp_policy"] = pol
	}
	if d := strings.TrimSpace(req.DelegatedBy); d != "" {
		meta["delegated_by"] = d
	}
	trigReq := ports.WorkflowTriggerRequest{
		TenantID:            tenantStr,
		WorkflowName:        wfName,
		Input:               buildCanonicalTaskHatchetInput(req),
		AdditionalMetadata:  meta,
		DesiredWorkerLabels: toPortWorkerLabelsFromAny(req.DesiredWorkerLabels),
		Traceparent:         req.Trace.Traceparent(),
		RequestID:           req.Trace.RequestID,
	}
	receipt, rawMap, err := d.client.TriggerWorkflowRaw(ctx, trigReq)
	if err != nil && wfName == "engineering-smolvm" {
		trigReq.WorkflowName = "engineering"
		if fbReceipt, fbRaw, fbErr := d.client.TriggerWorkflowRaw(ctx, trigReq); fbErr == nil {
			receipt, rawMap, err = fbReceipt, fbRaw, nil
		}
	}
	if err != nil {
		return TaskDispatchReceipt{}, err
	}
	runID := firstNonEmpty(receipt.RunID, req.TaskID)
	workerHost := ""
	if runObj, ok := rawMap["run"].(map[string]any); ok {
		workerHost = stringFromMap(runObj, "workerId")
	}
	return TaskDispatchReceipt{
		WorkflowRunID:   runID,
		HatchetStatus:   firstNonEmpty(receipt.Status, "QUEUED"),
		Status:          domain.WorkstreamStatusQueued,
		DispatchBackend: "hatchet",
		WorkerHost:      workerHost,
	}, nil
}

func (d *canonicalHatchetTaskDispatcher) GetTaskStatus(ctx context.Context, _, workflowRunID string, _ TraceContext) (TaskLiveStatus, error) {
	if strings.TrimSpace(workflowRunID) == "" {
		return TaskLiveStatus{}, nil
	}
	st, err := d.client.GetRunStatus(ctx, workflowRunID)
	if err != nil {
		if he, ok := errors.AsType[*orchestrator.HTTPError](err); ok && he.StatusCode == http.StatusNotFound {
			return TaskLiveStatus{}, nil
		}
		return TaskLiveStatus{}, err
	}
	return TaskLiveStatus{
		Status:        mapHatchetStatusToWorkstream(st.Status),
		HatchetStatus: st.Status,
		WorkerHost:    st.WorkerID,
		Output:        st.Output,
		Error:         st.Error,
	}, nil
}

func (d *canonicalHatchetTaskDispatcher) CancelTask(ctx context.Context, _, workflowRunID, _ string, _ TraceContext) error {
	if strings.TrimSpace(workflowRunID) == "" {
		return nil
	}
	return d.client.CancelRun(ctx, workflowRunID)
}

func mapHatchetStatusToWorkstream(status string) domain.WorkstreamStatus {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "QUEUED", "PENDING":
		return domain.WorkstreamStatusQueued
	case "RUNNING":
		return domain.WorkstreamStatusRunning
	case "COMPLETED", "SUCCEEDED":
		return domain.WorkstreamStatusCompleted
	case "CANCELLED", "CANCELED":
		return domain.WorkstreamStatusCancelled
	case "FAILED", "TIMED_OUT":
		return domain.WorkstreamStatusFailed
	default:
		return domain.WorkstreamStatusRunning
	}
}

func toPortWorkerLabelsFromAny(in map[string]map[string]any) map[string]ports.WorkerLabelPredicate {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]ports.WorkerLabelPredicate, len(in))
	for k, m := range in {
		if m == nil {
			continue
		}
		pred := ports.WorkerLabelPredicate{
			Required:   boolMeta(m, "required"),
			Comparator: firstNonEmpty(stringFromMap(m, "comparator"), "EQUAL"),
		}
		if w := intFromMap(m, "weight"); w > 0 && w <= 0x7fffffff {
			w32 := int32(w) // #nosec G115 -- bounded above
			pred.Weight = &w32
		}
		switch v := m["value"].(type) {
		case string:
			sv := v
			pred.StrValue = &sv
		case int:
			if v >= -0x80000000 && v <= 0x7fffffff {
				iv := int32(v) // #nosec G115 -- bounded above
				pred.IntValue = &iv
			}
		case float64:
			iv := int32(v) // #nosec G115 -- bounded worker label metric
			pred.IntValue = &iv
		default:
			if sv := stringFromMap(m, "strValue"); sv != "" {
				pred.StrValue = &sv
			} else if v != nil {
				s := fmt.Sprint(v)
				pred.StrValue = &s
			}
		}
		out[k] = pred
	}
	return out
}

// NewHatchetRunsLister returns a tenant-scoped Hatchet run lister backed by
// orchestrator.HatchetClient for injection into romcp.FactoryStateConfig.
func NewHatchetRunsLister(cfg HatchetClientConfig) (func(ctx context.Context, hatchetTenant, tenantID, status, workflowID string, limit int) (any, error), error) {
	cl, err := newCanonicalHatchetClient(cfg)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, hatchetTenant, tenantID, status, workflowID string, limit int) (any, error) {
		targetHatchetTenant := strings.TrimSpace(hatchetTenant)
		if targetHatchetTenant == "" {
			targetHatchetTenant = cl.Tenant()
		}
		// Dedicated per-tenant Hatchet orgs (via TenantHatchetMap) isolate runs at
		// the Hatchet tenant boundary; shared Hatchet tenants always enforce
		// defense-in-depth tenant_id post-filtering.
		dedicatedHatchetTenant := targetHatchetTenant != "" && cl.Tenant() != "" && !strings.EqualFold(targetHatchetTenant, cl.Tenant())
		runs, err := cl.ListRunsFiltered(ctx, orchestrator.RunListOptions{
			HatchetTenant:        targetHatchetTenant,
			TenantID:             tenantID,
			SkipTenantPostFilter: dedicatedHatchetTenant,
			Status:               status,
			WorkflowID:           workflowID,
			Limit:                limit,
		})
		if err != nil {
			return nil, fmt.Errorf("hatchet list runs: %w", err)
		}
		out := make([]map[string]any, 0, len(runs))
		for _, r := range runs {
			out = append(out, map[string]any{
				"id":            r.ID,
				"workflow_id":   r.WorkflowID,
				"workflow_name": r.WorkflowName,
				"status":        r.Status,
				"plan_key":      r.PlanKey,
				"worker_id":     r.WorkerID,
				"worker_name":   r.WorkerName,
				"started_at":    r.StartedAt,
				"finished_at":   r.FinishedAt,
				"error":         r.Error,
			})
		}
		return map[string]any{
			"configured": true,
			"available":  true,
			"tenant":     targetHatchetTenant,
			"runs":       out,
			"total":      len(out),
		}, nil
	}, nil
}

// NewForgePRsLister returns an open-PR lister backed by control-plane/internal/forge
// (ports.OpenPRClient) for injection into romcp.FactoryStateConfig.
func NewForgePRsLister(kind domain.ForgeKind, baseURL, token string, client *http.Client) (func(ctx context.Context, owner, repo, state string, limit int) (any, error), error) {
	prov, err := forge.NewProvider(kind, baseURL, token, client)
	if err != nil {
		return nil, err
	}
	prClient, ok := prov.(ports.OpenPRClient)
	if !ok {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("forge provider %q does not support open PR inspection", kind))
	}
	return func(ctx context.Context, owner, repo, state string, limit int) (any, error) {
		rawPRs, err := prClient.ListOpenPulls(ctx, owner, repo, limit)
		if err != nil {
			return nil, fmt.Errorf("forge list_prs: %w", err)
		}
		prs := make([]map[string]any, 0, len(rawPRs))
		for _, pr := range rawPRs {
			prs = append(prs, map[string]any{
				"number":     pr.Number,
				"title":      pr.Title,
				"state":      "open",
				"draft":      pr.Draft,
				"author":     pr.Author,
				"head_ref":   pr.HeadBranch,
				"base_ref":   pr.BaseBranch,
				"html_url":   pr.HTMLURL,
				"updated_at": pr.UpdatedAt,
			})
		}
		return map[string]any{
			"configured": true,
			"available":  true,
			"forge_kind": string(kind),
			"repo":       owner + "/" + repo,
			"state":      state,
			"prs":        prs,
			"total":      len(prs),
			"truncated":  false,
		}, nil
	}, nil
}

// OrchestratorBridge wraps the canonical orchestrator.HatchetClient so
// cmd/ao-control can back ci-rehearsal dispatch/worker/waiter operations onto
// one shared Hatchet transport without violating module boundaries.
type OrchestratorBridge struct {
	client *orchestrator.HatchetClient
}

// NewOrchestratorBridge constructs an OrchestratorBridge over orchestrator.HatchetClient.
func NewOrchestratorBridge(cfg HatchetClientConfig) (*OrchestratorBridge, error) {
	cl, err := newCanonicalHatchetClient(cfg)
	if err != nil {
		return nil, err
	}
	return &OrchestratorBridge{client: cl}, nil
}

// TriggerWorkflow triggers a workflow run and returns its run ID and raw response map.
func (b *OrchestratorBridge) TriggerWorkflow(
	ctx context.Context,
	tenantID, workflowName string,
	input map[string]any,
	additionalMetadata map[string]string,
) (string, map[string]any, error) {
	receipt, raw, err := b.client.TriggerWorkflowRaw(ctx, ports.WorkflowTriggerRequest{
		TenantID:           tenantID,
		WorkflowName:       workflowName,
		Input:              input,
		AdditionalMetadata: additionalMetadata,
	})
	if err != nil {
		return "", nil, err
	}
	return receipt.RunID, raw, nil
}

// ListWorkersRaw returns the raw Hatchet worker rows.
func (b *OrchestratorBridge) ListWorkersRaw(ctx context.Context) ([]map[string]any, error) {
	return b.client.ListWorkersRaw(ctx)
}

// GetRunRaw returns the raw Hatchet workflow-run details object.
func (b *OrchestratorBridge) GetRunRaw(ctx context.Context, runID string) (map[string]any, error) {
	return b.client.GetRunRaw(ctx, runID)
}

// GetTaskLogTail returns the best-effort trailing task log lines for taskID.
func (b *OrchestratorBridge) GetTaskLogTail(ctx context.Context, taskID string, maxBytes int) string {
	return b.client.GetTaskLogTail(ctx, taskID, maxBytes)
}

// NewObservabilityMiddleware builds a ports.ObservabilityProvider-backed HTTP
// middleware (using ports.OTLPObservabilityProvider when endpoint is non-empty
// and ports.NoopObservabilityProvider otherwise) that propagates inbound W3C
// traceparent (TraceID/ParentID) and tags tenant.id, deploy.env, workstream.id,
// job.id, and attempt on every handled HTTP request.
func NewObservabilityMiddleware(
	endpoint string,
	headers map[string]string,
	serviceName string,
	deployEnv string,
	log *slog.Logger,
) (Middleware, func() error) {
	var obs ports.ObservabilityProvider
	if strings.TrimSpace(endpoint) != "" {
		obs = ports.NewOTLPObservabilityProvider(ports.OTLPConfig{
			Endpoint:    endpoint,
			Headers:     headers,
			ServiceName: firstNonEmpty(serviceName, "ao-control"),
			Logger:      log,
		})
	} else {
		obs = ports.NoopObservabilityProvider{Log: log}
	}
	return WithObservabilityAuditWithEnv(obs, "request", strings.TrimSpace(deployEnv)), obs.Close
}

// IntLabelString formats a numeric attempt value cleanly for telemetry attributes.
func IntLabelString(v uint64) string {
	return strconv.FormatUint(v, 10)
}

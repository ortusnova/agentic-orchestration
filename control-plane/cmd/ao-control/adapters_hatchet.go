package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/cirehearsal"
)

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
		Token:     cfg.HatchetToken.Expose(),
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

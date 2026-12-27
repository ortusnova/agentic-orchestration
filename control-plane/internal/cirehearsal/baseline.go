package cirehearsal

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"
)

var hexOSHashRe = regexp.MustCompile(`^[0-9a-f]{16,64}$`)

type refreshFlightKey struct {
	WorkerID string
	OSHash   string
}

type hashBreakerState struct {
	ConsecutiveFailures int
	LastError           string
}

// BaselineCoordStatus summarizes the current baseline freshness state across
// online nested workers for one PollOnce sweep.
type BaselineCoordStatus struct {
	Enabled             bool
	BaselineName        string
	TargetOSHash        string
	HasFreshWorker      bool
	OnlineWorkerCount   int
	CircuitTripped      bool
	CircuitError        string
	DispatchedRefreshes []BaselineRefreshRequest
}

func (p *Poller) baselineCoordEnabled() bool {
	return p.baselineHashRepo != "" && p.baselineHashPath != ""
}

// fetchTargetOSHash reads the deployment-configured target OS hash file from
// GitHub Contents API with If-None-Match ETag caching.
func (p *Poller) fetchTargetOSHash(ctx context.Context) (string, error) {
	fetcher, ok := p.gh.(FileContentFetcher)
	if !ok {
		return "", fmt.Errorf("cirehearsal: github client does not implement FileContentFetcher")
	}

	p.baselineMu.Lock()
	etag := p.baselineHashETag
	cached := p.baselineTargetOSHash
	p.baselineMu.Unlock()

	content, nextETag, notModified, err := fetcher.GetFileContent(ctx, p.baselineHashRepo, p.baselineHashRef, p.baselineHashPath, etag)
	if err != nil {
		if cached != "" {
			p.log.Warn("target OS hash fetch failed; keeping last cached hash",
				slog.String("repo", p.baselineHashRepo),
				slog.String("path", p.baselineHashPath),
				slog.String("cached_hash", cached),
				slog.String("error", err.Error()))
			return cached, nil
		}
		return "", err
	}
	if notModified {
		if nextETag != "" {
			p.baselineMu.Lock()
			p.baselineHashETag = nextETag
			p.baselineMu.Unlock()
		}
		return cached, nil
	}

	parsed := strings.ToLower(strings.TrimSpace(content))
	if !hexOSHashRe.MatchString(parsed) {
		return "", fmt.Errorf("cirehearsal: invalid target OS layer hash %q in %s:%s", parsed, p.baselineHashRepo, p.baselineHashPath)
	}

	p.baselineMu.Lock()
	p.baselineHashETag = nextETag
	p.baselineTargetOSHash = parsed
	p.baselineMu.Unlock()
	return parsed, nil
}

// coordinateBaselines inspects online nested workers via Hatchet ListWorkers,
// determines whether at least one online worker is fresh for target_os_layer_hash,
// fans out warm-baseline-refresh per distinct baseline_<slug>_compat cohort
// (1 builder per cohort first, then S3-pull peers once S3 is populated), and
// enforces the per-target_os_layer_hash failure circuit breaker.
func (p *Poller) coordinateBaselines(ctx context.Context) (BaselineCoordStatus, error) {
	status := BaselineCoordStatus{
		Enabled:      p.baselineCoordEnabled(),
		BaselineName: p.baselineName,
	}
	if !status.Enabled {
		return status, nil
	}

	targetOS, err := p.fetchTargetOSHash(ctx)
	if err != nil {
		return status, fmt.Errorf("fetch target_os_layer_hash: %w", err)
	}
	status.TargetOSHash = targetOS
	if targetOS == "" {
		return status, nil
	}

	if p.workerLister == nil {
		return status, fmt.Errorf("cirehearsal: worker lister is required when baseline coordination is enabled")
	}
	workers, err := p.workerLister.ListWorkers(ctx)
	if err != nil {
		return status, fmt.Errorf("list hatchet workers: %w", err)
	}

	osKey := BaselineOSLabelKey(p.baselineName)
	compatKey := BaselineCompatLabelKey(p.baselineName)
	legacyKey := BaselineLabelKey(p.baselineName)
	stateKey := BaselineStateLabelKey(p.baselineName)

	type nestedWorker struct {
		info    WorkerInfo
		id      string
		haveOS  string
		compat  string
		state   string
		memGiB  int64
		cpuFree int64
	}

	var online []nestedWorker
	cohorts := make(map[string][]nestedWorker)
	for _, w := range workers {
		if !w.IsNestedSmolvm(p.deployEnv) {
			continue
		}
		wid := w.WorkerID()
		haveOS := strings.ToLower(strings.TrimSpace(w.Labels[osKey]))
		compat := strings.TrimSpace(firstNonEmpty(w.Labels[compatKey], w.Labels[legacyKey], wid))
		state := strings.ToLower(strings.TrimSpace(w.Labels[stateKey]))
		if state == "" && haveOS != "" {
			state = BaselineStateFresh
		}
		nw := nestedWorker{
			info:    w,
			id:      wid,
			haveOS:  haveOS,
			compat:  compat,
			state:   state,
			memGiB:  w.IntLabels["mem_gib"],
			cpuFree: w.IntLabels["cpu"],
		}
		online = append(online, nw)
		cohorts[compat] = append(cohorts[compat], nw)
		if haveOS == targetOS && state == BaselineStateFresh {
			status.HasFreshWorker = true
		}
	}
	status.OnlineWorkerCount = len(online)

	// Inspect the per-hash refresh circuit breaker AFTER checking live workers:
	// if an online worker already advertises targetOS as fresh (for example via
	// another HA replica or operator recovery), clear stale tripped state so PRs
	// are never deadlocked behind an already-recovered baseline.
	p.baselineMu.Lock()
	breaker := p.refreshBreakers[targetOS]
	if status.HasFreshWorker && breaker.ConsecutiveFailures > 0 {
		delete(p.refreshBreakers, targetOS)
		breaker = hashBreakerState{}
		p.baselineMu.Unlock()
		p.log.Info("cleared stale baseline refresh circuit breaker: online worker already fresh",
			slog.String("baseline", p.baselineName),
			slog.String("target_os_layer_hash", targetOS))
	} else {
		p.baselineMu.Unlock()
	}
	if !status.HasFreshWorker && breaker.ConsecutiveFailures >= p.maxRefreshFailures {
		status.CircuitTripped = true
		status.CircuitError = firstNonEmpty(breaker.LastError, fmt.Sprintf("warm-baseline-refresh failed %d consecutive times for %s", breaker.ConsecutiveFailures, targetOS))
		return status, nil
	}

	if len(online) == 0 || p.refreshDispatcher == nil {
		return status, nil
	}

	cohortKeys := make([]string, 0, len(cohorts))
	for k := range cohorts {
		cohortKeys = append(cohortKeys, k)
	}
	slices.Sort(cohortKeys)

	for _, cohort := range cohortKeys {
		members := cohorts[cohort]
		// Deterministic builder preference: highest free memory, then free CPU, then alphabetical worker_id.
		slices.SortFunc(members, func(a, b nestedWorker) int {
			if c := cmp.Compare(b.memGiB, a.memGiB); c != 0 {
				return c
			}
			if c := cmp.Compare(b.cpuFree, a.cpuFree); c != 0 {
				return c
			}
			return cmp.Compare(a.id, b.id)
		})

		cohortHasFresh := false
		cohortHasWarming := false
		var stale []nestedWorker
		for _, m := range members {
			if m.haveOS == targetOS && m.state == BaselineStateFresh {
				cohortHasFresh = true
				continue
			}
			if m.state == BaselineStateWarming || p.isRefreshInFlight(m.id, targetOS) {
				cohortHasWarming = true
				continue
			}
			stale = append(stale, m)
		}
		if len(stale) == 0 {
			continue
		}

		if cohortHasFresh {
			// S3 pointer baselines/<name>/<compat>/latest.json is already populated
			// by this cohort's fresh worker -> fan out fast S3-pull refreshes to peers!
			for _, peer := range stale {
				req := BaselineRefreshRequest{
					DeployEnv:         p.deployEnv,
					WorkerID:          peer.id,
					TargetOSLayerHash: targetOS,
					Baseline:          p.baselineName,
					Mode:              RefreshModePull,
				}
				if p.dispatchTrackedRefresh(ctx, req) {
					status.DispatchedRefreshes = append(status.DispatchedRefreshes, req)
				}
			}
			continue
		}

		// Zero workers in this compat cohort have targetOS yet:
		// run strictly 1 builder first so peers do not race duplicate cold builds.
		if cohortHasWarming {
			continue
		}
		builder := stale[0]
		req := BaselineRefreshRequest{
			DeployEnv:         p.deployEnv,
			WorkerID:          builder.id,
			TargetOSLayerHash: targetOS,
			Baseline:          p.baselineName,
			Mode:              RefreshModeBuild,
		}
		if p.dispatchTrackedRefresh(ctx, req) {
			status.DispatchedRefreshes = append(status.DispatchedRefreshes, req)
		}
	}

	return status, nil
}

func (p *Poller) isRefreshInFlight(workerID, targetOS string) bool {
	p.baselineMu.Lock()
	defer p.baselineMu.Unlock()
	_, ok := p.refreshInFlight[refreshFlightKey{WorkerID: workerID, OSHash: targetOS}]
	return ok
}

func (p *Poller) dispatchTrackedRefresh(ctx context.Context, req BaselineRefreshRequest) bool {
	key := refreshFlightKey{WorkerID: req.WorkerID, OSHash: req.TargetOSLayerHash}
	p.baselineMu.Lock()
	if _, exists := p.refreshInFlight[key]; exists {
		p.baselineMu.Unlock()
		return false
	}
	if b := p.refreshBreakers[req.TargetOSLayerHash]; b.ConsecutiveFailures >= p.maxRefreshFailures {
		p.baselineMu.Unlock()
		return false
	}
	p.refreshInFlight[key] = p.nowFn().UTC()
	p.baselineMu.Unlock()

	receipt, err := p.refreshDispatcher.DispatchBaselineRefresh(ctx, req)
	if err != nil || !receipt.Accepted {
		errMsg := "warm-baseline-refresh dispatch rejected"
		if err != nil {
			errMsg = err.Error()
		}
		p.recordRefreshOutcome(key, false, errMsg)
		p.log.Warn("warm-baseline-refresh dispatch failed",
			slog.String("worker_id", req.WorkerID),
			slog.String("target_os_layer_hash", req.TargetOSLayerHash),
			slog.String("mode", req.Mode),
			slog.String("error", errMsg))
		return false
	}

	p.log.Info("dispatched warm-baseline-refresh",
		slog.String("worker_id", req.WorkerID),
		slog.String("target_os_layer_hash", req.TargetOSLayerHash),
		slog.String("mode", req.Mode),
		slog.String("workflow_run_id", receipt.WorkflowRunID))

	if p.waiter != nil {
		waitFn := func(wctx context.Context) {
			recorded := false
			defer func() {
				if !recorded {
					p.recordRefreshOutcome(key, false, "warm-baseline-refresh aborted")
				}
			}()
			waitTimeout := 90 * time.Minute
			tctx, cancel := context.WithTimeout(wctx, waitTimeout)
			defer cancel()
			outcome, werr := p.waiter.WaitCIRehearsal(tctx, receipt.WorkflowRunID)
			if werr != nil {
				recorded = true
				p.recordRefreshOutcome(key, false, werr.Error())
				return
			}
			if outcome.Conclusion != ConclusionSuccess || strings.TrimSpace(outcome.Error) != "" {
				recorded = true
				p.recordRefreshOutcome(key, false, firstNonEmpty(outcome.Error, outcome.Summary, "warm-baseline-refresh failed"))
				return
			}
			recorded = true
			p.recordRefreshOutcome(key, true, "")
		}
		if p.asyncWait {
			if !p.spawnBackground("baseline_refresh_wait", waitFn) {
				p.recordRefreshOutcome(key, false, "poller shutting down")
			}
		} else {
			waitFn(ctx)
		}
	}
	return true
}

// RecordRefreshOutcome updates the per-target_os_layer_hash failure circuit
// breaker and clears in-flight state for (workerID, targetOS).
func (p *Poller) RecordRefreshOutcome(workerID, targetOS string, success bool, errMsg string) {
	p.recordRefreshOutcome(refreshFlightKey{WorkerID: workerID, OSHash: targetOS}, success, errMsg)
}

func (p *Poller) recordRefreshOutcome(key refreshFlightKey, success bool, errMsg string) {
	p.baselineMu.Lock()
	defer p.baselineMu.Unlock()
	delete(p.refreshInFlight, key)
	if success {
		delete(p.refreshBreakers, key.OSHash)
		return
	}
	st := p.refreshBreakers[key.OSHash]
	st.ConsecutiveFailures++
	st.LastError = strings.TrimSpace(errMsg)
	p.refreshBreakers[key.OSHash] = st
}

// ResetRefreshCircuitBreaker clears tripped circuit-breaker state for targetOS
// (or all hashes when targetOS == "") for operator manual retry.
func (p *Poller) ResetRefreshCircuitBreaker(targetOS string) {
	p.baselineMu.Lock()
	defer p.baselineMu.Unlock()
	if strings.TrimSpace(targetOS) == "" {
		clear(p.refreshBreakers)
		return
	}
	delete(p.refreshBreakers, strings.ToLower(strings.TrimSpace(targetOS)))
}

func warmingBaselineMarker(targetOS string) string {
	return fmt.Sprintf("%s%s -->", WarmingBaselineMarkerPrefix, targetOS)
}

func findWarmingQueuedCheckRun(existing []CheckRun) (CheckRun, bool) {
	for _, cr := range slices.Backward(existing) {
		if cr.Status == CheckStatusQueued && cr.Output != nil && strings.Contains(cr.Output.Text, WarmingBaselineMarkerPrefix) {
			return cr, true
		}
	}
	return CheckRun{}, false
}

package apihttp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

var (
	reValidChangeName = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)
	errUnknownChange  = errors.New("unknown change")
)

// SyncReason describes a PlanSync error reason.
type SyncReason struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// SyncStatus matches frontend SyncStatus for POST /api/projects/{slug}/sync/retry
// and MergedGraph.sync.
type SyncStatus struct {
	State    string         `json:"state"` // idle | syncing | synced | failed | disabled
	SyncedAt *float64       `json:"synced_at"`
	FailedAt *float64       `json:"failed_at"`
	Reason   *SyncReason    `json:"reason"`
	Result   map[string]any `json:"result"`
	RetryAt  *float64       `json:"retry_at"`
	Runs     int            `json:"runs"`
}

// MergedGraphValidation matches frontend MergedGraph.validation.
type MergedGraphValidation struct {
	Valid   bool                 `json:"valid"`
	Errors  []openspec.PlanError `json:"errors"`
	Version int                  `json:"version"`
}

// Rebuild recomputes MergedGraph for slug (or all projects when slug is empty)
// and broadcasts updated graphs to all active SSE subscribers.
func (r *ProjectRegistry) Rebuild(ctx context.Context, slug string) (MergedGraph, error) {
	trimmed := strings.TrimSpace(slug)
	if trimmed == "" {
		var last MergedGraph
		for _, s := range r.Slugs() {
			g, err := r.rebuildOne(ctx, s)
			if err != nil {
				return last, err
			}
			last = g
		}
		return last, nil
	}
	return r.rebuildOne(ctx, trimmed)
}

func (r *ProjectRegistry) rebuildOne(ctx context.Context, slug string) (MergedGraph, error) {
	ps, ok := r.lookup(slug)
	if !ok {
		return MergedGraph{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("unknown project %q", slug))
	}

	valRes := validateProjectStore(ps.cfg.StorePath)

	graph, err := r.buildMergedGraph(ctx, ps, valRes)
	if err != nil {
		return MergedGraph{}, err
	}
	graphTenant, _ := tenantIDFromContext(ctx, r.defaultTenantID)

	ps.mu.Lock()
	ps.version++
	graph.Version = ps.version
	graph.Validation.Version = ps.version
	if graph.Home != nil {
		graph.Home.Version = ps.version
	}
	ps.lastVal = valRes
	if !r.multiTenant {
		ps.graph = graph
	}
	subs := make([]chan MergedGraph, 0, len(ps.subs))
	for ch, subTenant := range ps.subs {
		if subTenant == graphTenant {
			subs = append(subs, ch)
		}
	}
	ps.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- graph:
		default:
			// Drop stale frame and deliver latest graph so slow clients never block.
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- graph:
			default:
			}
		}
	}
	return graph, nil
}

func validateProjectStore(storePath string) *openspec.ValidationResult {
	if storePath == "" {
		return nil
	}
	res, err := openspec.Validate(storePath)
	if err != nil {
		return &openspec.ValidationResult{
			Errors: []openspec.PlanError{{
				Code:    "load_error",
				Message: err.Error(),
				Members: []string{},
			}},
		}
	}
	return res
}

// TriggerSyncRetry runs PlanSyncer.SyncOnce for slug (if configured), updates
// SyncStatus, rebuilds the MergedGraph, and notifies SSE subscribers.
func (r *ProjectRegistry) TriggerSyncRetry(ctx context.Context, slug string) (SyncStatus, error) {
	ps, ok := r.lookup(slug)
	if !ok {
		return SyncStatus{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("unknown project %q", slug))
	}

	now := r.nowFn().UTC()
	nowFloat := timeToUnixFloat(now)

	ps.mu.Lock()
	ps.syncStatus.Runs++
	ps.syncStatus.State = "syncing"
	ps.mu.Unlock()

	syncer := ps.syncer
	if syncer == nil && ps.cfg.StorePath != "" && r.planSyncStore != nil {
		if tid, err := tenantIDFromContext(ctx, r.defaultTenantID); err == nil && !tid.IsEmpty() {
			if dynSyncer, serr := store.NewPlanSyncer(r.planSyncStore, store.PlanSyncConfig{
				TenantID:  tid,
				Project:   ps.cfg.Slug,
				StoreRoot: ps.cfg.StorePath,
				Logger:    r.log,
				Now:       r.nowFn,
			}); serr == nil {
				syncer = dynSyncer
			}
		}
	}
	if syncer != nil {
		summary, err := syncer.SyncOnce(ctx)
		ps.mu.Lock()
		if err != nil {
			ps.syncStatus.State = "failed"
			ps.syncStatus.FailedAt = &nowFloat
			ps.syncStatus.Reason = &SyncReason{Code: "sync_failed", Message: err.Error()}
			ps.syncStatus.Result = map[string]any{
				"validation_errors": len(summary.ValidationErrors),
			}
		} else {
			ps.syncStatus.State = "synced"
			ps.syncStatus.SyncedAt = &nowFloat
			ps.syncStatus.Reason = nil
			ps.syncStatus.Result = map[string]any{
				"source_digest":       summary.SourceDigest,
				"epics_upserted":      summary.EpicsUpserted,
				"stories_upserted":    summary.StoriesUpserted,
				"stories_preserved":   summary.StoriesPreserved,
				"stories_staled":      summary.StoriesStaled,
				"dependencies_synced": summary.DependenciesSynced,
			}
		}
		st := ps.syncStatus
		ps.mu.Unlock()
		_, _ = r.rebuildOne(ctx, slug)
		return st, nil
	}

	// No PlanSyncer (read-only store path or native-only project): rebuild graph directly.
	if _, err := r.rebuildOne(ctx, slug); err != nil {
		ps.mu.Lock()
		ps.syncStatus.State = "failed"
		ps.syncStatus.FailedAt = &nowFloat
		ps.syncStatus.Reason = &SyncReason{Code: "rebuild_failed", Message: err.Error()}
		st := ps.syncStatus
		ps.mu.Unlock()
		return st, err
	}
	ps.mu.Lock()
	if ps.syncStatus.State != "disabled" {
		ps.syncStatus.State = "synced"
		ps.syncStatus.SyncedAt = &nowFloat
		ps.syncStatus.Reason = nil
	}
	st := ps.syncStatus
	ps.mu.Unlock()
	return st, nil
}

func loadChangeRequirements(storePath, change string) (openspec.ChangeRequirementsResponse, error) {
	if !reValidChangeName.MatchString(change) || change == "archive" || storePath == "" {
		return openspec.ChangeRequirementsResponse{}, errUnknownChange
	}
	changesRoot, err := os.OpenRoot(filepath.Join(storePath, "openspec", "changes"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return openspec.ChangeRequirementsResponse{}, errUnknownChange
		}
		return openspec.ChangeRequirementsResponse{}, err
	}
	defer func() { _ = changesRoot.Close() }()
	info, err := changesRoot.Stat(change)
	if err != nil || !info.IsDir() {
		if errors.Is(err, os.ErrNotExist) || err == nil {
			return openspec.ChangeRequirementsResponse{}, errUnknownChange
		}
		return openspec.ChangeRequirementsResponse{}, err
	}
	return openspec.ChangeRequirements(storePath, change)
}

func nonNilPlanErrors(errs []openspec.PlanError) []openspec.PlanError {
	if len(errs) == 0 {
		return []openspec.PlanError{}
	}
	return append([]openspec.PlanError(nil), errs...)
}

// ValidateProjectSlugs returns the sorted list of active project slugs.
func (r *ProjectRegistry) ValidateProjectSlugs() []string {
	slugs := r.Slugs()
	sort.Strings(slugs)
	return slugs
}

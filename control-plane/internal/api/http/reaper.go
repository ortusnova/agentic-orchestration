package apihttp

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const defaultIdleReaperInterval = 30 * time.Second

// ReaperSweepResult summarizes one idle-session reaper sweep.
type ReaperSweepResult struct {
	SweptAt    time.Time
	Hibernated []string
	Errors     map[string]error
	ListError  error
}

// IdleSessionReaperConfig configures an IdleSessionReaper.
type IdleSessionReaperConfig struct {
	Manager  *InteractiveSessionManager
	TenantID domain.TenantID // optional explicit tenant pin; empty sweeps all active tenants via Store.System
	Interval time.Duration
	Logger   *slog.Logger
}

// IdleSessionReaper periodically sweeps running interactive sessions whose
// idle_timeout_seconds has elapsed, checkpointing and hibernating each session
// cleanly. Individual session failures are logged with their actual error and
// session_id without aborting the sweep or crashing the loop.
type IdleSessionReaper struct {
	manager  *InteractiveSessionManager
	tenantID domain.TenantID
	interval time.Duration
	log      *slog.Logger
}

// NewIdleSessionReaper constructs a validated IdleSessionReaper.
func NewIdleSessionReaper(cfg IdleSessionReaperConfig) (*IdleSessionReaper, error) {
	if cfg.Manager == nil {
		return nil, errors.New("apihttp: idle session reaper requires an InteractiveSessionManager")
	}
	tid := cfg.TenantID.Normalized()
	if !tid.IsEmpty() {
		if err := tid.Validate(); err != nil {
			return nil, err
		}
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = defaultIdleReaperInterval
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &IdleSessionReaper{
		manager:  cfg.Manager,
		tenantID: tid,
		interval: interval,
		log:      log,
	}, nil
}

// SweepOnce runs a single idle-session hibernation sweep immediately.
func (r *IdleSessionReaper) SweepOnce(ctx context.Context) ReaperSweepResult {
	sweepCtx := ctx
	if !r.tenantID.IsEmpty() {
		sweepCtx = ContextWithTenantID(ctx, r.tenantID)
	}
	res := r.manager.ReapIdleSessions(sweepCtx)
	if len(res.Hibernated) > 0 || len(res.Errors) > 0 || res.ListError != nil {
		r.log.Info("interactive session reaper sweep completed",
			slog.Int("hibernated_count", len(res.Hibernated)),
			slog.Int("error_count", len(res.Errors)),
			slog.Bool("list_failed", res.ListError != nil),
		)
	}
	return res
}

// Run executes periodic idle-session sweeps until ctx is cancelled, returning
// nil on clean shutdown.
func (r *IdleSessionReaper) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.log.Info("interactive session reaper stopped")
			return nil
		case <-ticker.C:
			r.SweepOnce(ctx)
		}
	}
}

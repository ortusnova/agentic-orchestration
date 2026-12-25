package billing

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// QuotaConfidence indicates the empirical calibration maturity of a
// subscription provider's estimated rolling-window token capacity.
type QuotaConfidence string

const (
	// QuotaConfidenceUncalibrated means zero positive-token 429 /
	// RESOURCE_EXHAUSTED calibration trips have been observed.
	QuotaConfidenceUncalibrated QuotaConfidence = "uncalibrated"
	// QuotaConfidenceLow means 1-2 real quota trips have been observed.
	QuotaConfidenceLow QuotaConfidence = "low"
	// QuotaConfidenceMedium means 3-5 real quota trips have been observed.
	QuotaConfidenceMedium QuotaConfidence = "medium"
	// QuotaConfidenceHigh means 6 or more real quota trips have been observed.
	QuotaConfidenceHigh QuotaConfidence = "high"

	calibrationMediumSamples = 3
	calibrationHighSamples   = 6
	calibrationEWMAAlpha     = 0.35
	calibrationPercentileP   = 25.0
	maxCalibrationHistory    = 64
)

// QuotaConfidenceForSamples maps a positive-token calibration sample count to
// its canonical confidence tier.
func QuotaConfidenceForSamples(samples int) QuotaConfidence {
	switch {
	case samples <= 0:
		return QuotaConfidenceUncalibrated
	case samples < calibrationMediumSamples:
		return QuotaConfidenceLow
	case samples < calibrationHighSamples:
		return QuotaConfidenceMedium
	default:
		return QuotaConfidenceHigh
	}
}

// QuotaTripObservation records one real upstream 429 / RESOURCE_EXHAUSTED
// quota-trip event observed within a rolling subscription window.
type QuotaTripObservation struct {
	TokensConsumedInWindow  int64     `json:"tokens_consumed_in_window"`
	WindowElapsed           string    `json:"window_elapsed"`
	WindowElapsedSeconds    int64     `json:"window_elapsed_seconds"`
	ObservedCooldown        string    `json:"observed_cooldown,omitempty"`
	ObservedCooldownSeconds int64     `json:"observed_cooldown_seconds,omitempty"`
	Timestamp               time.Time `json:"timestamp"`
}

// SubscriptionQuotaStatus is the live, non-secret rolling window and empirical
// calibration snapshot exposed for one (provider, account, model) subscription
// tuple on GET /v1/usage and GET /v1/acp/status.
type SubscriptionQuotaStatus struct {
	TenantID                      string                 `json:"tenant_id,omitempty"`
	Provider                      string                 `json:"provider"`
	Account                       string                 `json:"account"`
	Model                         string                 `json:"model"`
	BillingMode                   Mode                   `json:"billing_mode"`
	Window                        string                 `json:"window"`
	WindowSeconds                 int64                  `json:"window_seconds"`
	WindowStartedAt               time.Time              `json:"window_started_at,omitzero"`
	WindowResetsAt                time.Time              `json:"window_resets_at,omitzero"`
	WindowElapsedSeconds          int64                  `json:"window_elapsed_seconds"`
	Active                        bool                   `json:"active"`
	InputTokens                   int64                  `json:"input_tokens"`
	OutputTokens                  int64                  `json:"output_tokens"`
	CacheReadTokens               int64                  `json:"cache_read_tokens"`
	CacheWriteTokens              int64                  `json:"cache_write_tokens"`
	TokensConsumedInWindow        int64                  `json:"tokens_consumed_in_window"`
	TotalTokens                   int64                  `json:"total_tokens"`
	Requests                      int64                  `json:"requests"`
	EstimatedWindowTokens         int64                  `json:"estimated_window_tokens,omitempty"`
	EstimatedWindowCapacityTokens *int64                 `json:"estimated_window_capacity_tokens"`
	EstimatedQuotaUsedPct         *float64               `json:"estimated_quota_used_pct"`
	CalibrationSamples            int                    `json:"calibration_samples"`
	Confidence                    QuotaConfidence        `json:"confidence"`
	TripCount                     int64                  `json:"trip_count"`
	LastTripAt                    *time.Time             `json:"last_trip_at,omitempty"`
	LastObservedCooldown          string                 `json:"last_observed_cooldown,omitempty"`
	LastObservedCooldownSeconds   int64                  `json:"last_observed_cooldown_seconds,omitempty"`
	RecentTrips                   []QuotaTripObservation `json:"recent_trips,omitempty"`
	UpdatedAt                     time.Time              `json:"updated_at,omitzero"`
}

// WindowUsage converts the quota status into a legacy SubscriptionWindowUsage
// snapshot for callers reading subscription_windows.
func (s SubscriptionQuotaStatus) WindowUsage() SubscriptionWindowUsage {
	return SubscriptionWindowUsage{
		TenantID:              s.TenantID,
		Provider:              s.Provider,
		Account:               s.Account,
		Model:                 s.Model,
		BillingMode:           s.BillingMode,
		Window:                s.Window,
		WindowSeconds:         s.WindowSeconds,
		WindowStartedAt:       s.WindowStartedAt,
		WindowResetsAt:        s.WindowResetsAt,
		Active:                s.Active,
		InputTokens:           s.InputTokens,
		OutputTokens:          s.OutputTokens,
		CacheReadTokens:       s.CacheReadTokens,
		CacheWriteTokens:      s.CacheWriteTokens,
		TotalTokens:           s.TotalTokens,
		EstimatedWindowTokens: s.EstimatedWindowTokens,
		Requests:              s.Requests,
		UpdatedAt:             s.UpdatedAt,
	}
}

// BillingModeUsageSummary aggregates cumulative usage for one normalized
// billing_mode ("api", "subscription", or "local"). CostUSD is non-nil only
// for "api"; subscription and local modes omit/null CostUSD.
type BillingModeUsageSummary struct {
	BillingMode      Mode     `json:"billing_mode"`
	InputTokens      int64    `json:"input_tokens"`
	OutputTokens     int64    `json:"output_tokens"`
	CacheReadTokens  int64    `json:"cache_read_tokens"`
	CacheWriteTokens int64    `json:"cache_write_tokens"`
	TotalTokens      int64    `json:"total_tokens"`
	Requests         int64    `json:"requests"`
	JobCount         int      `json:"job_count"`
	CostUSD          *float64 `json:"cost_usd,omitempty"`
}

// Clone returns a deep copy of a BillingModeUsageSummary.
func (b BillingModeUsageSummary) Clone() BillingModeUsageSummary {
	b.CostUSD = CloneFloat64Ptr(b.CostUSD)
	return b
}

// QuotaEstimatorOptions configures a [SubscriptionQuotaEstimator].
type QuotaEstimatorOptions struct {
	// StateFile optionally persists rolling window and calibration state
	// atomically to disk on every update.
	StateFile string
	// Now optionally overrides the clock for deterministic tests.
	Now func() time.Time
	// Logger optionally logs persistence warnings.
	Logger *slog.Logger
}

// PersistedQuotaEntry is the JSON-serializable state for one
// (provider, account, model) subscription bucket.
type PersistedQuotaEntry struct {
	Window             SubscriptionWindowUsage `json:"window"`
	CalibrationSamples int                     `json:"calibration_samples"`
	TripCount          int64                   `json:"trip_count"`
	LastTripAt         *time.Time              `json:"last_trip_at,omitempty"`
	LastCooldownSec    int64                   `json:"last_observed_cooldown_seconds,omitempty"`
	Observations       []QuotaTripObservation  `json:"observations,omitempty"`
	CapacitySamples    []int64                 `json:"capacity_samples,omitempty"`
}

// PersistedQuotaEstimatorState is the on-disk schema written atomically by
// [SubscriptionQuotaEstimator] when StateFile is configured.
type PersistedQuotaEstimatorState struct {
	Version int                   `json:"version"`
	Entries []PersistedQuotaEntry `json:"entries"`
}

type quotaEntry struct {
	window             SubscriptionWindowUsage
	calibrationSamples int
	tripCount          int64
	lastTripAt         *time.Time
	lastCooldown       time.Duration
	observations       []QuotaTripObservation
	capacitySamples    []int64
}

// SubscriptionQuotaEstimator is a thread-safe rolling token window tracker and
// empirical 429 / RESOURCE_EXHAUSTED capacity estimator keyed by
// (provider, account, model) with optional atomic JSON persistence.
type SubscriptionQuotaEstimator struct {
	mu        sync.Mutex
	nowFn     func() time.Time
	stateFile string
	log       *slog.Logger
	entries   map[TokenWindowKey]*quotaEntry
}

// NewSubscriptionQuotaEstimator creates a new thread-safe estimator, loading
// any existing state from opts.StateFile when configured.
func NewSubscriptionQuotaEstimator(opts QuotaEstimatorOptions) (*SubscriptionQuotaEstimator, error) {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	e := &SubscriptionQuotaEstimator{
		nowFn:     nowFn,
		stateFile: strings.TrimSpace(opts.StateFile),
		log:       log,
		entries:   map[TokenWindowKey]*quotaEntry{},
	}
	if e.stateFile != "" {
		if err := e.loadFromFile(); err != nil {
			return nil, err
		}
	}
	return e, nil
}

func (e *SubscriptionQuotaEstimator) ensureEntryLocked(key TokenWindowKey, window time.Duration, estimatedWindowTokens int64) *quotaEntry {
	if window <= 0 {
		window = DefaultSubscriptionWindow
	}
	ent, ok := e.entries[key]
	if !ok {
		ent = &quotaEntry{
			window: SubscriptionWindowUsage{
				TenantID:       key.TenantID,
				Provider:       key.Provider,
				Account:        key.Account,
				Model:          key.Model,
				BillingMode:    ModeSubscription,
				Window:         window.String(),
				WindowSeconds:  int64(window / time.Second),
				windowDuration: window,
			},
		}
		e.entries[key] = ent
	} else if ent.window.windowDuration != window {
		ent.window.windowDuration = window
		ent.window.Window = window.String()
		ent.window.WindowSeconds = int64(window / time.Second)
		if !ent.window.WindowStartedAt.IsZero() {
			ent.window.WindowResetsAt = ent.window.WindowStartedAt.Add(window)
		}
	}
	if estimatedWindowTokens > 0 {
		ent.window.EstimatedWindowTokens = estimatedWindowTokens
	}
	return ent
}

func expireWindowLocked(w *SubscriptionWindowUsage, now time.Time) {
	if !w.WindowResetsAt.IsZero() && !now.Before(w.WindowResetsAt) {
		w.WindowStartedAt = time.Time{}
		w.WindowResetsAt = time.Time{}
		w.Active = false
		w.InputTokens = 0
		w.OutputTokens = 0
		w.CacheReadTokens = 0
		w.CacheWriteTokens = 0
		w.TotalTokens = 0
		w.Requests = 0
	} else {
		w.Active = !w.WindowStartedAt.IsZero() && now.Before(w.WindowResetsAt)
	}
}

// RecordUsage accumulates token usage into the active (provider, account, model)
// rolling window for the default/unscoped tenant, persists state if StateFile
// is configured, and returns the updated quota status.
func (e *SubscriptionQuotaEstimator) RecordUsage(
	provider, account, model string,
	window time.Duration,
	estimatedWindowTokens int64,
	usage UsageTokens,
) SubscriptionQuotaStatus {
	return e.RecordUsageForTenant("", provider, account, model, window, estimatedWindowTokens, usage)
}

// RecordUsageForTenant accumulates token usage into the active
// (tenant, provider, account, model) rolling window (resetting automatically
// once window elapses), persists state if StateFile is configured, and returns
// the updated quota status.
func (e *SubscriptionQuotaEstimator) RecordUsageForTenant(
	tenantID, provider, account, model string,
	window time.Duration,
	estimatedWindowTokens int64,
	usage UsageTokens,
) SubscriptionQuotaStatus {
	if window <= 0 {
		window = DefaultSubscriptionWindow
	}
	now := e.nowFn().UTC()
	key := normalizeWindowKeyForTenant(tenantID, provider, account, model)

	e.mu.Lock()
	defer e.mu.Unlock()

	ent := e.ensureEntryLocked(key, window, estimatedWindowTokens)
	w := &ent.window
	if w.WindowStartedAt.IsZero() || !now.Before(w.WindowResetsAt) {
		w.WindowStartedAt = now
		w.WindowResetsAt = now.Add(window)
		w.InputTokens = 0
		w.OutputTokens = 0
		w.CacheReadTokens = 0
		w.CacheWriteTokens = 0
		w.TotalTokens = 0
		w.Requests = 0
	}
	w.Active = true
	w.InputTokens += usage.InputTokens
	w.OutputTokens += usage.OutputTokens
	w.CacheReadTokens += usage.CacheReadTokens
	w.CacheWriteTokens += usage.CacheWriteTokens
	w.TotalTokens += usage.Total()
	w.Requests++
	w.UpdatedAt = now

	status := ent.statusLocked(now)
	e.saveToFileLocked()
	return status
}

// RecordQuotaTrip records a real upstream 429 / RESOURCE_EXHAUSTED quota-trip
// observation for (provider, account, model) in the default/unscoped tenant.
func (e *SubscriptionQuotaEstimator) RecordQuotaTrip(
	provider, account, model string,
	window time.Duration,
	estimatedWindowTokens int64,
	observedCooldown time.Duration,
) SubscriptionQuotaStatus {
	return e.RecordQuotaTripForTenant("", provider, account, model, window, estimatedWindowTokens, observedCooldown)
}

// RecordQuotaTripForTenant records a real upstream 429 / RESOURCE_EXHAUSTED
// quota-trip observation for (tenant, provider, account, model), updating
// empirical capacity and confidence when positive window tokens were consumed
// before tripping.
func (e *SubscriptionQuotaEstimator) RecordQuotaTripForTenant(
	tenantID, provider, account, model string,
	window time.Duration,
	estimatedWindowTokens int64,
	observedCooldown time.Duration,
) SubscriptionQuotaStatus {
	if window <= 0 {
		window = DefaultSubscriptionWindow
	}
	if observedCooldown < 0 {
		observedCooldown = 0
	}
	now := e.nowFn().UTC()
	key := normalizeWindowKeyForTenant(tenantID, provider, account, model)

	e.mu.Lock()
	defer e.mu.Unlock()

	ent := e.ensureEntryLocked(key, window, estimatedWindowTokens)
	w := &ent.window
	expireWindowLocked(w, now)

	var elapsed time.Duration
	if !w.WindowStartedAt.IsZero() && now.After(w.WindowStartedAt) {
		elapsed = now.Sub(w.WindowStartedAt)
	}
	consumed := w.TotalTokens
	obs := QuotaTripObservation{
		TokensConsumedInWindow:  consumed,
		WindowElapsed:           elapsed.Truncate(time.Second).String(),
		WindowElapsedSeconds:    int64(elapsed / time.Second),
		ObservedCooldownSeconds: int64(observedCooldown / time.Second),
		Timestamp:               now,
	}
	if observedCooldown > 0 {
		obs.ObservedCooldown = observedCooldown.Truncate(time.Second).String()
	}

	ent.tripCount++
	ts := now
	ent.lastTripAt = &ts
	if observedCooldown > 0 {
		ent.lastCooldown = observedCooldown
	}
	ent.observations = append(ent.observations, obs)
	if len(ent.observations) > maxCalibrationHistory {
		ent.observations = append([]QuotaTripObservation(nil), ent.observations[len(ent.observations)-maxCalibrationHistory:]...)
	}

	if consumed > 0 {
		ent.calibrationSamples++
		ent.capacitySamples = append(ent.capacitySamples, consumed)
		if len(ent.capacitySamples) > maxCalibrationHistory {
			ent.capacitySamples = append([]int64(nil), ent.capacitySamples[len(ent.capacitySamples)-maxCalibrationHistory:]...)
		}
	}
	w.UpdatedAt = now

	status := ent.statusLocked(now)
	e.saveToFileLocked()
	return status
}

// StatusForTenant looks up the current rolling window and calibration status
// for one (tenant, provider, account, model) bucket, expiring the window if
// its duration has elapsed.
func (e *SubscriptionQuotaEstimator) StatusForTenant(tenantID, provider, account, model string) (SubscriptionQuotaStatus, bool) {
	if e == nil {
		return SubscriptionQuotaStatus{}, false
	}
	now := e.nowFn().UTC()
	key := normalizeWindowKeyForTenant(tenantID, provider, account, model)

	e.mu.Lock()
	defer e.mu.Unlock()

	ent, ok := e.entries[key]
	if !ok {
		return SubscriptionQuotaStatus{}, false
	}
	expireWindowLocked(&ent.window, now)
	return ent.statusLocked(now), true
}

// Snapshot returns a deterministic, race-free copy of all tracked
// (tenant, provider, account, model) subscription quota statuses sorted by tuple.
func (e *SubscriptionQuotaEstimator) Snapshot() []SubscriptionQuotaStatus {
	return e.snapshotFiltered(false, "")
}

// SnapshotForTenant returns a deterministic, race-free copy of all tracked
// subscription quota statuses belonging to tenantID.
func (e *SubscriptionQuotaEstimator) SnapshotForTenant(tenantID string) []SubscriptionQuotaStatus {
	return e.snapshotFiltered(true, strings.TrimSpace(tenantID))
}

func (e *SubscriptionQuotaEstimator) snapshotFiltered(filterTenant bool, tenantID string) []SubscriptionQuotaStatus {
	if e == nil {
		return []SubscriptionQuotaStatus{}
	}
	now := e.nowFn().UTC()

	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.entries) == 0 {
		return []SubscriptionQuotaStatus{}
	}
	out := make([]SubscriptionQuotaStatus, 0, len(e.entries))
	for _, ent := range e.entries {
		if filterTenant && ent.window.TenantID != tenantID {
			continue
		}
		expireWindowLocked(&ent.window, now)
		out = append(out, ent.statusLocked(now))
	}
	slices.SortFunc(out, func(a, b SubscriptionQuotaStatus) int {
		if a.TenantID != b.TenantID {
			return strings.Compare(a.TenantID, b.TenantID)
		}
		if a.Provider != b.Provider {
			return strings.Compare(a.Provider, b.Provider)
		}
		if a.Account != b.Account {
			return strings.Compare(a.Account, b.Account)
		}
		return strings.Compare(a.Model, b.Model)
	})
	return out
}

// WindowSnapshots returns the legacy SubscriptionWindowUsage slice derived
// atomically from the estimator's rolling windows.
func (e *SubscriptionQuotaEstimator) WindowSnapshots() []SubscriptionWindowUsage {
	return windowSnapshotsFromStatuses(e.Snapshot())
}

// WindowSnapshotsForTenant returns the legacy SubscriptionWindowUsage slice
// scoped to tenantID.
func (e *SubscriptionQuotaEstimator) WindowSnapshotsForTenant(tenantID string) []SubscriptionWindowUsage {
	return windowSnapshotsFromStatuses(e.SnapshotForTenant(tenantID))
}

func windowSnapshotsFromStatuses(quotas []SubscriptionQuotaStatus) []SubscriptionWindowUsage {
	if len(quotas) == 0 {
		return nil
	}
	out := make([]SubscriptionWindowUsage, 0, len(quotas))
	for _, q := range quotas {
		out = append(out, q.WindowUsage())
	}
	return out
}

// ExportState returns a deterministic persistable copy of all rolling window
// and calibration state.
func (e *SubscriptionQuotaEstimator) ExportState() []PersistedQuotaEntry {
	if e == nil {
		return nil
	}
	now := e.nowFn().UTC()

	e.mu.Lock()
	defer e.mu.Unlock()

	return e.exportStateLocked(now)
}

func (e *SubscriptionQuotaEstimator) exportStateLocked(now time.Time) []PersistedQuotaEntry {
	if len(e.entries) == 0 {
		return nil
	}
	out := make([]PersistedQuotaEntry, 0, len(e.entries))
	for _, ent := range e.entries {
		expireWindowLocked(&ent.window, now)
		var lastTrip *time.Time
		if ent.lastTripAt != nil {
			t := *ent.lastTripAt
			lastTrip = &t
		}
		out = append(out, PersistedQuotaEntry{
			Window:             ent.window,
			CalibrationSamples: ent.calibrationSamples,
			TripCount:          ent.tripCount,
			LastTripAt:         lastTrip,
			LastCooldownSec:    int64(ent.lastCooldown / time.Second),
			Observations:       slices.Clone(ent.observations),
			CapacitySamples:    slices.Clone(ent.capacitySamples),
		})
	}
	slices.SortFunc(out, func(a, b PersistedQuotaEntry) int {
		if a.Window.TenantID != b.Window.TenantID {
			return strings.Compare(a.Window.TenantID, b.Window.TenantID)
		}
		if a.Window.Provider != b.Window.Provider {
			return strings.Compare(a.Window.Provider, b.Window.Provider)
		}
		if a.Window.Account != b.Window.Account {
			return strings.Compare(a.Window.Account, b.Window.Account)
		}
		return strings.Compare(a.Window.Model, b.Window.Model)
	})
	return out
}

// LoadEntries restores persisted calibration and rolling window entries.
func (e *SubscriptionQuotaEstimator) LoadEntries(entries []PersistedQuotaEntry) {
	if e == nil || len(entries) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, pe := range entries {
		key := normalizeWindowKeyForTenant(pe.Window.TenantID, pe.Window.Provider, pe.Window.Account, pe.Window.Model)
		dur := parseWindowDuration(pe.Window.Window, pe.Window.WindowSeconds)
		w := pe.Window
		w.TenantID = key.TenantID
		w.Provider = key.Provider
		w.Account = key.Account
		w.Model = key.Model
		w.BillingMode = ModeSubscription
		w.Window = dur.String()
		w.WindowSeconds = int64(dur / time.Second)
		w.windowDuration = dur

		var capSamples []int64
		for _, v := range pe.CapacitySamples {
			if v > 0 {
				capSamples = append(capSamples, v)
			}
		}
		if len(capSamples) == 0 && len(pe.Observations) > 0 {
			for _, obs := range pe.Observations {
				if obs.TokensConsumedInWindow > 0 {
					capSamples = append(capSamples, obs.TokensConsumedInWindow)
				}
			}
		}
		if len(capSamples) > maxCalibrationHistory {
			capSamples = capSamples[len(capSamples)-maxCalibrationHistory:]
		}
		calSamples := max(pe.CalibrationSamples, len(capSamples))
		obs := slices.Clone(pe.Observations)
		if len(obs) > maxCalibrationHistory {
			obs = obs[len(obs)-maxCalibrationHistory:]
		}
		var lastTrip *time.Time
		if pe.LastTripAt != nil && !pe.LastTripAt.IsZero() {
			t := pe.LastTripAt.UTC()
			lastTrip = &t
		}
		var lastCooldown time.Duration
		if pe.LastCooldownSec > 0 {
			lastCooldown = time.Duration(pe.LastCooldownSec) * time.Second
		}
		e.entries[key] = &quotaEntry{
			window:             w,
			calibrationSamples: calSamples,
			tripCount:          max(pe.TripCount, int64(len(obs))),
			lastTripAt:         lastTrip,
			lastCooldown:       lastCooldown,
			observations:       obs,
			capacitySamples:    capSamples,
		}
	}
}

// LoadLegacyWindows restores older v1 SubscriptionWindowUsage slices that had
// no calibration metadata.
func (e *SubscriptionQuotaEstimator) LoadLegacyWindows(windows []SubscriptionWindowUsage) {
	if e == nil || len(windows) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, w := range windows {
		key := normalizeWindowKeyForTenant(w.TenantID, w.Provider, w.Account, w.Model)
		if _, exists := e.entries[key]; exists {
			continue
		}
		dur := parseWindowDuration(w.Window, w.WindowSeconds)
		cp := w
		cp.TenantID = key.TenantID
		cp.Provider = key.Provider
		cp.Account = key.Account
		cp.Model = key.Model
		cp.BillingMode = ModeSubscription
		cp.Window = dur.String()
		cp.WindowSeconds = int64(dur / time.Second)
		cp.windowDuration = dur
		e.entries[key] = &quotaEntry{window: cp}
	}
}

func parseWindowDuration(raw string, seconds int64) time.Duration {
	if raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			return parsed
		}
	}
	if seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return DefaultSubscriptionWindow
}

func (ent *quotaEntry) statusLocked(now time.Time) SubscriptionQuotaStatus {
	w := ent.window
	var elapsedSec int64
	if w.Active && !w.WindowStartedAt.IsZero() && now.After(w.WindowStartedAt) {
		elapsedSec = int64(now.Sub(w.WindowStartedAt) / time.Second)
	}

	confidence := QuotaConfidenceForSamples(ent.calibrationSamples)
	var capPtr *int64
	var pctPtr *float64

	if ent.calibrationSamples > 0 && len(ent.capacitySamples) > 0 {
		emp := estimateConservativeCapacity(ent.capacitySamples)
		capPtr = &emp
	} else if w.EstimatedWindowTokens > 0 {
		seed := w.EstimatedWindowTokens
		capPtr = &seed
	}

	if capPtr != nil && *capPtr > 0 {
		pct := math.Round((float64(w.TotalTokens)/float64(*capPtr))*10000) / 100
		pctPtr = &pct
	}

	var lastTrip *time.Time
	if ent.lastTripAt != nil {
		t := *ent.lastTripAt
		lastTrip = &t
	}
	var lastCooldownStr string
	var lastCooldownSec int64
	if ent.lastCooldown > 0 {
		lastCooldownStr = ent.lastCooldown.Truncate(time.Second).String()
		lastCooldownSec = int64(ent.lastCooldown / time.Second)
	}

	return SubscriptionQuotaStatus{
		TenantID:                      w.TenantID,
		Provider:                      w.Provider,
		Account:                       w.Account,
		Model:                         w.Model,
		BillingMode:                   ModeSubscription,
		Window:                        w.Window,
		WindowSeconds:                 w.WindowSeconds,
		WindowStartedAt:               w.WindowStartedAt,
		WindowResetsAt:                w.WindowResetsAt,
		WindowElapsedSeconds:          elapsedSec,
		Active:                        w.Active,
		InputTokens:                   w.InputTokens,
		OutputTokens:                  w.OutputTokens,
		CacheReadTokens:               w.CacheReadTokens,
		CacheWriteTokens:              w.CacheWriteTokens,
		TokensConsumedInWindow:        w.TotalTokens,
		TotalTokens:                   w.TotalTokens,
		Requests:                      w.Requests,
		EstimatedWindowTokens:         w.EstimatedWindowTokens,
		EstimatedWindowCapacityTokens: capPtr,
		EstimatedQuotaUsedPct:         pctPtr,
		CalibrationSamples:            ent.calibrationSamples,
		Confidence:                    confidence,
		TripCount:                     ent.tripCount,
		LastTripAt:                    lastTrip,
		LastObservedCooldown:          lastCooldownStr,
		LastObservedCooldownSeconds:   lastCooldownSec,
		RecentTrips:                   slices.Clone(ent.observations),
		UpdatedAt:                     w.UpdatedAt,
	}
}

func estimateConservativeCapacity(samples []int64) int64 {
	if len(samples) == 0 {
		return 0
	}
	ewma := float64(samples[0])
	for _, s := range samples[1:] {
		ewma = calibrationEWMAAlpha*float64(s) + (1-calibrationEWMAAlpha)*ewma
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	p25 := percentileInt64(sorted, calibrationPercentileP)
	est := math.Round(math.Min(p25, ewma))
	if est < 1 {
		return 1
	}
	return int64(est)
}

func percentileInt64(sorted []int64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return float64(sorted[0])
	}
	clamped := min(max(p, 0), 100)
	rank := (clamped / 100.0) * float64(len(sorted)-1)
	lo := int(math.Floor(rank))
	hi := int(math.Ceil(rank))
	if lo == hi {
		return float64(sorted[lo])
	}
	return float64(sorted[lo]) + float64(sorted[hi]-sorted[lo])*(rank-float64(lo))
}

func (e *SubscriptionQuotaEstimator) loadFromFile() error {
	b, err := os.ReadFile(e.stateFile) // #nosec G304 -- operator-configured state file
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("quota estimator state file: %w", err)
	}
	if len(strings.TrimSpace(string(b))) == 0 {
		return nil
	}
	var st PersistedQuotaEstimatorState
	if err := json.Unmarshal(b, &st); err != nil {
		return fmt.Errorf("quota estimator state file %s: %w", e.stateFile, err)
	}
	e.LoadEntries(st.Entries)
	return nil
}

func (e *SubscriptionQuotaEstimator) saveToFileLocked() {
	if e.stateFile == "" {
		return
	}
	st := PersistedQuotaEstimatorState{
		Version: 1,
		Entries: e.exportStateLocked(e.nowFn().UTC()),
	}
	if err := WriteJSONAtomic(e.stateFile, st, ".quota-state-*.tmp"); err != nil {
		e.log.Warn("quota estimator state save failed", slog.String("path", e.stateFile), slog.String("error", err.Error()))
	}
}

// WriteJSONAtomic marshals v as indented JSON and atomically replaces path via
// a 0600 temporary file in the same directory.
func WriteJSONAtomic(path string, v any, tmpPattern string) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, tmpPattern)
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		cleanup()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		return fmt.Errorf("rename temp file: %w", err)
	}
	return nil
}

// IsUpstreamQuotaTrip reports whether an upstream HTTP status code and error
// body snippet represent a real 429 / RESOURCE_EXHAUSTED quota exhaustion event.
func IsUpstreamQuotaTrip(statusCode int, bodySnippet string) bool {
	if statusCode == http.StatusTooManyRequests {
		return true
	}
	if statusCode < 400 {
		return false
	}
	lower := strings.ToLower(bodySnippet)
	return strings.Contains(lower, "resource_exhausted") ||
		strings.Contains(lower, "resource exhausted") ||
		strings.Contains(lower, "quota_exceeded") ||
		strings.Contains(lower, "quota exceeded")
}

// ParseRetryAfter parses an HTTP Retry-After header (delta-seconds or HTTP-date)
// relative to now, returning fallback when empty or unparseable.
func ParseRetryAfter(headerVal string, now time.Time, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(headerVal)
	if raw == "" {
		return fallback
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if fsecs, err := strconv.ParseFloat(raw, 64); err == nil && fsecs > 0 && !math.IsNaN(fsecs) && !math.IsInf(fsecs, 0) {
		return time.Duration(math.Ceil(fsecs)) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		if now.IsZero() {
			now = time.Now().UTC()
		}
		if d := when.Sub(now); d > 0 {
			return d.Truncate(time.Second)
		}
	}
	return fallback
}

package billing

import (
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultSubscriptionWindow is the fallback rolling token window duration
	// used when a subscription-billed provider omits subscription_window.
	DefaultSubscriptionWindow = 5 * time.Hour

	// DefaultAccountLabel is the default non-secret account label used in
	// per-(provider, account, model) rolling windows when account is omitted.
	DefaultAccountLabel = "default"
)

// SubjectUsage records cumulative usage, overrides, and stop status for one
// job, workstream, principal, or session. CostUSD is non-nil only when
// API-billed usage has been recorded; subscription and local providers
// omit/null CostUSD.
type SubjectUsage struct {
	ID               string    `json:"id"`
	TenantID         string    `json:"tenant_id,omitempty"`
	Scope            string    `json:"scope"` // "job", "workstream", "principal", or "session"
	WorkstreamID     string    `json:"workstream_id,omitempty"`
	Principal        string    `json:"principal,omitempty"`
	DelegatedBy      string    `json:"delegated_by,omitempty"`
	SessionID        string    `json:"session_id,omitempty"`
	SessionMode      string    `json:"session_mode,omitempty"`
	BillingMode      Mode      `json:"billing_mode,omitempty"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	CacheReadTokens  int64     `json:"cache_read_tokens"`
	CacheWriteTokens int64     `json:"cache_write_tokens"`
	TotalTokens      int64     `json:"total_tokens"`
	CostUSD          *float64  `json:"cost_usd,omitempty"`
	Requests         int64     `json:"requests"`
	LimitUSD         float64   `json:"limit_usd"`
	LimitTokens      int64     `json:"limit_tokens"`
	GrantLimitUSD    float64   `json:"grant_limit_usd,omitempty"`
	GrantLimitTokens int64     `json:"grant_limit_tokens,omitempty"`
	OverrideUSD      float64   `json:"override_usd"`
	OverrideTokens   int64     `json:"override_tokens"`
	SoftWarned       bool      `json:"soft_warned"`
	RunawayLocked    bool      `json:"runaway_locked"`
	Blocked          bool      `json:"blocked"`
	StopReason       string    `json:"stop_reason,omitempty"`
	Breaches         int64     `json:"breaches"`
	LastBreachAt     time.Time `json:"last_breach_at,omitzero"`
	UpdatedAt        time.Time `json:"updated_at,omitzero"`
}

// CostUSDValue returns the recorded API USD cost, or 0 when CostUSD is nil
// (subscription or local billing modes).
func (u SubjectUsage) CostUSDValue() float64 {
	if u.CostUSD == nil {
		return 0
	}
	return *u.CostUSD
}

// CloneFloat64Ptr deep-copies a nullable float64 pointer.
func CloneFloat64Ptr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// TokenWindowKey uniquely identifies one subscription provider's rolling token
// accounting bucket: (tenant, provider, account, model).
type TokenWindowKey struct {
	TenantID string `json:"tenant_id,omitempty"`
	Provider string `json:"provider"`
	Account  string `json:"account"`
	Model    string `json:"model"`
}

// SubscriptionWindowUsage tracks rolling token consumption for one
// (tenant, provider, account, model) tuple under a subscription billing_mode.
// CostUSD is intentionally absent so subscription telemetry never reports a
// fake USD spend.
type SubscriptionWindowUsage struct {
	TenantID              string    `json:"tenant_id,omitempty"`
	Provider              string    `json:"provider"`
	Account               string    `json:"account"`
	Model                 string    `json:"model"`
	BillingMode           Mode      `json:"billing_mode"`
	Window                string    `json:"window"`
	WindowSeconds         int64     `json:"window_seconds"`
	WindowStartedAt       time.Time `json:"window_started_at,omitzero"`
	WindowResetsAt        time.Time `json:"window_resets_at,omitzero"`
	Active                bool      `json:"active"`
	InputTokens           int64     `json:"input_tokens"`
	OutputTokens          int64     `json:"output_tokens"`
	CacheReadTokens       int64     `json:"cache_read_tokens"`
	CacheWriteTokens      int64     `json:"cache_write_tokens"`
	TotalTokens           int64     `json:"total_tokens"`
	EstimatedWindowTokens int64     `json:"estimated_window_tokens,omitempty"`
	Requests              int64     `json:"requests"`
	UpdatedAt             time.Time `json:"updated_at,omitzero"`

	windowDuration time.Duration
}

// RollingWindowTracker maintains thread-safe per-(provider, account, model)
// rolling token windows for subscription-billed providers.
type RollingWindowTracker struct {
	mu      sync.Mutex
	nowFn   func() time.Time
	windows map[TokenWindowKey]*SubscriptionWindowUsage
}

// NewRollingWindowTracker creates a rolling token window tracker using nowFn
// (defaulting to time.Now when nil).
func NewRollingWindowTracker(nowFn func() time.Time) *RollingWindowTracker {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &RollingWindowTracker{
		nowFn:   nowFn,
		windows: map[TokenWindowKey]*SubscriptionWindowUsage{},
	}
}

func normalizeWindowKeyForTenant(tenantID, provider, account, model string) TokenWindowKey {
	t := strings.TrimSpace(tenantID)
	p := strings.TrimSpace(provider)
	if p == "" {
		p = "default"
	}
	a := strings.TrimSpace(account)
	if a == "" {
		a = DefaultAccountLabel
	}
	m := strings.TrimSpace(model)
	if m == "" {
		m = "unknown"
	}
	return TokenWindowKey{TenantID: t, Provider: p, Account: a, Model: m}
}

// Record accumulates usage tokens into the active (provider, account, model)
// rolling window for the default/unscoped tenant, resetting the window
// automatically once window elapses.
func (t *RollingWindowTracker) Record(provider, account, model string, window time.Duration, estimatedWindowTokens int64, usage UsageTokens) SubscriptionWindowUsage {
	return t.RecordForTenant("", provider, account, model, window, estimatedWindowTokens, usage)
}

// RecordForTenant accumulates usage tokens into the active
// (tenant, provider, account, model) rolling window, resetting the window
// automatically once window elapses.
func (t *RollingWindowTracker) RecordForTenant(tenantID, provider, account, model string, window time.Duration, estimatedWindowTokens int64, usage UsageTokens) SubscriptionWindowUsage {
	if window <= 0 {
		window = DefaultSubscriptionWindow
	}
	now := t.nowFn().UTC()
	key := normalizeWindowKeyForTenant(tenantID, provider, account, model)

	t.mu.Lock()
	defer t.mu.Unlock()

	w, ok := t.windows[key]
	if !ok {
		w = &SubscriptionWindowUsage{
			TenantID:        key.TenantID,
			Provider:        key.Provider,
			Account:         key.Account,
			Model:           key.Model,
			BillingMode:     ModeSubscription,
			Window:          window.String(),
			WindowSeconds:   int64(window / time.Second),
			WindowStartedAt: now,
			WindowResetsAt:  now.Add(window),
			Active:          true,
			windowDuration:  window,
		}
		t.windows[key] = w
	} else {
		if w.windowDuration != window {
			w.windowDuration = window
			w.Window = window.String()
			w.WindowSeconds = int64(window / time.Second)
			if !w.WindowStartedAt.IsZero() {
				w.WindowResetsAt = w.WindowStartedAt.Add(window)
			}
		}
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
	}
	w.InputTokens += usage.InputTokens
	w.OutputTokens += usage.OutputTokens
	w.CacheReadTokens += usage.CacheReadTokens
	w.CacheWriteTokens += usage.CacheWriteTokens
	w.TotalTokens += usage.Total()
	w.Requests++
	if estimatedWindowTokens > 0 {
		w.EstimatedWindowTokens = estimatedWindowTokens
	}
	w.UpdatedAt = now
	return *w
}

// LookupForTenant returns the current rolling window state for a specific
// (tenant, provider, account, model) bucket, resetting it if elapsed.
func (t *RollingWindowTracker) LookupForTenant(tenantID, provider, account, model string) (SubscriptionWindowUsage, bool) {
	if t == nil {
		return SubscriptionWindowUsage{}, false
	}
	now := t.nowFn().UTC()
	key := normalizeWindowKeyForTenant(tenantID, provider, account, model)

	t.mu.Lock()
	defer t.mu.Unlock()

	w, ok := t.windows[key]
	if !ok {
		return SubscriptionWindowUsage{}, false
	}
	expireWindowLocked(w, now)
	return *w, true
}

// Snapshot returns a deterministic copy of all tracked subscription windows,
// resetting any window whose duration has elapsed as of nowFn().
func (t *RollingWindowTracker) Snapshot() []SubscriptionWindowUsage {
	return t.snapshotFiltered(false, "")
}

// SnapshotForTenant returns a deterministic copy of all tracked subscription
// windows belonging to tenantID.
func (t *RollingWindowTracker) SnapshotForTenant(tenantID string) []SubscriptionWindowUsage {
	return t.snapshotFiltered(true, strings.TrimSpace(tenantID))
}

func (t *RollingWindowTracker) snapshotFiltered(filterTenant bool, tenantID string) []SubscriptionWindowUsage {
	if t == nil {
		return nil
	}
	now := t.nowFn().UTC()

	t.mu.Lock()
	defer t.mu.Unlock()

	if len(t.windows) == 0 {
		return nil
	}
	out := make([]SubscriptionWindowUsage, 0, len(t.windows))
	for _, w := range t.windows {
		if filterTenant && w.TenantID != tenantID {
			continue
		}
		expireWindowLocked(w, now)
		out = append(out, *w)
	}
	if len(out) == 0 {
		return nil
	}
	slices.SortFunc(out, func(a, b SubscriptionWindowUsage) int {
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

// Load restores persisted rolling windows into the tracker.
func (t *RollingWindowTracker) Load(windows []SubscriptionWindowUsage) {
	if t == nil || len(windows) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, w := range windows {
		key := normalizeWindowKeyForTenant(w.TenantID, w.Provider, w.Account, w.Model)
		dur := DefaultSubscriptionWindow
		if w.Window != "" {
			if parsed, err := time.ParseDuration(w.Window); err == nil && parsed > 0 {
				dur = parsed
			}
		} else if w.WindowSeconds > 0 {
			dur = time.Duration(w.WindowSeconds) * time.Second
		}
		cp := w
		cp.TenantID = key.TenantID
		cp.Provider = key.Provider
		cp.Account = key.Account
		cp.Model = key.Model
		cp.BillingMode = ModeSubscription
		cp.Window = dur.String()
		cp.WindowSeconds = int64(dur / time.Second)
		cp.windowDuration = dur
		t.windows[key] = &cp
	}
}

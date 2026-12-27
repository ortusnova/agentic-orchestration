package egress

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

const (
	// StopReasonHeader is returned on HTTP 429 fail-closed quota/watchdog stops.
	StopReasonHeader = "X-Egress-Stop-Reason"
	// StopReasonQuotaExceeded indicates a hard token or USD ceiling was reached.
	StopReasonQuotaExceeded = "quota_exceeded"
	// StopReasonRunawayLoop indicates the sliding-window rate or identical-loop watchdog tripped.
	StopReasonRunawayLoop = "runaway_loop"

	// UsagePath serves authenticated live spend & quota inspection.
	UsagePath = "/v1/usage"
	// BudgetOverridePath accepts authenticated operator budget grants & runaway resets.
	BudgetOverridePath = "/v1/budget-override"

	// DefaultSubscriptionWindow is the fallback rolling token window duration
	// used when a subscription-billed provider omits subscription_window.
	DefaultSubscriptionWindow = billing.DefaultSubscriptionWindow

	// DefaultAccountLabel is the default non-secret account label used in
	// per-(provider, account, model) rolling windows when account is omitted.
	DefaultAccountLabel = billing.DefaultAccountLabel
)

// QuotaLimits configures per-job, per-workstream, per-principal, and
// per-session ceilings and runaway detection.
type QuotaLimits struct {
	JobMaxUSD                float64       `json:"job_max_usd"`
	JobSoftUSD               float64       `json:"job_soft_usd"`
	JobMaxTokens             int64         `json:"job_max_tokens"`
	WorkstreamMaxUSD         float64       `json:"workstream_max_usd"`
	WorkstreamSoftUSD        float64       `json:"workstream_soft_usd"`
	WorkstreamMaxTokens      int64         `json:"workstream_max_tokens"`
	PrincipalMaxUSD          float64       `json:"principal_max_usd,omitempty"`
	PrincipalSoftUSD         float64       `json:"principal_soft_usd,omitempty"`
	PrincipalMaxTokens       int64         `json:"principal_max_tokens,omitempty"`
	SessionMaxUSD            float64       `json:"session_max_usd,omitempty"`
	SessionSoftUSD           float64       `json:"session_soft_usd,omitempty"`
	SessionMaxTokens         int64         `json:"session_max_tokens,omitempty"`
	MaxRequestsPerMin        int           `json:"max_requests_per_min"`
	MaxIdenticalLoops        int           `json:"max_identical_loops"`
	EnforceRollingWindowCaps bool          `json:"enforce_rolling_window_caps,omitempty"`
	RollingWindowHardCapPct  float64       `json:"rolling_window_hard_cap_pct,omitempty"`
	Window                   time.Duration `json:"-"`
}

// SubjectUsage records cumulative usage, overrides, and stop status for one
// job, workstream, principal, or session. CostUSD is non-nil only when
// API-billed usage has been recorded; subscription and local providers
// omit/null CostUSD.
type SubjectUsage = billing.SubjectUsage

func cloneFloat64Ptr(p *float64) *float64 {
	return billing.CloneFloat64Ptr(p)
}

func cloneSubjectUsage(u *SubjectUsage) SubjectUsage {
	if u == nil {
		return SubjectUsage{}
	}
	cp := *u
	cp.CostUSD = cloneFloat64Ptr(u.CostUSD)
	return cp
}

// TokenWindowKey uniquely identifies one subscription provider's rolling token
// accounting bucket: (provider, account, model).
type TokenWindowKey = billing.TokenWindowKey

// SubscriptionWindowUsage tracks rolling token consumption for one
// (provider, account, model) tuple under a subscription billing_mode.
// CostUSD is intentionally absent so subscription telemetry never reports a
// fake USD spend.
type SubscriptionWindowUsage = billing.SubscriptionWindowUsage

// RollingWindowTracker maintains thread-safe per-(provider, account, model)
// rolling token windows for subscription-billed providers.
type RollingWindowTracker = billing.RollingWindowTracker

// NewRollingWindowTracker creates a rolling token window tracker using nowFn
// (defaulting to time.Now when nil).
func NewRollingWindowTracker(nowFn func() time.Time) *RollingWindowTracker {
	return billing.NewRollingWindowTracker(nowFn)
}

// OverrideRecord is one audited operator budget-override or runaway-reset event.
type OverrideRecord struct {
	TenantID     string    `json:"tenant_id,omitempty"`
	Scope        string    `json:"scope"`
	ID           string    `json:"id"`
	AddUSD       float64   `json:"add_usd,omitempty"`
	AddTokens    int64     `json:"add_tokens,omitempty"`
	ResetRunaway bool      `json:"reset_runaway,omitempty"`
	Operator     string    `json:"operator"`
	Reason       string    `json:"reason"`
	At           time.Time `json:"at"`
}

// BudgetOverrideRequest is the JSON payload for POST /v1/budget-override.
type BudgetOverrideRequest struct {
	TenantID     string  `json:"tenant_id,omitempty"`
	Job          string  `json:"job,omitempty"`
	WorkstreamID string  `json:"workstream_id,omitempty"`
	Principal    string  `json:"principal,omitempty"`
	SessionID    string  `json:"session_id,omitempty"`
	AddUSD       float64 `json:"add_usd,omitempty"`
	AddTokens    int64   `json:"add_tokens,omitempty"`
	ResetRunaway bool    `json:"reset_runaway,omitempty"`
	Operator     string  `json:"operator"`
	Reason       string  `json:"reason"`
}

// UsageSnapshot is the JSON response for GET /v1/usage.
type UsageSnapshot struct {
	PricingVersion      string                             `json:"pricing_version"`
	Defaults            QuotaLimits                        `json:"defaults"`
	Jobs                map[string]SubjectUsage            `json:"jobs"`
	Workstreams         map[string]SubjectUsage            `json:"workstreams"`
	Principals          map[string]SubjectUsage            `json:"principals,omitempty"`
	Sessions            map[string]SubjectUsage            `json:"sessions,omitempty"`
	Overrides           []OverrideRecord                   `json:"overrides"`
	BillingModes        map[string]BillingModeUsageSummary `json:"billing_modes"`
	SubscriptionWindows []SubscriptionWindowUsage          `json:"subscription_windows,omitempty"`
	SubscriptionQuotas  []SubscriptionQuotaStatus          `json:"subscription_quotas"`
}

// Breach describes why an LLM request was refused fail-closed before dialing upstream.
type Breach struct {
	StopReason   string   `json:"stop_reason"`
	TenantID     string   `json:"tenant_id,omitempty"`
	Scope        string   `json:"scope"`
	SubjectID    string   `json:"subject_id"`
	Job          string   `json:"job"`
	WorkstreamID string   `json:"workstream_id"`
	Principal    string   `json:"principal,omitempty"`
	SessionID    string   `json:"session_id,omitempty"`
	SpendUSD     *float64 `json:"spend_usd,omitempty"`
	LimitUSD     float64  `json:"limit_usd"`
	TotalTokens  int64    `json:"total_tokens"`
	LimitTokens  int64    `json:"limit_tokens"`
	Message      string   `json:"message"`
}

func tenantScopeKey(tenantID, id string) string {
	t := strings.TrimSpace(tenantID)
	if t == "" {
		return id
	}
	return t + "\x00" + id
}

func snapshotMapKey(tenantFilter string, u *SubjectUsage) string {
	if strings.TrimSpace(tenantFilter) != "" || strings.TrimSpace(u.TenantID) == "" {
		return u.ID
	}
	return u.TenantID + "/" + u.ID
}

type runawayState struct {
	timestamps        []time.Time
	lastReqHash       string
	identicalReqCount int
	lastErrHash       string
	identicalErrCount int
}

type persistedQuotaState struct {
	Version             int                                 `json:"version"`
	Jobs                map[string]*SubjectUsage            `json:"jobs"`
	Workstreams         map[string]*SubjectUsage            `json:"workstreams"`
	Principals          map[string]*SubjectUsage            `json:"principals,omitempty"`
	Sessions            map[string]*SubjectUsage            `json:"sessions,omitempty"`
	Overrides           []OverrideRecord                    `json:"overrides"`
	BillingModes        map[string]*BillingModeUsageSummary `json:"billing_modes,omitempty"`
	SubscriptionWindows []SubscriptionWindowUsage           `json:"subscription_windows,omitempty"`
	SubscriptionQuotas  []PersistedQuotaEntry               `json:"subscription_quotas,omitempty"`
}

type responseRecord struct {
	Grant                 Grant
	Usage                 UsageTokens
	CostUSD               *float64
	BillingMode           GatewayBillingMode
	Provider              string
	Account               string
	Model                 string
	SubscriptionWindow    time.Duration
	EstimatedWindowTokens int64
	StatusCode            int
	ErrHash               string
	QuotaTrip             bool
	ObservedCooldown      time.Duration
	Internal              bool
}

type quotaStore struct {
	limits         QuotaLimits
	stateFile      string
	pricingVersion string
	log            *slog.Logger
	nowFn          func() time.Time

	mu                    sync.Mutex
	jobs                  map[string]*SubjectUsage
	workstreams           map[string]*SubjectUsage
	principals            map[string]*SubjectUsage
	sessions              map[string]*SubjectUsage
	overrides             []OverrideRecord
	runaway               map[string]*runawayState
	billingModes          map[GatewayBillingMode]*BillingModeUsageSummary
	billingModeJobs       map[GatewayBillingMode]map[string]struct{}
	tenantBillingModes    map[string]map[GatewayBillingMode]*BillingModeUsageSummary
	tenantBillingModeJobs map[string]map[GatewayBillingMode]map[string]struct{}
	estimator             *SubscriptionQuotaEstimator
}

func newQuotaStore(limits QuotaLimits, stateFile, pricingVersion string, nowFn func() time.Time, log *slog.Logger) (*quotaStore, error) {
	if limits.Window <= 0 {
		limits.Window = time.Minute
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	est, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		Now:    nowFn,
		Logger: log,
	})
	if err != nil {
		return nil, err
	}
	s := &quotaStore{
		limits:                limits,
		stateFile:             stateFile,
		pricingVersion:        pricingVersion,
		log:                   log,
		nowFn:                 nowFn,
		jobs:                  map[string]*SubjectUsage{},
		workstreams:           map[string]*SubjectUsage{},
		principals:            map[string]*SubjectUsage{},
		sessions:              map[string]*SubjectUsage{},
		runaway:               map[string]*runawayState{},
		billingModes:          map[GatewayBillingMode]*BillingModeUsageSummary{},
		billingModeJobs:       map[GatewayBillingMode]map[string]struct{}{},
		tenantBillingModes:    map[string]map[GatewayBillingMode]*BillingModeUsageSummary{},
		tenantBillingModeJobs: map[string]map[GatewayBillingMode]map[string]struct{}{},
		estimator:             est,
	}
	if stateFile != "" {
		if err := s.load(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *quotaStore) load() error {
	b, err := os.ReadFile(s.stateFile) // #nosec G304 -- the configuration names the file
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("llm state file: %w", err)
	}
	if len(strings.TrimSpace(string(b))) == 0 {
		return nil
	}
	var st persistedQuotaState
	if err := json.Unmarshal(b, &st); err != nil {
		return fmt.Errorf("llm state file %s: %w", s.stateFile, err)
	}
	s.jobs = map[string]*SubjectUsage{}
	s.workstreams = map[string]*SubjectUsage{}
	s.principals = map[string]*SubjectUsage{}
	s.sessions = map[string]*SubjectUsage{}
	s.overrides = st.Overrides
	if len(st.SubscriptionQuotas) > 0 {
		s.estimator.LoadEntries(st.SubscriptionQuotas)
	}
	if len(st.SubscriptionWindows) > 0 {
		s.estimator.LoadLegacyWindows(st.SubscriptionWindows)
	}
	for rawKey, u := range st.Jobs {
		if u == nil {
			continue
		}
		if u.ID == "" {
			u.ID = rawKey
		}
		u.TenantID = strings.TrimSpace(u.TenantID)
		u.Scope = "job"
		if u.BillingMode != "" {
			u.BillingMode = u.BillingMode.Normalize()
		}
		s.refreshSubjectLocked(u)
		s.jobs[tenantScopeKey(u.TenantID, u.ID)] = u
	}
	for rawKey, u := range st.Workstreams {
		if u == nil {
			continue
		}
		if u.ID == "" {
			u.ID = rawKey
		}
		u.TenantID = strings.TrimSpace(u.TenantID)
		u.Scope = "workstream"
		if u.BillingMode != "" {
			u.BillingMode = u.BillingMode.Normalize()
		}
		s.refreshSubjectLocked(u)
		s.workstreams[tenantScopeKey(u.TenantID, u.ID)] = u
	}
	for rawKey, u := range st.Principals {
		if u == nil {
			continue
		}
		if u.ID == "" {
			u.ID = rawKey
		}
		u.TenantID = strings.TrimSpace(u.TenantID)
		u.Scope = "principal"
		if u.Principal == "" {
			u.Principal = u.ID
		}
		if u.BillingMode != "" {
			u.BillingMode = u.BillingMode.Normalize()
		}
		s.refreshSubjectLocked(u)
		s.principals[tenantScopeKey(u.TenantID, u.ID)] = u
	}
	for rawKey, u := range st.Sessions {
		if u == nil {
			continue
		}
		if u.ID == "" {
			u.ID = rawKey
		}
		u.TenantID = strings.TrimSpace(u.TenantID)
		u.Scope = "session"
		if u.SessionID == "" {
			u.SessionID = u.ID
		}
		if u.BillingMode != "" {
			u.BillingMode = u.BillingMode.Normalize()
		}
		s.refreshSubjectLocked(u)
		s.sessions[tenantScopeKey(u.TenantID, u.ID)] = u
	}
	if len(st.BillingModes) > 0 {
		for k, bm := range st.BillingModes {
			if bm == nil {
				continue
			}
			mode := bm.BillingMode
			if mode == "" {
				mode = GatewayBillingMode(k)
			}
			mode = mode.Normalize()
			cp := bm.Clone()
			cp.BillingMode = mode
			if mode != BillingAPI {
				cp.CostUSD = nil
			}
			s.billingModes[mode] = &cp
		}
		for id, u := range s.jobs {
			mode := u.BillingMode.Normalize()
			if u.BillingMode == "" {
				mode = BillingAPI
			}
			if s.billingModeJobs[mode] == nil {
				s.billingModeJobs[mode] = map[string]struct{}{}
			}
			s.billingModeJobs[mode][id] = struct{}{}
		}
	} else {
		for id, u := range s.jobs {
			mode := u.BillingMode.Normalize()
			if u.BillingMode == "" {
				mode = BillingAPI
			}
			s.accumulateBillingModeLocked(u.TenantID, mode, id, UsageTokens{
				InputTokens:      u.InputTokens,
				OutputTokens:     u.OutputTokens,
				CacheReadTokens:  u.CacheReadTokens,
				CacheWriteTokens: u.CacheWriteTokens,
			}, u.Requests, u.CostUSD)
		}
	}
	return nil
}

func (s *quotaStore) accumulateBillingModeLocked(tenantID string, mode GatewayBillingMode, jobID string, usage UsageTokens, requests int64, costUSD *float64) {
	mode = mode.Normalize()
	bm, ok := s.billingModes[mode]
	if !ok {
		bm = &BillingModeUsageSummary{BillingMode: mode}
		s.billingModes[mode] = bm
	}
	bm.InputTokens += usage.InputTokens
	bm.OutputTokens += usage.OutputTokens
	bm.CacheReadTokens += usage.CacheReadTokens
	bm.CacheWriteTokens += usage.CacheWriteTokens
	bm.TotalTokens += usage.Total()
	bm.Requests += requests
	if mode == BillingAPI && costUSD != nil {
		var cur float64
		if bm.CostUSD != nil {
			cur = *bm.CostUSD
		}
		next := cur + *costUSD
		bm.CostUSD = &next
	}
	if jobID != "" {
		if s.billingModeJobs[mode] == nil {
			s.billingModeJobs[mode] = map[string]struct{}{}
		}
		s.billingModeJobs[mode][jobID] = struct{}{}
		bm.JobCount = len(s.billingModeJobs[mode])
	}
	tid := strings.TrimSpace(tenantID)
	if tid != "" {
		if s.tenantBillingModes[tid] == nil {
			s.tenantBillingModes[tid] = map[GatewayBillingMode]*BillingModeUsageSummary{}
		}
		tbm, ok := s.tenantBillingModes[tid][mode]
		if !ok {
			tbm = &BillingModeUsageSummary{BillingMode: mode}
			s.tenantBillingModes[tid][mode] = tbm
		}
		tbm.InputTokens += usage.InputTokens
		tbm.OutputTokens += usage.OutputTokens
		tbm.CacheReadTokens += usage.CacheReadTokens
		tbm.CacheWriteTokens += usage.CacheWriteTokens
		tbm.TotalTokens += usage.Total()
		tbm.Requests += requests
		if mode == BillingAPI && costUSD != nil {
			var cur float64
			if tbm.CostUSD != nil {
				cur = *tbm.CostUSD
			}
			next := cur + *costUSD
			tbm.CostUSD = &next
		}
		if jobID != "" {
			if s.tenantBillingModeJobs[tid] == nil {
				s.tenantBillingModeJobs[tid] = map[GatewayBillingMode]map[string]struct{}{}
			}
			if s.tenantBillingModeJobs[tid][mode] == nil {
				s.tenantBillingModeJobs[tid][mode] = map[string]struct{}{}
			}
			s.tenantBillingModeJobs[tid][mode][jobID] = struct{}{}
			tbm.JobCount = len(s.tenantBillingModeJobs[tid][mode])
		}
	}
}

func (s *quotaStore) saveLocked() {
	if s.stateFile == "" {
		return
	}
	bms := make(map[string]*BillingModeUsageSummary, len(s.billingModes))
	for mode, bm := range s.billingModes {
		cp := bm.Clone()
		if jobs := s.billingModeJobs[mode]; len(jobs) > 0 {
			cp.JobCount = len(jobs)
		}
		bms[string(mode)] = &cp
	}
	st := persistedQuotaState{
		Version:             2,
		Jobs:                s.jobs,
		Workstreams:         s.workstreams,
		Principals:          s.principals,
		Sessions:            s.sessions,
		Overrides:           s.overrides,
		BillingModes:        bms,
		SubscriptionWindows: s.estimator.WindowSnapshots(),
		SubscriptionQuotas:  s.estimator.ExportState(),
	}
	if err := WriteJSONAtomic(s.stateFile, st, ".llm-state-*.tmp"); err != nil {
		s.log.Warn("llm state save failed", slog.String("error", err.Error()))
	}
}

func (s *quotaStore) jobLocked(tenantID, job, ws string) *SubjectUsage {
	tenantID = strings.TrimSpace(tenantID)
	key := tenantScopeKey(tenantID, job)
	u, ok := s.jobs[key]
	if !ok {
		u = &SubjectUsage{ID: job, TenantID: tenantID, Scope: "job", WorkstreamID: ws}
		s.jobs[key] = u
	} else if u.WorkstreamID == "" && ws != "" {
		u.WorkstreamID = ws
	}
	s.refreshSubjectLocked(u)
	return u
}

func (s *quotaStore) workstreamLocked(tenantID, ws string) *SubjectUsage {
	tenantID = strings.TrimSpace(tenantID)
	key := tenantScopeKey(tenantID, ws)
	u, ok := s.workstreams[key]
	if !ok {
		u = &SubjectUsage{ID: ws, TenantID: tenantID, Scope: "workstream", WorkstreamID: ws}
		s.workstreams[key] = u
	}
	s.refreshSubjectLocked(u)
	return u
}

func (s *quotaStore) principalLocked(tenantID, principal string, grant Grant) *SubjectUsage {
	tenantID = strings.TrimSpace(tenantID)
	key := tenantScopeKey(tenantID, principal)
	u, ok := s.principals[key]
	if !ok {
		u = &SubjectUsage{ID: principal, TenantID: tenantID, Scope: "principal", Principal: principal}
		s.principals[key] = u
	}
	if grant.DelegatedBy != "" && u.DelegatedBy == "" {
		u.DelegatedBy = grant.DelegatedBy
	}
	if grant.PrincipalMaxUSD > 0 {
		u.GrantLimitUSD = tightestPositiveFloat(u.GrantLimitUSD, grant.PrincipalMaxUSD)
	}
	if grant.PrincipalMaxTokens > 0 {
		u.GrantLimitTokens = tightestPositiveInt64(u.GrantLimitTokens, grant.PrincipalMaxTokens)
	}
	s.refreshSubjectLocked(u)
	return u
}

func (s *quotaStore) sessionLocked(tenantID, sessionID string, grant Grant) *SubjectUsage {
	tenantID = strings.TrimSpace(tenantID)
	key := tenantScopeKey(tenantID, sessionID)
	u, ok := s.sessions[key]
	if !ok {
		u = &SubjectUsage{ID: sessionID, TenantID: tenantID, Scope: "session", SessionID: sessionID}
		s.sessions[key] = u
	}
	if grant.Principal != "" && u.Principal == "" {
		u.Principal = grant.Principal
	}
	if grant.DelegatedBy != "" && u.DelegatedBy == "" {
		u.DelegatedBy = grant.DelegatedBy
	}
	if mode := grant.EffectiveSessionMode(); mode != "" && u.SessionMode == "" {
		u.SessionMode = mode
	}
	if grant.SessionMaxUSD > 0 {
		u.GrantLimitUSD = tightestPositiveFloat(u.GrantLimitUSD, grant.SessionMaxUSD)
	}
	if grant.SessionMaxTokens > 0 {
		u.GrantLimitTokens = tightestPositiveInt64(u.GrantLimitTokens, grant.SessionMaxTokens)
	}
	s.refreshSubjectLocked(u)
	return u
}

func tightestPositiveFloat(a, b float64) float64 {
	switch {
	case a > 0 && b > 0:
		return min(a, b)
	case a > 0:
		return a
	case b > 0:
		return b
	default:
		return 0
	}
}

func tightestPositiveInt64(a, b int64) int64 {
	switch {
	case a > 0 && b > 0:
		return min(a, b)
	case a > 0:
		return a
	case b > 0:
		return b
	default:
		return 0
	}
}

func (s *quotaStore) effectiveLimits(scope string, u *SubjectUsage) (maxUSD float64, maxTokens int64, softUSD float64) {
	switch scope {
	case "workstream":
		if s.limits.WorkstreamMaxUSD > 0 {
			maxUSD = s.limits.WorkstreamMaxUSD + u.OverrideUSD
		}
		if s.limits.WorkstreamMaxTokens > 0 {
			maxTokens = s.limits.WorkstreamMaxTokens + u.OverrideTokens
		}
		softUSD = s.limits.WorkstreamSoftUSD
	case "principal":
		if base := tightestPositiveFloat(s.limits.PrincipalMaxUSD, u.GrantLimitUSD); base > 0 {
			maxUSD = base + u.OverrideUSD
		}
		if base := tightestPositiveInt64(s.limits.PrincipalMaxTokens, u.GrantLimitTokens); base > 0 {
			maxTokens = base + u.OverrideTokens
		}
		softUSD = s.limits.PrincipalSoftUSD
	case "session":
		if base := tightestPositiveFloat(s.limits.SessionMaxUSD, u.GrantLimitUSD); base > 0 {
			maxUSD = base + u.OverrideUSD
		}
		if base := tightestPositiveInt64(s.limits.SessionMaxTokens, u.GrantLimitTokens); base > 0 {
			maxTokens = base + u.OverrideTokens
		}
		softUSD = s.limits.SessionSoftUSD
	default:
		if s.limits.JobMaxUSD > 0 {
			maxUSD = s.limits.JobMaxUSD + u.OverrideUSD
		}
		if s.limits.JobMaxTokens > 0 {
			maxTokens = s.limits.JobMaxTokens + u.OverrideTokens
		}
		softUSD = s.limits.JobSoftUSD
	}
	return maxUSD, maxTokens, softUSD
}

func (s *quotaStore) refreshSubjectLocked(u *SubjectUsage) {
	maxUSD, maxTok, _ := s.effectiveLimits(u.Scope, u)
	u.LimitUSD = maxUSD
	u.LimitTokens = maxTok
	switch {
	case u.RunawayLocked:
		u.Blocked = true
		u.StopReason = StopReasonRunawayLoop
	case maxUSD > 0 && u.CostUSD != nil && *u.CostUSD >= maxUSD-1e-12:
		u.Blocked = true
		u.StopReason = StopReasonQuotaExceeded
	case maxTok > 0 && u.TotalTokens >= maxTok:
		u.Blocked = true
		u.StopReason = StopReasonQuotaExceeded
	default:
		u.Blocked = false
		u.StopReason = ""
	}
}

func formatSubjectSpendDetail(u *SubjectUsage) string {
	if u.CostUSD != nil {
		if u.LimitUSD > 0 {
			return fmt.Sprintf("spend $%.4f / limit $%.4f", *u.CostUSD, u.LimitUSD)
		}
		return fmt.Sprintf("spend $%.4f", *u.CostUSD)
	}
	if u.LimitTokens > 0 {
		return fmt.Sprintf("tokens %d / limit %d", u.TotalTokens, u.LimitTokens)
	}
	return fmt.Sprintf("tokens %d", u.TotalTokens)
}

func (s *quotaStore) runawayLocked(tenantID, job string) *runawayState {
	key := tenantScopeKey(tenantID, job)
	rs, ok := s.runaway[key]
	if !ok {
		rs = &runawayState{}
		s.runaway[key] = rs
	}
	return rs
}

// subjectSpendAndOverrideUSD returns the current recorded USD spend and any
// operator USD override for a tenant's job.
func (s *quotaStore) subjectSpendAndOverrideUSD(tenantID, jobID string) (spendUSD, overrideUSD float64) {
	if s == nil {
		return 0, 0
	}
	key := tenantScopeKey(tenantID, jobID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if u, ok := s.jobs[key]; ok && u != nil {
		return u.CostUSDValue(), u.OverrideUSD
	}
	return 0, 0
}

// checkRollingWindow enforces a fail-closed rolling token cap for a
// subscription-billed (tenant, provider, account, model) window when
// limits.EnforceRollingWindowCaps is enabled.
func (s *quotaStore) checkRollingWindow(
	tenantID, provider, account, model string,
	estimatedWindowTokens int64,
	grant Grant,
) *Breach {
	if s == nil || !s.limits.EnforceRollingWindowCaps {
		return nil
	}
	tenantID = strings.TrimSpace(tenantID)
	s.mu.Lock()
	defer s.mu.Unlock()

	st, ok := s.estimator.StatusForTenant(tenantID, provider, account, model)
	if !ok || !st.Active {
		return nil
	}
	var capTokens int64
	if st.EstimatedWindowCapacityTokens != nil && *st.EstimatedWindowCapacityTokens > 0 {
		capTokens = *st.EstimatedWindowCapacityTokens
	} else if estimatedWindowTokens > 0 {
		capTokens = estimatedWindowTokens
	}
	if capTokens <= 0 {
		return nil
	}
	hardPct := s.limits.RollingWindowHardCapPct
	if hardPct <= 0 {
		hardPct = 100.0
	}
	threshold := max(int64(math.Ceil(float64(capTokens)*(hardPct/100.0))), 1)
	if st.TokensConsumedInWindow >= threshold {
		now := s.nowFn().UTC()
		j := s.jobLocked(tenantID, grant.EffectiveJob(), grant.Workstream())
		j.Breaches++
		j.LastBreachAt = now
		j.UpdatedAt = now
		s.saveLocked()
		return &Breach{
			StopReason:   StopReasonQuotaExceeded,
			TenantID:     tenantID,
			Scope:        "subscription_window",
			SubjectID:    st.Provider + "/" + st.Account + "/" + st.Model,
			Job:          grant.EffectiveJob(),
			WorkstreamID: grant.Workstream(),
			Principal:    strings.TrimSpace(grant.Principal),
			SessionID:    strings.TrimSpace(grant.SessionID),
			TotalTokens:  st.TokensConsumedInWindow,
			LimitTokens:  threshold,
			Message: fmt.Sprintf(
				"egress quota_exceeded: rolling subscription window %s/%s/%s consumed %d tokens (cap %d, %.0f%% of %d)",
				st.Provider, st.Account, st.Model, st.TokensConsumedInWindow, threshold, hardPct, capTokens,
			),
		}
	}
	return nil
}

// recordRequest counts an internal control-plane request in usage metrics
// without applying per-job quota or runaway-loop locks.
func (s *quotaStore) recordRequest(grant Grant) {
	now := s.nowFn().UTC()
	tenantID := strings.TrimSpace(grant.TenantID)
	ws := grant.Workstream()

	s.mu.Lock()
	defer s.mu.Unlock()

	j := s.jobLocked(tenantID, grant.EffectiveJob(), ws)
	w := s.workstreamLocked(tenantID, ws)
	j.Requests++
	j.UpdatedAt = now
	w.Requests++
	w.UpdatedAt = now
}

// checkAndTrack evaluates hard caps and runaway detectors before dialing upstream.
// When nil is returned, the request is permitted and tracked in the sliding window.
func (s *quotaStore) checkAndTrack(grant Grant, reqHash string) *Breach {
	now := s.nowFn().UTC()
	tenantID := strings.TrimSpace(grant.TenantID)
	jobID := grant.EffectiveJob()
	ws := grant.Workstream()
	principal := strings.TrimSpace(grant.Principal)
	sessionID := strings.TrimSpace(grant.SessionID)

	s.mu.Lock()
	defer s.mu.Unlock()

	j := s.jobLocked(tenantID, jobID, ws)
	w := s.workstreamLocked(tenantID, ws)
	var sess, p *SubjectUsage
	if sessionID != "" {
		sess = s.sessionLocked(tenantID, sessionID, grant)
	}
	if principal != "" {
		p = s.principalLocked(tenantID, principal, grant)
	}

	// 1. Check runaway locks first.
	if j.RunawayLocked {
		return s.recordBreachLocked(j, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop lock active for job %s (%s)", jobID, formatSubjectSpendDetail(j)), now)
	}
	if w.RunawayLocked {
		return s.recordBreachLocked(w, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop lock active for workstream %s (%s)", ws, formatSubjectSpendDetail(w)), now)
	}
	if sess != nil && sess.RunawayLocked {
		return s.recordBreachLocked(sess, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop lock active for session %s (%s)", sessionID, formatSubjectSpendDetail(sess)), now)
	}
	if p != nil && p.RunawayLocked {
		return s.recordBreachLocked(p, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop lock active for principal %s (%s)", principal, formatSubjectSpendDetail(p)), now)
	}

	// 2. Check hard USD and token ceilings for job, workstream, session, and principal.
	if b := s.checkQuotaLocked(j, grant, now); b != nil {
		return b
	}
	if b := s.checkQuotaLocked(w, grant, now); b != nil {
		return b
	}
	if sess != nil {
		if b := s.checkQuotaLocked(sess, grant, now); b != nil {
			return b
		}
	}
	if p != nil {
		if b := s.checkQuotaLocked(p, grant, now); b != nil {
			return b
		}
	}

	// 3. Check sliding-window request rate burst.
	rs := s.runawayLocked(tenantID, jobID)
	cutoff := now.Add(-s.limits.Window)
	kept := rs.timestamps[:0]
	for _, ts := range rs.timestamps {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	rs.timestamps = kept
	if s.limits.MaxRequestsPerMin > 0 && len(rs.timestamps) >= s.limits.MaxRequestsPerMin {
		j.RunawayLocked = true
		return s.recordBreachLocked(j, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop: job %s exceeded %d requests per %s (%s)", jobID, s.limits.MaxRequestsPerMin, s.limits.Window, formatSubjectSpendDetail(j)), now)
	}

	// 4. Check identical consecutive prompt loop.
	if s.limits.MaxIdenticalLoops > 0 && reqHash != "" {
		nextCount := 1
		if rs.lastReqHash == reqHash {
			nextCount = rs.identicalReqCount + 1
		}
		if nextCount >= s.limits.MaxIdenticalLoops {
			rs.lastReqHash = reqHash
			rs.identicalReqCount = nextCount
			j.RunawayLocked = true
			return s.recordBreachLocked(j, grant, StopReasonRunawayLoop,
				fmt.Sprintf("egress runaway_loop: job %s sent %d identical consecutive requests (%s)", jobID, nextCount, formatSubjectSpendDetail(j)), now)
		}
		rs.lastReqHash = reqHash
		rs.identicalReqCount = nextCount
	}

	// Permitted: record request timestamp & counter.
	rs.timestamps = append(rs.timestamps, now)
	j.Requests++
	j.UpdatedAt = now
	w.Requests++
	w.UpdatedAt = now
	if sess != nil {
		sess.Requests++
		sess.UpdatedAt = now
	}
	if p != nil {
		p.Requests++
		p.UpdatedAt = now
	}
	return nil
}

func (s *quotaStore) checkQuotaLocked(u *SubjectUsage, grant Grant, now time.Time) *Breach {
	if u.LimitUSD > 0 && u.CostUSD != nil && *u.CostUSD >= u.LimitUSD-1e-12 {
		return s.recordBreachLocked(u, grant, StopReasonQuotaExceeded,
			fmt.Sprintf("egress quota_exceeded: %s %s spend $%.4f reached limit $%.4f", u.Scope, u.ID, *u.CostUSD, u.LimitUSD), now)
	}
	if u.LimitTokens > 0 && u.TotalTokens >= u.LimitTokens {
		msg := fmt.Sprintf("egress quota_exceeded: %s %s tokens %d reached limit %d", u.Scope, u.ID, u.TotalTokens, u.LimitTokens)
		if u.CostUSD != nil {
			msg = fmt.Sprintf("%s (spend $%.4f)", msg, *u.CostUSD)
		}
		return s.recordBreachLocked(u, grant, StopReasonQuotaExceeded, msg, now)
	}
	return nil
}

func (s *quotaStore) recordBreachLocked(u *SubjectUsage, grant Grant, reason, msg string, now time.Time) *Breach {
	u.Breaches++
	u.LastBreachAt = now
	u.UpdatedAt = now
	s.refreshSubjectLocked(u)
	s.saveLocked()
	return &Breach{
		StopReason:   reason,
		TenantID:     strings.TrimSpace(grant.TenantID),
		Scope:        u.Scope,
		SubjectID:    u.ID,
		Job:          grant.EffectiveJob(),
		WorkstreamID: grant.Workstream(),
		Principal:    strings.TrimSpace(grant.Principal),
		SessionID:    strings.TrimSpace(grant.SessionID),
		SpendUSD:     cloneFloat64Ptr(u.CostUSD),
		LimitUSD:     u.LimitUSD,
		TotalTokens:  u.TotalTokens,
		LimitTokens:  u.LimitTokens,
		Message:      msg,
	}
}

// recordResponse updates cumulative token/USD spend, per-billing-mode totals,
// rolling subscription token windows, empirical 429 quota calibration, soft
// warnings, consecutive identical-error loop detection, and persists state.
// When BillingMode is subscription, it returns the updated quota status for
// (provider, account, model).
func (s *quotaStore) recordResponse(rec responseRecord) *SubscriptionQuotaStatus {
	now := s.nowFn().UTC()
	tenantID := strings.TrimSpace(rec.Grant.TenantID)
	jobID := rec.Grant.EffectiveJob()
	ws := rec.Grant.Workstream()
	principal := strings.TrimSpace(rec.Grant.Principal)
	sessionID := strings.TrimSpace(rec.Grant.SessionID)
	billingMode := rec.BillingMode.Normalize()
	if strings.TrimSpace(string(rec.BillingMode)) == "" {
		billingMode = BillingAPI
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j := s.jobLocked(tenantID, jobID, ws)
	w := s.workstreamLocked(tenantID, ws)
	var sess, p *SubjectUsage
	if sessionID != "" {
		sess = s.sessionLocked(tenantID, sessionID, rec.Grant)
	}
	if principal != "" {
		p = s.principalLocked(tenantID, principal, rec.Grant)
	}

	apply := func(u *SubjectUsage) {
		u.BillingMode = billingMode
		if principal != "" && u.Principal == "" {
			u.Principal = principal
		}
		if rec.Grant.DelegatedBy != "" && u.DelegatedBy == "" {
			u.DelegatedBy = rec.Grant.DelegatedBy
		}
		if sessionID != "" && u.SessionID == "" {
			u.SessionID = sessionID
		}
		if mode := rec.Grant.EffectiveSessionMode(); mode != "" && u.SessionMode == "" {
			u.SessionMode = mode
		}
		u.InputTokens += rec.Usage.InputTokens
		u.OutputTokens += rec.Usage.OutputTokens
		u.CacheReadTokens += rec.Usage.CacheReadTokens
		u.CacheWriteTokens += rec.Usage.CacheWriteTokens
		u.TotalTokens += rec.Usage.Total()
		if billingMode == BillingAPI && rec.CostUSD != nil {
			next := u.CostUSDValue() + *rec.CostUSD
			u.CostUSD = &next
		}
		u.UpdatedAt = now
		_, _, softUSD := s.effectiveLimits(u.Scope, u)
		if softUSD > 0 && !u.SoftWarned && u.CostUSD != nil && *u.CostUSD >= softUSD {
			u.SoftWarned = true
			s.log.Warn("egress llm soft budget threshold reached",
				slog.String("scope", u.Scope), slog.String("id", u.ID),
				slog.Float64("spend_usd", *u.CostUSD), slog.Float64("soft_usd", softUSD))
		}
		s.refreshSubjectLocked(u)
	}
	apply(j)
	apply(w)
	if sess != nil {
		apply(sess)
	}
	if p != nil {
		apply(p)
	}
	s.accumulateBillingModeLocked(tenantID, billingMode, tenantScopeKey(tenantID, jobID), rec.Usage, 1, rec.CostUSD)

	var quotaSnap *SubscriptionQuotaStatus
	if billingMode == BillingSubscription {
		model := rec.Model
		if model == "" {
			model = rec.Usage.Model
		}
		var st SubscriptionQuotaStatus
		if !rec.QuotaTrip || rec.Usage.Total() > 0 {
			st = s.estimator.RecordUsageForTenant(tenantID, rec.Provider, rec.Account, model, rec.SubscriptionWindow, rec.EstimatedWindowTokens, rec.Usage)
		}
		if rec.QuotaTrip {
			st = s.estimator.RecordQuotaTripForTenant(tenantID, rec.Provider, rec.Account, model, rec.SubscriptionWindow, rec.EstimatedWindowTokens, rec.ObservedCooldown)
		}
		quotaSnap = &st
	}

	// Track consecutive identical upstream errors for runaway error-loop detection
	// for job-scoped worker requests only.
	if !rec.Internal {
		rs := s.runawayLocked(tenantID, jobID)
		if rec.StatusCode >= 400 && rec.ErrHash != "" {
			if rs.lastErrHash == rec.ErrHash {
				rs.identicalErrCount++
			} else {
				rs.lastErrHash = rec.ErrHash
				rs.identicalErrCount = 1
			}
			if s.limits.MaxIdenticalLoops > 0 && rs.identicalErrCount >= s.limits.MaxIdenticalLoops {
				j.RunawayLocked = true
				s.refreshSubjectLocked(j)
				s.log.Warn("egress runaway error loop locked job",
					slog.String("job", jobID), slog.String("workstream_id", ws),
					slog.Int("status", rec.StatusCode), slog.Int("consecutive", rs.identicalErrCount))
			}
		} else if rec.StatusCode > 0 && rec.StatusCode < 400 {
			rs.lastErrHash = ""
			rs.identicalErrCount = 0
		}
	}

	s.saveLocked()
	return quotaSnap
}

// recordQuotaTrip records a real upstream 429 / RESOURCE_EXHAUSTED quota trip
// for a subscription-billed (tenant, provider, account, model) tuple and
// persists state.
func (s *quotaStore) recordQuotaTrip(
	tenantID, provider, account, model string,
	window time.Duration,
	estimatedWindowTokens int64,
	observedCooldown time.Duration,
) SubscriptionQuotaStatus {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.estimator.RecordQuotaTripForTenant(tenantID, provider, account, model, window, estimatedWindowTokens, observedCooldown)
	s.saveLocked()
	return st
}

// snapshot returns a consistent copy of usage, optionally filtered by job or workstream.
func (s *quotaStore) snapshot(jobFilter, wsFilter string) UsageSnapshot {
	return s.snapshotForTenant("", jobFilter, wsFilter, "", "")
}

// snapshotForTenant returns a consistent copy of usage filtered by tenant,
// job, workstream, principal, or session_id.
func (s *quotaStore) snapshotForTenant(tenantFilter, jobFilter, wsFilter, principalFilter, sessionFilter string) UsageSnapshot {
	tenantFilter = strings.TrimSpace(tenantFilter)
	s.mu.Lock()
	defer s.mu.Unlock()

	var quotas []SubscriptionQuotaStatus
	if tenantFilter != "" {
		quotas = s.estimator.SnapshotForTenant(tenantFilter)
	} else {
		quotas = s.estimator.Snapshot()
	}
	var windows []SubscriptionWindowUsage
	if len(quotas) > 0 {
		windows = make([]SubscriptionWindowUsage, 0, len(quotas))
		for _, q := range quotas {
			windows = append(windows, q.WindowUsage())
		}
	}
	var overrides []OverrideRecord
	if tenantFilter == "" {
		overrides = slices.Clone(s.overrides)
	} else {
		for _, ov := range s.overrides {
			if ov.TenantID == tenantFilter {
				overrides = append(overrides, ov)
			}
		}
	}
	if overrides == nil {
		overrides = []OverrideRecord{}
	}
	out := UsageSnapshot{
		PricingVersion:      s.pricingVersion,
		Defaults:            s.limits,
		Jobs:                map[string]SubjectUsage{},
		Workstreams:         map[string]SubjectUsage{},
		Principals:          map[string]SubjectUsage{},
		Sessions:            map[string]SubjectUsage{},
		Overrides:           overrides,
		BillingModes:        map[string]BillingModeUsageSummary{},
		SubscriptionWindows: windows,
		SubscriptionQuotas:  quotas,
	}
	for _, u := range s.jobs {
		if tenantFilter != "" && u.TenantID != tenantFilter {
			continue
		}
		if jobFilter != "" && u.ID != jobFilter {
			continue
		}
		if wsFilter != "" && u.WorkstreamID != wsFilter {
			continue
		}
		if principalFilter != "" && u.Principal != principalFilter {
			continue
		}
		if sessionFilter != "" && u.SessionID != sessionFilter {
			continue
		}
		s.refreshSubjectLocked(u)
		out.Jobs[snapshotMapKey(tenantFilter, u)] = cloneSubjectUsage(u)
	}
	for _, u := range s.workstreams {
		if tenantFilter != "" && u.TenantID != tenantFilter {
			continue
		}
		if wsFilter != "" && u.ID != wsFilter {
			continue
		}
		if jobFilter != "" {
			if j, ok := s.jobs[tenantScopeKey(u.TenantID, jobFilter)]; !ok || j.WorkstreamID != u.ID {
				continue
			}
		}
		if principalFilter != "" && u.Principal != principalFilter {
			continue
		}
		if sessionFilter != "" && u.SessionID != sessionFilter {
			continue
		}
		s.refreshSubjectLocked(u)
		out.Workstreams[snapshotMapKey(tenantFilter, u)] = cloneSubjectUsage(u)
	}
	for _, u := range s.principals {
		if tenantFilter != "" && u.TenantID != tenantFilter {
			continue
		}
		if principalFilter != "" && u.ID != principalFilter {
			continue
		}
		if sessionFilter != "" {
			if sess, ok := s.sessions[tenantScopeKey(u.TenantID, sessionFilter)]; !ok || sess.Principal != u.ID {
				continue
			}
		}
		s.refreshSubjectLocked(u)
		out.Principals[snapshotMapKey(tenantFilter, u)] = cloneSubjectUsage(u)
	}
	for _, u := range s.sessions {
		if tenantFilter != "" && u.TenantID != tenantFilter {
			continue
		}
		if sessionFilter != "" && u.ID != sessionFilter {
			continue
		}
		if principalFilter != "" && u.Principal != principalFilter {
			continue
		}
		s.refreshSubjectLocked(u)
		out.Sessions[snapshotMapKey(tenantFilter, u)] = cloneSubjectUsage(u)
	}
	if len(out.Principals) == 0 {
		out.Principals = nil
	}
	if len(out.Sessions) == 0 {
		out.Sessions = nil
	}
	if tenantFilter == "" && jobFilter == "" && wsFilter == "" && principalFilter == "" && sessionFilter == "" {
		for mode, bm := range s.billingModes {
			cp := bm.Clone()
			if jobs := s.billingModeJobs[mode]; len(jobs) > 0 {
				cp.JobCount = len(jobs)
			}
			out.BillingModes[string(mode)] = cp
		}
	} else if tenantFilter != "" && jobFilter == "" && wsFilter == "" && principalFilter == "" && sessionFilter == "" && len(s.tenantBillingModes[tenantFilter]) > 0 {
		for mode, bm := range s.tenantBillingModes[tenantFilter] {
			cp := bm.Clone()
			if jobs := s.tenantBillingModeJobs[tenantFilter][mode]; len(jobs) > 0 {
				cp.JobCount = len(jobs)
			}
			out.BillingModes[string(mode)] = cp
		}
	} else {
		for _, j := range out.Jobs {
			mode := j.BillingMode.Normalize()
			if j.BillingMode == "" {
				mode = BillingAPI
			}
			key := string(mode)
			bm := out.BillingModes[key]
			bm.BillingMode = mode
			bm.InputTokens += j.InputTokens
			bm.OutputTokens += j.OutputTokens
			bm.CacheReadTokens += j.CacheReadTokens
			bm.CacheWriteTokens += j.CacheWriteTokens
			bm.TotalTokens += j.TotalTokens
			bm.Requests += j.Requests
			bm.JobCount++
			if mode == BillingAPI && j.CostUSD != nil {
				var cur float64
				if bm.CostUSD != nil {
					cur = *bm.CostUSD
				}
				next := cur + *j.CostUSD
				bm.CostUSD = &next
			}
			out.BillingModes[key] = bm
		}
	}
	return out
}

// applyOverride grants additional USD/token budget and/or resets a runaway lock.
func (s *quotaStore) applyOverride(req BudgetOverrideRequest) (SubjectUsage, OverrideRecord, error) {
	req.TenantID = strings.TrimSpace(req.TenantID)
	req.Job = strings.TrimSpace(req.Job)
	req.WorkstreamID = strings.TrimSpace(req.WorkstreamID)
	req.Principal = strings.TrimSpace(req.Principal)
	req.SessionID = strings.TrimSpace(req.SessionID)
	req.Operator = strings.TrimSpace(req.Operator)
	req.Reason = strings.TrimSpace(req.Reason)

	specified := 0
	for _, s := range []string{req.Job, req.WorkstreamID, req.Principal, req.SessionID} {
		if s != "" {
			specified++
		}
	}
	if specified != 1 {
		return SubjectUsage{}, OverrideRecord{}, errors.New("specify exactly one of job, workstream_id, principal, or session_id")
	}
	if req.Operator == "" || req.Reason == "" {
		return SubjectUsage{}, OverrideRecord{}, errors.New("operator and reason are required")
	}
	if math.IsNaN(req.AddUSD) || math.IsInf(req.AddUSD, 0) || req.AddUSD < 0 || req.AddTokens < 0 {
		return SubjectUsage{}, OverrideRecord{}, errors.New("add_usd and add_tokens must be non-negative")
	}
	if req.AddUSD == 0 && req.AddTokens == 0 && !req.ResetRunaway {
		return SubjectUsage{}, OverrideRecord{}, errors.New("override must set add_usd, add_tokens, or reset_runaway")
	}

	now := s.nowFn().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()

	tenantID := req.TenantID
	var target *SubjectUsage
	var scope, id string
	switch {
	case req.Job != "":
		scope, id = "job", req.Job
		target = s.jobLocked(tenantID, req.Job, req.Job)
	case req.WorkstreamID != "":
		scope, id = "workstream", req.WorkstreamID
		target = s.workstreamLocked(tenantID, req.WorkstreamID)
	case req.Principal != "":
		scope, id = "principal", req.Principal
		target = s.principalLocked(tenantID, req.Principal, Grant{TenantID: tenantID, Principal: req.Principal})
	default:
		scope, id = "session", req.SessionID
		target = s.sessionLocked(tenantID, req.SessionID, Grant{TenantID: tenantID, SessionID: req.SessionID})
	}

	target.OverrideUSD += req.AddUSD
	target.OverrideTokens += req.AddTokens
	if req.ResetRunaway {
		target.RunawayLocked = false
		switch scope {
		case "job":
			delete(s.runaway, tenantScopeKey(tenantID, id))
		case "session":
			delete(s.runaway, tenantScopeKey(tenantID, id))
		case "workstream":
			for jkey, j := range s.jobs {
				if j.TenantID == tenantID && j.WorkstreamID == id {
					j.RunawayLocked = false
					delete(s.runaway, jkey)
					s.refreshSubjectLocked(j)
				}
			}
		case "principal":
			for skey, sess := range s.sessions {
				if sess.TenantID == tenantID && sess.Principal == id {
					sess.RunawayLocked = false
					delete(s.runaway, skey)
					s.refreshSubjectLocked(sess)
				}
			}
		}
	}
	target.UpdatedAt = now
	s.refreshSubjectLocked(target)

	rec := OverrideRecord{
		TenantID:     tenantID,
		Scope:        scope,
		ID:           id,
		AddUSD:       req.AddUSD,
		AddTokens:    req.AddTokens,
		ResetRunaway: req.ResetRunaway,
		Operator:     req.Operator,
		Reason:       req.Reason,
		At:           now,
	}
	s.overrides = append(s.overrides, rec)
	s.saveLocked()

	s.log.Info("budget override granted",
		slog.String("tenant_id", tenantID),
		slog.String("scope", scope), slog.String("id", id),
		slog.Float64("add_usd", req.AddUSD), slog.Int64("add_tokens", req.AddTokens),
		slog.Bool("reset_runaway", req.ResetRunaway),
		slog.String("operator", req.Operator), slog.String("reason", req.Reason),
		slog.Bool("blocked", target.Blocked))

	return cloneSubjectUsage(target), rec, nil
}

// copyMap is unused helper guard — keep maps imported for snapshot sorting if needed.
var _ = maps.Clone[map[string]SubjectUsage]

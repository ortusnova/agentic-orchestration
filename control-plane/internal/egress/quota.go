package egress

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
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
)

// QuotaLimits configures per-job/workstream ceilings and runaway detection.
type QuotaLimits struct {
	JobMaxUSD           float64       `json:"job_max_usd"`
	JobSoftUSD          float64       `json:"job_soft_usd"`
	JobMaxTokens        int64         `json:"job_max_tokens"`
	WorkstreamMaxUSD    float64       `json:"workstream_max_usd"`
	WorkstreamSoftUSD   float64       `json:"workstream_soft_usd"`
	WorkstreamMaxTokens int64         `json:"workstream_max_tokens"`
	MaxRequestsPerMin   int           `json:"max_requests_per_min"`
	MaxIdenticalLoops   int           `json:"max_identical_loops"`
	Window              time.Duration `json:"-"`
}

// SubjectUsage records cumulative usage, overrides, and stop status for one
// job or one workstream.
type SubjectUsage struct {
	ID               string    `json:"id"`
	Scope            string    `json:"scope"` // "job" or "workstream"
	WorkstreamID     string    `json:"workstream_id,omitempty"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	CacheReadTokens  int64     `json:"cache_read_tokens"`
	CacheWriteTokens int64     `json:"cache_write_tokens"`
	TotalTokens      int64     `json:"total_tokens"`
	CostUSD          float64   `json:"cost_usd"`
	Requests         int64     `json:"requests"`
	LimitUSD         float64   `json:"limit_usd"`
	LimitTokens      int64     `json:"limit_tokens"`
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

// OverrideRecord is one audited operator budget-override or runaway-reset event.
type OverrideRecord struct {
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
	Job          string  `json:"job,omitempty"`
	WorkstreamID string  `json:"workstream_id,omitempty"`
	AddUSD       float64 `json:"add_usd,omitempty"`
	AddTokens    int64   `json:"add_tokens,omitempty"`
	ResetRunaway bool    `json:"reset_runaway,omitempty"`
	Operator     string  `json:"operator"`
	Reason       string  `json:"reason"`
}

// UsageSnapshot is the JSON response for GET /v1/usage.
type UsageSnapshot struct {
	PricingVersion string                  `json:"pricing_version"`
	Defaults       QuotaLimits             `json:"defaults"`
	Jobs           map[string]SubjectUsage `json:"jobs"`
	Workstreams    map[string]SubjectUsage `json:"workstreams"`
	Overrides      []OverrideRecord        `json:"overrides"`
}

// Breach describes why an LLM request was refused fail-closed before dialing nono.
type Breach struct {
	StopReason   string  `json:"stop_reason"`
	Scope        string  `json:"scope"`
	SubjectID    string  `json:"subject_id"`
	Job          string  `json:"job"`
	WorkstreamID string  `json:"workstream_id"`
	SpendUSD     float64 `json:"spend_usd"`
	LimitUSD     float64 `json:"limit_usd"`
	TotalTokens  int64   `json:"total_tokens"`
	LimitTokens  int64   `json:"limit_tokens"`
	Message      string  `json:"message"`
}

type runawayState struct {
	timestamps        []time.Time
	lastReqHash       string
	identicalReqCount int
	lastErrHash       string
	identicalErrCount int
}

type persistedQuotaState struct {
	Version     int                      `json:"version"`
	Jobs        map[string]*SubjectUsage `json:"jobs"`
	Workstreams map[string]*SubjectUsage `json:"workstreams"`
	Overrides   []OverrideRecord         `json:"overrides"`
}

type quotaStore struct {
	limits         QuotaLimits
	stateFile      string
	pricingVersion string
	log            *slog.Logger
	nowFn          func() time.Time

	mu          sync.Mutex
	jobs        map[string]*SubjectUsage
	workstreams map[string]*SubjectUsage
	overrides   []OverrideRecord
	runaway     map[string]*runawayState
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
	s := &quotaStore{
		limits:         limits,
		stateFile:      stateFile,
		pricingVersion: pricingVersion,
		log:            log,
		nowFn:          nowFn,
		jobs:           map[string]*SubjectUsage{},
		workstreams:    map[string]*SubjectUsage{},
		runaway:        map[string]*runawayState{},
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
	if st.Jobs != nil {
		s.jobs = st.Jobs
	}
	if st.Workstreams != nil {
		s.workstreams = st.Workstreams
	}
	s.overrides = st.Overrides
	for id, u := range s.jobs {
		u.ID = id
		u.Scope = "job"
		s.refreshSubjectLocked(u)
	}
	for id, u := range s.workstreams {
		u.ID = id
		u.Scope = "workstream"
		s.refreshSubjectLocked(u)
	}
	return nil
}

func (s *quotaStore) saveLocked() {
	if s.stateFile == "" {
		return
	}
	st := persistedQuotaState{
		Version:     1,
		Jobs:        s.jobs,
		Workstreams: s.workstreams,
		Overrides:   s.overrides,
	}
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		s.log.Warn("llm state marshal failed", slog.String("error", err.Error()))
		return
	}
	dir := filepath.Dir(s.stateFile)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		s.log.Warn("llm state dir create failed", slog.String("error", err.Error()))
		return
	}
	tmp, err := os.CreateTemp(dir, ".llm-state-*.tmp")
	if err != nil {
		s.log.Warn("llm state temp file failed", slog.String("error", err.Error()))
		return
	}
	tmpName := tmp.Name()
	_, werr := tmp.Write(b)
	cerr := tmp.Close()
	if werr != nil || cerr != nil {
		_ = os.Remove(tmpName)
		s.log.Warn("llm state write failed", slog.Any("write_err", werr), slog.Any("close_err", cerr))
		return
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		s.log.Warn("llm state chmod failed", slog.String("error", err.Error()))
		return
	}
	if err := os.Rename(tmpName, s.stateFile); err != nil {
		_ = os.Remove(tmpName)
		s.log.Warn("llm state rename failed", slog.String("error", err.Error()))
	}
}

func (s *quotaStore) jobLocked(job, ws string) *SubjectUsage {
	u, ok := s.jobs[job]
	if !ok {
		u = &SubjectUsage{ID: job, Scope: "job", WorkstreamID: ws}
		s.jobs[job] = u
	} else if u.WorkstreamID == "" && ws != "" {
		u.WorkstreamID = ws
	}
	s.refreshSubjectLocked(u)
	return u
}

func (s *quotaStore) workstreamLocked(ws string) *SubjectUsage {
	u, ok := s.workstreams[ws]
	if !ok {
		u = &SubjectUsage{ID: ws, Scope: "workstream", WorkstreamID: ws}
		s.workstreams[ws] = u
	}
	s.refreshSubjectLocked(u)
	return u
}

func (s *quotaStore) effectiveLimits(scope string, u *SubjectUsage) (maxUSD float64, maxTokens int64, softUSD float64) {
	if scope == "workstream" {
		if s.limits.WorkstreamMaxUSD > 0 {
			maxUSD = s.limits.WorkstreamMaxUSD + u.OverrideUSD
		}
		if s.limits.WorkstreamMaxTokens > 0 {
			maxTokens = s.limits.WorkstreamMaxTokens + u.OverrideTokens
		}
		softUSD = s.limits.WorkstreamSoftUSD
	} else {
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
	case maxUSD > 0 && u.CostUSD >= maxUSD-1e-12:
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

func (s *quotaStore) runawayLocked(job string) *runawayState {
	rs, ok := s.runaway[job]
	if !ok {
		rs = &runawayState{}
		s.runaway[job] = rs
	}
	return rs
}

// checkAndTrack evaluates hard caps and runaway detectors before dialing nono.
// When nil is returned, the request is permitted and tracked in the sliding window.
func (s *quotaStore) checkAndTrack(grant Grant, reqHash string) *Breach {
	now := s.nowFn().UTC()
	ws := grant.Workstream()

	s.mu.Lock()
	defer s.mu.Unlock()

	j := s.jobLocked(grant.Job, ws)
	w := s.workstreamLocked(ws)

	// 1. Check runaway locks first.
	if j.RunawayLocked {
		return s.recordBreachLocked(j, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop lock active for job %s (spend $%.4f / limit $%.4f)", grant.Job, j.CostUSD, j.LimitUSD), now)
	}
	if w.RunawayLocked {
		return s.recordBreachLocked(w, grant, StopReasonRunawayLoop,
			fmt.Sprintf("egress runaway_loop lock active for workstream %s (spend $%.4f / limit $%.4f)", ws, w.CostUSD, w.LimitUSD), now)
	}

	// 2. Check hard USD and token ceilings for job and workstream.
	if b := s.checkQuotaLocked(j, grant, now); b != nil {
		return b
	}
	if b := s.checkQuotaLocked(w, grant, now); b != nil {
		return b
	}

	// 3. Check sliding-window request rate burst.
	rs := s.runawayLocked(grant.Job)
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
			fmt.Sprintf("egress runaway_loop: job %s exceeded %d requests per %s (spend $%.4f)", grant.Job, s.limits.MaxRequestsPerMin, s.limits.Window, j.CostUSD), now)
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
				fmt.Sprintf("egress runaway_loop: job %s sent %d identical consecutive requests (spend $%.4f)", grant.Job, nextCount, j.CostUSD), now)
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
	return nil
}

func (s *quotaStore) checkQuotaLocked(u *SubjectUsage, grant Grant, now time.Time) *Breach {
	if u.LimitUSD > 0 && u.CostUSD >= u.LimitUSD-1e-12 {
		return s.recordBreachLocked(u, grant, StopReasonQuotaExceeded,
			fmt.Sprintf("egress quota_exceeded: %s %s spend $%.4f reached limit $%.4f", u.Scope, u.ID, u.CostUSD, u.LimitUSD), now)
	}
	if u.LimitTokens > 0 && u.TotalTokens >= u.LimitTokens {
		return s.recordBreachLocked(u, grant, StopReasonQuotaExceeded,
			fmt.Sprintf("egress quota_exceeded: %s %s tokens %d reached limit %d (spend $%.4f)", u.Scope, u.ID, u.TotalTokens, u.LimitTokens, u.CostUSD), now)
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
		Scope:        u.Scope,
		SubjectID:    u.ID,
		Job:          grant.Job,
		WorkstreamID: grant.Workstream(),
		SpendUSD:     u.CostUSD,
		LimitUSD:     u.LimitUSD,
		TotalTokens:  u.TotalTokens,
		LimitTokens:  u.LimitTokens,
		Message:      msg,
	}
}

// recordResponse updates cumulative token/USD spend, checks soft warnings,
// updates consecutive identical-error loop detection, and persists state.
func (s *quotaStore) recordResponse(grant Grant, usage UsageTokens, costUSD float64, statusCode int, errHash string) {
	now := s.nowFn().UTC()
	ws := grant.Workstream()

	s.mu.Lock()
	defer s.mu.Unlock()

	j := s.jobLocked(grant.Job, ws)
	w := s.workstreamLocked(ws)

	apply := func(u *SubjectUsage) {
		u.InputTokens += usage.InputTokens
		u.OutputTokens += usage.OutputTokens
		u.CacheReadTokens += usage.CacheReadTokens
		u.CacheWriteTokens += usage.CacheWriteTokens
		u.TotalTokens += usage.Total()
		u.CostUSD += costUSD
		u.UpdatedAt = now
		_, _, softUSD := s.effectiveLimits(u.Scope, u)
		if softUSD > 0 && !u.SoftWarned && u.CostUSD >= softUSD {
			u.SoftWarned = true
			s.log.Warn("egress llm soft budget threshold reached",
				slog.String("scope", u.Scope), slog.String("id", u.ID),
				slog.Float64("spend_usd", u.CostUSD), slog.Float64("soft_usd", softUSD))
		}
		s.refreshSubjectLocked(u)
	}
	apply(j)
	apply(w)

	// Track consecutive identical upstream errors for runaway error-loop detection.
	rs := s.runawayLocked(grant.Job)
	if statusCode >= 400 && errHash != "" {
		if rs.lastErrHash == errHash {
			rs.identicalErrCount++
		} else {
			rs.lastErrHash = errHash
			rs.identicalErrCount = 1
		}
		if s.limits.MaxIdenticalLoops > 0 && rs.identicalErrCount >= s.limits.MaxIdenticalLoops {
			j.RunawayLocked = true
			s.refreshSubjectLocked(j)
			s.log.Warn("egress runaway error loop locked job",
				slog.String("job", grant.Job), slog.String("workstream_id", ws),
				slog.Int("status", statusCode), slog.Int("consecutive", rs.identicalErrCount))
		}
	} else if statusCode > 0 && statusCode < 400 {
		rs.lastErrHash = ""
		rs.identicalErrCount = 0
	}

	s.saveLocked()
}

// snapshot returns a consistent copy of usage, optionally filtered by job or workstream.
func (s *quotaStore) snapshot(jobFilter, wsFilter string) UsageSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := UsageSnapshot{
		PricingVersion: s.pricingVersion,
		Defaults:       s.limits,
		Jobs:           map[string]SubjectUsage{},
		Workstreams:    map[string]SubjectUsage{},
		Overrides:      slices.Clone(s.overrides),
	}
	if out.Overrides == nil {
		out.Overrides = []OverrideRecord{}
	}
	for id, u := range s.jobs {
		if jobFilter != "" && id != jobFilter {
			continue
		}
		if wsFilter != "" && u.WorkstreamID != wsFilter {
			continue
		}
		s.refreshSubjectLocked(u)
		out.Jobs[id] = *u
	}
	for id, u := range s.workstreams {
		if wsFilter != "" && id != wsFilter {
			continue
		}
		if jobFilter != "" {
			if j, ok := s.jobs[jobFilter]; !ok || j.WorkstreamID != id {
				continue
			}
		}
		s.refreshSubjectLocked(u)
		out.Workstreams[id] = *u
	}
	return out
}

// applyOverride grants additional USD/token budget and/or resets a runaway lock.
func (s *quotaStore) applyOverride(req BudgetOverrideRequest) (SubjectUsage, OverrideRecord, error) {
	req.Job = strings.TrimSpace(req.Job)
	req.WorkstreamID = strings.TrimSpace(req.WorkstreamID)
	req.Operator = strings.TrimSpace(req.Operator)
	req.Reason = strings.TrimSpace(req.Reason)

	if (req.Job == "" && req.WorkstreamID == "") || (req.Job != "" && req.WorkstreamID != "") {
		return SubjectUsage{}, OverrideRecord{}, errors.New("specify exactly one of job or workstream_id")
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

	var target *SubjectUsage
	var scope, id string
	if req.Job != "" {
		scope, id = "job", req.Job
		target = s.jobLocked(req.Job, req.Job)
	} else {
		scope, id = "workstream", req.WorkstreamID
		target = s.workstreamLocked(req.WorkstreamID)
	}

	target.OverrideUSD += req.AddUSD
	target.OverrideTokens += req.AddTokens
	if req.ResetRunaway {
		target.RunawayLocked = false
		if scope == "job" {
			delete(s.runaway, id)
		} else {
			for jid, j := range s.jobs {
				if j.WorkstreamID == id {
					j.RunawayLocked = false
					delete(s.runaway, jid)
					s.refreshSubjectLocked(j)
				}
			}
		}
	}
	target.UpdatedAt = now
	s.refreshSubjectLocked(target)

	rec := OverrideRecord{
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
		slog.String("scope", scope), slog.String("id", id),
		slog.Float64("add_usd", req.AddUSD), slog.Int64("add_tokens", req.AddTokens),
		slog.Bool("reset_runaway", req.ResetRunaway),
		slog.String("operator", req.Operator), slog.String("reason", req.Reason),
		slog.Bool("blocked", target.Blocked))

	return *target, rec, nil
}

// copyMap is unused helper guard — keep maps imported for snapshot sorting if needed.
var _ = maps.Clone[map[string]SubjectUsage]

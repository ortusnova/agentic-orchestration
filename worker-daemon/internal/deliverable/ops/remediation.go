package ops

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Default bounded low-risk remediation guardrails.
const (
	DefaultRemediationCooldown         = 15 * time.Minute
	DefaultRemediationAntiThrashWindow = 1 * time.Hour
	DefaultRemediationMaxAttempts      = 2
)

// Sentinel errors returned by the bounded autonomous remediation engine.
var (
	// ErrRemediationDisabled indicates autonomous remediation was requested
	// while the opt-in policy flag (enabled: false default) is disabled.
	ErrRemediationDisabled = fmt.Errorf("%w: bounded autonomous remediation is disabled (enabled: false)", deliverable.ErrHumanWait)
	// ErrSecurityBoundaryBlocked indicates a remediation targeted auth, signing,
	// NetworkPolicy, cp-egress/quotas, workclasses.*, BOUNDARIES.md, or another
	// workclasses.json protected_paths entry without signed human approval.
	ErrSecurityBoundaryBlocked = fmt.Errorf("%w: protected-path or security-boundary mutation requires signed human approval", deliverable.ErrHumanWait)
	// ErrCooldownActive indicates a per-fingerprint remediation cooldown has not elapsed.
	ErrCooldownActive = errors.New("ops: remediation cooldown is active for incident fingerprint")
	// ErrAntiThrashTripped indicates the per-fingerprint attempt budget in the
	// anti-thrash window has been exhausted.
	ErrAntiThrashTripped = errors.New("ops: anti-thrash attempt cap reached for incident fingerprint")
	// ErrFaultNotStale indicates a Sortie platform fault has not remained open
	// longer than the 5-minute threshold.
	ErrFaultNotStale = errors.New("ops: sortie platform fault is within 5m grace threshold")
	// ErrHealthProbeFailed indicates platform health probes did not confirm
	// recovery before clearing a transient Sortie fault.
	ErrHealthProbeFailed = errors.New("ops: recovery health probe failed")
)

// BoundedRemediationPolicy governs opt-in bounded low-risk autonomous
// remediation (clearing recovered transient Sortie faults and staging,
// verifying, and optionally merging non-security operational fixes strictly
// outside workclasses.json protected_paths).
type BoundedRemediationPolicy struct {
	// Enabled is strictly opt-in and defaults to false.
	Enabled bool `json:"enabled"`
	// AllowSortieFaultClear enables health-verified clearing of transient Sortie
	// platform faults open > 5m via POST /api/v1/platform-faults/{id}/action-done
	// when Enabled is true. Nil defaults to true (gated by Enabled).
	AllowSortieFaultClear *bool `json:"allow_sortie_fault_clear,omitempty"`
	// AllowBoundedPRMerge enables auto-merging bounded non-security operational
	// PRs strictly outside protected_paths after mandatory dev/ENV=vm
	// verification passes when Enabled is true. Defaults to false.
	AllowBoundedPRMerge bool `json:"allow_bounded_pr_merge,omitempty"`
	// Cooldown is the minimum duration between autonomous remediation attempts
	// for the same incident_fingerprint. Default: 15m.
	Cooldown time.Duration `json:"cooldown,omitempty"`
	// AntiThrashWindow is the rolling window over which MaxAttemptsPerWindow
	// is enforced per incident_fingerprint. Default: 1h.
	AntiThrashWindow time.Duration `json:"anti_thrash_window,omitempty"`
	// MaxAttemptsPerWindow bounds total autonomous remediation attempts per
	// incident_fingerprint within AntiThrashWindow. Default: 2.
	MaxAttemptsPerWindow int `json:"max_attempts_per_window,omitempty"`
	// SortieFaultMinAge is the minimum duration a transient Sortie fault must
	// remain open before autonomous clear. Default: 5m.
	SortieFaultMinAge time.Duration `json:"sortie_fault_min_age,omitempty"`
	// ProtectedPaths carries workclasses.json protected_paths globs enforced in
	// addition to DefaultProtectedPaths and MandatorySecurityBoundaryPaths.
	ProtectedPaths []string `json:"protected_paths,omitempty"`
}

// Normalize returns a normalized copy of p with safe fail-closed defaults.
func (p BoundedRemediationPolicy) Normalize() BoundedRemediationPolicy {
	out := p
	if out.Cooldown <= 0 {
		out.Cooldown = DefaultRemediationCooldown
	}
	if out.AntiThrashWindow <= 0 {
		out.AntiThrashWindow = DefaultRemediationAntiThrashWindow
	}
	if out.MaxAttemptsPerWindow <= 0 {
		out.MaxAttemptsPerWindow = DefaultRemediationMaxAttempts
	}
	if out.SortieFaultMinAge <= 0 {
		out.SortieFaultMinAge = SortieFaultStaleThreshold
	}
	if out.AllowSortieFaultClear == nil {
		t := true
		out.AllowSortieFaultClear = &t
	}
	out.ProtectedPaths = slices.Clone(out.ProtectedPaths)
	return out
}

// CanClearSortieFault reports whether autonomous transient Sortie fault
// clearing is opted in.
func (p BoundedRemediationPolicy) CanClearSortieFault() bool {
	if !p.Enabled {
		return false
	}
	if p.AllowSortieFaultClear == nil {
		return true
	}
	return *p.AllowSortieFaultClear
}

// CanAutoMergeBoundedFix reports whether bounded non-security PR auto-merge is
// opted in.
func (p BoundedRemediationPolicy) CanAutoMergeBoundedFix() bool {
	return p.Enabled && p.AllowBoundedPRMerge
}

// CooldownTracker enforces per-fingerprint anti-thrash cooldowns and attempt
// budgets across concurrent remediation runs.
type CooldownTracker interface {
	Check(fingerprint string, now time.Time, policy BoundedRemediationPolicy) error
	CheckAndRecord(fingerprint string, now time.Time, policy BoundedRemediationPolicy) error
	Record(fingerprint string, now time.Time)
}

// MemoryCooldownTracker is a concurrency-safe in-memory CooldownTracker.
type MemoryCooldownTracker struct {
	mu       sync.Mutex
	attempts map[string][]time.Time
}

// NewMemoryCooldownTracker creates an empty thread-safe MemoryCooldownTracker.
func NewMemoryCooldownTracker() *MemoryCooldownTracker {
	return &MemoryCooldownTracker{attempts: make(map[string][]time.Time)}
}

// Check verifies whether fingerprint may remediate at now without recording an attempt.
func (t *MemoryCooldownTracker) Check(fingerprint string, now time.Time, policy BoundedRemediationPolicy) error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.checkLocked(fingerprint, now, policy.Normalize())
}

// CheckAndRecord atomically enforces cooldown and anti-thrash limits and records
// the attempt if allowed.
func (t *MemoryCooldownTracker) CheckAndRecord(fingerprint string, now time.Time, policy BoundedRemediationPolicy) error {
	if t == nil {
		return nil
	}
	fp := strings.TrimSpace(fingerprint)
	if fp == "" {
		return errors.New("ops: incident_fingerprint is required for cooldown enforcement")
	}
	norm := policy.Normalize()
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkLocked(fp, now, norm); err != nil {
		return err
	}
	t.recordLocked(fp, now, norm.AntiThrashWindow)
	return nil
}

// Record records a remediation attempt timestamp for fingerprint.
func (t *MemoryCooldownTracker) Record(fingerprint string, now time.Time) {
	if t == nil {
		return
	}
	fp := strings.TrimSpace(fingerprint)
	if fp == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.recordLocked(fp, now, DefaultRemediationAntiThrashWindow)
}

func (t *MemoryCooldownTracker) checkLocked(fp string, now time.Time, norm BoundedRemediationPolicy) error {
	if fp == "" {
		return errors.New("ops: incident_fingerprint is required for cooldown enforcement")
	}
	history := t.pruneLocked(fp, now, norm.AntiThrashWindow)
	if len(history) == 0 {
		return nil
	}
	last := history[len(history)-1]
	if elapsed := now.Sub(last); elapsed < norm.Cooldown {
		remaining := (norm.Cooldown - elapsed).Round(time.Second)
		return fmt.Errorf("%w: fingerprint=%s remaining=%s", ErrCooldownActive, fp, remaining)
	}
	if len(history) >= norm.MaxAttemptsPerWindow {
		return fmt.Errorf("%w: fingerprint=%s attempts=%d/%d window=%s", ErrAntiThrashTripped, fp, len(history), norm.MaxAttemptsPerWindow, norm.AntiThrashWindow)
	}
	return nil
}

func (t *MemoryCooldownTracker) recordLocked(fp string, now time.Time, window time.Duration) {
	if t.attempts == nil {
		t.attempts = make(map[string][]time.Time)
	}
	history := t.pruneLocked(fp, now, window)
	t.attempts[fp] = append(history, now.UTC())
}

func (t *MemoryCooldownTracker) pruneLocked(fp string, now time.Time, window time.Duration) []time.Time {
	existing := t.attempts[fp]
	if len(existing) == 0 {
		return nil
	}
	cutoff := now.Add(-window)
	kept := make([]time.Time, 0, len(existing))
	for _, ts := range existing {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	t.attempts[fp] = kept
	return kept
}

// -----------------------------------------------------------------------------
// Sortie platform fault & health probe contracts
// -----------------------------------------------------------------------------

// SortieFault describes a live platform fault record returned by Sortie.
type SortieFault struct {
	ID           string    `json:"id"`
	Kind         string    `json:"kind,omitempty"`
	Message      string    `json:"message,omitempty"`
	PersonAction string    `json:"person_action,omitempty"`
	Open         bool      `json:"open"`
	OpenedAt     time.Time `json:"opened_at"`
	Holds        []string  `json:"holds,omitempty"`
}

// SortieActionDoneResult records the outcome of POST /api/v1/platform-faults/{id}/action-done.
type SortieActionDoneResult struct {
	FaultID string `json:"fault_id"`
	Cleared bool   `json:"cleared"`
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
}

// SortieClient queries and clears recovered transient Sortie platform faults.
type SortieClient interface {
	GetPlatformFault(ctx context.Context, faultID string) (SortieFault, error)
	ClearPlatformFault(ctx context.Context, faultID, note string) (SortieActionDoneResult, error)
}

// HTTPSortieClient implements SortieClient over Sortie's HTTP control API.
type HTTPSortieClient struct {
	BaseURL   string
	TokenFile string
	HTTP      *http.Client
	Timeout   time.Duration
}

// GetPlatformFault fetches GET <BaseURL>/api/v1/platform-faults/{id}.
func (c *HTTPSortieClient) GetPlatformFault(ctx context.Context, faultID string) (SortieFault, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return SortieFault{}, errors.New("ops: sortie client base_url is not configured")
	}
	id := strings.TrimSpace(faultID)
	if id == "" {
		return SortieFault{}, errors.New("ops: sortie fault_id is required")
	}
	endpoint := strings.TrimRight(c.BaseURL, "/") + "/api/v1/platform-faults/" + url.PathEscape(id)
	var out SortieFault
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &out); err != nil {
		return SortieFault{}, err
	}
	if out.ID == "" {
		out.ID = id
	}
	return out, nil
}

// ClearPlatformFault invokes POST <BaseURL>/api/v1/platform-faults/{id}/action-done.
func (c *HTTPSortieClient) ClearPlatformFault(ctx context.Context, faultID, note string) (SortieActionDoneResult, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return SortieActionDoneResult{}, errors.New("ops: sortie client base_url is not configured")
	}
	id := strings.TrimSpace(faultID)
	if id == "" {
		return SortieActionDoneResult{}, errors.New("ops: sortie fault_id is required")
	}
	endpoint := strings.TrimRight(c.BaseURL, "/") + "/api/v1/platform-faults/" + url.PathEscape(id) + "/action-done"
	payload := map[string]string{}
	if strings.TrimSpace(note) != "" {
		payload["note"] = strings.TrimSpace(note)
	}
	var out SortieActionDoneResult
	if err := c.doJSON(ctx, http.MethodPost, endpoint, payload, &out); err != nil {
		return SortieActionDoneResult{}, err
	}
	if out.FaultID == "" {
		out.FaultID = id
	}
	if !out.Cleared && (out.Status == "" || strings.EqualFold(out.Status, "cleared") || strings.EqualFold(out.Status, "ok")) {
		out.Cleared = true
	}
	return out, nil
}

func (c *HTTPSortieClient) doJSON(ctx context.Context, method, endpoint string, body any, out any) error {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("ops: encode sortie request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, endpoint, reader)
	if err != nil {
		return fmt.Errorf("ops: build sortie request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if strings.TrimSpace(c.TokenFile) != "" {
		tok, err := readBearerTokenFile(c.TokenFile)
		if err != nil {
			return fmt.Errorf("ops: read sortie token_file: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("ops: sortie %s %s: %w", method, endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("ops: read sortie response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("ops: sortie %s %s: HTTP %d: %s", method, endpoint, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if out != nil && len(bytes.TrimSpace(respBody)) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("ops: decode sortie response: %w", err)
		}
	}
	return nil
}

// HealthProbeResult records live recovery verification prior to autonomous fault clear.
type HealthProbeResult struct {
	Healthy bool              `json:"healthy"`
	Checks  map[string]string `json:"checks,omitempty"`
	Summary string            `json:"summary"`
}

// HealthProber verifies live platform health before clearing a transient Sortie fault.
type HealthProber interface {
	CheckHealth(ctx context.Context, service, namespace string) (HealthProbeResult, error)
}

// -----------------------------------------------------------------------------
// Optional bounded merge SCM contract (strictly gated by RemediationEngine)
// -----------------------------------------------------------------------------

// MergePullRequestRequest describes a bounded low-risk PR merge request.
type MergePullRequestRequest struct {
	Repository          string `json:"repository"`
	Number              int    `json:"number"`
	HeadSHA             string `json:"head_sha"`
	WorkstreamID        string `json:"workstream_id"`
	IncidentFingerprint string `json:"incident_fingerprint"`
}

// MergePullRequestResult records a merged remediation PR.
type MergePullRequestResult struct {
	Merged      bool   `json:"merged"`
	MergeCommit string `json:"merge_commit,omitempty"`
	Message     string `json:"message,omitempty"`
}

// BoundedMergeSCM extends SCMClient with a merge capability that is ONLY
// invoked by RemediationEngine when BoundedRemediationPolicy.CanAutoMergeBoundedFix
// is true, all target and changed paths are strictly outside protected_paths
// and security boundaries, and DevVerifier.VerifyDevVM passed.
type BoundedMergeSCM interface {
	SCMClient
	MergePullRequest(ctx context.Context, req MergePullRequestRequest) (MergePullRequestResult, error)
}

// -----------------------------------------------------------------------------
// Structured JSON+Markdown After-Action Reports (ao inbox + intake connectors)
// -----------------------------------------------------------------------------

// AfterActionOutcome classifies the final state of a remediation run.
type AfterActionOutcome string

const (
	OutcomeRemediated         AfterActionOutcome = "remediated"
	OutcomePROpened           AfterActionOutcome = "pr_opened"
	OutcomePRMerged           AfterActionOutcome = "pr_merged"
	OutcomeFaultCleared       AfterActionOutcome = "fault_cleared"
	OutcomeBlockedHumanWait   AfterActionOutcome = "blocked_human_wait"
	OutcomeCooldownSuppressed AfterActionOutcome = "cooldown_suppressed"
	OutcomeDryRun             AfterActionOutcome = "dry_run"
	OutcomeFailed             AfterActionOutcome = "failed"
)

// AfterActionReport is the structured JSON+Markdown report emitted to ao inbox
// and configured intake connectors after triage, remediation, fault clearing,
// or fail-closed security-boundary blocking.
type AfterActionReport struct {
	ReportID            string                `json:"report_id"`
	WorkstreamID        string                `json:"workstream_id"`
	RunID               string                `json:"run_id"`
	DeployEnv           string                `json:"deploy_env"`
	IncidentFingerprint string                `json:"incident_fingerprint"`
	PlaybookID          PlaybookID            `json:"playbook_id,omitempty"`
	PlaybookName        string                `json:"playbook_name,omitempty"`
	FailureMode         string                `json:"failure_mode,omitempty"`
	RootCause           string                `json:"root_cause"`
	Confidence          float64               `json:"confidence,omitempty"`
	ActionKind          RecommendedActionKind `json:"action_kind,omitempty"`
	Outcome             AfterActionOutcome    `json:"outcome"`
	Summary             string                `json:"summary"`
	TargetPaths         []string              `json:"target_paths,omitempty"`
	BlockedPaths        []string              `json:"blocked_paths,omitempty"`
	Verification        *VerificationResult   `json:"verification,omitempty"`
	HealthProbe         *HealthProbeResult    `json:"health_probe,omitempty"`
	PRNumber            int                   `json:"pr_number,omitempty"`
	PRURL               string                `json:"pr_url,omitempty"`
	Merged              bool                  `json:"merged,omitempty"`
	MergeCommit         string                `json:"merge_commit,omitempty"`
	FaultID             string                `json:"fault_id,omitempty"`
	FaultCleared        bool                  `json:"fault_cleared,omitempty"`
	ACPSession          ACPSessionHandle      `json:"acp_session,omitempty"`
	ActionsTaken        []string              `json:"actions_taken,omitempty"`
	PolicyDecisions     []string              `json:"policy_decisions,omitempty"`
	DryRun              bool                  `json:"dry_run,omitempty"`
	CreatedAt           time.Time             `json:"created_at"`
}

// AfterActionDocument pairs the machine-readable JSON AfterActionReport with
// its rendered Markdown document.
type AfterActionDocument struct {
	Report   AfterActionReport `json:"report"`
	Markdown string            `json:"markdown"`
}

// RenderMarkdown renders the AfterActionReport as deterministic GFM Markdown.
func (r AfterActionReport) RenderMarkdown() string {
	var sb strings.Builder
	title := firstNonEmpty(r.PlaybookName, string(r.PlaybookID), r.IncidentFingerprint, "Ops After-Action Report")
	fmt.Fprintf(&sb, "# After-Action Report: %s\n\n", title)

	sb.WriteString("## Summary\n\n")
	sb.WriteString("| Field | Value |\n")
	sb.WriteString("| --- | --- |\n")
	fmt.Fprintf(&sb, "| `report_id` | `%s` |\n", r.ReportID)
	fmt.Fprintf(&sb, "| `workstream.id` | `%s` |\n", r.WorkstreamID)
	fmt.Fprintf(&sb, "| `run_id` | `%s` |\n", r.RunID)
	fmt.Fprintf(&sb, "| `deploy.env` | `%s` |\n", r.DeployEnv)
	fmt.Fprintf(&sb, "| `incident.fingerprint` | `%s` |\n", r.IncidentFingerprint)
	if r.PlaybookID != "" {
		fmt.Fprintf(&sb, "| `playbook` | `%s` |\n", r.PlaybookID)
	}
	fmt.Fprintf(&sb, "| `outcome` | `%s` |\n", r.Outcome)
	fmt.Fprintf(&sb, "| `dry_run` | `%t` |\n", r.DryRun)
	if r.PRURL != "" {
		fmt.Fprintf(&sb, "| `pull_request` | #%d (%s) merged=`%t` |\n", r.PRNumber, r.PRURL, r.Merged)
	}
	if r.FaultID != "" {
		fmt.Fprintf(&sb, "| `sortie_fault` | `%s` cleared=`%t` |\n", r.FaultID, r.FaultCleared)
	}
	if r.ACPSession.AttachURI != "" {
		fmt.Fprintf(&sb, "| `acp_session` | `%s` |\n", r.ACPSession.AttachURI)
	}
	sb.WriteString("\n")

	if strings.TrimSpace(r.Summary) != "" {
		sb.WriteString(strings.TrimSpace(r.Summary))
		sb.WriteString("\n\n")
	}

	sb.WriteString("## Root Cause\n\n")
	sb.WriteString(firstNonEmpty(strings.TrimSpace(r.RootCause), "No root cause recorded."))
	sb.WriteString("\n\n")

	if r.Verification != nil {
		sb.WriteString("## Dev / ENV=vm Verification\n\n")
		fmt.Fprintf(&sb, "- **Passed:** `%t`\n", r.Verification.Passed)
		fmt.Fprintf(&sb, "- **Environment:** `%s` (`ENV=%s`)\n", r.Verification.Environment, r.Verification.EnvMode)
		if r.Verification.Summary != "" {
			fmt.Fprintf(&sb, "- **Summary:** %s\n", r.Verification.Summary)
		}
		sb.WriteString("\n")
	}
	if r.HealthProbe != nil {
		sb.WriteString("## Recovery Health Probe\n\n")
		fmt.Fprintf(&sb, "- **Healthy:** `%t`\n", r.HealthProbe.Healthy)
		if r.HealthProbe.Summary != "" {
			fmt.Fprintf(&sb, "- **Summary:** %s\n", r.HealthProbe.Summary)
		}
		sb.WriteString("\n")
	}
	if len(r.TargetPaths) > 0 {
		fmt.Fprintf(&sb, "## Target Paths\n\n%s\n\n", strings.Join(wrapBackticks(r.TargetPaths), ", "))
	}
	if len(r.BlockedPaths) > 0 {
		fmt.Fprintf(&sb, "## Hard-Blocked Paths\n\n%s\n\n", strings.Join(wrapBackticks(r.BlockedPaths), ", "))
	}
	if len(r.ActionsTaken) > 0 {
		sb.WriteString("## Actions Taken\n\n")
		for i, a := range r.ActionsTaken {
			fmt.Fprintf(&sb, "%d. %s\n", i+1, a)
		}
		sb.WriteString("\n")
	}
	if len(r.PolicyDecisions) > 0 {
		sb.WriteString("## Policy & Safety Decisions\n\n")
		for _, pd := range r.PolicyDecisions {
			fmt.Fprintf(&sb, "- %s\n", pd)
		}
		sb.WriteString("\n")
	}
	return sb.String()
}

// AfterActionReceipt acknowledges delivery of an after-action report to one or
// more sinks (ao inbox and configured intake connectors).
type AfterActionReceipt struct {
	ItemID       string   `json:"item_id,omitempty"`
	DeliveredTo  []string `json:"delivered_to,omitempty"`
	ConnectorIDs []string `json:"connector_ids,omitempty"`
}

// AfterActionSink publishes structured JSON+Markdown after-action reports.
type AfterActionSink interface {
	EmitAfterAction(ctx context.Context, doc AfterActionDocument) (AfterActionReceipt, error)
}

// MemoryAfterActionSink stores emitted after-action reports in memory for tests.
type MemoryAfterActionSink struct {
	Name    string
	mu      sync.Mutex
	reports []AfterActionDocument
}

// EmitAfterAction records doc in memory.
func (m *MemoryAfterActionSink) EmitAfterAction(_ context.Context, doc AfterActionDocument) (AfterActionReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reports = append(m.reports, doc)
	target := firstNonEmpty(m.Name, "memory")
	return AfterActionReceipt{
		ItemID:      fmt.Sprintf("%s-%d", target, len(m.reports)),
		DeliveredTo: []string{target},
	}, nil
}

// Reports returns a snapshot copy of all recorded after-action documents.
func (m *MemoryAfterActionSink) Reports() []AfterActionDocument {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.reports)
}

// InboxAfterActionSink delivers after-action reports to ao inbox via an
// InboxNotifier (carrying both structured JSON and Markdown).
type InboxAfterActionSink struct {
	Inbox InboxNotifier
}

// EmitAfterAction delivers doc to ao inbox.
func (s *InboxAfterActionSink) EmitAfterAction(ctx context.Context, doc AfterActionDocument) (AfterActionReceipt, error) {
	if s == nil || s.Inbox == nil {
		return AfterActionReceipt{}, nil
	}
	r := doc.Report
	rec, err := s.Inbox.DeliverEscalation(ctx, InboxEscalation{
		WorkstreamID:        r.WorkstreamID,
		RunID:               r.RunID,
		DeployEnv:           r.DeployEnv,
		Workflow:            "after-action",
		WorkClass:           WorkClassOpsRepair,
		IncidentFingerprint: r.IncidentFingerprint,
		EscalationKind:      EscalationKind("after_action:" + string(r.Outcome)),
		Reason:              firstNonEmpty(r.Summary, r.RootCause),
		BlockedPaths:        slices.Clone(r.BlockedPaths),
		DryRun:              r.DryRun,
		Brief: IncidentBrief{
			BriefID:             r.ReportID,
			WorkstreamID:        r.WorkstreamID,
			RunID:               r.RunID,
			DeployEnv:           r.DeployEnv,
			IncidentFingerprint: r.IncidentFingerprint,
			RootCause:           r.RootCause,
			Confidence:          r.Confidence,
			ACPSession:          r.ACPSession,
			DryRun:              r.DryRun,
			CreatedAt:           r.CreatedAt,
		},
		BriefMarkdown: doc.Markdown,
		ACPSession:    r.ACPSession,
		CreatedAt:     r.CreatedAt,
	})
	if err != nil {
		return AfterActionReceipt{}, err
	}
	return AfterActionReceipt{
		ItemID:      rec.ItemID,
		DeliveredTo: []string{"ao-inbox"},
	}, nil
}

// HTTPIntakeAfterActionSink posts structured JSON+Markdown after-action reports
// to an ao inbox or workstream-intake connector HTTP endpoint.
type HTTPIntakeAfterActionSink struct {
	Name      string
	Endpoint  string
	TokenFile string
	HTTP      *http.Client
	Timeout   time.Duration
}

// EmitAfterAction posts doc to s.Endpoint.
func (s *HTTPIntakeAfterActionSink) EmitAfterAction(ctx context.Context, doc AfterActionDocument) (AfterActionReceipt, error) {
	if s == nil || strings.TrimSpace(s.Endpoint) == "" {
		return AfterActionReceipt{}, errors.New("ops: intake connector endpoint is required")
	}
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	raw, err := json.Marshal(doc)
	if err != nil {
		return AfterActionReceipt{}, fmt.Errorf("ops: marshal after-action report: %w", err)
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, strings.TrimSpace(s.Endpoint), bytes.NewReader(raw))
	if err != nil {
		return AfterActionReceipt{}, fmt.Errorf("ops: build intake after-action request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(s.TokenFile) != "" {
		tok, err := readBearerTokenFile(s.TokenFile)
		if err != nil {
			return AfterActionReceipt{}, fmt.Errorf("ops: read intake token_file: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	hc := s.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return AfterActionReceipt{}, fmt.Errorf("ops: post after-action to %s: %w", firstNonEmpty(s.Name, s.Endpoint), err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return AfterActionReceipt{}, fmt.Errorf("ops: post after-action to %s: HTTP %d: %s", firstNonEmpty(s.Name, s.Endpoint), resp.StatusCode, strings.TrimSpace(string(body)))
	}
	name := firstNonEmpty(s.Name, "intake-connector")
	var decoded struct {
		ItemID string `json:"item_id"`
		ID     string `json:"id"`
	}
	_ = json.Unmarshal(body, &decoded)
	return AfterActionReceipt{
		ItemID:       firstNonEmpty(decoded.ItemID, decoded.ID, doc.Report.ReportID),
		DeliveredTo:  []string{name},
		ConnectorIDs: []string{name},
	}, nil
}

// MultiAfterActionSink fans out after-action reports to ao inbox and all
// configured intake connectors.
type MultiAfterActionSink struct {
	Sinks []AfterActionSink
}

// EmitAfterAction delivers doc to every configured sink, aggregating delivery
// receipts and errors.
func (m *MultiAfterActionSink) EmitAfterAction(ctx context.Context, doc AfterActionDocument) (AfterActionReceipt, error) {
	if m == nil || len(m.Sinks) == 0 {
		return AfterActionReceipt{}, nil
	}
	var (
		receipt AfterActionReceipt
		errs    []error
	)
	for _, sink := range m.Sinks {
		if sink == nil {
			continue
		}
		rec, err := sink.EmitAfterAction(ctx, doc)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if receipt.ItemID == "" {
			receipt.ItemID = rec.ItemID
		}
		receipt.DeliveredTo = append(receipt.DeliveredTo, rec.DeliveredTo...)
		receipt.ConnectorIDs = append(receipt.ConnectorIDs, rec.ConnectorIDs...)
	}
	receipt.DeliveredTo = uniqueSortedStrings(receipt.DeliveredTo)
	receipt.ConnectorIDs = uniqueSortedStrings(receipt.ConnectorIDs)
	return receipt, errors.Join(errs...)
}

// -----------------------------------------------------------------------------
// Bounded Low-Risk Autonomous Remediation Engine
// -----------------------------------------------------------------------------

// SortieFaultClearRequest requests bounded autonomous clearing of a recovered
// transient Sortie platform fault open > 5m.
type SortieFaultClearRequest struct {
	Workstream          deliverable.WorkstreamContext
	IncidentFingerprint string
	FaultID             string
	Service             string
	Namespace           string
	PersonAction        string
	OpenDuration        time.Duration
	OpenedAt            time.Time
	Brief               *IncidentBrief
	DryRun              bool
}

// BoundedFixRequest requests bounded staging, dev/ENV=vm verification, and
// optional low-risk auto-merge of a non-security operational fix strictly
// outside workclasses.json protected_paths.
type BoundedFixRequest struct {
	Workstream          deliverable.WorkstreamContext
	Spec                OpsSpec
	RepairSpec          RepairSpec
	RepairOutput        RepairOutput
	Brief               IncidentBrief
	PRTitle             string
	PRBody              string
	AutoMergeRequested  bool
	DryRun              bool
	SkipPreVerifyIfDone *VerificationResult
}

// RemediationOutcome captures the structured result and after-action report of
// a bounded remediation attempt.
type RemediationOutcome struct {
	Executed     bool                 `json:"executed"`
	DryRun       bool                 `json:"dry_run,omitempty"`
	FaultCleared bool                 `json:"fault_cleared,omitempty"`
	PR           *PullRequest         `json:"pr,omitempty"`
	Merged       bool                 `json:"merged,omitempty"`
	MergeCommit  string               `json:"merge_commit,omitempty"`
	Verification *VerificationResult  `json:"verification,omitempty"`
	HealthProbe  *HealthProbeResult   `json:"health_probe,omitempty"`
	AfterAction  *AfterActionDocument `json:"after_action,omitempty"`
	Receipt      AfterActionReceipt   `json:"receipt,omitempty"`
}

// RemediationEngine executes bounded low-risk autonomous remediation with
// opt-in gating (enabled: false default), per-fingerprint anti-thrash
// cooldowns, mandatory dev/ENV=vm verification, fail-closed security-boundary
// blocking (ErrHumanWait), and structured JSON+Markdown after-action reporting.
type RemediationEngine struct {
	Policy      BoundedRemediationPolicy
	PolicyEval  PolicyEvaluator
	Cooldown    CooldownTracker
	Sortie      SortieClient
	Health      HealthProber
	Verifier    DevVerifier
	SCM         SCMClient
	MergeSCM    BoundedMergeSCM
	AfterAction AfterActionSink
	Now         func() time.Time
}

func (e *RemediationEngine) now() time.Time {
	if e != nil && e.Now != nil {
		return e.Now().UTC()
	}
	return time.Now().UTC()
}

func (e *RemediationEngine) policy() BoundedRemediationPolicy {
	if e == nil {
		return BoundedRemediationPolicy{}.Normalize()
	}
	return e.Policy.Normalize()
}

func (e *RemediationEngine) evaluator() PolicyEvaluator {
	pol := e.policy()
	if e != nil && e.PolicyEval != nil {
		if len(pol.ProtectedPaths) == 0 {
			return e.PolicyEval
		}
		if pe, ok := e.PolicyEval.(*PathPolicyEvaluator); ok && pe != nil {
			combined := append(slices.Clone(pe.ProtectedPaths), pol.ProtectedPaths...)
			if len(pe.ProtectedPaths) == 0 {
				combined = append(DefaultProtectedPaths(), pol.ProtectedPaths...)
			}
			return &PathPolicyEvaluator{
				ProtectedPaths:  combined,
				AllowedPrefixes: slices.Clone(pe.AllowedPrefixes),
			}
		}
		return e.PolicyEval
	}
	return DefaultPolicyEvaluator(pol.ProtectedPaths...)
}

// ValidatePaths enforces fail-closed security boundaries (auth, signing,
// NetworkPolicy, cp-egress/quotas, workclasses.*, BOUNDARIES.md) and
// workclasses.json protected_paths. Any violation returns an error wrapping
// deliverable.ErrHumanWait.
func (e *RemediationEngine) ValidatePaths(ctx context.Context, paths []string) (PathCheckResult, error) {
	if len(paths) == 0 {
		return PathCheckResult{
			Allowed:      false,
			WorkClass:    WorkClassOpsRepair,
			MatchedRules: []string{"empty_target_paths"},
			Reason:       "bounded remediation requires at least one validated non-protected path",
		}, fmt.Errorf("%w: empty target paths", ErrSecurityBoundaryBlocked)
	}
	if secBlocked, secRules := CheckSecurityBoundaries(paths); len(secBlocked) > 0 {
		res := PathCheckResult{
			Allowed:      false,
			WorkClass:    WorkClassOpsRepair,
			CheckedPaths: slices.Clone(paths),
			BlockedPaths: secBlocked,
			MatchedRules: secRules,
			Reason:       fmt.Sprintf("path(s) %s hit hard-blocked security boundary (%s)", strings.Join(secBlocked, ", "), strings.Join(secRules, ", ")),
		}
		return res, fmt.Errorf("%w: %s", ErrSecurityBoundaryBlocked, res.Reason)
	}
	res, err := e.evaluator().CheckPaths(ctx, WorkClassOpsRepair, paths)
	if err != nil {
		return res, fmt.Errorf("%w: policy evaluation error: %v", ErrSecurityBoundaryBlocked, err)
	}
	if !res.Allowed {
		return res, fmt.Errorf("%w: %s", ErrSecurityBoundaryBlocked, res.Reason)
	}
	// Defense in depth: if a custom PolicyEvaluator (not *PathPolicyEvaluator)
	// was injected alongside Policy.ProtectedPaths, enforce Policy.ProtectedPaths
	// fail-closed as well so workclasses.json protected_paths are never skipped.
	pol := e.policy()
	if len(pol.ProtectedPaths) > 0 && e != nil && e.PolicyEval != nil {
		if _, isPathEval := e.PolicyEval.(*PathPolicyEvaluator); !isPathEval {
			polRes, polErr := DefaultPolicyEvaluator(pol.ProtectedPaths...).CheckPaths(ctx, WorkClassOpsRepair, paths)
			if polErr != nil {
				return polRes, fmt.Errorf("%w: protected_paths evaluation error: %v", ErrSecurityBoundaryBlocked, polErr)
			}
			if !polRes.Allowed {
				return polRes, fmt.Errorf("%w: %s", ErrSecurityBoundaryBlocked, polRes.Reason)
			}
		}
	}
	return res, nil
}

// ClearTransientSortieFault verifies that bounded remediation is opted in,
// confirms the fault has no person_action and has been open > 5m, enforces
// per-fingerprint anti-thrash cooldown, verifies live recovery via HealthProber,
// calls Sortie POST /api/v1/platform-faults/{id}/action-done, and emits a
// structured JSON+Markdown after-action report.
func (e *RemediationEngine) ClearTransientSortieFault(ctx context.Context, req SortieFaultClearRequest) (RemediationOutcome, error) {
	now := e.now()
	pol := e.policy()
	fp := strings.TrimSpace(req.IncidentFingerprint)
	if fp == "" {
		fp = "sortie-fault-" + safeName(req.FaultID)
	}

	report := AfterActionReport{
		ReportID:            fmt.Sprintf("aar-%s-%s", safeName(fp), safeName(firstNonEmpty(req.Workstream.RunID, now.Format("20060102T150405Z")))),
		WorkstreamID:        req.Workstream.WorkstreamID,
		RunID:               req.Workstream.RunID,
		DeployEnv:           req.Workstream.DeployEnv,
		IncidentFingerprint: fp,
		PlaybookID:          PlaybookSortieTransientFault,
		PlaybookName:        "Sortie Stale Transient Platform Fault Clear",
		FailureMode:         "Sortie transient platform fault open > 5m without person_action",
		ActionKind:          ActionSortieFaultClear,
		FaultID:             req.FaultID,
		DryRun:              req.DryRun,
		CreatedAt:           now,
	}
	if req.Brief != nil {
		report.RootCause = req.Brief.RootCause
		report.Confidence = req.Brief.Confidence
		report.ACPSession = req.Brief.ACPSession
	}

	// 1. Strict opt-in policy flag (enabled: false default).
	if !pol.CanClearSortieFault() {
		report.Outcome = OutcomeBlockedHumanWait
		report.Summary = "Autonomous Sortie transient fault clearing is disabled (enabled: false); escalating fail-closed to human operator."
		report.PolicyDecisions = append(report.PolicyDecisions, "bounded_remediation.enabled=false -> ErrHumanWait")
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{AfterAction: &doc, Receipt: rec}, ErrRemediationDisabled
	}

	// 2. Confirm fault metadata and enforce no person_action + open > 5m.
	faultID := strings.TrimSpace(req.FaultID)
	if faultID == "" {
		return RemediationOutcome{}, errors.New("ops: sortie fault_id is required")
	}
	personAction := normalizePersonAction(req.PersonAction)
	openDur := req.OpenDuration
	if openDur == 0 && !req.OpenedAt.IsZero() && now.After(req.OpenedAt) {
		openDur = now.Sub(req.OpenedAt)
	}

	if !req.DryRun && e.Sortie != nil {
		live, err := e.Sortie.GetPlatformFault(ctx, faultID)
		if err != nil {
			report.Outcome = OutcomeFailed
			report.Summary = fmt.Sprintf("Failed to inspect live Sortie platform fault %q: %v", faultID, err)
			doc, rec, _ := e.EmitReport(ctx, report)
			return RemediationOutcome{AfterAction: &doc, Receipt: rec}, err
		}
		if pa := normalizePersonAction(live.PersonAction); pa != "" {
			personAction = pa
		}
		if !live.OpenedAt.IsZero() && now.After(live.OpenedAt) {
			openDur = now.Sub(live.OpenedAt)
		}
		if !live.Open {
			report.Outcome = OutcomeRemediated
			report.FaultCleared = true
			report.Summary = fmt.Sprintf("Sortie platform fault %q is already cleared.", faultID)
			report.ActionsTaken = append(report.ActionsTaken, fmt.Sprintf("Verified Sortie platform fault %q already closed", faultID))
			doc, rec, err := e.EmitReport(ctx, report)
			return RemediationOutcome{Executed: false, FaultCleared: true, AfterAction: &doc, Receipt: rec}, err
		}
	}

	if personAction != "" {
		report.Outcome = OutcomeBlockedHumanWait
		report.Summary = fmt.Sprintf("Sortie platform fault %q carries person_action (%s); refusing autonomous clear fail-closed.", faultID, personAction)
		report.PolicyDecisions = append(report.PolicyDecisions, fmt.Sprintf("person_action=%q -> ErrHumanWait", personAction))
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{AfterAction: &doc, Receipt: rec}, fmt.Errorf("%w: sortie fault %q requires person_action %q", deliverable.ErrHumanWait, faultID, personAction)
	}

	if openDur <= pol.SortieFaultMinAge {
		report.Outcome = OutcomeFailed
		report.Summary = fmt.Sprintf("Sortie fault %q has only been open %s (<= %s threshold); refusing premature clear.", faultID, openDur.Round(time.Second), pol.SortieFaultMinAge)
		return RemediationOutcome{}, fmt.Errorf("%w: fault %q open %s <= %s", ErrFaultNotStale, faultID, openDur.Round(time.Second), pol.SortieFaultMinAge)
	}

	// 3. Dry-run returns plan and after-action report without calling action-done.
	if req.DryRun {
		if e.Cooldown != nil {
			if err := e.Cooldown.Check(fp, now, pol); err != nil {
				report.Outcome = OutcomeCooldownSuppressed
				report.Summary = fmt.Sprintf("Dry-run suppressed by anti-thrash cooldown: %v", err)
				report.PolicyDecisions = append(report.PolicyDecisions, err.Error())
				doc, rec, _ := e.EmitReport(ctx, report)
				return RemediationOutcome{DryRun: true, AfterAction: &doc, Receipt: rec}, err
			}
		}
		report.Outcome = OutcomeDryRun
		report.Summary = fmt.Sprintf("dry_run: would verify health and POST /api/v1/platform-faults/%s/action-done for stale transient fault (open %s)", faultID, openDur.Round(time.Second))
		report.ActionsTaken = append(report.ActionsTaken, "dry_run: skipped health-verified Sortie action-done POST")
		report.PolicyDecisions = append(report.PolicyDecisions, "bounded_remediation.enabled=true; dry_run=true")
		doc, rec, err := e.EmitReport(ctx, report)
		return RemediationOutcome{Executed: false, DryRun: true, AfterAction: &doc, Receipt: rec}, err
	}

	// 4. Mandatory recovery health probe BEFORE mutating Sortie state.
	if e.Health == nil {
		return RemediationOutcome{}, fmt.Errorf("%w: health prober is not configured (fail-closed)", ErrHealthProbeFailed)
	}
	probeRes, err := e.Health.CheckHealth(ctx, firstNonEmpty(req.Service, "sortie"), req.Namespace)
	if err != nil {
		report.Outcome = OutcomeFailed
		report.Summary = fmt.Sprintf("Health probe error while verifying recovery for Sortie fault %q: %v", faultID, err)
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{AfterAction: &doc, Receipt: rec}, fmt.Errorf("%w: %v", ErrHealthProbeFailed, err)
	}
	report.HealthProbe = &probeRes
	if !probeRes.Healthy {
		report.Outcome = OutcomeFailed
		report.Summary = fmt.Sprintf("Health probes reported unhealthy (%s); refusing to clear Sortie fault %q.", probeRes.Summary, faultID)
		report.PolicyDecisions = append(report.PolicyDecisions, "health_probe.healthy=false -> refused clear")
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{HealthProbe: &probeRes, AfterAction: &doc, Receipt: rec}, fmt.Errorf("%w: %s", ErrHealthProbeFailed, probeRes.Summary)
	}

	// 5. Atomic per-fingerprint cooldown & anti-thrash reservation.
	if e.Cooldown != nil {
		if err := e.Cooldown.CheckAndRecord(fp, now, pol); err != nil {
			report.Outcome = OutcomeCooldownSuppressed
			report.Summary = fmt.Sprintf("Suppressed Sortie fault %q clear due to anti-thrash cooldown: %v", faultID, err)
			report.PolicyDecisions = append(report.PolicyDecisions, err.Error())
			doc, rec, _ := e.EmitReport(ctx, report)
			return RemediationOutcome{HealthProbe: &probeRes, AfterAction: &doc, Receipt: rec}, err
		}
	}

	if e.Sortie == nil {
		return RemediationOutcome{}, errors.New("ops: sortie client is not configured")
	}

	// 6. Invoke POST /api/v1/platform-faults/{id}/action-done.
	note := fmt.Sprintf("bounded-ops-remediation: verified health recovery (%s) after %s open duration (fingerprint=%s)", firstNonEmpty(probeRes.Summary, "healthy"), openDur.Round(time.Second), fp)
	clearRes, err := e.Sortie.ClearPlatformFault(ctx, faultID, note)
	if err != nil {
		report.Outcome = OutcomeFailed
		report.Summary = fmt.Sprintf("Failed to clear Sortie platform fault %q via action-done: %v", faultID, err)
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{HealthProbe: &probeRes, AfterAction: &doc, Receipt: rec}, err
	}

	report.Outcome = OutcomeFaultCleared
	report.FaultCleared = clearRes.Cleared
	if report.RootCause == "" {
		report.RootCause = fmt.Sprintf("Transient Sortie platform fault %q remained open %s (> 5m) after platform recovery", faultID, openDur.Round(time.Second))
	}
	report.Summary = fmt.Sprintf("Verified recovery health and cleared stale transient Sortie platform fault %q via POST /api/v1/platform-faults/%s/action-done.", faultID, faultID)
	report.ActionsTaken = []string{
		fmt.Sprintf("Verified Sortie fault %q open %s (> %s) with no person_action", faultID, openDur.Round(time.Second), pol.SortieFaultMinAge),
		fmt.Sprintf("Confirmed recovery via health probe: %s", firstNonEmpty(probeRes.Summary, "healthy")),
		fmt.Sprintf("Invoked POST /api/v1/platform-faults/%s/action-done (cleared=%t)", faultID, clearRes.Cleared),
	}
	report.PolicyDecisions = []string{
		"bounded_remediation.enabled=true",
		"person_action=none",
		fmt.Sprintf("cooldown=%s anti_thrash_window=%s max_attempts=%d passed", pol.Cooldown, pol.AntiThrashWindow, pol.MaxAttemptsPerWindow),
	}

	doc, rec, emitErr := e.EmitReport(ctx, report)
	return RemediationOutcome{
		Executed:     true,
		FaultCleared: clearRes.Cleared,
		HealthProbe:  &probeRes,
		AfterAction:  &doc,
		Receipt:      rec,
	}, emitErr
}

// ExecuteBoundedFix enforces fail-closed security-boundary blocking, opt-in
// policy gating, anti-thrash cooldowns, mandatory dev/ENV=vm verification
// (DevVerifier.VerifyDevVM), PR staging, optional bounded non-security
// auto-merge, and structured JSON+Markdown after-action report emission.
func (e *RemediationEngine) ExecuteBoundedFix(ctx context.Context, req BoundedFixRequest) (RemediationOutcome, error) {
	now := e.now()
	pol := e.policy()
	fp := firstNonEmpty(req.Spec.IncidentFingerprint, req.RepairSpec.IncidentFingerprint, req.Brief.IncidentFingerprint)
	allPaths := slices.Clone(candidateRepairPaths(req.Spec))
	allPaths = append(allPaths, req.RepairSpec.TargetPaths...)
	allPaths = append(allPaths, req.Brief.RecommendedAction.TargetPaths...)
	allPaths = append(allPaths, req.Brief.ProposedPlan.TargetPaths...)
	allPaths = append(allPaths, req.RepairOutput.ChangedPaths...)
	allPaths = append(allPaths, req.RepairOutput.Plan.TargetPaths...)
	allPaths = uniqueSortedStrings(allPaths)

	report := AfterActionReport{
		ReportID:            fmt.Sprintf("aar-%s-%s", safeName(fp), safeName(firstNonEmpty(req.Workstream.RunID, now.Format("20060102T150405Z")))),
		WorkstreamID:        req.Workstream.WorkstreamID,
		RunID:               req.Workstream.RunID,
		DeployEnv:           req.Workstream.DeployEnv,
		IncidentFingerprint: fp,
		RootCause:           req.Brief.RootCause,
		Confidence:          req.Brief.Confidence,
		ActionKind:          req.Brief.RecommendedAction.Kind,
		TargetPaths:         allPaths,
		ACPSession:          req.RepairOutput.ACPSession,
		DryRun:              req.DryRun,
		CreatedAt:           now,
	}
	if req.Brief.Playbook != nil {
		report.PlaybookID = req.Brief.Playbook.ID
		report.PlaybookName = req.Brief.Playbook.Name
		report.FailureMode = req.Brief.Playbook.FailureMode
	}

	// 1. Unconditional fail-closed prod-mutation & security-boundary block
	// (enforced EVEN when enabled: true and ENV=vm checks pass!).
	if req.Spec.RequiresProdMutation || req.RepairSpec.RequiresProdMutation ||
		req.RepairOutput.RequiresProdMutation || req.RepairOutput.Plan.RequiresProdMutation ||
		req.Spec.WorkClass == WorkClassProdMutation || req.RepairSpec.WorkClass == WorkClassProdMutation {
		report.Outcome = OutcomeBlockedHumanWait
		report.BlockedPaths = allPaths
		report.Summary = "Direct production cluster mutation is strictly hard-blocked; requires signed human approval."
		report.PolicyDecisions = append(report.PolicyDecisions, "requires_prod_mutation=true -> ErrHumanWait")
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{AfterAction: &doc, Receipt: rec}, fmt.Errorf("%w: direct production mutation requires signed human approval", deliverable.ErrHumanWait)
	}

	checkRes, pathErr := e.ValidatePaths(ctx, allPaths)
	if pathErr != nil {
		report.Outcome = OutcomeBlockedHumanWait
		report.BlockedPaths = checkRes.BlockedPaths
		report.Summary = fmt.Sprintf("Hard-blocked protected/security-boundary remediation: %s", checkRes.Reason)
		report.PolicyDecisions = append(report.PolicyDecisions, checkRes.MatchedRules...)
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{AfterAction: &doc, Receipt: rec}, pathErr
	}

	// 2. Enforce opt-in policy flag (enabled: false default).
	if !pol.Enabled {
		report.Outcome = OutcomeBlockedHumanWait
		report.Summary = "Bounded autonomous remediation is disabled (enabled: false); refusing autonomous execution/auto-merge."
		report.PolicyDecisions = append(report.PolicyDecisions, "bounded_remediation.enabled=false -> ErrHumanWait")
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{AfterAction: &doc, Receipt: rec}, ErrRemediationDisabled
	}

	// 3. Dry-run returns structured plan + after-action report without mutating SCM.
	if req.DryRun {
		if e.Cooldown != nil {
			if err := e.Cooldown.Check(fp, now, pol); err != nil {
				report.Outcome = OutcomeCooldownSuppressed
				report.Summary = fmt.Sprintf("Dry-run suppressed by anti-thrash cooldown: %v", err)
				doc, rec, _ := e.EmitReport(ctx, report)
				return RemediationOutcome{DryRun: true, AfterAction: &doc, Receipt: rec}, err
			}
		}
		report.Outcome = OutcomeDryRun
		report.Summary = fmt.Sprintf("dry_run: validated non-protected paths (%s); skipped PR staging and merge", strings.Join(allPaths, ", "))
		report.ActionsTaken = append(report.ActionsTaken, "dry_run: policy & security-boundary validation passed")
		doc, rec, err := e.EmitReport(ctx, report)
		return RemediationOutcome{DryRun: true, AfterAction: &doc, Receipt: rec}, err
	}

	// 4. Mandatory dev / ENV=vm verification via DevVerifier.VerifyDevVM.
	var vres VerificationResult
	if req.SkipPreVerifyIfDone != nil {
		vres = *req.SkipPreVerifyIfDone
	} else {
		if e.Verifier == nil {
			return RemediationOutcome{}, errors.New("ops: dev/ENV=vm verifier is not configured (fail-closed)")
		}
		var verr error
		vres, verr = e.Verifier.VerifyDevVM(ctx, req.Workstream, req.RepairSpec, req.RepairOutput)
		if verr != nil {
			report.Outcome = OutcomeFailed
			report.Summary = fmt.Sprintf("dev/ENV=vm verification errored: %v", verr)
			doc, rec, _ := e.EmitReport(ctx, report)
			return RemediationOutcome{AfterAction: &doc, Receipt: rec}, fmt.Errorf("ops: dev/ENV=vm verification error: %w", verr)
		}
	}
	report.Verification = &vres
	if !vres.Passed || !strings.EqualFold(vres.Environment, "dev") || !strings.EqualFold(vres.EnvMode, "vm") {
		report.Outcome = OutcomeFailed
		report.Summary = fmt.Sprintf("dev/ENV=vm verification failed (passed=%t env=%q mode=%q): %s", vres.Passed, vres.Environment, vres.EnvMode, vres.Summary)
		report.PolicyDecisions = append(report.PolicyDecisions, "dev_vm_verification=failed -> refused")
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{Verification: &vres, AfterAction: &doc, Receipt: rec}, fmt.Errorf("%w: dev/ENV=vm verification failed: %s", deliverable.ErrGateFailed, vres.Summary)
	}

	// 5. Defense-in-depth security-boundary & protected-path re-check right before SCM.
	if _, err := e.ValidatePaths(ctx, allPaths); err != nil {
		return RemediationOutcome{Verification: &vres}, err
	}

	// 6. Per-fingerprint anti-thrash cooldown reservation.
	if e.Cooldown != nil {
		if err := e.Cooldown.CheckAndRecord(fp, now, pol); err != nil {
			report.Outcome = OutcomeCooldownSuppressed
			report.Summary = fmt.Sprintf("Bounded fix suppressed by per-fingerprint cooldown: %v", err)
			report.PolicyDecisions = append(report.PolicyDecisions, err.Error())
			doc, rec, _ := e.EmitReport(ctx, report)
			return RemediationOutcome{Verification: &vres, AfterAction: &doc, Receipt: rec}, err
		}
	}

	scm := e.SCM
	if scm == nil && e.MergeSCM != nil {
		scm = e.MergeSCM
	}
	if scm == nil {
		return RemediationOutcome{Verification: &vres}, errors.New("ops: SCM client is not configured")
	}
	if req.RepairOutput.HeadSHA == "" {
		return RemediationOutcome{Verification: &vres}, errors.New("ops: repair output head_sha is required")
	}

	repo := firstNonEmpty(req.Spec.Repository, req.RepairSpec.Repository)
	if !validRepository(repo) {
		return RemediationOutcome{Verification: &vres}, fmt.Errorf("ops: invalid repository %q", repo)
	}
	branch := firstNonEmpty(req.RepairOutput.Branch, req.RepairSpec.Branch, repairBranchName(req.Spec))
	if !validBranchName(branch) {
		return RemediationOutcome{Verification: &vres}, fmt.Errorf("ops: invalid branch %q", branch)
	}
	autoMerge := req.AutoMergeRequested && pol.CanAutoMergeBoundedFix() && e.MergeSCM != nil
	prLabels := []string{"ops-repair", "dev-verified"}
	if autoMerge {
		prLabels = append(prLabels, "bounded-low-risk-automerge")
	} else {
		prLabels = append(prLabels, "no-auto-merge")
	}

	pr, err := scm.EnsurePullRequest(ctx, PullRequestRequest{
		Repository:          repo,
		BaseBranch:          firstNonEmpty(req.Spec.BaseBranch, req.RepairSpec.BaseBranch, "main"),
		Branch:              branch,
		HeadSHA:             req.RepairOutput.HeadSHA,
		Title:               firstNonEmpty(req.PRTitle, fmt.Sprintf("fix(ops): remediate %s", fp)),
		Body:                firstNonEmpty(req.PRBody, req.Brief.RenderMarkdown()),
		Draft:               !autoMerge,
		WorkstreamID:        req.Workstream.WorkstreamID,
		IncidentFingerprint: fp,
		Labels:              prLabels,
	})
	if err != nil {
		report.Outcome = OutcomeFailed
		report.Summary = fmt.Sprintf("Failed to stage remediation PR: %v", err)
		doc, rec, _ := e.EmitReport(ctx, report)
		return RemediationOutcome{Verification: &vres, AfterAction: &doc, Receipt: rec}, err
	}
	if pr.HeadSHA != "" && pr.HeadSHA != req.RepairOutput.HeadSHA {
		return RemediationOutcome{Verification: &vres, PR: &pr}, fmt.Errorf("ops: PR #%d head %s does not match verified head %s", pr.Number, pr.HeadSHA, req.RepairOutput.HeadSHA)
	}

	report.PRNumber = pr.Number
	report.PRURL = pr.URL
	report.Outcome = OutcomePROpened
	report.ActionsTaken = append(report.ActionsTaken,
		fmt.Sprintf("Verified fix in %s (ENV=%s): %s", vres.Environment, vres.EnvMode, firstNonEmpty(vres.Summary, "passed")),
		fmt.Sprintf("Staged remediation PR #%d (%s)", pr.Number, pr.URL),
	)
	report.PolicyDecisions = append(report.PolicyDecisions,
		"protected_paths=clear",
		"security_boundaries=clear",
		"dev_vm_verification=passed",
	)

	var merged bool
	var mergeCommit string
	if autoMerge {
		mres, merr := e.MergeSCM.MergePullRequest(ctx, MergePullRequestRequest{
			Repository:          repo,
			Number:              pr.Number,
			HeadSHA:             req.RepairOutput.HeadSHA,
			WorkstreamID:        req.Workstream.WorkstreamID,
			IncidentFingerprint: fp,
		})
		if merr != nil {
			report.Outcome = OutcomeFailed
			report.Summary = fmt.Sprintf("Staged PR #%d but bounded auto-merge failed: %v", pr.Number, merr)
			doc, rec, _ := e.EmitReport(ctx, report)
			return RemediationOutcome{Executed: true, PR: &pr, Verification: &vres, AfterAction: &doc, Receipt: rec}, merr
		}
		merged = mres.Merged
		mergeCommit = mres.MergeCommit
		report.Merged = merged
		report.MergeCommit = mergeCommit
		if merged {
			report.Outcome = OutcomePRMerged
			report.ActionsTaken = append(report.ActionsTaken, fmt.Sprintf("Merged bounded non-security operational fix PR #%d (commit=%s)", pr.Number, firstNonEmpty(mergeCommit, req.RepairOutput.HeadSHA)))
			report.PolicyDecisions = append(report.PolicyDecisions, "bounded_remediation.allow_bounded_pr_merge=true -> merged")
		}
	}

	if report.Summary == "" {
		if merged {
			report.Summary = fmt.Sprintf("Verified bounded non-security fix in dev/ENV=vm and merged PR #%d (%s).", pr.Number, pr.URL)
		} else {
			report.Summary = fmt.Sprintf("Verified bounded non-security fix in dev/ENV=vm and opened remediation PR #%d (%s).", pr.Number, pr.URL)
		}
	}

	doc, rec, emitErr := e.EmitReport(ctx, report)
	return RemediationOutcome{
		Executed:     true,
		PR:           &pr,
		Merged:       merged,
		MergeCommit:  mergeCommit,
		Verification: &vres,
		AfterAction:  &doc,
		Receipt:      rec,
	}, emitErr
}

// EmitReport renders report to Markdown and delivers the JSON+Markdown document
// to e.AfterAction (ao inbox + configured intake connectors).
func (e *RemediationEngine) EmitReport(ctx context.Context, report AfterActionReport) (AfterActionDocument, AfterActionReceipt, error) {
	if report.CreatedAt.IsZero() {
		report.CreatedAt = e.now()
	}
	if report.ReportID == "" {
		report.ReportID = fmt.Sprintf("aar-%s-%s", safeName(firstNonEmpty(report.IncidentFingerprint, "ops")), report.CreatedAt.UTC().Format("20060102T150405Z"))
	}
	doc := AfterActionDocument{
		Report:   report,
		Markdown: report.RenderMarkdown(),
	}
	if e == nil || e.AfterAction == nil {
		return doc, AfterActionReceipt{}, nil
	}
	rec, err := e.AfterAction.EmitAfterAction(ctx, doc)
	return doc, rec, err
}

func readBearerTokenFile(filePath string) (string, error) {
	raw, err := os.ReadFile(filePath) // #nosec G304 -- operator-configured token_file path
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("token file is empty")
	}
	return tok, nil
}

package domain

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// FlowStep defines a single ordered execution stage inside a WorkstreamFlow.
type FlowStep struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	Kind           string         `json:"kind"`
	WorkClass      string         `json:"workclass,omitempty"`
	Agent          string         `json:"agent,omitempty"`
	TimeoutSeconds int            `json:"timeout_seconds,omitempty"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

// Validate enforces fail-closed invariants for a FlowStep.
func (s FlowStep) Validate() error {
	if err := validateCatalogSlug("step.id", s.ID); err != nil {
		return err
	}
	if strings.TrimSpace(s.Name) == "" {
		return NewError(ErrCodeValidation, fmt.Sprintf("step %q name is required", s.ID))
	}
	if strings.TrimSpace(s.Kind) == "" {
		return NewError(ErrCodeValidation, fmt.Sprintf("step %q kind is required", s.ID))
	}
	if s.TimeoutSeconds < 0 {
		return NewError(ErrCodeValidation, fmt.Sprintf("step %q timeout_seconds must be non-negative", s.ID))
	}
	return nil
}

// FlowGate defines an approval or verification gate placed after a FlowStep.
type FlowGate struct {
	AfterStep    string `json:"after_step"`
	Kind         string `json:"kind"`
	RequiredRole Role   `json:"required_role,omitempty"`
	RequireMFA   bool   `json:"require_mfa,omitempty"`
	Description  string `json:"description,omitempty"`
}

// Validate enforces fail-closed invariants for a FlowGate against the set of
// declared step IDs in its parent WorkstreamFlow.
func (g FlowGate) Validate(stepIDs map[string]struct{}) error {
	after := strings.TrimSpace(g.AfterStep)
	if after == "" {
		return NewError(ErrCodeValidation, "gate after_step is required")
	}
	if _, ok := stepIDs[after]; !ok {
		return NewError(ErrCodeValidation, fmt.Sprintf("gate after_step %q does not match any step in flow", after))
	}
	if strings.TrimSpace(g.Kind) == "" {
		return NewError(ErrCodeValidation, fmt.Sprintf("gate after_step %q kind is required", after))
	}
	if role := Role(strings.ToLower(strings.TrimSpace(string(g.RequiredRole)))); role != "" {
		if !IsValidRole(role) {
			return NewError(ErrCodeValidation, fmt.Sprintf("gate required_role %q is invalid", g.RequiredRole))
		}
	}
	return nil
}

// WorkstreamFlow is a tenant-scoped workflow template defining ordered stages,
// HITL/policy gates, default WorkClass, and spend budget for Workstreams.
type WorkstreamFlow struct {
	ID               string         `json:"id"`
	Slug             string         `json:"slug"`
	Name             string         `json:"name"`
	Description      string         `json:"description,omitempty"`
	WorkClass        string         `json:"workclass,omitempty"`
	Steps            []FlowStep     `json:"steps"`
	Gates            []FlowGate     `json:"gates"`
	DefaultBudgetUSD float64        `json:"default_budget_usd,omitempty"`
	Enabled          bool           `json:"enabled"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

// Validate enforces fail-closed schema invariants on a WorkstreamFlow.
func (f WorkstreamFlow) Validate() error {
	if err := validateCatalogSlug("slug", f.Slug); err != nil {
		return err
	}
	if strings.TrimSpace(f.Name) == "" {
		return NewError(ErrCodeValidation, "flow name is required")
	}
	if err := validateNonNegativeFloat("default_budget_usd", f.DefaultBudgetUSD); err != nil {
		return err
	}
	if len(f.Steps) == 0 {
		return NewError(ErrCodeValidation, "flow must define at least one step")
	}
	stepIDs := make(map[string]struct{}, len(f.Steps))
	for _, step := range f.Steps {
		if err := step.Validate(); err != nil {
			return err
		}
		cleanID := strings.TrimSpace(step.ID)
		if _, dup := stepIDs[cleanID]; dup {
			return NewError(ErrCodeValidation, fmt.Sprintf("duplicate step id %q in flow", cleanID))
		}
		stepIDs[cleanID] = struct{}{}
	}
	for _, gate := range f.Gates {
		if err := gate.Validate(stepIDs); err != nil {
			return err
		}
	}
	return nil
}

// ProjectRecord is a tenant-owned organizational project persisted in the
// control-plane catalog ledger.
type ProjectRecord struct {
	ID            string         `json:"id"`
	Slug          string         `json:"slug"`
	Name          string         `json:"name"`
	Description   string         `json:"description,omitempty"`
	DefaultBranch string         `json:"default_branch,omitempty"`
	SpecStorePath string         `json:"spec_store_path,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
}

// Validate enforces fail-closed invariants on a ProjectRecord.
func (p ProjectRecord) Validate() error {
	if err := validateCatalogSlug("slug", p.Slug); err != nil {
		return err
	}
	if strings.TrimSpace(p.Name) == "" {
		return NewError(ErrCodeValidation, "project name is required")
	}
	return nil
}

// RepositoryRecord binds a Git forge repository to a tenant-owned ProjectRecord.
type RepositoryRecord struct {
	ID            string         `json:"id"`
	ProjectID     string         `json:"project_id"`
	ForgeKind     ForgeKind      `json:"forge_kind"`
	Slug          string         `json:"slug"`
	DefaultBranch string         `json:"default_branch,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
}

// Validate enforces fail-closed invariants on a RepositoryRecord.
func (r RepositoryRecord) Validate() error {
	if strings.TrimSpace(r.ProjectID) == "" {
		return NewError(ErrCodeValidation, "project_id is required")
	}
	fk := ForgeKind(strings.ToLower(strings.TrimSpace(string(r.ForgeKind))))
	if !IsValidForgeKind(fk) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid forge_kind %q", r.ForgeKind))
	}
	if err := validateRepositorySlug(r.Slug); err != nil {
		return err
	}
	return nil
}

// WorkClassRecord is a DB-backed tenant overlay/definition for a WorkClass policy.
type WorkClassRecord struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	ConfigJSON  string    `json:"config_json"`
	Enabled     bool      `json:"enabled"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Validate enforces fail-closed invariants on a WorkClassRecord, including
// rejecting malformed or non-object ConfigJSON payloads, negative budgets,
// invalid gate modes, or attempts to weaken mandatory protected paths.
func (w WorkClassRecord) Validate() error {
	if err := validateCatalogSlug("name", w.Name); err != nil {
		return err
	}
	raw := strings.TrimSpace(w.ConfigJSON)
	if raw != "" {
		if !isValidJSONObject(raw) {
			return NewError(ErrCodeValidation, "config_json must be a valid JSON object")
		}
		if err := validateWorkClassConfigJSON(raw); err != nil {
			return err
		}
	}
	return nil
}

// validateWorkClassConfigJSON performs fail-closed structural and invariant
// validation of a WorkClassRecord's ConfigJSON (budget bounds, gate enums,
// and mandatory protected-path non-weakening) using a zero-dependency pure-Go
// JSON object parser so api/domain retains zero encoding/json imports. Full
// overlay compilation against embedded presets runs at the HTTP/resolver
// boundary via pkg/workclass.
func validateWorkClassConfigJSON(raw string) error {
	p := &jsonScanner{s: raw}
	p.skipWS()
	root, ok := p.readObject(0)
	if !ok {
		return NewError(ErrCodeValidation, "config_json must be a valid JSON object")
	}
	p.skipWS()
	if p.pos != len(p.s) {
		return NewError(ErrCodeValidation, "config_json has trailing data")
	}
	if budgetRaw, ok := root["budget"]; ok && budgetRaw != nil {
		budget, ok := budgetRaw.(map[string]any)
		if !ok {
			return NewError(ErrCodeValidation, "config_json.budget must be a JSON object")
		}
		for _, field := range []string{"max_usd", "max_retries", "max_open_prs", "max_spawn_depth", "concurrency"} {
			v, exists := budget[field]
			if !exists || v == nil {
				continue
			}
			num, ok := v.(float64)
			if !ok || math.IsNaN(num) || math.IsInf(num, 0) || num < 0 {
				return NewError(ErrCodeValidation, fmt.Sprintf("config_json.budget.%s must be a non-negative number", field))
			}
			if field == "concurrency" && num == 0 {
				return NewError(ErrCodeValidation, "config_json.budget.concurrency must be >= 1")
			}
		}
	}
	if gatesRaw, ok := root["gates"]; ok && gatesRaw != nil {
		gates, ok := gatesRaw.(map[string]any)
		if !ok {
			return NewError(ErrCodeValidation, "config_json.gates must be a JSON object")
		}
		for _, gateName := range []string{"pre_execute", "ship"} {
			gv, exists := gates[gateName]
			if !exists || gv == nil {
				continue
			}
			gs, ok := gv.(string)
			if !ok {
				return NewError(ErrCodeValidation, fmt.Sprintf("config_json.gates.%s must be a string", gateName))
			}
			trimmedGate := strings.TrimSpace(gs)
			valid := false
			switch gateName {
			case "pre_execute":
				switch trimmedGate {
				case "auto", "deny", "human_approval", "signed_approval":
					valid = true
				}
			case "ship":
				switch trimmedGate {
				case "auto_merge", "auto_merge_main", "deny", "human_approval", "pr_review", "report_only", "signed_approval":
					valid = true
				}
			}
			if !valid {
				return NewError(ErrCodeValidation, fmt.Sprintf("config_json.gates.%s has invalid policy %q", gateName, gs))
			}
		}
	}
	if scopeRaw, ok := root["scope"]; ok && scopeRaw != nil {
		scope, ok := scopeRaw.(map[string]any)
		if !ok {
			return NewError(ErrCodeValidation, "config_json.scope must be a JSON object")
		}
		if remRaw, exists := scope["remove_protected_paths"]; exists && remRaw != nil {
			remSlice, ok := remRaw.([]any)
			if !ok {
				return NewError(ErrCodeValidation, "config_json.scope.remove_protected_paths must be an array")
			}
			for _, item := range remSlice {
				s, ok := item.(string)
				if !ok {
					return NewError(ErrCodeValidation, "config_json.scope.remove_protected_paths entries must be strings")
				}
				lower := strings.ToLower(strings.TrimSpace(s))
				for _, mandatory := range []string{".ael/**", ".github/codeowners", ".github/workflows/**", "pkg/workclass/**", "workclasses.json"} {
					if lower == mandatory || strings.HasPrefix(lower, strings.TrimSuffix(mandatory, "/**")) {
						return NewError(ErrCodeValidation, fmt.Sprintf("config_json.scope.remove_protected_paths cannot weaken mandatory protected path %q", s))
					}
				}
			}
		}
	}
	return nil
}

// ProviderRoute configures a tenant-scoped logical model alias routing rule
// for centralized LLM/ACP routing and failover.
type ProviderRoute struct {
	ID            string         `json:"id"`
	Alias         string         `json:"alias"`
	Provider      string         `json:"provider"`
	Model         string         `json:"model"`
	BillingMode   string         `json:"billing_mode"`
	Priority      int            `json:"priority"`
	Enabled       bool           `json:"enabled"`
	FallbackAlias string         `json:"fallback_alias,omitempty"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
}

// Validate enforces fail-closed invariants on a ProviderRoute.
func (r ProviderRoute) Validate() error {
	if err := validateCatalogSlug("alias", r.Alias); err != nil {
		return err
	}
	if strings.TrimSpace(r.Provider) == "" {
		return NewError(ErrCodeValidation, "provider route provider is required")
	}
	if strings.TrimSpace(r.Model) == "" {
		return NewError(ErrCodeValidation, "provider route model is required")
	}
	bm := strings.ToLower(strings.TrimSpace(r.BillingMode))
	if bm == "" {
		bm = "api"
	}
	if !IsValidBillingMode(bm) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid provider route billing_mode %q", r.BillingMode))
	}
	if r.Priority < 0 {
		return NewError(ErrCodeValidation, "provider route priority must be non-negative")
	}
	if fb := strings.TrimSpace(r.FallbackAlias); fb != "" {
		if err := validateCatalogSlug("fallback_alias", fb); err != nil {
			return err
		}
	}
	return nil
}

// IsValidBillingMode reports whether raw is a supported LLM/ACP billing mode.
func IsValidBillingMode(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "api", "metered", "subscription", "local":
		return true
	default:
		return false
	}
}

// UsageRecord is an append-only tenant-scoped LLM/ACP token and USD metering record.
type UsageRecord struct {
	ID           string         `json:"id"`
	WorkstreamID string         `json:"workstream_id,omitempty"`
	SessionID    string         `json:"session_id,omitempty"`
	Provider     string         `json:"provider"`
	Model        string         `json:"model"`
	BillingMode  string         `json:"billing_mode"`
	InputTokens  int64          `json:"input_tokens"`
	OutputTokens int64          `json:"output_tokens"`
	CachedTokens int64          `json:"cached_tokens"`
	CostUSD      float64        `json:"cost_usd"`
	RecordedAt   time.Time      `json:"recorded_at"`
	Metadata     map[string]any `json:"metadata,omitempty"`
}

// TotalTokens returns input + output + cached tokens for the record.
func (u UsageRecord) TotalTokens() int64 {
	return u.InputTokens + u.OutputTokens + u.CachedTokens
}

// Validate enforces fail-closed metering invariants on a UsageRecord.
func (u UsageRecord) Validate() error {
	if strings.TrimSpace(u.Provider) == "" {
		return NewError(ErrCodeValidation, "usage provider is required")
	}
	if strings.TrimSpace(u.Model) == "" {
		return NewError(ErrCodeValidation, "usage model is required")
	}
	if !IsValidBillingMode(u.BillingMode) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid billing_mode %q", u.BillingMode))
	}
	if u.InputTokens < 0 || u.OutputTokens < 0 || u.CachedTokens < 0 {
		return NewError(ErrCodeValidation, "usage token counts must be non-negative")
	}
	if err := validateNonNegativeFloat("cost_usd", u.CostUSD); err != nil {
		return err
	}
	return nil
}

// IsValidQuotaScope reports whether scope is a supported QuotaWindow scope.
func IsValidQuotaScope(scope string) bool {
	switch strings.ToLower(strings.TrimSpace(scope)) {
	case "tenant", "project", "workstream", "session", "user", "provider":
		return true
	default:
		return false
	}
}

// IsValidQuotaPeriod reports whether period is a supported QuotaWindow period.
func IsValidQuotaPeriod(period string) bool {
	switch strings.ToLower(strings.TrimSpace(period)) {
	case "hourly", "daily", "weekly", "monthly", "rolling":
		return true
	default:
		return false
	}
}

// QuotaWindow tracks a tenant-scoped rolling or calendar spend/token budget cap.
type QuotaWindow struct {
	ID          string    `json:"id"`
	Scope       string    `json:"scope"`
	ScopeID     string    `json:"scope_id"`
	Period      string    `json:"period"`
	LimitUSD    float64   `json:"limit_usd"`
	SpentUSD    float64   `json:"spent_usd"`
	LimitTokens int64     `json:"limit_tokens"`
	SpentTokens int64     `json:"spent_tokens"`
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// IsExceeded reports whether spend or token usage has reached or exceeded an
// active positive ceiling in the quota window.
func (q QuotaWindow) IsExceeded() bool {
	if q.LimitUSD > 0 && q.SpentUSD >= q.LimitUSD {
		return true
	}
	if q.LimitTokens > 0 && q.SpentTokens >= q.LimitTokens {
		return true
	}
	return false
}

// QuotaEvaluation summarizes the tightest active QuotaWindow ceilings and
// fail-closed block status for a (tenant, workstream, job) execution scope.
type QuotaEvaluation struct {
	Blocked     bool
	StopReason  string
	LimitUSD    float64
	SpentUSD    float64
	LimitTokens int64
	SpentTokens int64
}

// EvaluateQuotaWindows evaluates all active QuotaWindows matching tenantID,
// workstreamID, or job at timestamp now, returning the tightest remaining
// ceilings and fail-closed block status.
func EvaluateQuotaWindows(windows []QuotaWindow, tenantID TenantID, workstreamID, job string, now time.Time) QuotaEvaluation {
	var out QuotaEvaluation
	tid := string(tenantID.Normalized())
	for _, qw := range windows {
		if !qw.WindowEnd.IsZero() && now.After(qw.WindowEnd) {
			continue
		}
		matches := false
		switch strings.ToLower(strings.TrimSpace(qw.Scope)) {
		case "tenant":
			matches = qw.ScopeID == "" || qw.ScopeID == tid
		case "workstream":
			matches = workstreamID != "" && qw.ScopeID == workstreamID
		case "job":
			matches = job != "" && qw.ScopeID == job
		}
		if !matches {
			continue
		}
		if qw.IsExceeded() {
			out.Blocked = true
			out.StopReason = "quota_window_exceeded"
		}
		if qw.LimitUSD > 0 && (out.LimitUSD == 0 || qw.LimitUSD-qw.SpentUSD < out.LimitUSD-out.SpentUSD) {
			out.LimitUSD = qw.LimitUSD
			if qw.SpentUSD > out.SpentUSD {
				out.SpentUSD = qw.SpentUSD
			}
		}
		if qw.LimitTokens > 0 && (out.LimitTokens == 0 || qw.LimitTokens-qw.SpentTokens < out.LimitTokens-out.SpentTokens) {
			out.LimitTokens = qw.LimitTokens
			if qw.SpentTokens > out.SpentTokens {
				out.SpentTokens = qw.SpentTokens
			}
		}
	}
	return out
}

// Validate enforces fail-closed invariants on a QuotaWindow.
func (q QuotaWindow) Validate() error {
	if !IsValidQuotaScope(q.Scope) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid quota scope %q", q.Scope))
	}
	if strings.TrimSpace(q.ScopeID) == "" {
		return NewError(ErrCodeValidation, "quota scope_id is required")
	}
	if !IsValidQuotaPeriod(q.Period) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid quota period %q", q.Period))
	}
	if err := validateNonNegativeFloat("limit_usd", q.LimitUSD); err != nil {
		return err
	}
	if err := validateNonNegativeFloat("spent_usd", q.SpentUSD); err != nil {
		return err
	}
	if q.LimitTokens < 0 || q.SpentTokens < 0 {
		return NewError(ErrCodeValidation, "quota token limits and spend must be non-negative")
	}
	if !q.WindowStart.IsZero() && !q.WindowEnd.IsZero() && !q.WindowEnd.After(q.WindowStart) {
		return NewError(ErrCodeValidation, "quota window_end must be after window_start")
	}
	return nil
}

func validateCatalogSlug(field, raw string) error {
	clean := strings.TrimSpace(raw)
	if clean == "" {
		return NewError(ErrCodeValidation, fmt.Sprintf("%s is required", field))
	}
	if len(clean) > 128 {
		return NewError(ErrCodeValidation, fmt.Sprintf("%s exceeds maximum length of 128 characters", field))
	}
	for _, r := range clean {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return NewError(ErrCodeValidation, fmt.Sprintf("%s %q contains invalid character %q", field, clean, r))
	}
	return nil
}

func validateRepositorySlug(raw string) error {
	clean := strings.TrimSpace(raw)
	if clean == "" {
		return NewError(ErrCodeValidation, "repository slug is required")
	}
	if len(clean) > 256 {
		return NewError(ErrCodeValidation, "repository slug exceeds maximum length of 256 characters")
	}
	if strings.HasPrefix(clean, "/") || strings.HasSuffix(clean, "/") || strings.Contains(clean, "..") || strings.Contains(clean, "//") {
		return NewError(ErrCodeValidation, fmt.Sprintf("repository slug %q is invalid", clean))
	}
	for _, r := range clean {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' || r == '/' {
			continue
		}
		return NewError(ErrCodeValidation, fmt.Sprintf("repository slug %q contains invalid character %q", clean, r))
	}
	return nil
}

func validateNonNegativeFloat(field string, v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return NewError(ErrCodeValidation, fmt.Sprintf("%s must be a finite non-negative number", field))
	}
	return nil
}

// isValidJSONObject performs a strict, zero-dependency RFC 8259 check that raw
// is a syntactically valid JSON object (keeping domain free of encoding/json).
func isValidJSONObject(raw string) bool {
	p := jsonScanner{s: raw}
	p.skipWS()
	if !p.parseObject(0) {
		return false
	}
	p.skipWS()
	return p.pos == len(p.s)
}

type jsonScanner struct {
	s   string
	pos int
}

const maxJSONNestingDepth = 64

func (p *jsonScanner) skipWS() {
	for p.pos < len(p.s) {
		switch p.s[p.pos] {
		case ' ', '\t', '\r', '\n':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonScanner) parseValue(depth int) bool {
	if depth > maxJSONNestingDepth {
		return false
	}
	p.skipWS()
	if p.pos >= len(p.s) {
		return false
	}
	switch p.s[p.pos] {
	case '{':
		return p.parseObject(depth + 1)
	case '[':
		return p.parseArray(depth + 1)
	case '"':
		return p.parseString()
	case 't':
		return p.consumeLiteral("true")
	case 'f':
		return p.consumeLiteral("false")
	case 'n':
		return p.consumeLiteral("null")
	default:
		return p.parseNumber()
	}
}

func (p *jsonScanner) parseObject(depth int) bool {
	if depth > maxJSONNestingDepth || p.pos >= len(p.s) || p.s[p.pos] != '{' {
		return false
	}
	p.pos++
	p.skipWS()
	if p.pos < len(p.s) && p.s[p.pos] == '}' {
		p.pos++
		return true
	}
	for {
		p.skipWS()
		if !p.parseString() {
			return false
		}
		p.skipWS()
		if p.pos >= len(p.s) || p.s[p.pos] != ':' {
			return false
		}
		p.pos++
		if !p.parseValue(depth) {
			return false
		}
		p.skipWS()
		if p.pos >= len(p.s) {
			return false
		}
		if p.s[p.pos] == '}' {
			p.pos++
			return true
		}
		if p.s[p.pos] != ',' {
			return false
		}
		p.pos++
	}
}

func (p *jsonScanner) parseArray(depth int) bool {
	if depth > maxJSONNestingDepth || p.pos >= len(p.s) || p.s[p.pos] != '[' {
		return false
	}
	p.pos++
	p.skipWS()
	if p.pos < len(p.s) && p.s[p.pos] == ']' {
		p.pos++
		return true
	}
	for {
		if !p.parseValue(depth) {
			return false
		}
		p.skipWS()
		if p.pos >= len(p.s) {
			return false
		}
		if p.s[p.pos] == ']' {
			p.pos++
			return true
		}
		if p.s[p.pos] != ',' {
			return false
		}
		p.pos++
	}
}

func (p *jsonScanner) parseString() bool {
	if p.pos >= len(p.s) || p.s[p.pos] != '"' {
		return false
	}
	p.pos++
	for p.pos < len(p.s) {
		ch := p.s[p.pos]
		if ch == '"' {
			p.pos++
			return true
		}
		if ch < 0x20 {
			return false
		}
		if ch == '\\' {
			p.pos++
			if p.pos >= len(p.s) {
				return false
			}
			switch p.s[p.pos] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				p.pos++
			case 'u':
				p.pos++
				if p.pos+4 > len(p.s) {
					return false
				}
				for i := range 4 {
					if !isHexDigit(p.s[p.pos+i]) {
						return false
					}
				}
				p.pos += 4
			default:
				return false
			}
			continue
		}
		p.pos++
	}
	return false
}

func (p *jsonScanner) parseNumber() bool {
	if p.pos >= len(p.s) {
		return false
	}
	if p.s[p.pos] == '-' {
		p.pos++
	}
	if p.pos >= len(p.s) {
		return false
	}
	if p.s[p.pos] == '0' {
		p.pos++
	} else if p.s[p.pos] >= '1' && p.s[p.pos] <= '9' {
		for p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
			p.pos++
		}
	} else {
		return false
	}
	if p.pos < len(p.s) && p.s[p.pos] == '.' {
		p.pos++
		if p.pos >= len(p.s) || p.s[p.pos] < '0' || p.s[p.pos] > '9' {
			return false
		}
		for p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
			p.pos++
		}
	}
	if p.pos < len(p.s) && (p.s[p.pos] == 'e' || p.s[p.pos] == 'E') {
		p.pos++
		if p.pos < len(p.s) && (p.s[p.pos] == '+' || p.s[p.pos] == '-') {
			p.pos++
		}
		if p.pos >= len(p.s) || p.s[p.pos] < '0' || p.s[p.pos] > '9' {
			return false
		}
		for p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
			p.pos++
		}
	}
	return true
}

func (p *jsonScanner) consumeLiteral(lit string) bool {
	if !strings.HasPrefix(p.s[p.pos:], lit) {
		return false
	}
	p.pos += len(lit)
	return true
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func (p *jsonScanner) readValue(depth int) (any, bool) {
	if depth > maxJSONNestingDepth {
		return nil, false
	}
	p.skipWS()
	if p.pos >= len(p.s) {
		return nil, false
	}
	switch p.s[p.pos] {
	case '{':
		return p.readObject(depth + 1)
	case '[':
		return p.readArray(depth + 1)
	case '"':
		return p.readString()
	case 't':
		if p.consumeLiteral("true") {
			return true, true
		}
		return nil, false
	case 'f':
		if p.consumeLiteral("false") {
			return false, true
		}
		return nil, false
	case 'n':
		if p.consumeLiteral("null") {
			return nil, true
		}
		return nil, false
	default:
		start := p.pos
		if !p.parseNumber() {
			return nil, false
		}
		num, err := strconv.ParseFloat(p.s[start:p.pos], 64)
		if err != nil {
			return nil, false
		}
		return num, true
	}
}

func (p *jsonScanner) readObject(depth int) (map[string]any, bool) {
	if depth > maxJSONNestingDepth || p.pos >= len(p.s) || p.s[p.pos] != '{' {
		return nil, false
	}
	p.pos++
	p.skipWS()
	out := make(map[string]any)
	if p.pos < len(p.s) && p.s[p.pos] == '}' {
		p.pos++
		return out, true
	}
	for {
		p.skipWS()
		key, ok := p.readString()
		if !ok {
			return nil, false
		}
		p.skipWS()
		if p.pos >= len(p.s) || p.s[p.pos] != ':' {
			return nil, false
		}
		p.pos++
		val, ok := p.readValue(depth)
		if !ok {
			return nil, false
		}
		out[key] = val
		p.skipWS()
		if p.pos >= len(p.s) {
			return nil, false
		}
		if p.s[p.pos] == '}' {
			p.pos++
			return out, true
		}
		if p.s[p.pos] != ',' {
			return nil, false
		}
		p.pos++
	}
}

func (p *jsonScanner) readArray(depth int) ([]any, bool) {
	if depth > maxJSONNestingDepth || p.pos >= len(p.s) || p.s[p.pos] != '[' {
		return nil, false
	}
	p.pos++
	p.skipWS()
	out := make([]any, 0)
	if p.pos < len(p.s) && p.s[p.pos] == ']' {
		p.pos++
		return out, true
	}
	for {
		val, ok := p.readValue(depth)
		if !ok {
			return nil, false
		}
		out = append(out, val)
		p.skipWS()
		if p.pos >= len(p.s) {
			return nil, false
		}
		if p.s[p.pos] == ']' {
			p.pos++
			return out, true
		}
		if p.s[p.pos] != ',' {
			return nil, false
		}
		p.pos++
	}
}

func (p *jsonScanner) readString() (string, bool) {
	if p.pos >= len(p.s) || p.s[p.pos] != '"' {
		return "", false
	}
	p.pos++
	var b strings.Builder
	for p.pos < len(p.s) {
		ch := p.s[p.pos]
		if ch == '"' {
			p.pos++
			return b.String(), true
		}
		if ch < 0x20 {
			return "", false
		}
		if ch == '\\' {
			p.pos++
			if p.pos >= len(p.s) {
				return "", false
			}
			switch p.s[p.pos] {
			case '"', '\\', '/':
				b.WriteByte(p.s[p.pos])
				p.pos++
			case 'b':
				b.WriteByte('\b')
				p.pos++
			case 'f':
				b.WriteByte('\f')
				p.pos++
			case 'n':
				b.WriteByte('\n')
				p.pos++
			case 'r':
				b.WriteByte('\r')
				p.pos++
			case 't':
				b.WriteByte('\t')
				p.pos++
			case 'u':
				p.pos++
				if p.pos+4 > len(p.s) {
					return "", false
				}
				v, err := strconv.ParseInt(p.s[p.pos:p.pos+4], 16, 32)
				if err != nil || v < 0 || v > 0xFFFF {
					return "", false
				}
				b.WriteRune(rune(v))
				p.pos += 4
			default:
				return "", false
			}
			continue
		}
		b.WriteByte(ch)
		p.pos++
	}
	return "", false
}

package acpgateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
)

// BillingMode names how an ACP agent or policy's usage is billed: "api"
// (accepting legacy "metered" normalized to "api"), "subscription", or "local".
type BillingMode = egress.GatewayBillingMode

const (
	BillingModeAPI          = egress.BillingAPI
	BillingModeSubscription = egress.BillingSubscription
	BillingModeLocal        = egress.BillingLocal
	BillingModeMetered      = egress.BillingMetered
)

const (
	// DefaultFallbackHarness is the fallback harness signaled when ACP hits
	// quota exhaustion or auth expiry.
	DefaultFallbackHarness = "opencode"

	// DefaultQuotaCooldown bounds how long the central quota breaker stays open.
	DefaultQuotaCooldown = 15 * time.Minute

	// DefaultAuthCooldown bounds how long the central auth breaker stays open
	// unless reset manually by an operator.
	DefaultAuthCooldown = 1 * time.Hour

	maxPolicyFileBytes = 1 << 20
)

// PermittedEgressHosts is the strict, canonical set of Antigravity and Google
// OAuth endpoints that agy acp subprocesses may reach through the internal
// loopback HTTP CONNECT proxy. Any host outside this set fails closed at
// configuration startup and at proxy CONNECT time.
var PermittedEgressHosts = []string{
	"daily-cloudcode-pa.googleapis.com",
	"cloudcode-pa.googleapis.com",
	"oauth2.googleapis.com",
	"accounts.google.com",
	"www.googleapis.com",
}

var (
	policyNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	reservedEnv  = map[string]bool{
		"HTTPS_PROXY": true,
		"HTTP_PROXY":  true,
		"NO_PROXY":    true,
		"ALL_PROXY":   true,
	}
)

// AgentConfig is one declared ACP agent runtime entry in acp-gateway.json.
type AgentConfig struct {
	Name                  string
	Driver                string
	Binary                string
	AppDataDir            string
	GeminiDir             string
	HomeDir               string
	Sandbox               bool
	ExtraArgs             []string
	Env                   map[string]string
	RequestTimeout        time.Duration
	PromptTimeout         time.Duration
	StopGrace             time.Duration
	BillingMode           BillingMode
	SubscriptionWindow    time.Duration
	EstimatedWindowTokens int64
	Account               string
}

// PolicyTarget is the resolved logical policy target.
type PolicyTarget struct {
	Name                      string        `json:"name"`
	Agent                     string        `json:"agent"`
	Model                     string        `json:"model"`
	FallbackHarness           string        `json:"fallback_harness"`
	BillingMode               BillingMode   `json:"billing_mode,omitempty"`
	SubscriptionWindow        time.Duration `json:"-"`
	SubscriptionWindowSeconds int64         `json:"subscription_window_seconds,omitempty"`
	EstimatedWindowTokens     int64         `json:"estimated_window_tokens,omitempty"`
	Account                   string        `json:"account,omitempty"`
}

// RuleMatch specifies optional predicates for a declarative routing rule.
// All non-empty predicates must match for the rule to fire.
type RuleMatch struct {
	Policy     string `json:"policy,omitempty"`
	Workstream string `json:"workstream,omitempty"`
	JobPrefix  string `json:"job_prefix,omitempty"`
	Worker     string `json:"worker,omitempty"`
	Role       string `json:"role,omitempty"`
	Harness    string `json:"harness,omitempty"`
}

// PolicyRule maps matching session attributes to a logical policy or explicit
// {agent, model, fallback_harness} override.
type PolicyRule struct {
	Name                  string
	Match                 RuleMatch
	Policy                string
	Agent                 string
	Model                 string
	FallbackHarness       string
	BillingMode           BillingMode
	SubscriptionWindow    time.Duration
	EstimatedWindowTokens int64
	Account               string
}

// BreakerPolicy configures central circuit-breaker cooldown durations.
type BreakerPolicy struct {
	QuotaCooldown time.Duration
	AuthCooldown  time.Duration
}

// Policy is a validated, immutable declarative acp-gateway configuration.
type Policy struct {
	DefaultPolicy string
	Agents        map[string]AgentConfig
	Policies      map[string]PolicyTarget
	Rules         []PolicyRule
	AllowedHosts  []string
	allowedSet    map[string]struct{}
	Breaker       BreakerPolicy
	LoadedAt      time.Time
	Version       int64
}

// SessionContext carries the session metadata used for policy resolution.
type SessionContext struct {
	Policy     string
	Workstream string
	JobID      string
	Worker     string
	Role       string
	Harness    string
}

// ResolvedPolicy is the effective routing decision for one ACP session.
type ResolvedPolicy struct {
	PolicyName            string
	RuleName              string
	AgentName             string
	Agent                 AgentConfig
	Model                 string
	FallbackHarness       string
	BillingMode           BillingMode
	SubscriptionWindow    time.Duration
	EstimatedWindowTokens int64
	Account               string
}

// rawPolicyFile defines the strict JSON schema of acp-gateway.json.
type rawPolicyFile struct {
	DefaultPolicy string `json:"default_policy"`
	Agents        map[string]struct {
		Driver                string            `json:"driver"`
		Binary                string            `json:"binary"`
		AppDataDir            string            `json:"app_data_dir"`
		GeminiDir             string            `json:"gemini_dir"`
		HomeDir               string            `json:"home_dir"`
		Sandbox               bool              `json:"sandbox"`
		ExtraArgs             []string          `json:"extra_args"`
		Env                   map[string]string `json:"env"`
		RequestTimeout        string            `json:"request_timeout"`
		PromptTimeout         string            `json:"prompt_timeout"`
		StopGrace             string            `json:"stop_grace"`
		BillingMode           string            `json:"billing_mode"`
		SubscriptionWindow    string            `json:"subscription_window"`
		EstimatedWindowTokens int64             `json:"estimated_window_tokens"`
		Account               string            `json:"account"`
	} `json:"agents"`
	Policies map[string]struct {
		Agent                 string `json:"agent"`
		Model                 string `json:"model"`
		FallbackHarness       string `json:"fallback_harness"`
		BillingMode           string `json:"billing_mode"`
		SubscriptionWindow    string `json:"subscription_window"`
		EstimatedWindowTokens int64  `json:"estimated_window_tokens"`
		Account               string `json:"account"`
	} `json:"policies"`
	Rules []struct {
		Name                  string    `json:"name"`
		Match                 RuleMatch `json:"match"`
		Policy                string    `json:"policy"`
		Agent                 string    `json:"agent"`
		Model                 string    `json:"model"`
		FallbackHarness       string    `json:"fallback_harness"`
		BillingMode           string    `json:"billing_mode"`
		SubscriptionWindow    string    `json:"subscription_window"`
		EstimatedWindowTokens int64     `json:"estimated_window_tokens"`
		Account               string    `json:"account"`
	} `json:"rules"`
	Egress *struct {
		AllowedHosts []string `json:"allowed_hosts"`
	} `json:"egress"`
	Breaker *struct {
		QuotaCooldown string `json:"quota_cooldown"`
		AuthCooldown  string `json:"auth_cooldown"`
	} `json:"breaker"`
}

// LoadPolicy reads and strictly validates an acp-gateway.json file against
// drivers (using [DefaultDrivers] when drivers is nil).
func LoadPolicy(path string, drivers *DriverRegistry) (*Policy, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("acp-gateway config: config path is required")
	}
	raw, err := os.ReadFile(path) // #nosec G304 -- trusted operator config path
	if err != nil {
		return nil, fmt.Errorf("acp-gateway config: read %s: %w", path, err)
	}
	if len(raw) > maxPolicyFileBytes {
		return nil, fmt.Errorf("acp-gateway config: %s exceeds %d bytes", path, maxPolicyFileBytes)
	}
	return ParsePolicy(raw, drivers)
}

// ParsePolicy strictly parses and validates raw acp-gateway.json bytes.
// Unknown fields, duplicate object keys, trailing data, missing agent drivers,
// empty policy targets, dangling references, or disallowed egress hosts fail
// closed with a descriptive error.
func ParsePolicy(raw []byte, drivers *DriverRegistry) (*Policy, error) {
	if drivers == nil {
		drivers = DefaultDrivers()
	}
	if err := rejectDuplicatePolicyKeys(raw); err != nil {
		return nil, err
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var f rawPolicyFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("acp-gateway config: decode json: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("acp-gateway config: want a single JSON object with no trailing content")
	}

	if len(f.Agents) == 0 {
		return nil, errors.New("acp-gateway config: agents must declare at least one agent")
	}
	if len(f.Policies) == 0 {
		return nil, errors.New("acp-gateway config: policies must declare at least one policy")
	}

	pol := &Policy{
		DefaultPolicy: strings.TrimSpace(f.DefaultPolicy),
		Agents:        make(map[string]AgentConfig, len(f.Agents)),
		Policies:      make(map[string]PolicyTarget, len(f.Policies)),
		Breaker: BreakerPolicy{
			QuotaCooldown: DefaultQuotaCooldown,
			AuthCooldown:  DefaultAuthCooldown,
		},
		LoadedAt: time.Now().UTC(),
	}

	for name, a := range f.Agents {
		if !policyNameRe.MatchString(name) {
			return nil, fmt.Errorf("acp-gateway config: invalid agent name %q", name)
		}
		driverName := strings.TrimSpace(a.Driver)
		if driverName == "" {
			return nil, fmt.Errorf("acp-gateway config: agent %q is missing driver", name)
		}
		drv, ok := drivers.Lookup(driverName)
		if !ok {
			return nil, fmt.Errorf("acp-gateway config: agent %q references unregistered driver %q (registered: %s)", name, driverName, strings.Join(drivers.Names(), ", "))
		}
		reqTimeout, err := parseOptionalDuration("agent "+name+" request_timeout", a.RequestTimeout)
		if err != nil {
			return nil, err
		}
		promptTimeout, err := parseOptionalDuration("agent "+name+" prompt_timeout", a.PromptTimeout)
		if err != nil {
			return nil, err
		}
		stopGrace, err := parseOptionalDuration("agent "+name+" stop_grace", a.StopGrace)
		if err != nil {
			return nil, err
		}
		var cleanEnv map[string]string
		if len(a.Env) > 0 {
			cleanEnv = make(map[string]string, len(a.Env))
			for k, v := range a.Env {
				if strings.TrimSpace(k) == "" || strings.ContainsAny(k, "=\r\n\x00") || strings.ContainsAny(v, "\r\n\x00") {
					return nil, fmt.Errorf("acp-gateway config: agent %q has invalid env entry %q", name, k)
				}
				if reservedEnv[strings.ToUpper(k)] {
					return nil, fmt.Errorf("acp-gateway config: agent %q may not override proxy env %q", name, k)
				}
				cleanEnv[k] = v
			}
		}
		defaultBilling := BillingModeAPI
		if driverName == DriverNameAgy {
			defaultBilling = BillingModeSubscription
		}
		billingMode, err := parseOptionalBillingMode("agent "+name+" billing_mode", a.BillingMode, defaultBilling)
		if err != nil {
			return nil, err
		}
		subWindow, err := parseOptionalPositiveDuration("agent "+name+" subscription_window", a.SubscriptionWindow)
		if err != nil {
			return nil, err
		}
		if a.EstimatedWindowTokens < 0 {
			return nil, fmt.Errorf("acp-gateway config: agent %q estimated_window_tokens %d must be non-negative", name, a.EstimatedWindowTokens)
		}
		acct, err := egress.ValidateAccountLabel(a.Account)
		if err != nil {
			return nil, fmt.Errorf("acp-gateway config: agent %q %w", name, err)
		}
		cfg := AgentConfig{
			Name:                  name,
			Driver:                driverName,
			Binary:                strings.TrimSpace(a.Binary),
			AppDataDir:            strings.TrimSpace(a.AppDataDir),
			GeminiDir:             strings.TrimSpace(a.GeminiDir),
			HomeDir:               strings.TrimSpace(a.HomeDir),
			Sandbox:               a.Sandbox,
			ExtraArgs:             slices.Clone(a.ExtraArgs),
			Env:                   cleanEnv,
			RequestTimeout:        reqTimeout,
			PromptTimeout:         promptTimeout,
			StopGrace:             stopGrace,
			BillingMode:           billingMode,
			SubscriptionWindow:    subWindow,
			EstimatedWindowTokens: a.EstimatedWindowTokens,
			Account:               acct,
		}
		if err := drv.ValidateAgent(cfg); err != nil {
			return nil, fmt.Errorf("acp-gateway config: %w", err)
		}
		pol.Agents[name] = cfg
	}

	for name, p := range f.Policies {
		if !policyNameRe.MatchString(name) {
			return nil, fmt.Errorf("acp-gateway config: invalid policy name %q", name)
		}
		agentName := strings.TrimSpace(p.Agent)
		if agentName == "" {
			return nil, fmt.Errorf("acp-gateway config: policy %q has empty agent", name)
		}
		agentCfg, ok := pol.Agents[agentName]
		if !ok {
			return nil, fmt.Errorf("acp-gateway config: policy %q references undefined agent %q", name, agentName)
		}
		model := strings.TrimSpace(p.Model)
		if model == "" {
			return nil, fmt.Errorf("acp-gateway config: policy %q has empty model", name)
		}
		fb := strings.TrimSpace(p.FallbackHarness)
		if fb == "" {
			fb = DefaultFallbackHarness
		}
		if !policyNameRe.MatchString(fb) {
			return nil, fmt.Errorf("acp-gateway config: policy %q has invalid fallback_harness %q", name, fb)
		}
		billingMode, err := parseOptionalBillingMode("policy "+name+" billing_mode", p.BillingMode, agentCfg.BillingMode)
		if err != nil {
			return nil, err
		}
		subWindow, err := parseOptionalPositiveDuration("policy "+name+" subscription_window", p.SubscriptionWindow)
		if err != nil {
			return nil, err
		}
		if subWindow == 0 {
			subWindow = agentCfg.SubscriptionWindow
		}
		if p.EstimatedWindowTokens < 0 {
			return nil, fmt.Errorf("acp-gateway config: policy %q estimated_window_tokens %d must be non-negative", name, p.EstimatedWindowTokens)
		}
		estTokens := p.EstimatedWindowTokens
		if estTokens == 0 {
			estTokens = agentCfg.EstimatedWindowTokens
		}
		acct, err := egress.ValidateAccountLabel(p.Account)
		if err != nil {
			return nil, fmt.Errorf("acp-gateway config: policy %q %w", name, err)
		}
		if acct == "" {
			acct = agentCfg.Account
		}
		pol.Policies[name] = PolicyTarget{
			Name:                      name,
			Agent:                     agentName,
			Model:                     model,
			FallbackHarness:           fb,
			BillingMode:               billingMode,
			SubscriptionWindow:        subWindow,
			SubscriptionWindowSeconds: int64(subWindow / time.Second),
			EstimatedWindowTokens:     estTokens,
			Account:                   acct,
		}
	}

	if pol.DefaultPolicy == "" {
		if _, ok := pol.Policies["default"]; ok {
			pol.DefaultPolicy = "default"
		}
	}
	if pol.DefaultPolicy != "" {
		if _, ok := pol.Policies[pol.DefaultPolicy]; !ok {
			return nil, fmt.Errorf("acp-gateway config: default_policy %q is not declared in policies", pol.DefaultPolicy)
		}
	}

	for i, r := range f.Rules {
		if r.Match == (RuleMatch{}) {
			return nil, fmt.Errorf("acp-gateway config: rule %d has empty match predicates", i+1)
		}
		ruleBilling, err := parseOptionalBillingMode(fmt.Sprintf("rule %d billing_mode", i+1), r.BillingMode, "")
		if err != nil {
			return nil, err
		}
		ruleWindow, err := parseOptionalPositiveDuration(fmt.Sprintf("rule %d subscription_window", i+1), r.SubscriptionWindow)
		if err != nil {
			return nil, err
		}
		if r.EstimatedWindowTokens < 0 {
			return nil, fmt.Errorf("acp-gateway config: rule %d estimated_window_tokens %d must be non-negative", i+1, r.EstimatedWindowTokens)
		}
		ruleAcct, err := egress.ValidateAccountLabel(r.Account)
		if err != nil {
			return nil, fmt.Errorf("acp-gateway config: rule %d %w", i+1, err)
		}
		rule := PolicyRule{
			Name:                  strings.TrimSpace(r.Name),
			Match:                 r.Match,
			Policy:                strings.TrimSpace(r.Policy),
			Agent:                 strings.TrimSpace(r.Agent),
			Model:                 strings.TrimSpace(r.Model),
			FallbackHarness:       strings.TrimSpace(r.FallbackHarness),
			BillingMode:           ruleBilling,
			SubscriptionWindow:    ruleWindow,
			EstimatedWindowTokens: r.EstimatedWindowTokens,
			Account:               ruleAcct,
		}
		var base PolicyTarget
		if rule.Policy != "" {
			t, ok := pol.Policies[rule.Policy]
			if !ok {
				return nil, fmt.Errorf("acp-gateway config: rule %d references undefined policy %q", i+1, rule.Policy)
			}
			base = t
		}
		effAgent := base.Agent
		if rule.Agent != "" {
			if _, ok := pol.Agents[rule.Agent]; !ok {
				return nil, fmt.Errorf("acp-gateway config: rule %d references undefined agent %q", i+1, rule.Agent)
			}
			effAgent = rule.Agent
		}
		effModel := base.Model
		if rule.Model != "" {
			effModel = rule.Model
		}
		if effAgent == "" || effModel == "" {
			return nil, fmt.Errorf("acp-gateway config: rule %d must resolve to a non-empty agent and model", i+1)
		}
		if rule.FallbackHarness != "" && !policyNameRe.MatchString(rule.FallbackHarness) {
			return nil, fmt.Errorf("acp-gateway config: rule %d has invalid fallback_harness %q", i+1, rule.FallbackHarness)
		}
		pol.Rules = append(pol.Rules, rule)
	}

	var requestedHosts []string
	if f.Egress != nil {
		if len(f.Egress.AllowedHosts) == 0 {
			return nil, errors.New("acp-gateway config: egress.allowed_hosts must not be empty when egress is specified")
		}
		requestedHosts = f.Egress.AllowedHosts
	} else {
		requestedHosts = PermittedEgressHosts
	}
	allowedHosts, allowedSet, err := validateEgressHosts(requestedHosts)
	if err != nil {
		return nil, err
	}
	pol.AllowedHosts = allowedHosts
	pol.allowedSet = allowedSet

	if f.Breaker != nil {
		if q, err := parseOptionalDuration("breaker.quota_cooldown", f.Breaker.QuotaCooldown); err != nil {
			return nil, err
		} else if q > 0 {
			pol.Breaker.QuotaCooldown = q
		}
		if a, err := parseOptionalDuration("breaker.auth_cooldown", f.Breaker.AuthCooldown); err != nil {
			return nil, err
		} else if a > 0 {
			pol.Breaker.AuthCooldown = a
		}
	}

	return pol, nil
}

func validateEgressHosts(hosts []string) ([]string, map[string]struct{}, error) {
	permitted := make(map[string]struct{}, len(PermittedEgressHosts))
	for _, h := range PermittedEgressHosts {
		permitted[h] = struct{}{}
	}
	seen := make(map[string]struct{}, len(hosts))
	out := make([]string, 0, len(hosts))
	for _, raw := range hosts {
		h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), "."))
		if h == "" || strings.ContainsAny(h, ":/@?* \t\r\n") || net.ParseIP(h) != nil {
			return nil, nil, fmt.Errorf("acp-gateway config: invalid egress host %q", raw)
		}
		if _, ok := permitted[h]; !ok {
			return nil, nil, fmt.Errorf("acp-gateway config: disallowed egress host %q: only Antigravity and Google OAuth endpoints (%s) are permitted", raw, strings.Join(PermittedEgressHosts, ", "))
		}
		if _, dup := seen[h]; !dup {
			seen[h] = struct{}{}
			out = append(out, h)
		}
	}
	slices.Sort(out)
	return out, seen, nil
}

// HostAllowed reports whether host (hostname without port) is permitted by
// this policy's L7 egress allowlist.
func (p *Policy) HostAllowed(host string) bool {
	if p == nil {
		return false
	}
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	_, ok := p.allowedSet[h]
	return ok
}

// Resolve evaluates ordered dispatch rules first, then explicit logical policy
// alias, then default_policy. Unknown explicit policies fail closed.
func (p *Policy) Resolve(sc SessionContext) (ResolvedPolicy, error) {
	if p == nil {
		return ResolvedPolicy{}, errors.New("acp-gateway: no policy loaded")
	}

	// 1. Evaluate ordered dispatch rules.
	for _, r := range p.Rules {
		if !ruleMatches(r.Match, sc) {
			continue
		}
		var target PolicyTarget
		if r.Policy != "" {
			target = p.Policies[r.Policy]
		}
		agentName := target.Agent
		if r.Agent != "" {
			agentName = r.Agent
		}
		model := target.Model
		if r.Model != "" {
			model = r.Model
		}
		fb := target.FallbackHarness
		if r.FallbackHarness != "" {
			fb = r.FallbackHarness
		}
		if fb == "" {
			fb = DefaultFallbackHarness
		}
		agentCfg := p.Agents[agentName]
		agentSwitched := r.Agent != "" && r.Agent != target.Agent
		var billingMode BillingMode
		var subWindow time.Duration
		var estTokens int64
		var acct string
		if agentSwitched {
			billingMode = agentCfg.BillingMode
			subWindow = agentCfg.SubscriptionWindow
			estTokens = agentCfg.EstimatedWindowTokens
			acct = agentCfg.Account
		} else {
			billingMode = target.BillingMode
			if billingMode == "" {
				billingMode = agentCfg.BillingMode
			}
			subWindow = target.SubscriptionWindow
			if subWindow == 0 {
				subWindow = agentCfg.SubscriptionWindow
			}
			estTokens = target.EstimatedWindowTokens
			if estTokens == 0 {
				estTokens = agentCfg.EstimatedWindowTokens
			}
			acct = target.Account
			if acct == "" {
				acct = agentCfg.Account
			}
		}
		if r.BillingMode != "" {
			billingMode = r.BillingMode
		}
		if billingMode == "" {
			if agentCfg.Driver == DriverNameAgy {
				billingMode = BillingModeSubscription
			} else {
				billingMode = BillingModeAPI
			}
		}
		if r.SubscriptionWindow > 0 {
			subWindow = r.SubscriptionWindow
		}
		if r.EstimatedWindowTokens > 0 {
			estTokens = r.EstimatedWindowTokens
		}
		if r.Account != "" {
			acct = r.Account
		}
		return ResolvedPolicy{
			PolicyName:            r.Policy,
			RuleName:              r.Name,
			AgentName:             agentName,
			Agent:                 agentCfg,
			Model:                 model,
			FallbackHarness:       fb,
			BillingMode:           billingMode,
			SubscriptionWindow:    subWindow,
			EstimatedWindowTokens: estTokens,
			Account:               acct,
		}, nil
	}

	// 2. Resolve explicit policy alias or default_policy.
	name := strings.TrimSpace(sc.Policy)
	if name == "" {
		name = p.DefaultPolicy
	}
	if name == "" {
		return ResolvedPolicy{}, errors.New("acp-gateway: session named no policy and no default_policy is configured")
	}
	target, ok := p.Policies[name]
	if !ok {
		return ResolvedPolicy{}, fmt.Errorf("acp-gateway: unknown policy %q", name)
	}
	agentCfg := p.Agents[target.Agent]
	billingMode := target.BillingMode
	if billingMode == "" {
		billingMode = agentCfg.BillingMode
	}
	if billingMode == "" {
		if agentCfg.Driver == DriverNameAgy {
			billingMode = BillingModeSubscription
		} else {
			billingMode = BillingModeAPI
		}
	}
	subWindow := target.SubscriptionWindow
	if subWindow == 0 {
		subWindow = agentCfg.SubscriptionWindow
	}
	estTokens := target.EstimatedWindowTokens
	if estTokens == 0 {
		estTokens = agentCfg.EstimatedWindowTokens
	}
	acct := target.Account
	if acct == "" {
		acct = agentCfg.Account
	}
	return ResolvedPolicy{
		PolicyName:            target.Name,
		AgentName:             target.Agent,
		Agent:                 agentCfg,
		Model:                 target.Model,
		FallbackHarness:       target.FallbackHarness,
		BillingMode:           billingMode,
		SubscriptionWindow:    subWindow,
		EstimatedWindowTokens: estTokens,
		Account:               acct,
	}, nil
}

func ruleMatches(m RuleMatch, sc SessionContext) bool {
	if m.Policy != "" && m.Policy != sc.Policy {
		return false
	}
	if m.Workstream != "" && m.Workstream != sc.Workstream {
		return false
	}
	if m.JobPrefix != "" && !strings.HasPrefix(sc.JobID, m.JobPrefix) {
		return false
	}
	if m.Worker != "" && m.Worker != sc.Worker {
		return false
	}
	if m.Role != "" && m.Role != sc.Role {
		return false
	}
	if m.Harness != "" && m.Harness != sc.Harness {
		return false
	}
	return true
}

// PolicySummary is a non-secret summary of the active policy for GET /v1/acp/status.
type PolicySummary struct {
	Version       int64                   `json:"version"`
	LoadedAt      time.Time               `json:"loaded_at"`
	DefaultPolicy string                  `json:"default_policy,omitempty"`
	Policies      map[string]PolicyTarget `json:"policies"`
	AllowedHosts  []string                `json:"allowed_hosts"`
	RuleCount     int                     `json:"rule_count"`
}

// Summary returns a non-secret snapshot suitable for status reporting.
func (p *Policy) Summary() PolicySummary {
	if p == nil {
		return PolicySummary{}
	}
	policies := make(map[string]PolicyTarget, len(p.Policies))
	maps.Copy(policies, p.Policies)
	return PolicySummary{
		Version:       p.Version,
		LoadedAt:      p.LoadedAt,
		DefaultPolicy: p.DefaultPolicy,
		Policies:      policies,
		AllowedHosts:  slices.Clone(p.AllowedHosts),
		RuleCount:     len(p.Rules),
	}
}

// PolicyStore holds the active [Policy] atomically and supports safe live
// SIGHUP reloads from disk (keeping the last valid policy on reload failure).
type PolicyStore struct {
	path    string
	drivers *DriverRegistry
	cur     atomic.Pointer[Policy]
	mu      sync.Mutex
	version int64
}

// NewPolicyStoreFromFile loads and validates path at startup.
func NewPolicyStoreFromFile(path string, drivers *DriverRegistry) (*PolicyStore, error) {
	if drivers == nil {
		drivers = DefaultDrivers()
	}
	pol, err := LoadPolicy(path, drivers)
	if err != nil {
		return nil, err
	}
	pol.Version = 1
	s := &PolicyStore{
		path:    path,
		drivers: drivers,
		version: 1,
	}
	s.cur.Store(pol)
	return s, nil
}

// NewPolicyStore wraps an already-validated in-memory policy (for tests).
func NewPolicyStore(pol *Policy, drivers *DriverRegistry) *PolicyStore {
	if drivers == nil {
		drivers = DefaultDrivers()
	}
	if pol.Version == 0 {
		pol.Version = 1
	}
	s := &PolicyStore{
		drivers: drivers,
		version: pol.Version,
	}
	s.cur.Store(pol)
	return s
}

// Current returns the currently active immutable policy snapshot.
func (s *PolicyStore) Current() *Policy {
	if s == nil {
		return nil
	}
	return s.cur.Load()
}

// Reload re-reads and validates the config file from disk. On validation or IO
// error, the previous valid policy remains active and the error is returned.
func (s *PolicyStore) Reload() (*Policy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.path == "" {
		return nil, errors.New("acp-gateway: policy store has no backing file")
	}
	pol, err := LoadPolicy(s.path, s.drivers)
	if err != nil {
		return nil, err
	}
	s.version++
	pol.Version = s.version
	s.cur.Store(pol)
	return pol, nil
}

func parseOptionalDuration(field, raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("acp-gateway config: %s %q is not a valid non-negative duration", field, raw)
	}
	return d, nil
}

func parseOptionalPositiveDuration(field, raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("acp-gateway config: %s %q must be a positive duration", field, raw)
	}
	return d, nil
}

func parseOptionalBillingMode(field, raw string, fallback BillingMode) (BillingMode, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	mode, ok := egress.ParseBillingMode(trimmed)
	if !ok {
		return "", fmt.Errorf("acp-gateway config: %s %q is invalid: want one of %q, %q or %q", field, raw, BillingModeAPI, BillingModeLocal, BillingModeSubscription)
	}
	return mode, nil
}

func rejectDuplicatePolicyKeys(raw []byte) error {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil
	}
	if err := checkDupObjectKeys(raw, "config"); err != nil {
		return err
	}
	for _, section := range []string{"agents", "policies"} {
		body, ok := top[section]
		if !ok || bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
			continue
		}
		if err := checkDupObjectKeys(body, section); err != nil {
			return err
		}
	}
	return nil
}

func checkDupObjectKeys(body []byte, section string) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil
	}
	seen := make(map[string]bool)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil
		}
		key, _ := keyTok.(string)
		if seen[key] {
			return fmt.Errorf("acp-gateway config: duplicate key %q in %s", key, section)
		}
		seen[key] = true
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil
		}
	}
	return nil
}

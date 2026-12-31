package acpgateway

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

// BillingMode names how an ACP agent or policy's usage is billed: "api"
// (accepting legacy "metered" normalized to "api"), "subscription", or "local".
type BillingMode = billing.Mode

const (
	BillingModeAPI          = billing.ModeAPI
	BillingModeSubscription = billing.ModeSubscription
	BillingModeLocal        = billing.ModeLocal
	BillingModeMetered      = billing.ModeMetered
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

	// DefaultACPSubIdleTimeout bounds how long an idle multiplexed per-(user,
	// provider) acp-sub process stays warm before being reaped.
	DefaultACPSubIdleTimeout = 10 * time.Minute

	// DefaultACPSubMaxUptime bounds total uptime before an acp-sub process is
	// recycled cleanly.
	DefaultACPSubMaxUptime = 4 * time.Hour

	// DefaultACPSubMaxSessions bounds total sessions served before an acp-sub
	// process is recycled cleanly.
	DefaultACPSubMaxSessions = 50

	maxPolicyFileBytes = 1 << 20
)

// PermittedEgressHosts is the strict, canonical set of Antigravity and Google
// OAuth endpoints that agy acp subprocesses may reach through the internal
// loopback HTTP CONNECT proxy. Any host outside the configured drivers'
// permitted sets fails closed at configuration startup and at proxy CONNECT time.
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

// AgentConfig is one declared provider/agent runtime entry in acp-gateway.json.
type AgentConfig struct {
	Name                  string
	Provider              string
	Adapter               string // "acp-sub" or "pi-http"
	Driver                string
	Binary                string
	AppDataDir            string
	GeminiDir             string
	HomeDir               string
	Sandbox               bool
	ExtraArgs             []string
	Env                   map[string]string
	Models                []string
	Scope                 ProviderScope // "org" or "personal"
	AllowedGroups         []string
	CredentialProvider    string
	EgressURL             string
	Protocol              string
	Multiplexed           bool
	IdleTimeout           time.Duration
	MaxUptime             time.Duration
	MaxSessions           int
	MaxConcurrentSessions int
	FallbackProvider      string
	FallbackModel         string
	RequestTimeout        time.Duration
	PromptTimeout         time.Duration
	StopGrace             time.Duration
	BillingMode           BillingMode
	SubscriptionWindow    time.Duration
	EstimatedWindowTokens int64
	Account               string
}

// EffectiveProvider returns the canonical catalog provider ID for this agent.
func (a AgentConfig) EffectiveProvider() string {
	return cmp.Or(strings.TrimSpace(a.Provider), a.Name)
}

// EffectiveAdapter returns "acp-sub" or "pi-http".
func (a AgentConfig) EffectiveAdapter() string {
	if a.Adapter != "" {
		return a.Adapter
	}
	return defaultAdapterForDriver(a.Driver)
}

// EffectiveScope returns "org" or "personal" (defaulting to "org" for backward
// compatibility with legacy static configs).
func (a AgentConfig) EffectiveScope() ProviderScope {
	if a.Scope != "" {
		return a.Scope
	}
	return ScopeOrg
}

// EffectiveCredentialProvider returns the OpenBao provider key segment under
// users/<uid>/<provider>.
func (a AgentConfig) EffectiveCredentialProvider() string {
	return cmp.Or(strings.TrimSpace(a.CredentialProvider), a.EffectiveProvider())
}

// PolicyTarget is the resolved logical policy target.
type PolicyTarget struct {
	Name                      string        `json:"name"`
	Agent                     string        `json:"agent"`
	Model                     string        `json:"model"`
	FallbackHarness           string        `json:"fallback_harness"`
	FallbackProvider          string        `json:"fallback_provider,omitempty"`
	FallbackModel             string        `json:"fallback_model,omitempty"`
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
	Provider   string `json:"provider,omitempty"`
	Workstream string `json:"workstream,omitempty"`
	JobPrefix  string `json:"job_prefix,omitempty"`
	Worker     string `json:"worker,omitempty"`
	Role       string `json:"role,omitempty"`
	Harness    string `json:"harness,omitempty"`
}

// PolicyRule maps matching session attributes to a logical policy or explicit
// {agent, model, fallback_harness, fallback_provider} override.
type PolicyRule struct {
	Name                  string
	Match                 RuleMatch
	Policy                string
	Agent                 string
	Model                 string
	FallbackHarness       string
	FallbackProvider      string
	FallbackModel         string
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
	Providers     map[string]string // provider ID -> agent name
	Policies      map[string]PolicyTarget
	Rules         []PolicyRule
	AllowedHosts  []string
	allowedSet    map[string]struct{}
	LLMGatewayURL string
	OpenBao       OpenBaoConfig
	Breaker       BreakerPolicy
	LoadedAt      time.Time
	Version       int64
}

// SessionContext carries the session metadata used for policy/provider
// resolution and authorization.
type SessionContext struct {
	TenantID   string
	Policy     string
	Provider   string
	Model      string
	Workstream string
	JobID      string
	Worker     string
	Role       string
	Harness    string
	Principal  PrincipalContext
}

// ResolvedPolicy is the effective routing decision for one ACP session.
type ResolvedPolicy struct {
	PolicyName            string
	RuleName              string
	Provider              string
	Adapter               string
	AgentName             string
	Agent                 AgentConfig
	Model                 string
	FallbackHarness       string
	FallbackProvider      string
	FallbackAdapter       string
	FallbackModel         string
	BillingMode           BillingMode
	SubscriptionWindow    time.Duration
	EstimatedWindowTokens int64
	Account               string
}

// rawPolicyFile defines the strict JSON schema of acp-gateway.json.
type rawPolicyFile struct {
	DefaultPolicy string `json:"default_policy"`
	Agents        map[string]struct {
		Provider              string            `json:"provider"`
		Adapter               string            `json:"adapter"`
		Driver                string            `json:"driver"`
		Binary                string            `json:"binary"`
		AppDataDir            string            `json:"app_data_dir"`
		GeminiDir             string            `json:"gemini_dir"`
		HomeDir               string            `json:"home_dir"`
		Sandbox               bool              `json:"sandbox"`
		ExtraArgs             []string          `json:"extra_args"`
		Env                   map[string]string `json:"env"`
		Models                []string          `json:"models"`
		Scope                 string            `json:"scope"`
		AllowedGroups         []string          `json:"allowed_groups"`
		CredentialProvider    string            `json:"credential_provider"`
		EgressURL             string            `json:"egress_url"`
		Protocol              string            `json:"protocol"`
		Multiplexed           bool              `json:"multiplexed"`
		IdleTimeout           string            `json:"idle_timeout"`
		MaxUptime             string            `json:"max_uptime"`
		MaxSessions           int               `json:"max_sessions"`
		MaxConcurrentSessions int               `json:"max_concurrent_sessions"`
		FallbackProvider      string            `json:"fallback_provider"`
		FallbackModel         string            `json:"fallback_model"`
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
		FallbackProvider      string `json:"fallback_provider"`
		FallbackModel         string `json:"fallback_model"`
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
		FallbackProvider      string    `json:"fallback_provider"`
		FallbackModel         string    `json:"fallback_model"`
		BillingMode           string    `json:"billing_mode"`
		SubscriptionWindow    string    `json:"subscription_window"`
		EstimatedWindowTokens int64     `json:"estimated_window_tokens"`
		Account               string    `json:"account"`
	} `json:"rules"`
	Egress *struct {
		AllowedHosts  []string `json:"allowed_hosts"`
		LLMGatewayURL string   `json:"llm_gateway_url"`
	} `json:"egress"`
	OpenBao *struct {
		Addr             string `json:"addr"`
		TokenFile        string `json:"token_file"`
		Mount            string `json:"mount"`
		PathPrefix       string `json:"path_prefix"`
		Namespace        string `json:"namespace"`
		CAFile           string `json:"ca_file"`
		AllowHTTP        bool   `json:"allow_http"`
		HydrationBaseDir string `json:"hydration_base_dir"`
	} `json:"openbao"`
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

	// Allow an empty static catalog (agents: {}, policies: {}) when providers are
	// configured dynamically per tenant via provider_routes + OpenBao custody,
	// while still failing closed on half-configured static policies.
	if len(f.Agents) == 0 && len(f.Policies) > 0 {
		return nil, errors.New("acp-gateway config: agents must declare at least one agent")
	}
	if len(f.Agents) > 0 && len(f.Policies) == 0 {
		return nil, errors.New("acp-gateway config: policies must declare at least one policy")
	}

	pol := &Policy{
		DefaultPolicy: strings.TrimSpace(f.DefaultPolicy),
		Agents:        make(map[string]AgentConfig, len(f.Agents)),
		Providers:     make(map[string]string, len(f.Agents)),
		Policies:      make(map[string]PolicyTarget, len(f.Policies)),
		Breaker: BreakerPolicy{
			QuotaCooldown: DefaultQuotaCooldown,
			AuthCooldown:  DefaultAuthCooldown,
		},
		LoadedAt: time.Now().UTC(),
	}

	if f.Egress != nil && strings.TrimSpace(f.Egress.LLMGatewayURL) != "" {
		cleanURL, err := validateGatewayURL("egress.llm_gateway_url", f.Egress.LLMGatewayURL)
		if err != nil {
			return nil, err
		}
		pol.LLMGatewayURL = cleanURL
	}
	if f.OpenBao != nil {
		bao := OpenBaoConfig{
			Addr:             strings.TrimSpace(f.OpenBao.Addr),
			TokenFile:        strings.TrimSpace(f.OpenBao.TokenFile),
			Mount:            strings.TrimSpace(f.OpenBao.Mount),
			PathPrefix:       strings.TrimSpace(f.OpenBao.PathPrefix),
			Namespace:        strings.TrimSpace(f.OpenBao.Namespace),
			CAFile:           strings.TrimSpace(f.OpenBao.CAFile),
			AllowHTTP:        f.OpenBao.AllowHTTP,
			HydrationBaseDir: strings.TrimSpace(f.OpenBao.HydrationBaseDir),
		}
		if err := bao.Validate(); err != nil {
			return nil, err
		}
		pol.OpenBao = bao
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
		adapter := strings.TrimSpace(a.Adapter)
		if adapter == "" {
			adapter = defaultAdapterForDriver(driverName)
		}
		if adapter != AdapterTypeACPSub && adapter != AdapterTypePiHTTP {
			return nil, fmt.Errorf("acp-gateway config: agent %q has invalid adapter %q (want %q or %q)", name, adapter, AdapterTypeACPSub, AdapterTypePiHTTP)
		}
		if driverName == DriverNamePiHTTP && adapter != AdapterTypePiHTTP {
			return nil, fmt.Errorf("acp-gateway config: agent %q with driver %q must use adapter %q", name, driverName, AdapterTypePiHTTP)
		}
		if isACPSubDriver(driverName) && adapter != AdapterTypeACPSub {
			return nil, fmt.Errorf("acp-gateway config: agent %q with driver %q must use adapter %q", name, driverName, AdapterTypeACPSub)
		}

		providerName := cmp.Or(strings.TrimSpace(a.Provider), name)
		if !policyNameRe.MatchString(providerName) {
			return nil, fmt.Errorf("acp-gateway config: agent %q has invalid provider %q", name, providerName)
		}
		if existing, dup := pol.Providers[providerName]; dup {
			return nil, fmt.Errorf("acp-gateway config: duplicate provider %q declared by agents %q and %q", providerName, existing, name)
		}

		scope := ScopeOrg
		if rawScope := strings.TrimSpace(a.Scope); rawScope != "" {
			switch ProviderScope(rawScope) {
			case ScopeOrg, ScopePersonal:
				scope = ProviderScope(rawScope)
			default:
				return nil, fmt.Errorf("acp-gateway config: agent %q has invalid scope %q (want %q or %q)", name, rawScope, ScopeOrg, ScopePersonal)
			}
		}

		credProvider := cmp.Or(strings.TrimSpace(a.CredentialProvider), providerName)
		if !validCredentialSegment(credProvider) {
			return nil, fmt.Errorf("acp-gateway config: agent %q has invalid credential_provider %q", name, credProvider)
		}

		var allowedGroups []string
		for _, g := range a.AllowedGroups {
			trimmed := strings.TrimSpace(g)
			if !groupNameRe.MatchString(trimmed) {
				return nil, fmt.Errorf("acp-gateway config: agent %q has invalid allowed_groups entry %q", name, g)
			}
			if !slices.Contains(allowedGroups, trimmed) {
				allowedGroups = append(allowedGroups, trimmed)
			}
		}
		slices.Sort(allowedGroups)

		var models []string
		for _, m := range a.Models {
			tm := strings.TrimSpace(m)
			if tm == "" || strings.ContainsAny(tm, "\r\n\x00") {
				return nil, fmt.Errorf("acp-gateway config: agent %q has invalid model entry %q", name, m)
			}
			if !slices.Contains(models, tm) {
				models = append(models, tm)
			}
		}

		egressURL := strings.TrimSpace(a.EgressURL)
		if egressURL != "" {
			var err error
			egressURL, err = validateGatewayURL("agent "+name+" egress_url", egressURL)
			if err != nil {
				return nil, err
			}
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
		idleTimeout, err := parseOptionalDuration("agent "+name+" idle_timeout", a.IdleTimeout)
		if err != nil {
			return nil, err
		}
		maxUptime, err := parseOptionalDuration("agent "+name+" max_uptime", a.MaxUptime)
		if err != nil {
			return nil, err
		}
		if a.MaxSessions < 0 {
			return nil, fmt.Errorf("acp-gateway config: agent %q max_sessions must be non-negative", name)
		}
		if a.MaxConcurrentSessions < 0 {
			return nil, fmt.Errorf("acp-gateway config: agent %q max_concurrent_sessions must be non-negative", name)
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
		if isACPSubDriver(driverName) {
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
		acct, err := billing.ValidateAccountLabel(a.Account)
		if err != nil {
			return nil, fmt.Errorf("acp-gateway config: agent %q %w", name, err)
		}
		cfg := AgentConfig{
			Name:                  name,
			Provider:              providerName,
			Adapter:               adapter,
			Driver:                driverName,
			Binary:                strings.TrimSpace(a.Binary),
			AppDataDir:            strings.TrimSpace(a.AppDataDir),
			GeminiDir:             strings.TrimSpace(a.GeminiDir),
			HomeDir:               strings.TrimSpace(a.HomeDir),
			Sandbox:               a.Sandbox,
			ExtraArgs:             slices.Clone(a.ExtraArgs),
			Env:                   cleanEnv,
			Models:                models,
			Scope:                 scope,
			AllowedGroups:         allowedGroups,
			CredentialProvider:    credProvider,
			EgressURL:             egressURL,
			Protocol:              strings.TrimSpace(a.Protocol),
			Multiplexed:           a.Multiplexed || scope == ScopePersonal || adapter == AdapterTypePiHTTP,
			IdleTimeout:           idleTimeout,
			MaxUptime:             maxUptime,
			MaxSessions:           a.MaxSessions,
			MaxConcurrentSessions: a.MaxConcurrentSessions,
			FallbackProvider:      strings.TrimSpace(a.FallbackProvider),
			FallbackModel:         strings.TrimSpace(a.FallbackModel),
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
		pol.Providers[providerName] = name
	}

	// Validate agent-level fallback_provider references.
	for name, ag := range pol.Agents {
		if ag.FallbackProvider != "" {
			if _, ok := pol.Providers[ag.FallbackProvider]; !ok {
				return nil, fmt.Errorf("acp-gateway config: agent %q references undefined fallback_provider %q", name, ag.FallbackProvider)
			}
		}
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
		fbProvider := cmp.Or(strings.TrimSpace(p.FallbackProvider), agentCfg.FallbackProvider)
		if fbProvider != "" {
			if _, ok := pol.Providers[fbProvider]; !ok {
				return nil, fmt.Errorf("acp-gateway config: policy %q references undefined fallback_provider %q", name, fbProvider)
			}
		}
		fbModel := cmp.Or(strings.TrimSpace(p.FallbackModel), agentCfg.FallbackModel)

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
		acct, err := billing.ValidateAccountLabel(p.Account)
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
			FallbackProvider:          fbProvider,
			FallbackModel:             fbModel,
			BillingMode:               billingMode,
			SubscriptionWindow:        subWindow,
			SubscriptionWindowSeconds: int64(subWindow / time.Second),
			EstimatedWindowTokens:     estTokens,
			Account:                   acct,
		}
		// Ensure every policy-declared model is present in the agent's catalog model list.
		if !slices.Contains(agentCfg.Models, model) {
			agentCfg.Models = append(agentCfg.Models, model)
			pol.Agents[agentName] = agentCfg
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
		ruleAcct, err := billing.ValidateAccountLabel(r.Account)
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
			FallbackProvider:      strings.TrimSpace(r.FallbackProvider),
			FallbackModel:         strings.TrimSpace(r.FallbackModel),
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
		if rule.FallbackProvider != "" {
			if _, ok := pol.Providers[rule.FallbackProvider]; !ok {
				return nil, fmt.Errorf("acp-gateway config: rule %d references undefined fallback_provider %q", i+1, rule.FallbackProvider)
			}
		}
		pol.Rules = append(pol.Rules, rule)
	}

	permitted := permittedHostsForAgents(pol.Agents)
	var requestedHosts []string
	if f.Egress != nil && len(f.Egress.AllowedHosts) > 0 {
		requestedHosts = f.Egress.AllowedHosts
	} else if f.Egress != nil && f.Egress.LLMGatewayURL == "" {
		return nil, errors.New("acp-gateway config: egress.allowed_hosts must not be empty when egress is specified")
	} else {
		requestedHosts = defaultHostsForAgents(pol.Agents)
	}
	allowedHosts, allowedSet, err := validateEgressHosts(requestedHosts, permitted)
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

func permittedHostsForAgents(agents map[string]AgentConfig) map[string]struct{} {
	permitted := make(map[string]struct{}, len(PermittedEgressHosts)+6)
	for _, h := range PermittedEgressHosts {
		permitted[h] = struct{}{}
	}
	for _, a := range agents {
		switch a.Driver {
		case DriverNameClaudeAgentACP:
			for _, h := range ClaudePermittedEgressHosts {
				permitted[h] = struct{}{}
			}
		case DriverNameCodex:
			for _, h := range CodexPermittedEgressHosts {
				permitted[h] = struct{}{}
			}
		}
	}
	return permitted
}

func defaultHostsForAgents(agents map[string]AgentConfig) []string {
	permitted := permittedHostsForAgents(agents)
	out := make([]string, 0, len(permitted))
	for h := range permitted {
		out = append(out, h)
	}
	slices.Sort(out)
	return out
}

func validateGatewayURL(field, raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return "", fmt.Errorf("acp-gateway config: invalid %s %q", field, raw)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func validateEgressHosts(hosts []string, permitted map[string]struct{}) ([]string, map[string]struct{}, error) {
	seen := make(map[string]struct{}, len(hosts))
	out := make([]string, 0, len(hosts))
	for _, raw := range hosts {
		h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), "."))
		if h == "" || strings.ContainsAny(h, ":/@?* \t\r\n") || net.ParseIP(h) != nil {
			return nil, nil, fmt.Errorf("acp-gateway config: invalid egress host %q", raw)
		}
		if _, ok := permitted[h]; !ok {
			return nil, nil, fmt.Errorf("acp-gateway config: disallowed egress host %q: only configured ACP provider endpoints are permitted", raw)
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

// LookupProvider returns the AgentConfig for logical provider name.
func (p *Policy) LookupProvider(provider string) (AgentConfig, bool) {
	if p == nil {
		return AgentConfig{}, false
	}
	agentName, ok := p.Providers[strings.TrimSpace(provider)]
	if !ok {
		return AgentConfig{}, false
	}
	ag, ok := p.Agents[agentName]
	return ag, ok
}

// Resolve evaluates direct provider selection (when sc.Provider is set), then
// ordered dispatch rules, then explicit logical policy alias, then
// default_policy. Unknown explicit providers/models/policies fail closed.
func (p *Policy) Resolve(sc SessionContext) (ResolvedPolicy, error) {
	if p == nil {
		return ResolvedPolicy{}, errors.New("acp-gateway: no policy loaded")
	}

	// 0. Direct unified provider -> [models] catalog routing when sc.Provider is set.
	if prov := strings.TrimSpace(sc.Provider); prov != "" {
		agentCfg, ok := p.LookupProvider(prov)
		if !ok {
			return ResolvedPolicy{}, fmt.Errorf("acp-gateway: unknown provider %q", prov)
		}
		model := strings.TrimSpace(sc.Model)
		if model == "" {
			if len(agentCfg.Models) > 0 {
				model = agentCfg.Models[0]
			}
		} else if len(agentCfg.Models) > 0 && !slices.Contains(agentCfg.Models, model) {
			return ResolvedPolicy{}, fmt.Errorf("acp-gateway: model %q is not available on provider %q", model, prov)
		}
		if model == "" {
			return ResolvedPolicy{}, fmt.Errorf("acp-gateway: provider %q declares no default model", prov)
		}
		return p.finalizeResolved(ResolvedPolicy{
			PolicyName:            strings.TrimSpace(sc.Policy),
			Provider:              agentCfg.EffectiveProvider(),
			Adapter:               agentCfg.EffectiveAdapter(),
			AgentName:             agentCfg.Name,
			Agent:                 agentCfg,
			Model:                 model,
			FallbackHarness:       DefaultFallbackHarness,
			FallbackProvider:      agentCfg.FallbackProvider,
			FallbackModel:         agentCfg.FallbackModel,
			BillingMode:           agentCfg.BillingMode,
			SubscriptionWindow:    agentCfg.SubscriptionWindow,
			EstimatedWindowTokens: agentCfg.EstimatedWindowTokens,
			Account:               agentCfg.Account,
		}), nil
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
		if explicitModel := strings.TrimSpace(sc.Model); explicitModel != "" {
			model = explicitModel
		}
		fb := target.FallbackHarness
		if r.FallbackHarness != "" {
			fb = r.FallbackHarness
		}
		if fb == "" {
			fb = DefaultFallbackHarness
		}
		agentCfg := p.Agents[agentName]
		fbProvider := cmp.Or(r.FallbackProvider, target.FallbackProvider, agentCfg.FallbackProvider)
		fbModel := cmp.Or(r.FallbackModel, target.FallbackModel, agentCfg.FallbackModel)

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
			if isACPSubDriver(agentCfg.Driver) {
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
		return p.finalizeResolved(ResolvedPolicy{
			PolicyName:            r.Policy,
			RuleName:              r.Name,
			Provider:              agentCfg.EffectiveProvider(),
			Adapter:               agentCfg.EffectiveAdapter(),
			AgentName:             agentName,
			Agent:                 agentCfg,
			Model:                 model,
			FallbackHarness:       fb,
			FallbackProvider:      fbProvider,
			FallbackModel:         fbModel,
			BillingMode:           billingMode,
			SubscriptionWindow:    subWindow,
			EstimatedWindowTokens: estTokens,
			Account:               acct,
		}), nil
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
		if isACPSubDriver(agentCfg.Driver) {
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
	model := cmp.Or(strings.TrimSpace(sc.Model), target.Model)
	return p.finalizeResolved(ResolvedPolicy{
		PolicyName:            target.Name,
		Provider:              agentCfg.EffectiveProvider(),
		Adapter:               agentCfg.EffectiveAdapter(),
		AgentName:             target.Agent,
		Agent:                 agentCfg,
		Model:                 model,
		FallbackHarness:       target.FallbackHarness,
		FallbackProvider:      cmp.Or(target.FallbackProvider, agentCfg.FallbackProvider),
		FallbackModel:         cmp.Or(target.FallbackModel, agentCfg.FallbackModel),
		BillingMode:           billingMode,
		SubscriptionWindow:    subWindow,
		EstimatedWindowTokens: estTokens,
		Account:               acct,
	}), nil
}

func (p *Policy) finalizeResolved(res ResolvedPolicy) ResolvedPolicy {
	if res.BillingMode == "" {
		if isACPSubDriver(res.Agent.Driver) {
			res.BillingMode = BillingModeSubscription
		} else {
			res.BillingMode = BillingModeAPI
		}
	}
	if res.FallbackProvider != "" {
		if fbAgent, ok := p.LookupProvider(res.FallbackProvider); ok {
			res.FallbackAdapter = fbAgent.EffectiveAdapter()
			if res.FallbackModel == "" && len(fbAgent.Models) > 0 {
				res.FallbackModel = fbAgent.Models[0]
			}
		}
	}
	return res
}

func ruleMatches(m RuleMatch, sc SessionContext) bool {
	if m.Policy != "" && m.Policy != sc.Policy {
		return false
	}
	if m.Provider != "" && m.Provider != sc.Provider {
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
	Providers     map[string][]string     `json:"providers,omitempty"`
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
	providers := make(map[string][]string, len(p.Providers))
	for prov, agentName := range p.Providers {
		ag := p.Agents[agentName]
		models := slices.Clone(ag.Models)
		slices.Sort(models)
		providers[prov] = models
	}
	return PolicySummary{
		Version:       p.Version,
		LoadedAt:      p.LoadedAt,
		DefaultPolicy: p.DefaultPolicy,
		Policies:      policies,
		Providers:     providers,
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
	mode, ok := billing.ParseMode(trimmed)
	if !ok {
		return "", fmt.Errorf("acp-gateway config: %s %q is invalid: want one of %q, %q or %q", field, raw, BillingModeAPI, BillingModeLocal, BillingModeSubscription)
	}
	return mode, nil
}

func rejectDuplicatePolicyKeys(raw []byte) error {
	var top map[string]json.RawMessage
	if json.Unmarshal(raw, &top) == nil {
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
	}
	return nil
}

func checkDupObjectKeys(body []byte, section string) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	var dupErr error
	if tok, err := dec.Token(); err == nil && tok == json.Delim('{') {
		seen := make(map[string]bool)
		for dec.More() {
			keyTok, keyErr := dec.Token()
			if keyErr != nil {
				break
			}
			key, _ := keyTok.(string)
			if seen[key] {
				dupErr = fmt.Errorf("acp-gateway config: duplicate key %q in %s", key, section)
				break
			}
			seen[key] = true
			var skip json.RawMessage
			if dec.Decode(&skip) != nil {
				break
			}
		}
	}
	return dupErr
}

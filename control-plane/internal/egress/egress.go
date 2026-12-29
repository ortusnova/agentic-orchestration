// Package egress is the egress gate: the service behind Pomerium's
// egress route. Pomerium has admitted the worker by its client
// certificate and named it in the identity header; the gate admits each
// CONNECT only when control-plane token introspection says its job token is
// live and granted for the egress flow, logs it with the worker, job and
// attempt, and tunnels it through nono's proxy, which holds the
// credentials and decides the host. Its route picks the nono: an attempt
// that holds GitHub tokens (ForgeTokens) gets its own nono's for GitHub's
// hosts, and a live-proof job that runs gets a second nono's, of the
// live-proof profile, for the others. While the control plane cannot
// answer, as while it restarts, the gate answers 503, which a worker
// retries, never 407.
package egress

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	// Flow is the job-token flow the gate admits for CONNECT tunnels.
	Flow = "egress"

	// GatewayFlow is the job-token flow the OpenAI-compatible gateway admits
	// alongside Flow.
	GatewayFlow = "llm"

	// SessionFlow is the interactive sandbox session-token flow admitted on
	// protocol-native /v1/llm/* routes (never on blind CONNECT tunnels).
	SessionFlow = "session"

	// DefaultIdentityHeader is the default worker identity header set by Pomerium.
	DefaultIdentityHeader = "X-AO-Worker-Identity"

	// JobHeader is the job a worker's egress forwarder names on each
	// CONNECT. It is a claim, logged beside a refusal only: the gate
	// admits by the job token.
	JobHeader = "X-AO-Job"

	// DefaultForgeHydrateTTL bounds how long a replica caches on-demand
	// hydrated ForgeTokens before re-checking control-plane for refresh or
	// revocation.
	DefaultForgeHydrateTTL = 5 * time.Minute

	// HealthzPath and ReadyzPath are the liveness and readiness probe paths
	// served directly by the pure egress gate.
	HealthzPath = "/healthz"
	ReadyzPath  = "/readyz"

	introspectPath = "/api/v1/tokens/introspect"
	forgeTokenPath = "/api/v1/tokens/forge-token" // #nosec G101 -- HTTP route path, not a credential
)

var errForgeTokenRevoked = errors.New("forge token revoked or expired")

// Config configures the gate.
type Config struct {
	// ControlPlane is the base URL of the control-plane token service on the
	// internal network (for /api/v1/tokens/introspect and on-demand
	// /api/v1/tokens/forge-token hydration).
	ControlPlane string
	// ControlToken optionally supplies the control bearer secret in memory
	// (used in --role=all or tests). Takes precedence over ControlTokenFile.
	ControlToken secret.Secret
	// ControlTokenFile holds the control token authenticating introspection
	// and on-demand forge token hydration.
	ControlTokenFile string
	// ForgeHydrateTTL optionally overrides how long an egress replica caches
	// on-demand hydrated ForgeTokens before re-checking control-plane.
	// Defaults to DefaultForgeHydrateTTL (5m).
	ForgeHydrateTTL time.Duration
	// IdentityHeader names the worker; Pomerium sets it.
	IdentityHeader string
	// Nono is the host:port of nono's proxy.
	Nono string
	// NonoPass optionally supplies nono's proxy password in memory. Takes
	// precedence over NonoPassFile.
	NonoPass secret.Secret
	// NonoPassFile holds the credential nono's proxy takes.
	NonoPassFile string
	// LiveProof, when set, is the egress of live-proof jobs: the jobs
	// its file names go through a second nono, of the live-proof profile.
	LiveProof *LiveProof
	// ForgeTokens, when set, takes registrations of attempts' GitHub tokens
	// and runs a nono for each registered attempt.
	ForgeTokens *ForgeTokens
	// LLMMetering, when set, intercepts TLS on declared LLM hosts to meter
	// token/USD spend, enforce hard quotas and runaway circuit-breakers,
	// export OTLP telemetry, and serve authenticated usage/override APIs.
	LLMMetering *LLMMetering
	// LLMGateway, when set, is the declarative gateway's config: the logical
	// model aliases GET /v1/llm/models serves and the named upstream backends
	// they resolve to. Nil keeps the gate as it was, serving no catalog.
	LLMGateway *LLMGatewayConfig
	// WorkClasses, when set, holds the validated WorkClass policy catalog
	// loaded from -workclass-config. Nil leaves gate behavior unchanged.
	WorkClasses *workclass.Catalog
	// GatewayInternalTokenFile optionally points to a bearer token secret file
	// authenticating cluster-internal control-plane services (such as org-context)
	// on /v1/llm/* routes without X-AO-Worker-Identity. AO_CONTROL_TOKEN
	// (ControlTokenFile) is always accepted for internal /v1/llm/* callers.
	GatewayInternalTokenFile string
	// GatewayInternalTokens optionally supplies in-memory internal gateway bearer
	// tokens (used by tests or callers that already loaded the secret).
	GatewayInternalTokens []secret.Secret
	// AllowSessionTokens permits verified interactive session tokens (flow
	// "session" with verified principal and session_id) on /v1/llm/* routes
	// without Pomerium's worker identity header.
	AllowSessionTokens bool
	// SessionIntrospectURL optionally names a dedicated session-token
	// introspection HTTP(S) endpoint; when empty, ControlPlane's introspect
	// endpoint is used.
	SessionIntrospectURL string
	// IntrospectFunc optionally resolves attempt tokens in-process (used by
	// ao-control --role=all to avoid loopback HTTP hops). When nil, HTTP
	// introspection against ControlPlane is used.
	IntrospectFunc func(ctx context.Context, token string) (*Grant, error)
	// ForgeTokenFunc optionally hydrates scoped ForgeTokens in-process (used by
	// ao-control --role=all to avoid loopback HTTP hops). When nil, HTTP
	// hydration against ControlPlane is used.
	ForgeTokenFunc func(ctx context.Context, rawToken string) (reg *ForgeRegistration, expiresAt time.Time, found bool, err error)
	// ProviderRouteLookupFunc optionally resolves enabled tenant-scoped model
	// alias routes from the Control Plane catalog (`provider_routes`) in-process
	// (used by ao-control --role=all or tests). When nil and ControlPlane is set,
	// split --role=egress queries GET /api/v1/internal/provider-routes over HTTP.
	ProviderRouteLookupFunc func(ctx context.Context, tenantID, alias string) ([]TenantProviderRoute, error)
	// AllowedConnectHosts optionally enforces a defense-in-depth CONNECT target
	// host allowlist (exact host, host:port, or *.domain wildcard) before
	// dialing or tunneling to nono. Empty leaves host allowlisting to nono.
	AllowedConnectHosts []string
}

// LiveProof is the egress of live-proof jobs (agent-platform/run-supervision,
// "A live criterion a story's machine cannot run becomes a live-proof job").
type LiveProof struct {
	// Nono is the host:port of the nono proxy that runs the live-proof
	// profile. It takes the same credential as Config.Nono.
	Nono string
	// JobsFile lists the job of each live proof that runs, one issue
	// identifier per line, as live-proofs writes it. A missing file
	// lists none.
	JobsFile string
}

// GrantForge carries the optional scoped forge repository grants advertised
// by control-plane token introspection so any egress replica can hydrate
// per-attempt GitHub App tokens on demand.
type GrantForge struct {
	Repositories []ForgeRepository `json:"repositories,omitempty"`
}

// Grant is what control-plane (or the session broker's) introspection says a
// live token grants.
type Grant struct {
	TenantID           string      `json:"tenant_id,omitempty"`
	Job                string      `json:"job"`
	Attempt            uint64      `json:"attempt"`
	Flow               string      `json:"flow"`
	WorkstreamID       string      `json:"workstream_id,omitempty"`
	WorkClass          string      `json:"workclass,omitempty"`
	SpawnDepth         int         `json:"spawn_depth,omitempty"`
	AllowedMCP         []string    `json:"allowed_mcp,omitempty"`
	Principal          string      `json:"principal,omitempty"`
	DelegatedBy        string      `json:"delegated_by,omitempty"`
	SessionID          string      `json:"session_id,omitempty"`
	SessionMode        string      `json:"session_mode,omitempty"`
	SessionMaxUSD      float64     `json:"session_max_usd,omitempty"`
	SessionMaxTokens   int64       `json:"session_max_tokens,omitempty"`
	PrincipalMaxUSD    float64     `json:"principal_max_usd,omitempty"`
	PrincipalMaxTokens int64       `json:"principal_max_tokens,omitempty"`
	ExpiresAt          time.Time   `json:"expires_at,omitempty"`
	Forge              *GrantForge `json:"forge,omitempty"`
}

// EffectiveJob returns the authoritative job identifier, falling back to
// SessionID when an interactive session token does not carry a separate job ID.
func (gr Grant) EffectiveJob() string {
	if j := strings.TrimSpace(gr.Job); j != "" {
		return j
	}
	return strings.TrimSpace(gr.SessionID)
}

// Workstream returns the authoritative workstream identifier for this grant,
// falling back to EffectiveJob when control-plane did not assign a separate workstream_id.
func (gr Grant) Workstream() string {
	if ws := strings.TrimSpace(gr.WorkstreamID); ws != "" {
		return ws
	}
	return gr.EffectiveJob()
}

// EffectiveSessionMode returns the normalized session.mode attribute for OTLP
// telemetry, defaulting to "interactive" when SessionID is present.
func (gr Grant) EffectiveSessionMode() string {
	if m := strings.TrimSpace(gr.SessionMode); m != "" {
		return m
	}
	if strings.TrimSpace(gr.SessionID) != "" {
		return "interactive"
	}
	return ""
}

type hydrateLockEntry struct {
	mu   sync.Mutex
	refs int
}

// Gate serves the egress route.
type Gate struct {
	cfg                   Config
	controlPlane          *url.URL
	sessionIntrospect     *url.URL
	controlToken          secret.Secret
	gatewayInternalTokens []secret.Secret
	nonoAuth              secret.Secret
	identityHeader        string
	forgeHydrateTTL       time.Duration
	client                *http.Client
	log                   *slog.Logger
	forge                 *forge
	hydrateMu             sync.Mutex
	hydrateLocks          map[string]*hydrateLockEntry
	meter                 *llmMeter
	// breakers are the gateway's per-target circuit breakers.
	breakers        *gatewayBreakers
	sigv4           *sigv4Manager
	oauth           *oauthRefreshManager
	workclassPolicy *workclass.PolicyEvaluator
	introspectFn    func(ctx context.Context, token string) (*Grant, error)
	forgeTokenFn    func(ctx context.Context, rawToken string) (*ForgeRegistration, time.Time, bool, error)
	directMu        sync.Mutex
	directTr        *http.Transport
}

// New reads the secret files and builds the gate.
func New(cfg Config, log *slog.Logger) (*Gate, error) {
	return NewContext(context.Background(), cfg, log)
}

// NewContext reads the secret files and builds the gate bound to ctx.
func NewContext(ctx context.Context, cfg Config, log *slog.Logger) (*Gate, error) {
	var u *url.URL
	rawCP := strings.TrimSpace(cfg.ControlPlane)
	if rawCP != "" {
		parsed, err := url.Parse(rawCP)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
			return nil, fmt.Errorf("control-plane: %q is not an http(s) URL without user information", rawCP)
		}
		u = parsed
	} else if cfg.IntrospectFunc == nil {
		return nil, fmt.Errorf("control-plane: %q is not an http(s) URL without user information", rawCP)
	}
	var sessionIntrospectURL *url.URL
	if raw := strings.TrimSpace(cfg.SessionIntrospectURL); raw != "" {
		su, parseErr := url.Parse(raw)
		if parseErr != nil || (su.Scheme != "http" && su.Scheme != "https") || su.Host == "" || su.User != nil {
			return nil, fmt.Errorf("session introspect url: %q is not an http(s) URL without user information", raw)
		}
		sessionIntrospectURL = su
	}
	if cfg.Nono == "" {
		return nil, errors.New("nono: the proxy address is missing")
	}
	if lp := cfg.LiveProof; lp != nil {
		if lp.Nono == "" || lp.Nono == cfg.Nono {
			return nil, errors.New("live proof: want the live-proof nono's address, apart from nono's")
		}
		if lp.JobsFile == "" {
			return nil, errors.New("live proof: the jobs file is missing")
		}
	}
	control := strings.TrimSpace(cfg.ControlToken.Expose())
	if control == "" {
		var err error
		control, err = ReadSecret(cfg.ControlTokenFile)
		if err != nil {
			return nil, fmt.Errorf("control token: %w", err)
		}
	}
	var internalGatewayTokens []secret.Secret
	for _, tok := range cfg.GatewayInternalTokens {
		if trimmed := strings.TrimSpace(tok.Expose()); trimmed != "" {
			internalGatewayTokens = append(internalGatewayTokens, secret.New(trimmed))
		}
	}
	if strings.TrimSpace(cfg.GatewayInternalTokenFile) != "" {
		tok, err := ReadSecret(cfg.GatewayInternalTokenFile)
		if err != nil {
			return nil, fmt.Errorf("gateway internal token: %w", err)
		}
		internalGatewayTokens = append(internalGatewayTokens, secret.New(tok))
	}
	pass := strings.TrimSpace(cfg.NonoPass.Expose())
	if pass == "" {
		var err error
		pass, err = ReadSecret(cfg.NonoPassFile)
		if err != nil {
			return nil, fmt.Errorf("nono credential: %w", err)
		}
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	hydrateTTL := cfg.ForgeHydrateTTL
	if hydrateTTL <= 0 {
		hydrateTTL = DefaultForgeHydrateTTL
	}
	g := &Gate{
		cfg:                   cfg,
		controlPlane:          u,
		sessionIntrospect:     sessionIntrospectURL,
		controlToken:          secret.New(control),
		gatewayInternalTokens: internalGatewayTokens,
		nonoAuth:              secret.New("Basic " + base64.StdEncoding.EncodeToString([]byte("nono:"+pass))),
		identityHeader:        cfg.IdentityHeader,
		forgeHydrateTTL:       hydrateTTL,
		client:                &http.Client{Timeout: 10 * time.Second},
		log:                   log,
		hydrateLocks:          map[string]*hydrateLockEntry{},
		breakers:              newGatewayBreakers(nil),
		introspectFn:          cfg.IntrospectFunc,
		forgeTokenFn:          cfg.ForgeTokenFunc,
	}
	if g.identityHeader == "" {
		g.identityHeader = DefaultIdentityHeader
	}
	if cfg.ForgeTokens != nil {
		f, err := newForge(*cfg.ForgeTokens, pass, log)
		if err != nil {
			return nil, err
		}
		f.restore(time.Now())
		g.forge = f
	}
	if cfg.LLMMetering != nil {
		if cfg.LLMMetering.Gateway == nil {
			cfg.LLMMetering.Gateway = cfg.LLMGateway
		}
		m, err := newLLMMeter(ctx, *cfg.LLMMetering, log)
		if err != nil {
			if g.forge != nil {
				g.forge.close()
			}
			return nil, err
		}
		g.meter = m
	}
	if cfg.LLMGateway == nil && cfg.LLMMetering != nil {
		cfg.LLMGateway = cfg.LLMMetering.Gateway
	}
	g.cfg.LLMGateway = cfg.LLMGateway
	if g.cfg.LLMGateway != nil {
		if g.meter == nil {
			return nil, errors.New("llm gateway: the gateway needs LLM metering: the request paths, quotas and OTLP export live there")
		}
		if g.meter.cfg.Now != nil {
			g.breakers = newGatewayBreakers(g.meter.cfg.Now)
		}
		g.sigv4 = newSigV4Manager(g.meter.cfg.Now, g.meter.rootCAs, log)
		g.oauth = newOAuthRefreshManager(g.meter.cfg.Now, g.meter.rootCAs, log)
	}
	if cfg.WorkClasses != nil {
		g.workclassPolicy = workclass.NewPolicyEvaluator(cfg.WorkClasses)
	}
	return g, nil
}

// WorkClassPolicy returns the loaded WorkClass PolicyEvaluator, or nil when
// -workclass-config was not configured.
func (g *Gate) WorkClassPolicy() *workclass.PolicyEvaluator {
	if g == nil {
		return nil
	}
	return g.workclassPolicy
}

// Introspect resolves a live attempt or session token using the gate's
// configured introspection mechanism.
func (g *Gate) Introspect(ctx context.Context, token string) (*Grant, error) {
	if g == nil {
		return nil, errors.New("egress: nil gate")
	}
	return g.introspect(ctx, token)
}

// UsageSnapshot returns a consistent copy of LLM usage and quota state,
// optionally filtered by job or workstream.
func (g *Gate) UsageSnapshot(jobFilter, wsFilter string) UsageSnapshot {
	return g.UsageSnapshotForTenant("", jobFilter, wsFilter)
}

// UsageSnapshotForTenant returns a consistent copy of LLM usage and quota
// state scoped strictly to tenantID and optionally filtered by job or
// workstream.
func (g *Gate) UsageSnapshotForTenant(tenantID, jobFilter, wsFilter string) UsageSnapshot {
	if g == nil || g.meter == nil || g.meter.store == nil {
		return UsageSnapshot{
			Jobs:         map[string]SubjectUsage{},
			Workstreams:  map[string]SubjectUsage{},
			Overrides:    []OverrideRecord{},
			BillingModes: map[string]BillingModeUsageSummary{},
		}
	}
	return g.meter.store.snapshotForTenant(tenantID, jobFilter, wsFilter, "", "")
}

// ApplyBudgetOverride grants additional USD/token budget or resets a runaway
// lock in-process (used by ao-control --role=all).
func (g *Gate) ApplyBudgetOverride(req BudgetOverrideRequest) (SubjectUsage, OverrideRecord, error) {
	if g == nil || g.meter == nil || g.meter.store == nil {
		return SubjectUsage{}, OverrideRecord{}, errors.New("LLM metering is not enabled")
	}
	if strings.TrimSpace(req.TenantID) == "" {
		return SubjectUsage{}, OverrideRecord{}, errors.New("tenant_id is required")
	}
	return g.meter.store.applyOverride(req)
}

// ApplyBudgetOverrideForTenant grants additional USD/token budget or resets a
// runaway lock strictly within tenantID.
func (g *Gate) ApplyBudgetOverrideForTenant(tenantID string, req BudgetOverrideRequest) (SubjectUsage, OverrideRecord, error) {
	req.TenantID = strings.TrimSpace(tenantID)
	return g.ApplyBudgetOverride(req)
}

// checkWorkClassAdmission evaluates the configured WorkClass policy (when
// WorkClasses is loaded and grant.WorkClass is set), failing closed on unknown
// WorkClasses, exceeded spawn depth, or exceeded USD spend ceiling.
func (g *Gate) checkWorkClassAdmission(grant Grant) *Breach {
	if g == nil || g.workclassPolicy == nil {
		return nil
	}
	wcID := strings.TrimSpace(grant.WorkClass)
	if wcID == "" {
		return nil
	}
	var spendUSD, overrideUSD float64
	if g.meter != nil && g.meter.store != nil {
		spendUSD, overrideUSD = g.meter.store.subjectSpendAndOverrideUSD(grant.TenantID, grant.EffectiveJob())
	}
	effectiveSpend := max(0.0, spendUSD-overrideUSD)
	dec := g.workclassPolicy.CheckSpawn(workclass.SpawnRequest{
		WorkClassID: wcID,
		SpawnDepth:  grant.SpawnDepth,
		SpentUSD:    effectiveSpend,
	})
	if dec.Allowed {
		return nil
	}
	var limitUSD float64
	if g.cfg.WorkClasses != nil {
		if wc, ok := g.cfg.WorkClasses.Get(wcID); ok {
			limitUSD = wc.Budget.MaxUSD + overrideUSD
		}
	}
	spendPtr := &spendUSD
	return &Breach{
		StopReason:   StopReasonQuotaExceeded,
		TenantID:     strings.TrimSpace(grant.TenantID),
		Scope:        "workclass",
		SubjectID:    wcID,
		Job:          grant.EffectiveJob(),
		WorkstreamID: grant.Workstream(),
		Principal:    strings.TrimSpace(grant.Principal),
		SessionID:    strings.TrimSpace(grant.SessionID),
		SpendUSD:     spendPtr,
		LimitUSD:     limitUSD,
		Message:      fmt.Sprintf("egress workclass denied (%s): %s", dec.Reason, dec.Message),
	}
}

// isConnectHostAllowed enforces the optional defense-in-depth CONNECT target
// host allowlist before dialing nono. When AllowedConnectHosts is empty, all
// hosts are delegated to nono's allowlist.
func (g *Gate) isConnectHostAllowed(target string) bool {
	if g == nil || len(g.cfg.AllowedConnectHosts) == 0 {
		return true
	}
	raw := strings.ToLower(strings.TrimSpace(target))
	if raw == "" {
		return false
	}
	host := raw
	if h, _, err := net.SplitHostPort(raw); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimSpace(host), ".")
	if host == "" {
		return false
	}
	for _, pat := range g.cfg.AllowedConnectHosts {
		p := strings.ToLower(strings.TrimSpace(pat))
		if p == "" {
			continue
		}
		if p == raw || strings.TrimSuffix(p, ".") == host {
			return true
		}
		if suffix, ok := strings.CutPrefix(p, "*."); ok {
			suffix = strings.TrimSuffix(suffix, ".")
			if suffix != "" && len(host) > len(suffix)+1 && strings.HasSuffix(host, "."+suffix) {
				return true
			}
		}
	}
	return false
}

func (g *Gate) normalizeGrantTenant(grant *Grant) bool {
	if grant == nil {
		return false
	}
	grant.TenantID = strings.TrimSpace(grant.TenantID)
	return grant.TenantID != ""
}

// ControlToken returns the configured control bearer secret.
func (g *Gate) ControlToken() secret.Secret {
	if g == nil {
		return secret.Secret{}
	}
	return g.controlToken
}

// GatewayInternalTokens returns a copy of configured cluster-internal bearer
// tokens accepted on /v1/llm/*.
func (g *Gate) GatewayInternalTokens() []secret.Secret {
	if g == nil {
		return nil
	}
	return slices.Clone(g.gatewayInternalTokens)
}

// IdentityHeader returns the configured worker identity header name.
func (g *Gate) IdentityHeader() string {
	if g == nil {
		return DefaultIdentityHeader
	}
	return g.identityHeader
}

// Close releases background resources (LLM OTLP worker and idle transports).
func (g *Gate) Close() {
	if g.meter != nil {
		g.meter.close()
	}
	if g.sigv4 != nil {
		g.sigv4.close()
	}
	if g.oauth != nil {
		g.oauth.close()
	}
	if g.forge != nil {
		g.forge.close()
	}
	g.directMu.Lock()
	if g.directTr != nil {
		g.directTr.CloseIdleConnections()
	}
	g.directMu.Unlock()
	if g.client != nil {
		g.client.CloseIdleConnections()
	}
}

// Run unregisters, once a minute, each attempt whose GitHub tokens were
// not refreshed within their hour, until ctx ends; then it stops every
// attempt's nono, keeping their registrations for the next gate, and
// flushes OTLP telemetry.
func (g *Gate) Run(ctx context.Context) {
	if g.forge == nil {
		<-ctx.Done()
		if g.meter != nil {
			g.meter.close()
		}
		return
	}
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			g.forge.close()
			if g.meter != nil {
				g.meter.close()
			}
			return
		case now := <-t.C:
			g.forge.sweep(now)
		}
	}
}

// ReadSecret reads a secret file and trims it; an empty one is an error.
func ReadSecret(file string) (string, error) {
	b, err := os.ReadFile(file) // #nosec G304 -- the configuration names the file
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("%s is empty", file)
	}
	return s, nil
}

// ServeHTTP serves one request of the egress route.
func (g *Gate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	worker := r.Header.Get(g.identityHeader)
	if r.Method != http.MethodConnect && (r.URL.Path == HealthzPath || r.URL.Path == ReadyzPath) {
		g.serveProbe(w, r)
		return
	}
	if r.Method != http.MethodConnect && r.URL.Path == ForgeTokensPath {
		g.serveForge(w, r)
		return
	}
	if r.Method != http.MethodConnect && r.URL.Path == UsagePath {
		g.serveUsage(w, r)
		return
	}
	if r.Method != http.MethodConnect && r.URL.Path == BudgetOverridePath {
		g.serveBudgetOverride(w, r)
		return
	}
	if r.Method != http.MethodConnect && (r.URL.Path == GatewayPath || r.URL.Path == GatewayModelsPath) {
		g.serveGatewayModels(w, r)
		return
	}
	if r.Method != http.MethodConnect && r.URL.Path == GatewayRealtimePath {
		g.serveGatewayRealtime(w, r)
		return
	}
	if r.Method != http.MethodConnect {
		if path, bedrockAlias, matched := matchGatewayInferencePath(r.URL); matched {
			if g.cfg.LLMGateway == nil {
				g.log.Info("egress gateway refused", slog.String("worker", worker), slog.String("path", r.URL.Path), slog.String("reason", "no gateway configured"))
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				writeGatewayError(w, &GatewayError{Status: http.StatusNotFound, Type: "invalid_request_error", Message: "the gateway has no aliases configured"})
				return
			}
			g.serveGateway(w, r, path, bedrockAlias)
			return
		}
	}
	if r.Method != http.MethodConnect {
		g.log.Info("egress refused", slog.String("worker", worker), slog.String("method", r.Method), slog.String("reason", "not CONNECT"))
		http.Error(w, "the egress flow takes CONNECT only", http.StatusMethodNotAllowed)
		return
	}
	host := r.Host
	rawToken := proxyToken(r)
	grant, ok, err := g.admitConnect(r.Context(), rawToken, host)
	if err != nil {
		unavailable(w)
		return
	}
	if !ok {
		g.log.Info("egress refused", slog.String("worker", worker), slog.String("job", r.Header.Get(JobHeader)), slog.String("host", host), slog.String("reason", "no live egress token"))
		w.Header().Set("Proxy-Authenticate", `Bearer realm="ao-job"`)
		http.Error(w, "the job token does not admit the egress flow", http.StatusProxyAuthRequired)
		return
	}
	attrs := []any{slog.String("worker", worker), slog.String("job", grant.Job), slog.Uint64("attempt", grant.Attempt), slog.String("host", host)}
	tenantAttr := slog.String("tenant_id", grant.TenantID)
	if !g.isConnectHostAllowed(host) {
		g.log.Info("egress refused", append(attrs, slog.String("reason", "host not in connect allowlist"), tenantAttr)...)
		http.Error(w, "the target host is not allowed by egress policy", http.StatusForbidden)
		return
	}
	if breach := g.checkWorkClassAdmission(grant); breach != nil {
		g.log.Warn("egress workclass blocked", append(attrs, slog.String("workclass", grant.WorkClass), slog.String("reason", breach.Message), tenantAttr)...)
		writeBreachResponse(w, breach)
		return
	}
	if g.forge != nil && g.forge.isForgeHost(host) {
		if err := g.ensureForgeHydrated(r.Context(), rawToken, grant); err != nil {
			if errors.Is(err, errForgeTokenRevoked) {
				g.log.Info("egress refused", append(attrs, slog.String("reason", "attempt token revoked during forge hydration"), tenantAttr)...)
				w.Header().Set("Proxy-Authenticate", `Bearer realm="ao-job"`)
				http.Error(w, "the job token does not admit the egress flow", http.StatusProxyAuthRequired)
				return
			}
			g.log.Warn("forge token hydration failed", append(attrs, slog.String("error", err.Error()), tenantAttr)...)
			unavailable(w)
			return
		}
	}
	nono, profile := g.route(grant, host)
	if g.meter.matches(host) {
		g.serveLLM(w, r, worker, grant, host, nono, profile)
		return
	}
	if profile == "forge-tokens" && g.forge.enforcesPolicy(grant.TenantID, grant.Job, grant.Attempt) {
		g.serveForgeProxy(w, r, worker, rawToken, grant, host, nono, profile)
		return
	}
	if grant.Flow == SessionFlow {
		g.log.Warn("egress refused", append(attrs, slog.String("reason", "session token requires enforced per-repository forge policy"), tenantAttr)...)
		http.Error(w, "session forge egress requires enforced per-repository policy", http.StatusForbidden)
		return
	}
	if profile != "" {
		attrs = append(attrs, slog.String("profile", profile))
	}
	upstream, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(r.Context(), "tcp", nono)
	if err != nil {
		g.log.Warn("egress unreachable", append(attrs, slog.String("error", err.Error()))...)
		http.Error(w, "egress is unreachable", http.StatusBadGateway)
		return
	}
	_ = upstream.SetDeadline(time.Now().Add(30 * time.Second))
	_, err = fmt.Fprintf(upstream, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: %s\r\n\r\n", host, host, g.nonoAuth.Expose())
	var resp *http.Response
	br := bufio.NewReader(upstream)
	if err == nil {
		resp, err = http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	}
	if err != nil {
		_ = upstream.Close()
		g.log.Warn("egress unreachable", append(attrs, slog.String("error", err.Error()))...)
		http.Error(w, "egress is unreachable", http.StatusBadGateway)
		return
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = upstream.Close()
		g.log.Info("egress refused", append(attrs, slog.Int("status", resp.StatusCode), slog.String("reason", "nono refused"), tenantAttr)...)
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
		return
	}
	_ = resp.Body.Close()
	_ = upstream.SetDeadline(time.Time{})
	client, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		_ = upstream.Close()
		http.Error(w, "the connection cannot be tunnelled", http.StatusInternalServerError)
		return
	}
	g.log.Info("egress tunnel", append(attrs, tenantAttr)...)
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	pipe(client, buf.Reader, upstream, br)
}

// admitConnect admits egress-flow tokens for any allowed CONNECT target, and
// when AllowSessionTokens + ForgeTokens are configured, also admits
// session-flow tokens strictly for forge hosts when the token carries explicit
// verified forge repository grants (fail-closed otherwise).
func (g *Gate) admitConnect(ctx context.Context, token, host string) (Grant, bool, error) {
	allowed := []string{Flow}
	if g.cfg.AllowSessionTokens && g.forge != nil && g.forge.isForgeHost(host) {
		allowed = append(allowed, SessionFlow)
	}
	grant, ok, err := g.admitFlow(ctx, token, allowed...)
	if err != nil || !ok {
		return Grant{}, false, err
	}
	if grant.Flow == SessionFlow {
		if strings.TrimSpace(grant.Principal) == "" ||
			strings.TrimSpace(grant.SessionID) == "" ||
			grant.Forge == nil ||
			len(grant.Forge.Repositories) == 0 {
			return Grant{}, false, nil
		}
	}
	return grant, true, nil
}

// admitGateway asks control-plane (or the configured session introspector) what token
// grants for /v1/llm/* gateway calls, admitting scoped llm, session, and egress
// flow tokens. Session-flow tokens must carry a verified principal and session_id.
func (g *Gate) admitGateway(ctx context.Context, token string) (Grant, bool, error) {
	allowed := []string{GatewayFlow, Flow}
	if g.cfg.AllowSessionTokens {
		allowed = append(allowed, SessionFlow)
	}
	grant, ok, err := g.admitFlow(ctx, token, allowed...)
	if err != nil || !ok {
		return Grant{}, false, err
	}
	if grant.Flow == SessionFlow && (strings.TrimSpace(grant.Principal) == "" || strings.TrimSpace(grant.SessionID) == "") {
		return Grant{}, false, nil
	}
	return grant, true, nil
}

func (g *Gate) admitSession(ctx context.Context, token string) (Grant, bool, error) {
	if token == "" {
		return Grant{}, false, nil
	}
	grant, err := g.introspectSession(ctx, token)
	if err != nil {
		g.log.Warn("session introspection failed", slog.String("error", err.Error()))
		return Grant{}, false, err
	}
	if grant == nil || grant.Flow != SessionFlow || strings.TrimSpace(grant.Principal) == "" || strings.TrimSpace(grant.SessionID) == "" {
		return Grant{}, false, nil
	}
	if !g.normalizeGrantTenant(grant) {
		return Grant{}, false, nil
	}
	return *grant, true, nil
}

func (g *Gate) admitFlow(ctx context.Context, token string, allowed ...string) (Grant, bool, error) {
	if token == "" {
		return Grant{}, false, nil
	}
	grant, err := g.introspect(ctx, token)
	if err != nil {
		g.log.Warn("introspection failed", slog.String("error", err.Error()))
		return Grant{}, false, err
	}
	if grant == nil || !slices.Contains(allowed, grant.Flow) {
		return Grant{}, false, nil
	}
	if !g.normalizeGrantTenant(grant) {
		return Grant{}, false, nil
	}
	return *grant, true, nil
}

// unavailable answers a CONNECT whose token control-plane could not check. It is
// 503, which a worker retries while keeping its machine; a 407 would tell
// it the control plane no longer knows the job.
func unavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, "control-plane cannot check the job token now; try again", http.StatusServiceUnavailable)
}

// route returns the nono that serves grant's CONNECT for host, and the
// name of its profile, empty for the shared nono's: the attempt's own
// for GitHub's hosts while it holds registered tokens, else the
// live-proof nono's while its job is a live proof that runs, else the
// shared nono's.
func (g *Gate) route(grant Grant, host string) (addr, profile string) {
	if addr, ok := g.forge.routeForTenant(grant.TenantID, grant.Job, grant.Attempt, host); ok {
		return addr, "forge-tokens"
	}
	if g.liveProof(grant.Job) {
		return g.cfg.LiveProof.Nono, "live-proof"
	}
	return g.cfg.Nono, ""
}

// liveProof reports whether job is a live proof that runs: the live-proof
// jobs file names it. The file is read on each CONNECT, so a live proof
// gets its egress from its first request and loses it once it ends.
func (g *Gate) liveProof(job string) bool {
	if g.cfg.LiveProof == nil || job == "" {
		return false
	}
	b, err := os.ReadFile(g.cfg.LiveProof.JobsFile) // #nosec G304 -- the configuration names the file
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			g.log.Warn("live-proof jobs unreadable", slog.String("error", err.Error()))
		}
		return false
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if strings.TrimSpace(line) == job {
			return true
		}
	}
	return false
}

func (g *Gate) serveProbe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "GET or HEAD only", http.StatusMethodNotAllowed)
		return
	}
	status := "ok"
	if r.URL.Path == ReadyzPath {
		status = "ready"
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": status,
		"role":   "egress",
	})
}

// introspect returns the grant of a live token, nil for any other.
func (g *Gate) introspect(ctx context.Context, token string) (*Grant, error) {
	if g.introspectFn != nil {
		return g.introspectFn(ctx, token)
	}
	return g.introspectAt(ctx, g.controlPlane.JoinPath(introspectPath).String(), token)
}

func (g *Gate) lockHydrateKey(key string) func() {
	g.hydrateMu.Lock()
	entry, ok := g.hydrateLocks[key]
	if !ok {
		entry = &hydrateLockEntry{}
		g.hydrateLocks[key] = entry
	}
	entry.refs++
	g.hydrateMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		g.hydrateMu.Lock()
		entry.refs--
		if entry.refs == 0 && g.hydrateLocks[key] == entry {
			delete(g.hydrateLocks, key)
		}
		g.hydrateMu.Unlock()
	}
}

// ensureForgeHydrated hydrates or refreshes per-attempt scoped ForgeTokens on
// demand from control-plane POST /api/v1/tokens/forge-token so any replica of
// an HA egress Deployment serves authenticated sandbox Git/API traffic without
// depending on a stateful push to that specific pod.
func (g *Gate) ensureForgeHydrated(ctx context.Context, rawToken string, grant Grant) error {
	if g.forge == nil {
		return nil
	}
	now := g.forge.now().UTC()
	exists, hydrated, fresh := g.forge.hydrationState(grant.TenantID, grant.Job, grant.Attempt, now)
	if exists && (!hydrated || fresh) {
		return nil
	}
	hasForgeGrant := grant.Forge != nil && len(grant.Forge.Repositories) > 0
	if !hasForgeGrant && !hydrated {
		return nil
	}

	key := attemptKey(grant.TenantID, grant.Job, grant.Attempt)
	unlock := g.lockHydrateKey(key)
	defer unlock()

	now = g.forge.now().UTC()
	exists, hydrated, fresh = g.forge.hydrationState(grant.TenantID, grant.Job, grant.Attempt, now)
	if exists && (!hydrated || fresh) {
		return nil
	}

	reg, expiresAt, found, err := g.fetchForgeTokens(ctx, rawToken)
	if err != nil {
		return err
	}
	if !found {
		g.forge.unregisterForTenant(grant.TenantID, grant.Job, grant.Attempt, "attempt token revoked or has no forge grants")
		return errForgeTokenRevoked
	}
	if reg == nil {
		g.forge.unregisterForTenant(grant.TenantID, grant.Job, grant.Attempt, "attempt has no forge grants")
		return nil
	}
	if reg.Job != grant.Job || reg.Attempt != grant.Attempt {
		return fmt.Errorf("forge token hydration mismatch: got %s#%d, want %s#%d", reg.Job, reg.Attempt, grant.Job, grant.Attempt)
	}
	if reg.TenantID != "" && grant.TenantID != "" && strings.TrimSpace(reg.TenantID) != strings.TrimSpace(grant.TenantID) {
		return fmt.Errorf("forge token hydration tenant mismatch: got %q, want %q", reg.TenantID, grant.TenantID)
	}
	if reg.TenantID == "" {
		reg.TenantID = grant.TenantID
	}
	if err := reg.validate(); err != nil {
		return fmt.Errorf("forge token hydration invalid payload: %w", err)
	}

	hydrateUntil := now.Add(g.forgeHydrateTTL)
	if !expiresAt.IsZero() {
		if !expiresAt.After(now) {
			g.forge.unregisterForTenant(grant.TenantID, grant.Job, grant.Attempt, "hydrated forge tokens already expired")
			return errForgeTokenRevoked
		}
		if safeBefore := expiresAt.Add(-time.Minute); safeBefore.After(now) && safeBefore.Before(hydrateUntil) {
			hydrateUntil = safeBefore
		} else if !safeBefore.After(now) && expiresAt.Before(hydrateUntil) {
			hydrateUntil = expiresAt
		}
	}
	return g.forge.registerHydrated(*reg, hydrateUntil, expiresAt)
}

func (g *Gate) fetchForgeTokens(ctx context.Context, rawToken string) (reg *ForgeRegistration, expiresAt time.Time, found bool, err error) {
	if g.forgeTokenFn != nil {
		return g.forgeTokenFn(ctx, rawToken)
	}
	if g.controlPlane == nil {
		return nil, time.Time{}, false, errors.New("egress: control-plane URL not configured for forge token hydration")
	}
	body, err := json.Marshal(map[string]string{"token": rawToken})
	if err != nil {
		return nil, time.Time{}, false, err
	}
	endpoint := g.controlPlane.JoinPath(forgeTokenPath).String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body)) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return nil, time.Time{}, false, err
	}
	req.Header.Set("Authorization", "Bearer "+g.controlToken.Expose())
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(req) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return nil, time.Time{}, false, err
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		var payload struct {
			TenantID     string            `json:"tenant_id,omitempty"`
			Job          string            `json:"job"`
			Attempt      uint64            `json:"attempt"`
			ExpiresAt    time.Time         `json:"expires_at"`
			Tokens       map[string]string `json:"tokens,omitempty"`
			Repositories []ForgeRepository `json:"repositories,omitempty"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 128<<10)).Decode(&payload); err != nil {
			return nil, time.Time{}, false, fmt.Errorf("forge token response: %w", err)
		}
		return &ForgeRegistration{
			TenantID:     payload.TenantID,
			Job:          payload.Job,
			Attempt:      payload.Attempt,
			Tokens:       payload.Tokens,
			Repositories: payload.Repositories,
		}, payload.ExpiresAt.UTC(), true, nil
	case http.StatusNoContent:
		return nil, time.Time{}, true, nil
	case http.StatusNotFound:
		return nil, time.Time{}, false, nil
	default:
		return nil, time.Time{}, false, fmt.Errorf("forge token hydration answered %s", resp.Status)
	}
}

func (g *Gate) introspectSession(ctx context.Context, token string) (*Grant, error) {
	if g.sessionIntrospect != nil {
		return g.introspectAt(ctx, g.sessionIntrospect.String(), token)
	}
	return g.introspect(ctx, token)
}

func (g *Gate) introspectAt(ctx context.Context, endpoint, token string) (*Grant, error) {
	body, err := json.Marshal(map[string]string{"token": token})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body)) // #nosec G704 -- operator-configured introspection endpoint
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+g.controlToken.Expose())
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
		var grant Grant
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&grant); err != nil {
			return nil, fmt.Errorf("introspection answer: %w", err)
		}
		return &grant, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("introspection answered %s", resp.Status)
	}
}

func bearer(h string) string {
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}

// proxyToken reads the job token of a CONNECT request: a Bearer token, or
// the password of Basic credentials (HTTPS_PROXY=http://job:TOKEN@...).
func proxyToken(r *http.Request) string {
	h := r.Header.Get("Proxy-Authorization")
	if t := bearer(h); t != "" {
		return t
	}
	const p = "Basic "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(h[len(p):]))
		if err != nil {
			return ""
		}
		_, pass, _ := strings.Cut(string(raw), ":")
		return pass
	}
	return ""
}

// pipe copies both ways until either side ends, then closes both.
func pipe(client net.Conn, fromClient io.Reader, upstream net.Conn, fromUpstream io.Reader) {
	var once sync.Once
	done := func() { once.Do(func() { _ = client.Close(); _ = upstream.Close() }) }
	defer done()
	var wg sync.WaitGroup
	wg.Go(func() {
		defer func() {
			_ = recover()
			done()
		}()
		_, _ = io.Copy(upstream, fromClient)
	})
	func() {
		defer func() {
			_ = recover()
			done()
		}()
		_, _ = io.Copy(client, fromUpstream)
	}()
	wg.Wait()
}

// bufConn reads what the CONNECT's reader already buffered first.
type bufConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// serveConn serves HTTP on one connection until it closes.
func serveConn(c net.Conn, h http.Handler) {
	l := &oneConn{conn: c, done: make(chan struct{})}
	srv := &http.Server{
		Handler: h, ReadHeaderTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
		ConnState: func(_ net.Conn, s http.ConnState) {
			if s == http.StateClosed || s == http.StateHijacked {
				l.close()
			}
		},
	}
	_ = srv.Serve(l)
}

// oneConn is a listener that accepts one connection, then waits until
// that connection ends.
type oneConn struct {
	mu   sync.Mutex
	conn net.Conn
	done chan struct{}
	once sync.Once
}

func (l *oneConn) Accept() (net.Conn, error) {
	l.mu.Lock()
	c := l.conn
	l.conn = nil
	l.mu.Unlock()
	if c != nil {
		return c, nil
	}
	<-l.done
	return nil, net.ErrClosed
}

func (l *oneConn) close() { l.once.Do(func() { close(l.done) }) }

func (l *oneConn) Close() error { l.close(); return nil }

func (l *oneConn) Addr() net.Addr { return connAddr{} }

type connAddr struct{}

func (connAddr) Network() string { return "tcp" }
func (connAddr) String() string  { return "tunnel" }

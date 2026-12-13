// Package egress is the egress gate: the service behind Pomerium's
// egress route. Pomerium has admitted the worker by its client
// certificate and named it in the identity header; the gate admits each
// CONNECT only when Sortie's token introspection says its job token is
// live and granted for the egress flow, logs it with the worker, job and
// attempt, and tunnels it through nono's proxy, which holds the
// credentials and decides the host. Its route picks the nono: an attempt
// that holds GitHub tokens (ForgeTokens) gets its own nono's for GitHub's
// hosts, and a live-proof job that runs gets a second nono's, of the
// live-proof profile, for the others. A CONNECT for a
// preview's name (Previews) is served from the preview's port on the
// gate's loopback instead of nono. While Sortie cannot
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

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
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
	DefaultIdentityHeader = "X-Sortie-Worker-Identity"

	// DefaultForgeHydrateTTL bounds how long a replica caches on-demand
	// hydrated ForgeTokens before re-checking control-plane for refresh or
	// revocation.
	DefaultForgeHydrateTTL = 5 * time.Minute

	introspectPath = "/api/v1/tokens/introspect"
	forgeTokenPath = "/api/v1/tokens/forge-token" // #nosec G101 -- HTTP route path, not a credential
)

var errForgeTokenRevoked = errors.New("forge token revoked or expired")

// Config configures the gate.
type Config struct {
	// ControlPlane is the base URL of the control-plane token service on the
	// internal network (for /api/v1/tokens/introspect and on-demand
	// /api/v1/tokens/forge-token hydration). Takes precedence over deprecated
	// Sortie when set.
	ControlPlane string
	// Sortie is a deprecated alias for ControlPlane kept for backward
	// compatibility until Step C4/D1 retires legacy compose/livetest flags.
	Sortie string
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
	// NonoPassFile holds the credential nono's proxy takes.
	NonoPassFile string
	// LiveProof, when set, is the egress of live-proof jobs: the jobs
	// its file names go through a second nono, of the live-proof profile.
	LiveProof *LiveProof
	// Previews, when set, are the previews a job reaches at a name under
	// their domain, from the gate's loopback, never through nono.
	Previews *Previews
	// ForgeTokens, when set, takes Sortie's registrations of attempts'
	// GitHub tokens and runs a nono for each registered attempt.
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
	// ReadOnlyMCP, when set, mounts the read-only openobserve-ro, cluster-ro,
	// and factory-state MCP JSON-RPC 2.0 servers under /mcp/ro/* behind
	// Pomerium worker identity and Sortie job-token introspection. Nil keeps
	// existing routes completely unchanged.
	ReadOnlyMCP *romcp.Config
	// EventIntake, when set, mounts POST /v1/events/intake for authenticated
	// deduplicated OpenObserve, Forgejo/GitHub, Hatchet, and cron event intake.
	// Nil keeps existing routes unchanged.
	EventIntake *workstream.IntakeConfig
	// GatewayInternalTokenFile optionally points to a bearer token secret file
	// authenticating cluster-internal control-plane services (such as org-context)
	// on /v1/llm/* routes without X-Sortie-Worker-Identity. SORTIE_CONTROL_TOKEN
	// (ControlTokenFile) is always accepted for internal /v1/llm/* callers.
	GatewayInternalTokenFile string
	// GatewayInternalTokens optionally supplies in-memory internal gateway bearer
	// tokens (used by tests or callers that already loaded the secret).
	GatewayInternalTokens []string
	// WorkstreamMCP, when set, mounts the policy-checked spawn_workstream MCP
	// server (default /mcp/workstream) behind Pomerium worker identity and
	// Sortie job-token introspection. Nil keeps existing routes unchanged.
	WorkstreamMCP *workstream.MCPConfig
	// AllowSessionTokens permits verified interactive session tokens (flow
	// "session" with verified principal and session_id) on /v1/llm/* routes
	// without Pomerium's worker identity header.
	AllowSessionTokens bool
	// SessionIntrospectURL optionally names a dedicated session-token
	// introspection HTTP(S) endpoint; when empty, Sortie's introspect endpoint
	// is used.
	SessionIntrospectURL string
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
// falling back to EffectiveJob when Sortie did not assign a separate workstream_id.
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

// Gate serves the egress route.
type Gate struct {
	cfg                   Config
	controlPlane          *url.URL
	sessionIntrospect     *url.URL
	controlToken          string
	gatewayInternalTokens []string
	nonoAuth              string
	identityHeader        string
	forgeHydrateTTL       time.Duration
	client                *http.Client
	log                   *slog.Logger
	forge                 *forge
	hydrateMu             sync.Mutex
	hydrateLocks          map[string]*sync.Mutex
	meter                 *llmMeter
	// breakers are the gateway's per-target circuit breakers.
	breakers        *gatewayBreakers
	sigv4           *sigv4Manager
	oauth           *oauthRefreshManager
	workclassPolicy *workclass.PolicyEvaluator
	romcp           *romcp.Router
	eventIntake     *workstream.IntakeHandler
	workstreamMCP   *workstream.MCPServer
	directMu        sync.Mutex
	directTr        *http.Transport
}

// New reads the secret files and builds the gate.
func New(cfg Config, log *slog.Logger) (*Gate, error) {
	rawCP := strings.TrimSpace(cfg.ControlPlane)
	if rawCP == "" {
		rawCP = strings.TrimSpace(cfg.Sortie)
	}
	u, err := url.Parse(rawCP)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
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
	if p := cfg.Previews; p != nil {
		if err := p.validate(); err != nil {
			return nil, err
		}
	}
	control, err := ReadSecret(cfg.ControlTokenFile)
	if err != nil {
		return nil, fmt.Errorf("control token: %w", err)
	}
	var internalGatewayTokens []string
	for _, tok := range cfg.GatewayInternalTokens {
		if trimmed := strings.TrimSpace(tok); trimmed != "" {
			internalGatewayTokens = append(internalGatewayTokens, trimmed)
		}
	}
	if strings.TrimSpace(cfg.GatewayInternalTokenFile) != "" {
		tok, err := ReadSecret(cfg.GatewayInternalTokenFile)
		if err != nil {
			return nil, fmt.Errorf("gateway internal token: %w", err)
		}
		internalGatewayTokens = append(internalGatewayTokens, tok)
	}
	pass, err := ReadSecret(cfg.NonoPassFile)
	if err != nil {
		return nil, fmt.Errorf("nono credential: %w", err)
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
		controlToken:          control,
		gatewayInternalTokens: internalGatewayTokens,
		nonoAuth:              "Basic " + base64.StdEncoding.EncodeToString([]byte("nono:"+pass)),
		identityHeader:        cfg.IdentityHeader,
		forgeHydrateTTL:       hydrateTTL,
		client:                &http.Client{Timeout: 10 * time.Second},
		log:                   log,
		hydrateLocks:          map[string]*sync.Mutex{},
		breakers:              newGatewayBreakers(nil),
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
		m, err := newLLMMeter(*cfg.LLMMetering, log)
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
	if cfg.ReadOnlyMCP != nil {
		roCfg := *cfg.ReadOnlyMCP
		if roCfg.Logger == nil {
			roCfg.Logger = log
		}
		if roCfg.Authenticator == nil {
			internalTokens := make([]string, 0, 1+len(g.gatewayInternalTokens))
			if strings.TrimSpace(g.controlToken) != "" {
				internalTokens = append(internalTokens, g.controlToken)
			}
			internalTokens = append(internalTokens, g.gatewayInternalTokens...)
			roCfg.Authenticator = &romcp.IntrospectAuthenticator{
				IdentityHeader: g.identityHeader,
				AllowedFlows:   roCfg.AllowedFlows,
				InternalTokens: internalTokens,
				Introspect: func(ctx context.Context, token string) (*romcp.TokenGrant, error) {
					grant, err := g.introspect(ctx, token)
					if err != nil || grant == nil {
						return nil, err
					}
					return &romcp.TokenGrant{
						Job:          grant.Job,
						Attempt:      grant.Attempt,
						Flow:         grant.Flow,
						WorkstreamID: grant.WorkstreamID,
						AllowedMCP:   grant.AllowedMCP,
					}, nil
				},
			}
		}
		if roCfg.FactoryState.EgressUsageProvider == nil && roCfg.FactoryState.EgressUsageURL == "" && g.meter != nil {
			roCfg.FactoryState.EgressUsageProvider = func(_ context.Context, job, workstreamID string) (any, error) {
				return g.meter.store.snapshot(job, workstreamID), nil
			}
		}
		rt, err := romcp.NewRouter(roCfg)
		if err != nil {
			g.Close()
			return nil, fmt.Errorf("readonly mcp: %w", err)
		}
		g.romcp = rt
	}
	if cfg.WorkstreamMCP != nil {
		wsCfg := *cfg.WorkstreamMCP
		if wsCfg.Logger == nil {
			wsCfg.Logger = log
		}
		if wsCfg.Authenticator == nil {
			wsCfg.Authenticator = &workstream.IntrospectAuthenticator{
				IdentityHeader: g.identityHeader,
				AllowedFlows:   wsCfg.AllowedFlows,
				Introspect: func(ctx context.Context, token string) (*workstream.TokenGrant, error) {
					grant, err := g.introspect(ctx, token)
					if err != nil || grant == nil {
						return nil, err
					}
					return &workstream.TokenGrant{
						Job:          grant.Job,
						Attempt:      grant.Attempt,
						Flow:         grant.Flow,
						WorkstreamID: grant.WorkstreamID,
						WorkClass:    grant.WorkClass,
						SpawnDepth:   grant.SpawnDepth,
						AllowedMCP:   grant.AllowedMCP,
					}, nil
				},
			}
		}
		if wsCfg.Spawner == nil {
			if wsCfg.SpawnerConfig.Policy == nil {
				wsCfg.SpawnerConfig.Policy = g.workclassPolicy
			}
			if wsCfg.SpawnerConfig.Budget == nil && g.meter != nil {
				wsCfg.SpawnerConfig.Budget = &gateBudgetProvider{store: g.meter.store}
			}
			if wsCfg.SpawnerConfig.Logger == nil {
				wsCfg.SpawnerConfig.Logger = log
			}
		}
		srv, err := workstream.NewMCPServer(wsCfg)
		if err != nil {
			g.Close()
			return nil, fmt.Errorf("workstream mcp: %w", err)
		}
		g.workstreamMCP = srv
	}
	if cfg.EventIntake != nil {
		intakeCfg := *cfg.EventIntake
		if intakeCfg.Logger == nil {
			intakeCfg.Logger = log
		}
		if intakeCfg.UseControlToken && intakeCfg.Token == "" && intakeCfg.TokenFile == "" && len(intakeCfg.Tokens) == 0 {
			intakeCfg.Token = g.controlToken
		}
		if g.workstreamMCP != nil {
			if rec, ok := g.workstreamMCP.Spawner().RuntimeState().(workstream.SpawnRecorder); ok {
				userHook := intakeCfg.OnEvent
				intakeCfg.OnEvent = func(ctx context.Context, ev workstream.NormalizedEvent) {
					if (ev.EventType == workstream.EventWorkstreamCompleted || ev.EventType == workstream.EventWorkstreamFailed) && ev.WorkstreamID != "" {
						rec.RecordComplete(ev.WorkstreamID)
					}
					if userHook != nil {
						userHook(ctx, ev)
					}
				}
			}
		}
		ih, err := workstream.NewIntakeHandler(intakeCfg)
		if err != nil {
			g.Close()
			return nil, fmt.Errorf("event intake: %w", err)
		}
		g.eventIntake = ih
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

// EventIntake returns the mounted internal event intake handler, or nil when
// event intake is disabled.
func (g *Gate) EventIntake() *workstream.IntakeHandler {
	if g == nil {
		return nil
	}
	return g.eventIntake
}

// WorkstreamMCP returns the mounted policy-checked spawn_workstream MCP server,
// or nil when disabled.
func (g *Gate) WorkstreamMCP() *workstream.MCPServer {
	if g == nil {
		return nil
	}
	return g.workstreamMCP
}

type gateBudgetProvider struct {
	store *quotaStore
}

func (p *gateBudgetProvider) WorkstreamBudget(_ context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	if p == nil || p.store == nil {
		return workstream.BudgetSnapshot{WorkstreamID: workstreamID}, nil
	}
	out := workstream.BudgetSnapshot{
		WorkstreamID: workstreamID,
	}
	var defaults QuotaLimits
	var wsUsage SubjectUsage
	var hasWS bool
	if workstreamID != "" {
		wsSnap := p.store.snapshot("", workstreamID)
		defaults = wsSnap.Defaults
		wsUsage, hasWS = wsSnap.Workstreams[workstreamID]
	}
	var jobUsage SubjectUsage
	var hasJob bool
	if job != "" {
		jobSnap := p.store.snapshot(job, "")
		defaults = jobSnap.Defaults
		jobUsage, hasJob = jobSnap.Jobs[job]
	}
	if workstreamID == "" && job == "" {
		defaults = p.store.snapshot("", "").Defaults
	}

	if hasWS {
		out.SpentUSD = wsUsage.CostUSDValue()
		out.LimitUSD = wsUsage.LimitUSD
		out.TotalTokens = wsUsage.TotalTokens
		out.LimitTokens = wsUsage.LimitTokens
		if wsUsage.Blocked {
			out.Blocked = true
			out.StopReason = wsUsage.StopReason
		}
	} else {
		if defaults.WorkstreamMaxUSD > 0 {
			out.LimitUSD = defaults.WorkstreamMaxUSD
		}
		if defaults.WorkstreamMaxTokens > 0 {
			out.LimitTokens = defaults.WorkstreamMaxTokens
		}
	}
	if hasJob {
		if jobUsage.Blocked {
			out.Blocked = true
			if out.StopReason == "" {
				out.StopReason = jobUsage.StopReason
			}
		}
		jobCost := jobUsage.CostUSDValue()
		if jobCost > out.SpentUSD {
			out.SpentUSD = jobCost
		}
		if jobUsage.TotalTokens > out.TotalTokens {
			out.TotalTokens = jobUsage.TotalTokens
		}
		if jobUsage.LimitUSD > 0 && (out.LimitUSD == 0 || jobUsage.LimitUSD-jobCost < out.LimitUSD-out.SpentUSD) {
			out.LimitUSD = jobUsage.LimitUSD
			out.SpentUSD = jobCost
		}
		if jobUsage.LimitTokens > 0 && (out.LimitTokens == 0 || jobUsage.LimitTokens-jobUsage.TotalTokens < out.LimitTokens-out.TotalTokens) {
			out.LimitTokens = jobUsage.LimitTokens
			out.TotalTokens = jobUsage.TotalTokens
		}
	} else if out.LimitUSD == 0 && defaults.JobMaxUSD > 0 {
		out.LimitUSD = defaults.JobMaxUSD
	}
	if out.LimitUSD > 0 {
		rem := out.LimitUSD - out.SpentUSD
		if rem < 0 {
			rem = 0
		}
		out.RemainingUSD = rem
	}
	return out, nil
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
	if g.romcp != nil && r.Method != http.MethodConnect && g.romcp.MatchesPath(r.URL.Path) {
		g.romcp.ServeHTTP(w, r)
		return
	}
	if g.eventIntake != nil && r.Method != http.MethodConnect && r.URL.Path == workstream.EventIntakePath {
		g.eventIntake.ServeHTTP(w, r)
		return
	}
	if g.workstreamMCP != nil && r.Method != http.MethodConnect && g.workstreamMCP.MatchesPath(r.URL.Path) {
		g.workstreamMCP.ServeHTTP(w, r)
		return
	}
	if r.Method != http.MethodConnect {
		g.log.Info("egress refused", slog.String("worker", worker), slog.String("method", r.Method), slog.String("reason", "not CONNECT"))
		http.Error(w, "the egress flow takes CONNECT only", http.StatusMethodNotAllowed)
		return
	}
	if g.isPreview(r.Host) {
		g.preview(w, r, worker)
		return
	}
	host := r.Host
	rawToken := proxyToken(r)
	grant, ok, err := g.admit(r.Context(), rawToken)
	if err != nil {
		unavailable(w)
		return
	}
	if !ok {
		g.log.Info("egress refused", slog.String("worker", worker), slog.String("job", r.Header.Get(JobHeader)), slog.String("host", host), slog.String("reason", "no live egress token"))
		w.Header().Set("Proxy-Authenticate", `Bearer realm="sortie-job"`)
		http.Error(w, "the job token does not admit the egress flow", http.StatusProxyAuthRequired)
		return
	}
	attrs := []any{slog.String("worker", worker), slog.String("job", grant.Job), slog.Uint64("attempt", grant.Attempt), slog.String("host", host)}
	if g.forge != nil && g.forge.isForgeHost(host) {
		if err := g.ensureForgeHydrated(r.Context(), rawToken, grant); err != nil {
			if errors.Is(err, errForgeTokenRevoked) {
				g.log.Info("egress refused", append(attrs, slog.String("reason", "attempt token revoked during forge hydration"))...)
				w.Header().Set("Proxy-Authenticate", `Bearer realm="sortie-job"`)
				http.Error(w, "the job token does not admit the egress flow", http.StatusProxyAuthRequired)
				return
			}
			g.log.Warn("forge token hydration failed", append(attrs, slog.String("error", err.Error()))...)
			unavailable(w)
			return
		}
	}
	nono, profile := g.route(grant, host)
	if g.meter.matches(host) {
		g.serveLLM(w, r, worker, grant, host, nono, profile)
		return
	}
	if profile == "forge-tokens" && g.forge.enforcesPolicy(grant.Job, grant.Attempt) {
		g.serveForgeProxy(w, r, worker, rawToken, grant, host, nono, profile)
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
	_, err = fmt.Fprintf(upstream, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: %s\r\n\r\n", host, host, g.nonoAuth)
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
		g.log.Info("egress refused", append(attrs, slog.Int("status", resp.StatusCode), slog.String("reason", "nono refused"))...)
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
	g.log.Info("egress tunnel", attrs...)
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	pipe(client, buf.Reader, upstream, br)
}

// admit asks Sortie what token grants, and admits only an egress grant.
// An error means Sortie could not answer, as while it restarts: nothing
// is admitted, but the token is not refused either.
func (g *Gate) admit(ctx context.Context, token string) (Grant, bool, error) {
	return g.admitFlow(ctx, token, Flow)
}

// admitGateway asks Sortie (or the configured session introspector) what token
// grants for /v1/llm/* gateway calls, admitting scoped llm, session, and egress
// flow tokens. Session-flow tokens must carry a verified principal and session_id.
func (g *Gate) admitGateway(ctx context.Context, token string) (Grant, bool, error) {
	grant, ok, err := g.admitFlow(ctx, token, GatewayFlow, Flow, SessionFlow)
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
	return *grant, true, nil
}

// unavailable answers a CONNECT whose token Sortie could not check. It is
// 503, which a worker retries while keeping its machine; a 407 would tell
// it the control plane no longer knows the job.
func unavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, "Sortie cannot check the job token now; try again", http.StatusServiceUnavailable)
}

// route returns the nono that serves grant's CONNECT for host, and the
// name of its profile, empty for the shared nono's: the attempt's own
// for GitHub's hosts while it holds registered tokens, else the
// live-proof nono's while its job is a live proof that runs, else the
// shared nono's.
func (g *Gate) route(grant Grant, host string) (addr, profile string) {
	if addr, ok := g.forge.route(grant.Job, grant.Attempt, host); ok {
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

// introspect returns the grant of a live token, nil for any other.
func (g *Gate) introspect(ctx context.Context, token string) (*Grant, error) {
	return g.introspectAt(ctx, g.controlPlane.JoinPath(introspectPath).String(), token)
}

func (g *Gate) hydrateLockFor(key string) *sync.Mutex {
	g.hydrateMu.Lock()
	defer g.hydrateMu.Unlock()
	m, ok := g.hydrateLocks[key]
	if !ok {
		m = &sync.Mutex{}
		g.hydrateLocks[key] = m
	}
	return m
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
	exists, hydrated, fresh := g.forge.hydrationState(grant.Job, grant.Attempt, now)
	if exists && (!hydrated || fresh) {
		return nil
	}
	hasForgeGrant := grant.Forge != nil && len(grant.Forge.Repositories) > 0
	if !hasForgeGrant && !hydrated {
		return nil
	}

	key := attemptKey(grant.Job, grant.Attempt)
	mu := g.hydrateLockFor(key)
	mu.Lock()
	defer mu.Unlock()

	now = g.forge.now().UTC()
	exists, hydrated, fresh = g.forge.hydrationState(grant.Job, grant.Attempt, now)
	if exists && (!hydrated || fresh) {
		return nil
	}

	reg, expiresAt, found, err := g.fetchForgeTokens(ctx, rawToken)
	if err != nil {
		return err
	}
	if !found {
		g.forge.unregister(grant.Job, grant.Attempt, "attempt token revoked or has no forge grants")
		return errForgeTokenRevoked
	}
	if reg == nil {
		g.forge.unregister(grant.Job, grant.Attempt, "attempt has no forge grants")
		return nil
	}
	if reg.Job != grant.Job || reg.Attempt != grant.Attempt {
		return fmt.Errorf("forge token hydration mismatch: got %s#%d, want %s#%d", reg.Job, reg.Attempt, grant.Job, grant.Attempt)
	}
	if err := reg.validate(); err != nil {
		return fmt.Errorf("forge token hydration invalid payload: %w", err)
	}

	hydrateUntil := now.Add(g.forgeHydrateTTL)
	if !expiresAt.IsZero() {
		if !expiresAt.After(now) {
			g.forge.unregister(grant.Job, grant.Attempt, "hydrated forge tokens already expired")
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
	body, err := json.Marshal(map[string]string{"token": rawToken})
	if err != nil {
		return nil, time.Time{}, false, err
	}
	endpoint := g.controlPlane.JoinPath(forgeTokenPath).String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body)) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return nil, time.Time{}, false, err
	}
	req.Header.Set("Authorization", "Bearer "+g.controlToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(req) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return nil, time.Time{}, false, err
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		var payload struct {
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
	req.Header.Set("Authorization", "Bearer "+g.controlToken)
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
	go func() { _, _ = io.Copy(upstream, fromClient); done() }()
	_, _ = io.Copy(client, fromUpstream)
	done()
}

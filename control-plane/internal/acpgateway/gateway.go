package acpgateway

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Route paths exposed by acp-gateway.
const (
	PathHealthz             = "/healthz"
	PathACPStatus           = "/v1/acp/status"
	PathACPBreakerReset     = "/v1/acp/breaker/reset"
	PathACPSession          = "/v1/acp/session"
	PathProviders           = "/v1/providers"
	PathACPCatalog          = "/v1/acp/catalog"
	PathAuthProvidersPrefix = "/v1/auth/providers/"
	PathSandboxTunnel       = "/v1/sandbox/tunnel"
	PathSandboxRegister     = "/v1/sandbox/register"
)

// Config configures a [Gateway] instance.
type Config struct {
	// ConfigFile is the path to declarative acp-gateway.json (required unless
	// PolicyStore is pre-supplied in tests).
	ConfigFile string
	// PolicyStore overrides loading ConfigFile when non-nil (for tests).
	PolicyStore *PolicyStore
	// Drivers overrides DefaultDrivers() when non-nil.
	Drivers *DriverRegistry
	// ControlPlaneURL is control-plane's internal base URL for
	// /api/v1/tokens/introspect.
	ControlPlaneURL string
	// ControlToken is the shared control token authenticating /v1/acp/session,
	// /v1/acp/breaker/reset, /v1/sandbox/register, and control-plane introspection.
	ControlToken secret.Secret
	// ControlTokenFile is read when ControlToken is empty.
	ControlTokenFile string
	// WorkerToken optionally supplies a least-privilege worker-fabric token
	// accepted ONLY on /v1/acp/session, /v1/sandbox/register, and /v1/sandbox/tunnel
	// (never on /v1/acp/status, /v1/acp/breaker/reset, or provider custody routes).
	WorkerToken secret.Secret
	// WorkerTokenFile is read when WorkerToken is empty.
	WorkerTokenFile string
	// IdentityHeader is Pomerium's worker identity header (defaults to
	// DefaultIdentityHeader).
	IdentityHeader string
	// AllowedTunnelFlows overrides DefaultTunnelFlows when non-empty.
	AllowedTunnelFlows []string
	// ClusterSuffixes overrides DefaultClusterInternalSuffixes when non-empty.
	ClusterSuffixes []string
	// AllowLoopbackSandboxURL permits 127.0.0.1/::1 gVisor HTTP URLs in tests.
	AllowLoopbackSandboxURL bool
	// OTLPEndpoint is the OpenObserve OTLP/HTTP collector base URL
	// (e.g. http://otel-collector:4318). Empty disables OTLP export.
	OTLPEndpoint string
	// DeployEnv tags all OTLP telemetry (deploy.env).
	DeployEnv string
	// ProviderRouteLookupFunc optionally resolves enabled tenant-scoped
	// provider_routes entries from the Control Plane catalog without importing
	// SQL stores (PRODUCT.md Invariant 11).
	ProviderRouteLookupFunc func(ctx context.Context, tenantID string) ([]TenantProviderRoute, error)
	// WorkBaseDir is the base directory for per-session empty workdirs.
	// Defaults to os.TempDir().
	WorkBaseDir string
	// ProxyDial optionally overrides outbound dialing for the loopback CONNECT
	// proxy (for tests).
	ProxyDial func(ctx context.Context, network, addr string) (net.Conn, error)
	// ControlPlaneHTTPClient optionally overrides the HTTP client used to call
	// control-plane introspection.
	ControlPlaneHTTPClient *http.Client
	// PricingFile optionally points to a versioned JSON pricing table used to
	// compute cost_usd for billing_mode="api" agents/policies.
	PricingFile string
	// Pricing optionally overrides PricingFile with an in-memory pricing table.
	Pricing *billing.PricingConfig
	// QuotaStateFile optionally persists rolling subscription token windows and
	// empirical 429 calibration state atomically across restarts.
	QuotaStateFile string
	// EgressURL is the default cp-egress LLM gateway base URL (e.g.,
	// http://cp-egress:8443/v1/llm) used by pi-http providers when not
	// overridden per-agent or in policy.egress.llm_gateway_url.
	EgressURL string
	// EgressToken is an optional bearer token used by pi-http when calling
	// cp-egress without a caller X-Session-Token.
	EgressToken secret.Secret
	// EgressTokenFile is read when EgressToken is empty.
	EgressTokenFile string
	// EgressHTTPClient optionally overrides the HTTP client used by pi-http to
	// call cp-egress (for tests).
	EgressHTTPClient *http.Client
	// OpenBao configures OpenBao KV v2 per-user credential hydration
	// (users/<uid>/<provider> -> pod-local emptyDir) and CAS write-back.
	// When unset, policy.OpenBao from acp-gateway.json is used if configured.
	OpenBao OpenBaoConfig
	// Custodian optionally overrides the per-user provider secret custodian
	// serving POST /v1/auth/providers/{provider}/{connect,revoke}. When nil,
	// the configured OpenBaoCredentialStore is used.
	Custodian ProviderSecretCustodian
	// RequireStatusAuth enforces control bearer authentication on
	// GET /v1/acp/status (fail-closed 401 when missing or invalid).
	// GET /v1/acp/status is fail-closed by default; set
	// AllowUnauthenticatedStatus to opt out explicitly.
	RequireStatusAuth bool
	// AllowUnauthenticatedStatus explicitly permits unauthenticated
	// GET /v1/acp/status calls when RequireStatusAuth is false (dev/test only).
	AllowUnauthenticatedStatus bool
	// CredentialBaseDir overrides the pod-local emptyDir base directory for
	// OpenBao credential hydration.
	CredentialBaseDir string
	// Now optionally overrides the clock for circuit breaker & lease tests.
	Now func() time.Time
}

// UsageSnapshot reports cumulative token usage, nullable API USD cost,
// per-billing_mode summaries, and rolling/calibrated per-(provider, account,
// model) subscription quotas observed by acp-gateway.
type UsageSnapshot struct {
	PricingVersion      string                             `json:"pricing_version"`
	Jobs                map[string]billing.SubjectUsage    `json:"jobs"`
	Workstreams         map[string]billing.SubjectUsage    `json:"workstreams"`
	BillingModes        map[string]BillingModeUsageSummary `json:"billing_modes"`
	SubscriptionWindows []billing.SubscriptionWindowUsage  `json:"subscription_windows,omitempty"`
	SubscriptionQuotas  []SubscriptionQuotaStatus          `json:"subscription_quotas"`
}

type tenantSessionCounters struct {
	active    int64
	total     int64
	fallbacks int64
}

// Gateway is the centralized control-plane ACP gateway HTTP service.
type Gateway struct {
	policy              *PolicyStore
	drivers             *DriverRegistry
	proxy               *ConnectProxy
	sandboxes           *SandboxRegistry
	breaker             *CircuitBreaker
	scopedBreakers      *ScopedBreakerRegistry
	acpSubPool          *ACPSubPool
	openBaoMu           sync.RWMutex
	openBao             *OpenBaoCredentialStore
	custodian           ProviderSecretCustodian
	requireStatusAuth   bool
	egressURL           string
	egressToken         secret.Secret
	egressHTTPClient    *http.Client
	credBaseDir         string
	otlp                *otlpExporter
	introspector        *TokenIntrospector
	pricing             *billing.PricingConfig
	estimator           *QuotaEstimator
	usageMu             sync.Mutex
	jobUsage            map[string]*billing.SubjectUsage
	wsUsage             map[string]*billing.SubjectUsage
	billingModes        map[BillingMode]*BillingModeUsageSummary
	billingModeJobs     map[BillingMode]map[string]struct{}
	tenantSessionsMu    sync.Mutex
	tenantSessions      map[string]*tenantSessionCounters
	controlDigest       [sha256.Size]byte
	workerDigest        [sha256.Size]byte
	hasWorkerToken      bool
	identityHeader      string
	workBaseDir         string
	providerRouteLookup func(ctx context.Context, tenantID string) ([]TenantProviderRoute, error)
	now                 func() time.Time
	log                 *slog.Logger

	baseCtx    context.Context
	baseCancel context.CancelFunc

	shutdownMu     sync.Mutex
	shutdownClosed bool
	shutdownHooks  map[uint64]context.CancelFunc
	nextHookID     uint64

	activeSessions   atomic.Int64
	totalSessions    atomic.Int64
	fallbackSessions atomic.Int64
	sessionsWG       sync.WaitGroup

	closeOnce sync.Once
}

// New validates configuration, loads declarative policy, starts the internal
// loopback CONNECT proxy, and returns a ready [Gateway].
func New(cfg Config, log *slog.Logger) (*Gateway, error) {
	return NewContext(context.Background(), cfg, log)
}

// NewContext validates configuration, loads declarative policy, starts the
// internal loopback CONNECT proxy, and returns a ready [Gateway] bound to ctx.
func NewContext(ctx context.Context, cfg Config, log *slog.Logger) (*Gateway, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	drivers := cfg.Drivers
	if drivers == nil {
		drivers = DefaultDrivers()
	}

	var store *PolicyStore
	if cfg.PolicyStore != nil {
		store = cfg.PolicyStore
	} else {
		var err error
		store, err = NewPolicyStoreFromFile(cfg.ConfigFile, drivers)
		if err != nil {
			return nil, err
		}
	}

	controlToken := strings.TrimSpace(cfg.ControlToken.Expose())
	if controlToken == "" {
		if strings.TrimSpace(cfg.ControlTokenFile) == "" {
			return nil, errors.New("acp-gateway: control_token or control_token_file is required")
		}
		tok, err := ReadSecret(cfg.ControlTokenFile)
		if err != nil {
			return nil, fmt.Errorf("acp-gateway: control token: %w", err)
		}
		controlToken = tok
	}

	workerToken := strings.TrimSpace(cfg.WorkerToken.Expose())
	if workerToken == "" && strings.TrimSpace(cfg.WorkerTokenFile) != "" {
		tok, err := ReadSecret(cfg.WorkerTokenFile)
		if err != nil {
			return nil, fmt.Errorf("acp-gateway: worker token: %w", err)
		}
		workerToken = tok
	}
	var workerDigest [sha256.Size]byte
	hasWorkerToken := workerToken != ""
	if hasWorkerToken {
		workerDigest = sha256.Sum256([]byte(workerToken))
	}

	introspector, err := NewTokenIntrospector(strings.TrimSpace(cfg.ControlPlaneURL), secret.New(controlToken), cfg.AllowedTunnelFlows, cfg.ControlPlaneHTTPClient)
	if err != nil {
		return nil, err
	}

	baseCtx, baseCancel := context.WithCancel(ctx)
	proxy, err := StartConnectProxy(baseCtx, store, cfg.ProxyDial, log)
	if err != nil {
		baseCancel()
		return nil, fmt.Errorf("acp-gateway: start loopback proxy: %w", err)
	}

	pricing := cfg.Pricing
	if pricing == nil {
		var perr error
		pricing, perr = billing.LoadPricing(cfg.PricingFile)
		if perr != nil {
			baseCancel()
			_ = proxy.Close()
			return nil, fmt.Errorf("acp-gateway: %w", perr)
		}
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	estimator, err := NewQuotaEstimator(QuotaEstimatorOptions{
		StateFile: cfg.QuotaStateFile,
		Now:       nowFn,
		Logger:    log,
	})
	if err != nil {
		baseCancel()
		_ = proxy.Close()
		return nil, fmt.Errorf("acp-gateway: %w", err)
	}

	workBase := strings.TrimSpace(cfg.WorkBaseDir)
	if workBase == "" {
		workBase = os.TempDir()
	}

	egressToken := strings.TrimSpace(cfg.EgressToken.Expose())
	if egressToken == "" && strings.TrimSpace(cfg.EgressTokenFile) != "" {
		tok, err := ReadSecret(cfg.EgressTokenFile)
		if err != nil {
			baseCancel()
			_ = proxy.Close()
			return nil, fmt.Errorf("acp-gateway: egress token: %w", err)
		}
		egressToken = tok
	}
	if egressToken == "" {
		egressToken = controlToken
	}

	openBaoCfg := cfg.OpenBao
	if !openBaoCfg.Enabled() {
		if pol := store.Current(); pol != nil && pol.OpenBao.Enabled() {
			openBaoCfg = pol.OpenBao
		}
	}
	if openBaoCfg.HydrationBaseDir == "" && strings.TrimSpace(cfg.CredentialBaseDir) != "" {
		openBaoCfg.HydrationBaseDir = strings.TrimSpace(cfg.CredentialBaseDir)
	}
	openBaoStore, err := NewOpenBaoCredentialStore(openBaoCfg, log)
	if err != nil {
		baseCancel()
		_ = proxy.Close()
		return nil, err
	}

	custodian := cfg.Custodian
	if custodian == nil && openBaoStore != nil {
		custodian = openBaoStore
	}

	g := &Gateway{
		policy:              store,
		drivers:             drivers,
		proxy:               proxy,
		sandboxes:           NewSandboxRegistry(SandboxRegistryConfig{ClusterSuffixes: cfg.ClusterSuffixes, AllowLoopbackURL: cfg.AllowLoopbackSandboxURL, Now: nowFn}),
		breaker:             NewCircuitBreaker(nowFn),
		scopedBreakers:      NewScopedBreakerRegistry(nowFn),
		openBao:             openBaoStore,
		custodian:           custodian,
		requireStatusAuth:   cfg.RequireStatusAuth || !cfg.AllowUnauthenticatedStatus,
		egressURL:           strings.TrimRight(strings.TrimSpace(cfg.EgressURL), "/"),
		egressToken:         secret.New(egressToken),
		egressHTTPClient:    cfg.EgressHTTPClient,
		credBaseDir:         strings.TrimSpace(cfg.CredentialBaseDir),
		introspector:        introspector,
		pricing:             pricing,
		estimator:           estimator,
		jobUsage:            map[string]*billing.SubjectUsage{},
		wsUsage:             map[string]*billing.SubjectUsage{},
		billingModes:        map[BillingMode]*BillingModeUsageSummary{},
		billingModeJobs:     map[BillingMode]map[string]struct{}{},
		tenantSessions:      map[string]*tenantSessionCounters{},
		controlDigest:       sha256.Sum256([]byte(controlToken)),
		workerDigest:        workerDigest,
		hasWorkerToken:      hasWorkerToken,
		identityHeader:      cmp.Or(strings.TrimSpace(cfg.IdentityHeader), DefaultIdentityHeader),
		workBaseDir:         workBase,
		providerRouteLookup: cfg.ProviderRouteLookupFunc,
		now:                 nowFn,
		log:                 log,
		baseCtx:             baseCtx,
		baseCancel:          baseCancel,
	}
	g.otlp = newOTLPExporterWithHook(ctx, cfg.OTLPEndpoint, cfg.DeployEnv, log, g.recordTenantSessionEvent)
	g.acpSubPool = NewACPSubPool(baseCtx, workBase, g.openBaoStore, nowFn, log)
	return g, nil
}

// ReadSecret reads and trims a secret file, failing closed on empty files.
func ReadSecret(path string) (string, error) {
	b, err := os.ReadFile(path) // #nosec G304,G703 -- trusted operator secret path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return s, nil
}

// ProxyURL returns the internal loopback HTTP CONNECT proxy URL.
func (g *Gateway) ProxyURL() string { return g.proxy.URL() }

// ReloadPolicy reloads acp-gateway.json atomically (invoked on SIGHUP).
// If validation fails, the previous valid policy stays active.
func (g *Gateway) ReloadPolicy() error {
	pol, err := g.policy.Reload()
	if err != nil {
		g.log.Error("acp-gateway: policy reload rejected, keeping active policy",
			slog.String("error", err.Error()),
		)
		return err
	}
	g.log.Info("acp-gateway: reloaded policy",
		slog.Int64("version", pol.Version),
		slog.String("default_policy", pol.DefaultPolicy),
		slog.Int("policy_count", len(pol.Policies)),
	)
	return nil
}

// openBaoStore returns the configured OpenBao per-user credential store (nil if
// OpenBao is not configured).
func (g *Gateway) openBaoStore() *OpenBaoCredentialStore {
	g.openBaoMu.RLock()
	defer g.openBaoMu.RUnlock()
	return g.openBao
}

// ACPSubPool returns the gateway's multiplexed per-(user, provider) acp-sub
// process pool (for stats and deterministic clock sweeps in tests).
func (g *Gateway) ACPSubPool() *ACPSubPool { return g.acpSubPool }

// bindShutdown registers cancel to run when the gateway closes, returning an
// idempotent unregister function. If the gateway is already closing, cancel is
// invoked immediately.
func (g *Gateway) bindShutdown(cancel context.CancelFunc) func() {
	g.shutdownMu.Lock()
	if g.shutdownClosed {
		g.shutdownMu.Unlock()
		cancel()
		return func() {}
	}
	if g.shutdownHooks == nil {
		g.shutdownHooks = make(map[uint64]context.CancelFunc)
	}
	g.nextHookID++
	id := g.nextHookID
	g.shutdownHooks[id] = cancel
	g.shutdownMu.Unlock()
	return func() {
		g.shutdownMu.Lock()
		delete(g.shutdownHooks, id)
		g.shutdownMu.Unlock()
	}
}

// Run sweeps expired sandbox leases and idle multiplexed acp-sub processes
// until ctx is cancelled, then closes the gateway cleanly.
func (g *Gateway) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(ctx), defaultRetireSyncTimeout)
			g.CloseContext(closeCtx)
			cancelClose()
			return
		case <-ticker.C:
			now := g.now()
			g.sandboxes.Sweep(now)
			if g.acpSubPool != nil {
				g.acpSubPool.SweepIdleContext(ctx, now)
			}
		}
	}
}

// Close tears down active sessions, pooled acp-sub processes, the loopback
// CONNECT proxy, in-memory sandbox registrations/tokens, and flushes OTLP
// telemetry.
func (g *Gateway) Close() {
	closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(g.baseCtx), defaultRetireSyncTimeout)
	defer cancelClose()
	g.CloseContext(closeCtx)
}

// CloseContext tears down active sessions, pooled acp-sub processes, the
// loopback CONNECT proxy, in-memory sandbox registrations/tokens, and flushes
// OTLP telemetry, bounding pool teardown against ctx.
func (g *Gateway) CloseContext(ctx context.Context) {
	g.closeOnce.Do(func() {
		g.shutdownMu.Lock()
		g.shutdownClosed = true
		hooks := g.shutdownHooks
		g.shutdownHooks = nil
		g.shutdownMu.Unlock()
		for _, fn := range hooks {
			fn()
		}
		g.baseCancel()
		g.sessionsWG.Wait()
		if g.acpSubPool != nil {
			poolCtx, cancelPool := context.WithTimeout(context.WithoutCancel(ctx), defaultRetireSyncTimeout)
			g.acpSubPool.CloseContext(poolCtx)
			cancelPool()
		}
		_ = g.proxy.Close()
		g.sandboxes.Close()
		g.otlp.close()
	})
}

// ServeHTTP dispatches all acp-gateway HTTP and upgrade routes.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case PathHealthz:
		g.serveHealthz(w, r)
	case PathACPStatus:
		g.serveStatus(w, r)
	case PathACPBreakerReset:
		g.serveBreakerReset(w, r)
	case PathACPSession:
		g.serveACPSessionWithTenantAccounting(w, r)
	case PathProviders, PathACPCatalog:
		g.serveProviders(w, r)
	case PathSandboxTunnel:
		g.serveSandboxTunnel(w, r)
	case PathSandboxRegister:
		g.serveSandboxRegister(w, r)
	default:
		if strings.HasPrefix(r.URL.Path, PathAuthProvidersPrefix) {
			g.serveAuthProvider(w, r)
			return
		}
		http.NotFound(w, r)
	}
}

func (g *Gateway) serveHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeJSONError(w, http.StatusMethodNotAllowed, "GET or HEAD only")
		return
	}
	st := g.breaker.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"breaker_state": st.State,
	})
}

// StatusResponse is the non-secret payload of GET /v1/acp/status.
type StatusResponse struct {
	TenantID           string                             `json:"tenant_id,omitempty"`
	Policy             PolicySummary                      `json:"policy"`
	Breaker            BreakerStatus                      `json:"breaker"`
	ScopedBreakers     map[string]BreakerStatus           `json:"scoped_breakers,omitempty"`
	Sandbox            SandboxStats                       `json:"sandboxes"`
	Proxy              ConnectProxyStats                  `json:"proxy"`
	Session            SessionStats                       `json:"sessions"`
	Pool               ACPSubPoolStats                    `json:"acp_sub_pool"`
	Usage              UsageSnapshot                      `json:"usage"`
	BillingModes       map[string]BillingModeUsageSummary `json:"billing_modes"`
	SubscriptionQuotas []SubscriptionQuotaStatus          `json:"subscription_quotas"`
}

func tenantUsageKey(tenantID, id string) string {
	t := strings.TrimSpace(tenantID)
	if t == "" {
		return id
	}
	return t + "\x00" + id
}

func usageSnapshotKey(tenantFilter string, u *billing.SubjectUsage) string {
	if strings.TrimSpace(tenantFilter) != "" || strings.TrimSpace(u.TenantID) == "" {
		return u.ID
	}
	return u.TenantID + "/" + u.ID
}

// openBaoTenant returns the trimmed verified tenant prefix for OpenBao KV v2 paths.
func (g *Gateway) openBaoTenant(tenantID string) string {
	return strings.TrimSpace(tenantID)
}

// SessionStats summarizes ACP gateway session counts.
type SessionStats struct {
	Active    int64 `json:"active"`
	Total     int64 `json:"total"`
	Fallbacks int64 `json:"fallbacks"`
}

// UsageSnapshot returns a consistent, race-free copy of cumulative token usage,
// nullable API USD cost, per-billing_mode summaries, and calibrated
// per-(provider, account, model) subscription quotas.
func (g *Gateway) UsageSnapshot() UsageSnapshot {
	return g.UsageSnapshotForTenant("")
}

// UsageSnapshotForTenant returns a consistent, race-free copy of cumulative
// token usage and subscription quotas scoped strictly to tenantID (or all
// tenants when tenantID is empty).
func (g *Gateway) UsageSnapshotForTenant(tenantID string) UsageSnapshot {
	tenantFilter := strings.TrimSpace(tenantID)
	g.usageMu.Lock()
	defer g.usageMu.Unlock()

	var quotas []SubscriptionQuotaStatus
	if tenantFilter != "" {
		quotas = g.estimator.SnapshotForTenant(tenantFilter)
	} else {
		quotas = g.estimator.Snapshot()
	}
	var windows []billing.SubscriptionWindowUsage
	if len(quotas) > 0 {
		windows = make([]billing.SubscriptionWindowUsage, 0, len(quotas))
		for _, q := range quotas {
			windows = append(windows, q.WindowUsage())
		}
	}
	out := UsageSnapshot{
		PricingVersion:      g.pricing.Version,
		Jobs:                make(map[string]billing.SubjectUsage),
		Workstreams:         make(map[string]billing.SubjectUsage),
		BillingModes:        make(map[string]BillingModeUsageSummary),
		SubscriptionWindows: windows,
		SubscriptionQuotas:  quotas,
	}
	for _, u := range g.jobUsage {
		if tenantFilter != "" && u.TenantID != tenantFilter {
			continue
		}
		cp := *u
		if u.CostUSD != nil {
			v := *u.CostUSD
			cp.CostUSD = &v
		}
		out.Jobs[usageSnapshotKey(tenantFilter, u)] = cp
	}
	for _, u := range g.wsUsage {
		if tenantFilter != "" && u.TenantID != tenantFilter {
			continue
		}
		cp := *u
		if u.CostUSD != nil {
			v := *u.CostUSD
			cp.CostUSD = &v
		}
		out.Workstreams[usageSnapshotKey(tenantFilter, u)] = cp
	}
	if tenantFilter == "" {
		for mode, bm := range g.billingModes {
			cp := bm.Clone()
			if jobs := g.billingModeJobs[mode]; len(jobs) > 0 {
				cp.JobCount = len(jobs)
			}
			out.BillingModes[string(mode)] = cp
		}
	} else {
		for _, j := range out.Jobs {
			mode := j.BillingMode.Normalize()
			if j.BillingMode == "" {
				mode = BillingModeAPI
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
			if mode == BillingModeAPI && j.CostUSD != nil {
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

func resolveEffectiveBilling(resolved ResolvedPolicy) BillingMode {
	billing := resolved.BillingMode
	if billing == "" {
		if isACPSubDriver(resolved.Agent.Driver) {
			billing = BillingModeSubscription
		} else {
			billing = BillingModeAPI
		}
	}
	return billing.Normalize()
}

func (g *Gateway) recordUsage(workstreamID, jobID string, resolved ResolvedPolicy, model string, usage billing.UsageTokens) (*float64, *SubscriptionQuotaStatus) {
	return g.recordUsageForTenant("", workstreamID, jobID, resolved, model, usage)
}

func (g *Gateway) recordUsageForTenant(tenantID, workstreamID, jobID string, resolved ResolvedPolicy, model string, usage billing.UsageTokens) (*float64, *SubscriptionQuotaStatus) {
	now := g.now().UTC()
	tenantID = strings.TrimSpace(tenantID)
	ws := strings.TrimSpace(workstreamID)
	if ws == "" {
		ws = jobID
	}
	billingMode := resolveEffectiveBilling(resolved)
	if model == "" {
		model = resolved.Model
	}
	usage.Model = model

	costUSD := g.pricing.CostUSDForBilling(billingMode, model, usage)

	g.usageMu.Lock()
	apply := func(m map[string]*billing.SubjectUsage, scope, id string) {
		if id == "" {
			return
		}
		key := tenantUsageKey(tenantID, id)
		u, ok := m[key]
		if !ok {
			u = &billing.SubjectUsage{ID: id, TenantID: tenantID, Scope: scope, WorkstreamID: ws}
			m[key] = u
		} else if u.WorkstreamID == "" && ws != "" {
			u.WorkstreamID = ws
		}
		u.BillingMode = billingMode
		u.InputTokens += usage.InputTokens
		u.OutputTokens += usage.OutputTokens
		u.CacheReadTokens += usage.CacheReadTokens
		u.CacheWriteTokens += usage.CacheWriteTokens
		u.TotalTokens += usage.Total()
		u.Requests++
		if billingMode == BillingModeAPI && costUSD != nil {
			next := u.CostUSDValue() + *costUSD
			u.CostUSD = &next
		}
		u.UpdatedAt = now
	}
	apply(g.jobUsage, "job", jobID)
	apply(g.wsUsage, "workstream", ws)

	bm, ok := g.billingModes[billingMode]
	if !ok {
		bm = &BillingModeUsageSummary{BillingMode: billingMode}
		g.billingModes[billingMode] = bm
	}
	bm.InputTokens += usage.InputTokens
	bm.OutputTokens += usage.OutputTokens
	bm.CacheReadTokens += usage.CacheReadTokens
	bm.CacheWriteTokens += usage.CacheWriteTokens
	bm.TotalTokens += usage.Total()
	bm.Requests++
	if billingMode == BillingModeAPI && costUSD != nil {
		var cur float64
		if bm.CostUSD != nil {
			cur = *bm.CostUSD
		}
		next := cur + *costUSD
		bm.CostUSD = &next
	}
	if jobID != "" {
		if g.billingModeJobs[billingMode] == nil {
			g.billingModeJobs[billingMode] = map[string]struct{}{}
		}
		g.billingModeJobs[billingMode][tenantUsageKey(tenantID, jobID)] = struct{}{}
		bm.JobCount = len(g.billingModeJobs[billingMode])
	}
	g.usageMu.Unlock()

	var quotaSnap *SubscriptionQuotaStatus
	if billingMode == BillingModeSubscription {
		provider := cmp.Or(resolved.AgentName, resolved.Agent.Driver, DriverNameAgy)
		snap := g.estimator.RecordUsageForTenant(tenantID, provider, resolved.Account, model, resolved.SubscriptionWindow, resolved.EstimatedWindowTokens, usage)
		quotaSnap = &snap
	}
	return costUSD, quotaSnap
}

func (g *Gateway) recordQuotaTrip(resolved ResolvedPolicy, model string, observedCooldown time.Duration) *SubscriptionQuotaStatus {
	return g.recordQuotaTripForTenant("", resolved, model, observedCooldown)
}

func (g *Gateway) recordQuotaTripForTenant(tenantID string, resolved ResolvedPolicy, model string, observedCooldown time.Duration) *SubscriptionQuotaStatus {
	if resolveEffectiveBilling(resolved) != BillingModeSubscription {
		return nil
	}
	if model == "" {
		model = resolved.Model
	}
	provider := cmp.Or(resolved.AgentName, resolved.Agent.Driver, DriverNameAgy)
	snap := g.estimator.RecordQuotaTripForTenant(strings.TrimSpace(tenantID), provider, resolved.Account, model, resolved.SubscriptionWindow, resolved.EstimatedWindowTokens, observedCooldown)
	return &snap
}

type sessionAccountingResponseWriter struct {
	http.ResponseWriter
	onHijack func()
	once     sync.Once
}

func (w *sessionAccountingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *sessionAccountingResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	if w.onHijack != nil {
		w.once.Do(w.onHijack)
	}
	return conn, rw, nil
}

func (g *Gateway) resolveHijackedSessionTenant(r *http.Request) string {
	pc := parsePrincipalContextFromRequest(r)
	t := strings.TrimSpace(pc.TenantID)
	if t == "" {
		if key, err := parseSandboxKeyFromRequest(r); err == nil {
			g.sandboxes.mu.RLock()
			for _, e := range g.sandboxes.entries {
				if e.claimed &&
					e.key.DispatchID == key.DispatchID &&
					e.key.JobID == key.JobID &&
					e.key.Attempt == key.Attempt {
					t = strings.TrimSpace(cmp.Or(e.key.TenantID, e.tenantID))
					break
				}
			}
			g.sandboxes.mu.RUnlock()
		}
	}
	resolved, _ := resolveTenantID(t)
	return strings.TrimSpace(resolved)
}

func (g *Gateway) serveACPSessionWithTenantAccounting(w http.ResponseWriter, r *http.Request) {
	var trackedTenant string
	wrapped := &sessionAccountingResponseWriter{
		ResponseWriter: w,
		onHijack: func() {
			t := g.resolveHijackedSessionTenant(r)
			if t == "" {
				return
			}
			g.tenantSessionsMu.Lock()
			c, ok := g.tenantSessions[t]
			if !ok {
				c = &tenantSessionCounters{}
				g.tenantSessions[t] = c
			}
			c.active++
			c.total++
			g.tenantSessionsMu.Unlock()
			trackedTenant = t
		},
	}
	defer func() {
		if trackedTenant == "" {
			return
		}
		g.tenantSessionsMu.Lock()
		if c := g.tenantSessions[trackedTenant]; c != nil && c.active > 0 {
			c.active--
		}
		g.tenantSessionsMu.Unlock()
	}()
	g.serveACPSession(wrapped, r)
}

func (g *Gateway) recordTenantSessionEvent(ev OTLPEvent) {
	if ev.FallbackCount == 0 {
		return
	}
	t := strings.TrimSpace(ev.TenantID)
	if t == "" {
		return
	}
	g.tenantSessionsMu.Lock()
	c, ok := g.tenantSessions[t]
	if !ok {
		c = &tenantSessionCounters{}
		g.tenantSessions[t] = c
	}
	c.fallbacks += ev.FallbackCount
	g.tenantSessionsMu.Unlock()
}

func (g *Gateway) sandboxStatsForTenant(tenantID string) SandboxStats {
	t := strings.TrimSpace(tenantID)
	if t == "" {
		return g.sandboxes.Stats()
	}
	g.sandboxes.mu.RLock()
	defer g.sandboxes.mu.RUnlock()
	var s SandboxStats
	for _, e := range g.sandboxes.entries {
		if e.key.TenantID != t && e.tenantID != t {
			continue
		}
		s.Registered++
		switch e.mode {
		case SandboxModeTunnel:
			s.TunnelCount++
		case SandboxModeHTTP:
			s.HTTPCount++
		}
		if e.claimed {
			s.Claimed++
		}
	}
	return s
}

func (g *Gateway) sessionStatsForTenant(tenantID string) SessionStats {
	t := strings.TrimSpace(tenantID)
	if t == "" {
		return SessionStats{
			Active:    g.activeSessions.Load(),
			Total:     g.totalSessions.Load(),
			Fallbacks: g.fallbackSessions.Load(),
		}
	}
	g.tenantSessionsMu.Lock()
	var stats SessionStats
	if c := g.tenantSessions[t]; c != nil {
		stats = SessionStats{
			Active:    c.active,
			Total:     c.total,
			Fallbacks: c.fallbacks,
		}
	}
	g.tenantSessionsMu.Unlock()
	return stats
}

func (g *Gateway) serveStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	if g.requireStatusAuth || strings.TrimSpace(r.Header.Get("Authorization")) != "" {
		if !matchesTokenDigest(r, g.controlDigest) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
	}
	tenantID := cmp.Or(
		TenantIDFromContext(r.Context()),
		requestTenantHeader(r),
		strings.TrimSpace(r.URL.Query().Get("tenant_id")),
	)
	if tenantID == "" {
		writeJSONError(w, http.StatusBadRequest, "tenant_id is required for status")
		return
	}
	pol := g.policy.Current()
	usage := g.UsageSnapshotForTenant(tenantID)
	scopedBreakers := g.scopedBreakers.StatusForTenant(tenantID)
	breaker := BreakerStatus{TenantID: tenantID, State: BreakerStateClosed}
	if len(scopedBreakers) > 0 {
		keys := make([]string, 0, len(scopedBreakers))
		for k := range scopedBreakers {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			if st := scopedBreakers[k]; st.State == BreakerStateOpen {
				breaker = st
				break
			}
		}
	}
	sandboxStats := g.sandboxStatsForTenant(tenantID)
	// Proxy CONNECT metrics are process-global; never expose cross-tenant totals on tenant-scoped status.
	proxyStats := ConnectProxyStats{}
	sessionStats := g.sessionStatsForTenant(tenantID)
	poolStats := g.acpSubPool.StatsForTenant(tenantID)
	writeJSON(w, http.StatusOK, StatusResponse{
		TenantID:           tenantID,
		Policy:             pol.Summary(),
		Breaker:            breaker,
		ScopedBreakers:     scopedBreakers,
		Sandbox:            sandboxStats,
		Proxy:              proxyStats,
		Session:            sessionStats,
		Pool:               poolStats,
		Usage:              usage,
		BillingModes:       usage.BillingModes,
		SubscriptionQuotas: usage.SubscriptionQuotas,
	})
}

func (g *Gateway) serveBreakerReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	if !matchesTokenDigest(r, g.controlDigest) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	tenantID := cmp.Or(
		TenantIDFromContext(r.Context()),
		requestTenantHeader(r),
		strings.TrimSpace(r.URL.Query().Get("tenant_id")),
	)
	if tenantID == "" {
		writeJSONError(w, http.StatusBadRequest, "tenant_id is required to reset circuit breakers")
		return
	}
	resetCount := g.scopedBreakers.ResetTenant(tenantID)
	g.log.Info("acp-gateway: tenant circuit breakers reset by operator",
		slog.String("tenant_id", tenantID),
		slog.Int("reset_count", resetCount),
	)
	writeJSON(w, http.StatusOK, BreakerStatus{TenantID: tenantID, State: BreakerStateClosed})
}

func (g *Gateway) serveSandboxTunnel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), TunnelProtocol) {
		w.Header().Set("Upgrade", TunnelProtocol)
		http.Error(w, "sandbox tunnel requires Upgrade: "+TunnelProtocol, http.StatusUpgradeRequired)
		return
	}
	worker := strings.TrimSpace(r.Header.Get(g.identityHeader))
	if worker == "" {
		writeJSONError(w, http.StatusUnauthorized, "missing Pomerium worker identity header")
		return
	}
	// Never accept sandbox_token in URL query parameters to avoid URL log leaks.
	if r.URL.Query().Has("sandbox_token") {
		writeJSONError(w, http.StatusBadRequest, "sandbox_token must be passed via "+HeaderSandboxToken+" header, not query string")
		return
	}
	sandboxTok := strings.TrimSpace(r.Header.Get(HeaderSandboxToken))
	if sandboxTok == "" {
		writeJSONError(w, http.StatusBadRequest, "missing "+HeaderSandboxToken+" header")
		return
	}
	key, err := parseSandboxKeyFromRequest(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	jobTok := bearerToken(r.Header.Get("Authorization"))
	if jobTok == "" {
		w.Header().Set("WWW-Authenticate", `Bearer realm="ao-job"`)
		writeJSONError(w, http.StatusUnauthorized, "missing job bearer token")
		return
	}
	var tenantID string
	if !g.matchesWorkerOrControl(r) {
		grant, err := g.introspector.Introspect(r.Context(), jobTok)
		if err != nil {
			if errors.Is(err, ErrMissingTenantID) {
				g.log.Warn("acp-gateway tunnel: job token missing required tenant_id",
					slog.String("worker", worker),
					slog.String("job_id", key.JobID),
				)
				writeJSONError(w, http.StatusForbidden, "job token lacks required tenant_id")
				return
			}
			g.log.Warn("acp-gateway tunnel: control-plane token introspection unavailable",
				slog.String("worker", worker),
				slog.String("job_id", key.JobID),
				slog.String("error", err.Error()),
			)
			w.Header().Set("Retry-After", "1")
			writeJSONError(w, http.StatusServiceUnavailable, "control-plane token introspection unavailable")
			return
		}
		if grant == nil {
			writeJSONError(w, http.StatusUnauthorized, "invalid or expired job token")
			return
		}
		if grant.Job != key.JobID || grant.Attempt != key.Attempt || !g.introspector.FlowAllowed(grant.Flow) {
			g.log.Warn("acp-gateway tunnel: job token scope mismatch",
				slog.String("worker", worker),
				slog.String("job_id", key.JobID),
				slog.Uint64("attempt", key.Attempt),
				slog.String("grant_job", grant.Job),
				slog.Uint64("grant_attempt", grant.Attempt),
				slog.String("grant_flow", grant.Flow),
			)
			writeJSONError(w, http.StatusForbidden, "job token does not match requested job, attempt, or flow")
			return
		}
		tenantID = grant.TenantID
	} else {
		candidateTenant := cmp.Or(TenantIDFromContext(r.Context()), requestTenantHeader(r))
		var ok bool
		tenantID, ok = resolveTenantID(candidateTenant)
		if !ok {
			writeJSONError(w, http.StatusForbidden, "sandbox tunnel lacks required tenant_id")
			return
		}
	}

	if g.baseCtx.Err() != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "gateway shutting down")
		return
	}

	// Bind key.TenantID BEFORE reserving so the mux onClose callback passes the
	// exact tenant-scoped map key to DeleteIfMux, preventing tunnel and token leaks.
	key = key.normalized(tenantID)
	pending, err := g.sandboxes.ReserveTunnelForTenant(key, worker, sandboxTok, tenantID, DefaultSandboxTTL)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrSandboxConflict) {
			status = http.StatusConflict
		}
		writeJSONError(w, status, err.Error())
		return
	}

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		pending.Abort()
		writeJSONError(w, http.StatusInternalServerError, "connection hijack failed")
		return
	}
	if err := writeTunnelSwitchingProtocols(conn, rw); err != nil {
		_ = conn.Close()
		pending.Abort()
		g.log.Warn("acp-gateway tunnel: upgrade response failed",
			slog.String("worker", worker),
			slog.String("job_id", key.JobID),
			slog.Uint64("attempt", key.Attempt),
			slog.String("error", err.Error()),
		)
		return
	}

	var mux *TunnelMux
	mux = newTunnelMux(conn, rw.Reader, false, func() {
		g.sandboxes.DeleteIfMux(key, mux)
	})
	if err := pending.Activate(mux); err != nil {
		_ = conn.Close()
		g.log.Warn("acp-gateway tunnel: registration rejected",
			slog.String("worker", worker),
			slog.String("job_id", key.JobID),
			slog.Uint64("attempt", key.Attempt),
			slog.String("error", err.Error()),
		)
		return
	}
	g.log.Info("acp-gateway tunnel: sandbox registered",
		slog.String("worker", worker),
		slog.String("job_id", key.JobID),
		slog.Uint64("attempt", key.Attempt),
	)
	// Keep the HTTP handler goroutine alive until the tunnel terminates or the
	// gateway shuts down so http.Server tracks the hijacked lifecycle cleanly.
	select {
	case <-mux.Done():
	case <-g.baseCtx.Done():
		_ = mux.Close()
	}
}

type registerSandboxRequest struct {
	TenantID     string `json:"tenant_id,omitempty"`
	DispatchID   string `json:"dispatch_id"`
	JobID        string `json:"job_id"`
	Attempt      uint64 `json:"attempt"`
	EndpointURL  string `json:"endpoint_url"`
	SandboxToken string `json:"sandbox_token"`
	TTLSeconds   int64  `json:"ttl_seconds"`
}

type deleteSandboxRequest struct {
	TenantID   string `json:"tenant_id,omitempty"`
	DispatchID string `json:"dispatch_id"`
	JobID      string `json:"job_id"`
	Attempt    uint64 `json:"attempt"`
}

func (g *Gateway) serveSandboxRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		w.Header().Set("Allow", "POST, DELETE")
		writeJSONError(w, http.StatusMethodNotAllowed, "POST or DELETE only")
		return
	}
	grant, ok := g.authenticateSandboxRegister(w, r)
	if !ok {
		return
	}

	switch r.Method {
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		var req registerSandboxRequest
		if err := dec.Decode(&req); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid register body: "+err.Error())
			return
		}
		if _, err := dec.Token(); !errors.Is(err, io.EOF) {
			writeJSONError(w, http.StatusBadRequest, "trailing data in register body")
			return
		}
		key := SandboxKey{
			DispatchID: strings.TrimSpace(req.DispatchID),
			JobID:      strings.TrimSpace(req.JobID),
			Attempt:    req.Attempt,
		}
		if err := key.Validate(); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := validateSandboxKeyConsistency(r, key); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		var ttl time.Duration
		if req.TTLSeconds < 0 {
			writeJSONError(w, http.StatusBadRequest, "ttl_seconds must be non-negative")
			return
		}
		if req.TTLSeconds > 0 {
			ttl = time.Duration(req.TTLSeconds) * time.Second
		}
		if !g.authorizeSandboxRegisterScope(w, r, grant, key) {
			return
		}
		var tenantID string
		if grant != nil {
			tenantID = grant.TenantID
			if reqTenant := strings.TrimSpace(req.TenantID); reqTenant != "" && reqTenant != tenantID {
				writeJSONError(w, http.StatusForbidden, "requested tenant_id does not match authenticated token tenant")
				return
			}
		} else {
			candidateTenant := cmp.Or(
				TenantIDFromContext(r.Context()),
				requestTenantHeader(r),
				strings.TrimSpace(req.TenantID),
			)
			var ok bool
			tenantID, ok = resolveTenantID(candidateTenant)
			if !ok {
				writeJSONError(w, http.StatusForbidden, "sandbox registration lacks required tenant_id")
				return
			}
		}
		if err := g.sandboxes.RegisterHTTPForTenant(key, req.EndpointURL, req.SandboxToken, tenantID, ttl); err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, ErrSandboxConflict) {
				status = http.StatusConflict
			}
			writeJSONError(w, status, err.Error())
			return
		}
		g.log.Info("acp-gateway sandbox: cluster-internal http endpoint registered",
			slog.String("tenant_id", tenantID),
			slog.String("job_id", key.JobID),
			slog.Uint64("attempt", key.Attempt),
		)
		writeJSON(w, http.StatusCreated, map[string]any{
			"status":      "registered",
			"tenant_id":   tenantID,
			"dispatch_id": key.DispatchID,
			"job_id":      key.JobID,
			"attempt":     key.Attempt,
		})

	case http.MethodDelete:
		key, err := parseDeleteSandboxKey(w, r)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		if !g.authorizeSandboxRegisterScope(w, r, grant, key) {
			return
		}
		var deleteTenant string
		if grant != nil {
			deleteTenant = grant.TenantID
			if key.TenantID != "" && key.TenantID != deleteTenant {
				writeJSONError(w, http.StatusForbidden, "requested tenant_id does not match authenticated token tenant")
				return
			}
		} else {
			candidateTenant := cmp.Or(TenantIDFromContext(r.Context()), requestTenantHeader(r), key.TenantID)
			var ok bool
			deleteTenant, ok = resolveTenantID(candidateTenant)
			if !ok {
				writeJSONError(w, http.StatusForbidden, "sandbox deletion lacks required tenant_id")
				return
			}
		}
		deleted, forbidden := g.sandboxes.DeleteForTenant(key, deleteTenant)
		if forbidden {
			writeJSONError(w, http.StatusForbidden, "sandbox registration belongs to a different tenant")
			return
		}
		if !deleted {
			writeJSONError(w, http.StatusNotFound, "sandbox registration not found")
			return
		}
		g.log.Info("acp-gateway sandbox: registration deleted",
			slog.String("job_id", key.JobID),
			slog.Uint64("attempt", key.Attempt),
		)
		writeJSON(w, http.StatusOK, map[string]any{
			"deleted":     true,
			"dispatch_id": key.DispatchID,
			"job_id":      key.JobID,
			"attempt":     key.Attempt,
		})
	}
}

func (g *Gateway) matchesWorkerOrControl(r *http.Request) bool {
	if matchesTokenDigest(r, g.controlDigest) {
		return true
	}
	return g.hasWorkerToken && matchesTokenDigest(r, g.workerDigest)
}

func (g *Gateway) authenticateSandboxRegister(w http.ResponseWriter, r *http.Request) (*TokenGrant, bool) {
	tok := bearerToken(r.Header.Get("Authorization"))
	if tok == "" {
		w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return nil, false
	}
	if g.matchesWorkerOrControl(r) {
		return nil, true
	}
	grant, err := g.introspector.Introspect(r.Context(), tok)
	if err != nil {
		if errors.Is(err, ErrMissingTenantID) {
			g.log.Warn("acp-gateway sandbox: token missing required tenant_id",
				slog.String("method", r.Method),
			)
			writeJSONError(w, http.StatusForbidden, "job token lacks required tenant_id")
			return nil, false
		}
		g.log.Warn("acp-gateway sandbox: control-plane token introspection unavailable",
			slog.String("method", r.Method),
			slog.String("error", err.Error()),
		)
		w.Header().Set("Retry-After", "1")
		writeJSONError(w, http.StatusServiceUnavailable, "control-plane token introspection unavailable")
		return nil, false
	}
	if grant == nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
		writeJSONError(w, http.StatusUnauthorized, "invalid or expired token")
		return nil, false
	}
	return grant, true
}

func (g *Gateway) authorizeSandboxRegisterScope(w http.ResponseWriter, r *http.Request, grant *TokenGrant, key SandboxKey) bool {
	if grant == nil {
		return true
	}
	if grant.Job != key.JobID || grant.Attempt != key.Attempt || !g.introspector.FlowAllowed(grant.Flow) {
		g.log.Warn("acp-gateway sandbox: register token scope mismatch",
			slog.String("method", r.Method),
			slog.String("job_id", key.JobID),
			slog.Uint64("attempt", key.Attempt),
			slog.String("grant_job", grant.Job),
			slog.Uint64("grant_attempt", grant.Attempt),
			slog.String("grant_flow", grant.Flow),
		)
		writeJSONError(w, http.StatusForbidden, "job token does not match requested job, attempt, or flow")
		return false
	}
	return true
}

func parseDeleteSandboxKey(w http.ResponseWriter, r *http.Request) (SandboxKey, error) {
	if hasSandboxKeyInRequest(r) {
		return parseSandboxKeyFromRequest(r)
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req deleteSandboxRequest
	if err := dec.Decode(&req); err != nil {
		return SandboxKey{}, fmt.Errorf("invalid delete body: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return SandboxKey{}, errors.New("trailing data in delete body")
	}
	key := SandboxKey{
		TenantID:   strings.TrimSpace(req.TenantID),
		DispatchID: strings.TrimSpace(req.DispatchID),
		JobID:      strings.TrimSpace(req.JobID),
		Attempt:    req.Attempt,
	}
	if err := key.Validate(); err != nil {
		return SandboxKey{}, err
	}
	if err := validateSandboxKeyConsistency(r, key); err != nil {
		return SandboxKey{}, err
	}
	return key, nil
}

func hasSandboxKeyInRequest(r *http.Request) bool {
	q := r.URL.Query()
	for _, k := range []string{"dispatch_id", "job_id", "attempt"} {
		if strings.TrimSpace(q.Get(k)) != "" {
			return true
		}
	}
	for _, h := range []string{HeaderDispatchID, HeaderJobID, HeaderAttempt} {
		if strings.TrimSpace(r.Header.Get(h)) != "" {
			return true
		}
	}
	return false
}

func parseSandboxKeyFromRequest(r *http.Request) (SandboxKey, error) {
	q := r.URL.Query()
	dispatchID := cmp.Or(
		strings.TrimSpace(q.Get("dispatch_id")),
		strings.TrimSpace(r.Header.Get(HeaderDispatchID)),
	)
	jobID := cmp.Or(strings.TrimSpace(q.Get("job_id")), strings.TrimSpace(r.Header.Get(HeaderJobID)))
	attemptStr := cmp.Or(strings.TrimSpace(q.Get("attempt")), strings.TrimSpace(r.Header.Get(HeaderAttempt)))
	if attemptStr == "" {
		return SandboxKey{}, errors.New("attempt is required")
	}
	attempt, err := strconv.ParseUint(attemptStr, 10, 64)
	if err != nil || attempt == 0 {
		return SandboxKey{}, fmt.Errorf("invalid attempt %q", attemptStr)
	}
	key := SandboxKey{
		DispatchID: dispatchID,
		JobID:      jobID,
		Attempt:    attempt,
	}
	if err := key.Validate(); err != nil {
		return SandboxKey{}, err
	}
	if err := validateSandboxKeyConsistency(r, key); err != nil {
		return SandboxKey{}, err
	}
	return key, nil
}

func validateSandboxKeyConsistency(r *http.Request, key SandboxKey) error {
	q := r.URL.Query()
	for _, chk := range []struct {
		name string
		got  string
		want string
	}{
		{"query dispatch_id", q.Get("dispatch_id"), key.DispatchID},
		{HeaderDispatchID, r.Header.Get(HeaderDispatchID), key.DispatchID},
		{"query job_id", q.Get("job_id"), key.JobID},
		{HeaderJobID, r.Header.Get(HeaderJobID), key.JobID},
	} {
		if v := strings.TrimSpace(chk.got); v != "" && v != chk.want {
			return fmt.Errorf("conflicting %s %q", chk.name, v)
		}
	}
	for _, chk := range []struct {
		name string
		got  string
	}{
		{"query attempt", q.Get("attempt")},
		{HeaderAttempt, r.Header.Get(HeaderAttempt)},
	} {
		v := strings.TrimSpace(chk.got)
		if v == "" {
			continue
		}
		a, err := strconv.ParseUint(v, 10, 64)
		if err != nil || a == 0 || a != key.Attempt {
			return fmt.Errorf("conflicting %s %q", chk.name, v)
		}
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

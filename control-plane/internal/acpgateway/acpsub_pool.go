package acpgateway

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
)

// MultiPermissionRouter routes incoming session/request_permission RPCs on a
// multiplexed acp-sub subprocess strictly to the owning session's
// [PermissionScope], denying unknown sessions fail-closed.
type MultiPermissionRouter struct {
	mu     sync.RWMutex
	scopes map[string]*PermissionScope
}

// NewMultiPermissionRouter creates an empty per-session permission router.
func NewMultiPermissionRouter() *MultiPermissionRouter {
	return &MultiPermissionRouter{
		scopes: make(map[string]*PermissionScope),
	}
}

// Register binds sessionID to scope.
func (r *MultiPermissionRouter) Register(sessionID string, scope *PermissionScope) {
	if r == nil || sessionID == "" || scope == nil {
		return
	}
	r.mu.Lock()
	r.scopes[sessionID] = scope
	r.mu.Unlock()
}

// Unregister removes sessionID so stale permissions cannot be reused.
func (r *MultiPermissionRouter) Unregister(sessionID string) {
	if r == nil || sessionID == "" {
		return
	}
	r.mu.Lock()
	delete(r.scopes, sessionID)
	r.mu.Unlock()
}

// Evaluate enforces strict fail-closed per-session permission evaluation.
func (r *MultiPermissionRouter) Evaluate(req acpclient.PermissionRequest) acpclient.PermissionDecision {
	if r == nil || req.SessionID == "" {
		return acpclient.PermissionDeny
	}
	r.mu.RLock()
	scope := r.scopes[req.SessionID]
	r.mu.RUnlock()
	if scope == nil {
		return acpclient.PermissionDeny
	}
	return scope.Evaluate(req)
}

// acpSubPoolKey strictly partitions multiplexed acp-sub subprocesses by
// (tenant, credential owner UID, logical provider, agent name). Distinct
// tenants or users NEVER share a pool entry, subprocess, or hydrated emptyDir.
type acpSubPoolKey struct {
	TenantID  string
	UID       string
	Provider  string
	AgentName string
}

// ACPSubPoolStats reports non-secret pool lifecycle counters for status and
// tests.
type ACPSubPoolStats struct {
	ActiveProcesses  int   `json:"active_processes"`
	DrainingCount    int   `json:"draining_processes"`
	TotalSpawned     int64 `json:"total_spawned"`
	IdleReaped       int64 `json:"idle_reaped"`
	RecycledUptime   int64 `json:"recycled_uptime"`
	RecycledSessions int64 `json:"recycled_sessions"`
	WriteBacks       int64 `json:"credential_writebacks"`
}

type pooledACPSub struct {
	pool        *ACPSubPool
	key         acpSubPoolKey
	agent       ACPAgentSession
	initRes     acpclient.InitializeResult
	permRouter  *MultiPermissionRouter
	cred        *HydratedCredential
	workDir     string
	createdAt   time.Time
	idleTimeout time.Duration
	maxUptime   time.Duration
	maxSessions int

	mu             sync.Mutex
	activeSessions int
	totalSessions  int
	lastIdleAt     time.Time
	draining       bool
	closed         bool
	idleTimer      *time.Timer
	closeOnce      sync.Once
}

// ACPSubLease is a reference-counted lease on one multiplexed (user, provider)
// acp-sub subprocess.
type ACPSubLease struct {
	proc        *pooledACPSub
	releaseOnce sync.Once
}

// Agent returns the underlying multiplexed ACPAgentSession.
func (l *ACPSubLease) Agent() ACPAgentSession { return l.proc.agent }

// InitResult returns the cached ACP initialize handshake result.
func (l *ACPSubLease) InitResult() acpclient.InitializeResult { return l.proc.initRes }

// Credential returns the OpenBao-hydrated credential handle (nil if static).
func (l *ACPSubLease) Credential() *HydratedCredential { return l.proc.cred }

// RegisterPermissionScope binds a newly opened ACP sessionID to its isolated
// PermissionScope inside the shared subprocess's permission router.
func (l *ACPSubLease) RegisterPermissionScope(sessionID string, scope *PermissionScope) {
	l.proc.permRouter.Register(sessionID, scope)
}

// UnregisterPermissionScope removes sessionID from the permission router.
func (l *ACPSubLease) UnregisterPermissionScope(sessionID string) {
	l.proc.permRouter.Unregister(sessionID)
}

// SyncCredentials triggers a versioned OpenBao refresh write-back if any
// hydrated credential file in emptyDir changed.
func (l *ACPSubLease) SyncCredentials(ctx context.Context) error {
	return l.proc.syncCredentials(ctx)
}

// Release releases this session's reference to the pooled subprocess,
// triggering credential write-back and either idle-reaping or recycling when
// activeSessions drops to zero.
func (l *ACPSubLease) Release(ctx context.Context, fatal bool) {
	if l == nil || l.proc == nil {
		return
	}
	l.releaseOnce.Do(func() {
		l.proc.pool.release(ctx, l.proc, fatal)
	})
}

const defaultRetireSyncTimeout = 5 * time.Second

type keyLockEntry struct {
	mu   sync.Mutex
	refs int
}

type acpSubPoolCounters struct {
	totalSpawned     atomic.Int64
	idleReaped       atomic.Int64
	recycledUptime   atomic.Int64
	recycledSessions atomic.Int64
	writeBacks       atomic.Int64
}

// ACPSubPool manages at most 1 active multiplexed acp-sub process per
// (user, provider), with idle reaping, bounded uptime/session recycling, and
// OpenBao-backed pod-local emptyDir credential hydration/write-back.
type ACPSubPool struct {
	baseCtx            context.Context
	shutdownCtx        context.Context
	shutdownCancel     context.CancelFunc
	startAgent         func(ACPAgentDriver, DriverStartOptions) (ACPAgentSession, error)
	retireWithShutdown func(*pooledACPSub, string)
	workBaseDir        string
	now                func() time.Time
	openBao            func() *OpenBaoCredentialStore
	log                *slog.Logger

	mu          sync.Mutex
	keyLocks    map[acpSubPoolKey]*keyLockEntry
	active      map[acpSubPoolKey]*pooledACPSub
	draining    map[*pooledACPSub]struct{}
	tenantStats map[string]*acpSubPoolCounters
	closed      bool

	totalSpawned     atomic.Int64
	idleReaped       atomic.Int64
	recycledUptime   atomic.Int64
	recycledSessions atomic.Int64
	writeBacks       atomic.Int64
}

// NewACPSubPool constructs a multiplexed acp-sub process pool.
func NewACPSubPool(baseCtx context.Context, workBaseDir string, openBaoFn func() *OpenBaoCredentialStore, now func() time.Time, log *slog.Logger) *ACPSubPool {
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if workBaseDir == "" {
		workBaseDir = os.TempDir()
	}
	shutdownCtx, shutdownCancel := context.WithCancel(baseCtx)
	p := &ACPSubPool{
		baseCtx:        baseCtx,
		shutdownCtx:    shutdownCtx,
		shutdownCancel: shutdownCancel,
		startAgent: func(drv ACPAgentDriver, opts DriverStartOptions) (ACPAgentSession, error) {
			return drv.Start(baseCtx, opts)
		},
		workBaseDir: workBaseDir,
		now:         now,
		openBao:     openBaoFn,
		log:         log,
		keyLocks:    make(map[acpSubPoolKey]*keyLockEntry),
		active:      make(map[acpSubPoolKey]*pooledACPSub),
		draining:    make(map[*pooledACPSub]struct{}),
		tenantStats: make(map[string]*acpSubPoolCounters),
	}
	p.retireWithShutdown = func(proc *pooledACPSub, reason string) {
		retireCtx, cancelRetire := p.retireContext(shutdownCtx)
		p.retireProcess(retireCtx, proc, reason)
		cancelRetire()
	}
	return p
}

func (p *ACPSubPool) tenantCountersLocked(tenantID string) *acpSubPoolCounters {
	t := strings.TrimSpace(tenantID)
	c, ok := p.tenantStats[t]
	if !ok {
		c = &acpSubPoolCounters{}
		p.tenantStats[t] = c
	}
	return c
}

func (p *ACPSubPool) tenantCounters(tenantID string) *acpSubPoolCounters {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tenantCountersLocked(tenantID)
}

func (p *ACPSubPool) retireContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, defaultRetireSyncTimeout)
}

func (p *ACPSubPool) lockKey(k acpSubPoolKey) func() {
	p.mu.Lock()
	entry, ok := p.keyLocks[k]
	if !ok {
		entry = &keyLockEntry{}
		p.keyLocks[k] = entry
	}
	entry.refs++
	p.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		p.mu.Lock()
		entry.refs--
		if entry.refs == 0 && p.keyLocks[k] == entry {
			delete(p.keyLocks, k)
		}
		p.mu.Unlock()
	}
}

// Acquire returns a lease on the single active multiplexed acp-sub process for
// (uid, provider) in the default/unscoped tenant.
func (p *ACPSubPool) Acquire(ctx context.Context, uid string, agentCfg AgentConfig, drv ACPAgentDriver, proxyURL string) (*ACPSubLease, error) {
	return p.AcquireForTenant(ctx, "", uid, agentCfg, drv, proxyURL)
}

// AcquireForTenant returns a lease on the single active multiplexed acp-sub
// process for (tenantID, uid, provider), spawning and hydrating from OpenBao
// if none is active or if the existing process exceeded its bounded
// uptime/session limits.
func (p *ACPSubPool) AcquireForTenant(ctx context.Context, tenantID, uid string, agentCfg AgentConfig, drv ACPAgentDriver, proxyURL string) (*ACPSubLease, error) {
	tenantID = strings.TrimSpace(tenantID)
	key := acpSubPoolKey{
		TenantID:  tenantID,
		UID:       uid,
		Provider:  agentCfg.EffectiveProvider(),
		AgentName: agentCfg.Name,
	}

	// Serialize spawn/reuse decisions per (user, provider) so concurrent
	// sessions for the same user+provider share 1 subprocess instead of
	// racing to spawn duplicates.
	unlockKey := p.lockKey(key)
	defer unlockKey()

	now := p.now()
	var retireIdle *pooledACPSub

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errors.New("acp-gateway pool: shutting down")
	}
	if existing, ok := p.active[key]; ok {
		existing.mu.Lock()
		expiredUptime := existing.maxUptime > 0 && now.Sub(existing.createdAt) >= existing.maxUptime
		expiredSessions := existing.maxSessions > 0 && existing.totalSessions >= existing.maxSessions
		if !existing.closed && !existing.draining && !expiredUptime && !expiredSessions {
			if existing.idleTimer != nil {
				existing.idleTimer.Stop()
				existing.idleTimer = nil
			}
			existing.activeSessions++
			existing.totalSessions++
			existing.lastIdleAt = time.Time{}
			if existing.maxSessions > 0 && existing.totalSessions >= existing.maxSessions {
				existing.draining = true
				delete(p.active, key)
				p.draining[existing] = struct{}{}
				p.recycledSessions.Add(1)
				p.tenantCountersLocked(key.TenantID).recycledSessions.Add(1)
			}
			existing.mu.Unlock()
			p.mu.Unlock()
			return &ACPSubLease{proc: existing}, nil
		}

		// Recycle needed (uptime or session bound reached).
		if expiredUptime {
			p.recycledUptime.Add(1)
			p.tenantCountersLocked(key.TenantID).recycledUptime.Add(1)
		} else if expiredSessions {
			p.recycledSessions.Add(1)
			p.tenantCountersLocked(key.TenantID).recycledSessions.Add(1)
		}
		existing.draining = true
		if existing.idleTimer != nil {
			existing.idleTimer.Stop()
			existing.idleTimer = nil
		}
		delete(p.active, key)
		if existing.activeSessions == 0 {
			retireIdle = existing
		} else {
			p.draining[existing] = struct{}{}
		}
		existing.mu.Unlock()
	}
	p.mu.Unlock()

	if retireIdle != nil {
		p.retireProcess(ctx, retireIdle, "recycled")
	}

	// Hydrate per-user credentials from OpenBao into pod-local emptyDir when
	// uid is set and OpenBao is configured.
	var cred *HydratedCredential
	var err error
	if uid != "" {
		store := p.openBao()
		if store == nil {
			return nil, ErrOpenBaoNotConfigured
		}
		cred, err = store.HydrateForTenant(ctx, tenantID, uid, agentCfg.EffectiveCredentialProvider())
		if err != nil {
			return nil, err
		}
	}

	workDir, err := os.MkdirTemp(p.workBaseDir, "acp-sub-*")
	if err != nil {
		if cred != nil {
			_ = cred.Cleanup()
		}
		return nil, fmt.Errorf("acp-gateway pool: create workdir: %w", err)
	}

	permRouter := NewMultiPermissionRouter()
	startOpts := DriverStartOptions{
		Agent:             agentCfg,
		WorkDir:           workDir,
		ProxyURL:          proxyURL,
		Multiplexed:       true,
		Provider:          agentCfg.EffectiveProvider(),
		Logger:            p.log,
		PermissionHandler: permRouter.Evaluate,
	}
	if cred != nil {
		startOpts.HomeDirOverride = cred.HomeDir
		startOpts.AppDataOverride = cred.AppDataDir
		startOpts.GeminiDirOverride = cred.GeminiDir
		startOpts.CredentialEnv = cred.Env
	}

	if err := ctx.Err(); err != nil {
		_ = os.RemoveAll(workDir)
		if cred != nil {
			_ = cred.Cleanup()
		}
		return nil, err
	}
	// Spawn against p.baseCtx (captured in p.startAgent) so a single caller
	// disconnect does not kill a warm multiplexed process serving sibling
	// sessions for the same user.
	agent, err := p.startAgent(drv, startOpts)
	if err != nil {
		_ = os.RemoveAll(workDir)
		if cred != nil {
			_ = cred.Cleanup()
		}
		return nil, err
	}

	initRes, err := agent.Initialize(ctx)
	if err != nil {
		_ = agent.Stop()
		_ = os.RemoveAll(workDir)
		if cred != nil {
			_ = cred.Cleanup()
		}
		return nil, err
	}
	if !initRes.AgentCapabilities.MCPCapabilities.HTTP {
		_ = agent.Stop()
		_ = os.RemoveAll(workDir)
		if cred != nil {
			_ = cred.Cleanup()
		}
		return nil, fmt.Errorf("acp-gateway pool: agent %q does not support HTTP MCP servers", agentCfg.Name)
	}

	idleTimeout := cmp.Or(agentCfg.IdleTimeout, DefaultACPSubIdleTimeout)
	maxUptime := cmp.Or(agentCfg.MaxUptime, DefaultACPSubMaxUptime)
	maxSessions := cmp.Or(agentCfg.MaxSessions, DefaultACPSubMaxSessions)

	proc := &pooledACPSub{
		pool:           p,
		key:            key,
		agent:          agent,
		initRes:        initRes,
		permRouter:     permRouter,
		cred:           cred,
		workDir:        workDir,
		createdAt:      p.now(),
		idleTimeout:    idleTimeout,
		maxUptime:      maxUptime,
		maxSessions:    maxSessions,
		activeSessions: 1,
		totalSessions:  1,
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		retireCtx, cancelRetire := p.retireContext(context.WithoutCancel(ctx))
		p.retireProcess(retireCtx, proc, "shutdown")
		cancelRetire()
		return nil, errors.New("acp-gateway pool: shutting down")
	}
	if maxSessions == 1 {
		proc.draining = true
		p.draining[proc] = struct{}{}
	} else {
		p.active[key] = proc
	}
	tc := p.tenantCountersLocked(key.TenantID)
	p.mu.Unlock()

	p.totalSpawned.Add(1)
	tc.totalSpawned.Add(1)
	p.log.Info("acp-gateway pool: started multiplexed acp-sub process",
		slog.String("uid", uid),
		slog.String("provider", key.Provider),
		slog.String("agent", key.AgentName),
		slog.Int("pid", agent.PID()),
	)
	return &ACPSubLease{proc: proc}, nil
}

func (p *ACPSubPool) release(ctx context.Context, proc *pooledACPSub, fatal bool) {
	// Best-effort versioned refresh write-back on every session completion so
	// refreshed OAuth tokens persist to OpenBao promptly even while warm.
	syncCtx, cancelSync := p.retireContext(ctx)
	if err := proc.syncCredentials(syncCtx); err != nil {
		p.log.Warn("acp-gateway pool: openbao credential writeback failed",
			slog.String("uid", proc.key.UID),
			slog.String("provider", proc.key.Provider),
			slog.String("error", err.Error()),
		)
	}
	cancelSync()

	now := p.now()
	var retireNow bool
	var reason string

	p.mu.Lock()
	proc.mu.Lock()
	if proc.activeSessions > 0 {
		proc.activeSessions--
	}
	if fatal {
		proc.draining = true
		if cur, ok := p.active[proc.key]; ok && cur == proc {
			delete(p.active, proc.key)
		}
		p.draining[proc] = struct{}{}
	}
	expiredUptime := proc.maxUptime > 0 && now.Sub(proc.createdAt) >= proc.maxUptime
	expiredSessions := proc.maxSessions > 0 && proc.totalSessions >= proc.maxSessions
	if expiredUptime || expiredSessions {
		if !proc.draining {
			if expiredUptime {
				p.recycledUptime.Add(1)
				p.tenantCountersLocked(proc.key.TenantID).recycledUptime.Add(1)
			} else {
				p.recycledSessions.Add(1)
				p.tenantCountersLocked(proc.key.TenantID).recycledSessions.Add(1)
			}
		}
		proc.draining = true
		if cur, ok := p.active[proc.key]; ok && cur == proc {
			delete(p.active, proc.key)
		}
		p.draining[proc] = struct{}{}
	}

	if proc.activeSessions == 0 {
		if proc.draining || p.closed {
			delete(p.draining, proc)
			if cur, ok := p.active[proc.key]; ok && cur == proc {
				delete(p.active, proc.key)
			}
			retireNow = true
			reason = "drained"
			if fatal {
				reason = "fatal"
			}
		} else {
			proc.lastIdleAt = now
			if proc.idleTimeout > 0 {
				if proc.idleTimer != nil {
					proc.idleTimer.Stop()
				}
				proc.idleTimer = time.AfterFunc(proc.idleTimeout, func() {
					p.reapIfIdle(proc)
				})
			}
		}
	}
	proc.mu.Unlock()
	p.mu.Unlock()

	if retireNow {
		p.retireProcess(ctx, proc, reason)
	}
}

func (p *ACPSubPool) reapIfIdle(proc *pooledACPSub) {
	p.mu.Lock()
	proc.mu.Lock()
	if proc.closed || proc.activeSessions > 0 {
		proc.mu.Unlock()
		p.mu.Unlock()
		return
	}
	if cur, ok := p.active[proc.key]; ok && cur == proc {
		delete(p.active, proc.key)
	}
	delete(p.draining, proc)
	proc.draining = true
	proc.idleTimer = nil
	tc := p.tenantCountersLocked(proc.key.TenantID)
	proc.mu.Unlock()
	p.mu.Unlock()

	p.idleReaped.Add(1)
	tc.idleReaped.Add(1)
	p.retireWithShutdown(proc, "idle_reaped")
}

// SweepIdle reaps any idle pooled process whose idle time or max uptime has
// elapsed relative to now (useful for deterministic clock tests and periodic
// gateway housekeeping).
func (p *ACPSubPool) SweepIdle(now time.Time) {
	p.SweepIdleContext(p.shutdownCtx, now)
}

// SweepIdleContext reaps any idle pooled process whose idle time or max uptime
// has elapsed relative to now, bounding credential write-back against ctx.
func (p *ACPSubPool) SweepIdleContext(ctx context.Context, now time.Time) {
	var toRetire []*pooledACPSub
	var reasons []string

	p.mu.Lock()
	for key, proc := range p.active {
		proc.mu.Lock()
		if proc.activeSessions == 0 && !proc.closed {
			idleExpired := proc.idleTimeout > 0 && !proc.lastIdleAt.IsZero() && !now.Before(proc.lastIdleAt.Add(proc.idleTimeout))
			uptimeExpired := proc.maxUptime > 0 && !now.Before(proc.createdAt.Add(proc.maxUptime))
			if idleExpired || uptimeExpired {
				if proc.idleTimer != nil {
					proc.idleTimer.Stop()
					proc.idleTimer = nil
				}
				proc.draining = true
				delete(p.active, key)
				toRetire = append(toRetire, proc)
				if idleExpired {
					p.idleReaped.Add(1)
					p.tenantCountersLocked(key.TenantID).idleReaped.Add(1)
					reasons = append(reasons, "idle_reaped")
				} else {
					p.recycledUptime.Add(1)
					p.tenantCountersLocked(key.TenantID).recycledUptime.Add(1)
					reasons = append(reasons, "recycled_uptime")
				}
			}
		}
		proc.mu.Unlock()
	}
	p.mu.Unlock()

	for i, proc := range toRetire {
		retireCtx, cancelRetire := p.retireContext(ctx)
		p.retireProcess(retireCtx, proc, reasons[i])
		cancelRetire()
	}
}

// EvictUserProvider immediately removes and tears down any pooled acp-sub
// processes for (uid, provider) in the default/unscoped tenant.
func (p *ACPSubPool) EvictUserProvider(uid, provider string) int {
	return p.EvictUserProviderForTenant("", uid, provider)
}

// EvictUserProviderForTenant immediately removes and tears down any pooled
// acp-sub processes for (tenantID, uid, provider) without writing stale or
// revoked credentials back to OpenBao. Processes with zero active sessions are
// retired immediately; processes with in-flight sessions are marked draining so
// subsequent turns cannot reuse them.
func (p *ACPSubPool) EvictUserProviderForTenant(tenantID, uid, provider string) int {
	if p == nil || uid == "" || provider == "" {
		return 0
	}
	tenantID = strings.TrimSpace(tenantID)
	var toRetire []*pooledACPSub
	evicted := 0

	p.mu.Lock()
	for key, proc := range p.active {
		if key.TenantID != tenantID || key.UID != uid || key.Provider != provider {
			continue
		}
		delete(p.active, key)
		evicted++
		proc.mu.Lock()
		proc.draining = true
		if proc.idleTimer != nil {
			proc.idleTimer.Stop()
			proc.idleTimer = nil
		}
		if proc.activeSessions == 0 {
			toRetire = append(toRetire, proc)
		} else {
			p.draining[proc] = struct{}{}
		}
		proc.mu.Unlock()
	}
	p.mu.Unlock()

	for _, proc := range toRetire {
		p.retireProcessNoSync(proc, "credential_updated")
	}
	return evicted
}

func (p *ACPSubPool) retireProcessNoSync(proc *pooledACPSub, reason string) {
	proc.closeOnce.Do(func() {
		proc.mu.Lock()
		proc.closed = true
		if proc.idleTimer != nil {
			proc.idleTimer.Stop()
			proc.idleTimer = nil
		}
		proc.mu.Unlock()

		if proc.agent != nil {
			_ = proc.agent.Stop()
		}
		if proc.cred != nil {
			_ = proc.cred.Cleanup()
		}
		if proc.workDir != "" {
			_ = os.RemoveAll(proc.workDir)
		}
		p.log.Info("acp-gateway pool: retired multiplexed acp-sub process",
			slog.String("uid", proc.key.UID),
			slog.String("provider", proc.key.Provider),
			slog.String("reason", reason),
		)
	})
}

func (p *ACPSubPool) retireProcess(ctx context.Context, proc *pooledACPSub, reason string) {
	proc.closeOnce.Do(func() {
		proc.mu.Lock()
		proc.closed = true
		if proc.idleTimer != nil {
			proc.idleTimer.Stop()
			proc.idleTimer = nil
		}
		proc.mu.Unlock()

		syncCtx, cancel := context.WithTimeout(ctx, defaultRetireSyncTimeout)
		_ = proc.syncCredentials(syncCtx)
		cancel()

		if proc.agent != nil {
			_ = proc.agent.Stop()
		}
		if proc.cred != nil {
			_ = proc.cred.Cleanup()
		}
		if proc.workDir != "" {
			_ = os.RemoveAll(proc.workDir)
		}
		p.log.Info("acp-gateway pool: retired multiplexed acp-sub process",
			slog.String("uid", proc.key.UID),
			slog.String("provider", proc.key.Provider),
			slog.String("reason", reason),
		)
	})
}

func (proc *pooledACPSub) syncCredentials(ctx context.Context) error {
	if proc.cred == nil {
		return nil
	}
	store := proc.pool.openBao()
	if store == nil {
		return nil
	}
	wrote, err := store.SyncWriteBack(ctx, proc.cred)
	if err != nil {
		return err
	}
	if wrote {
		proc.pool.writeBacks.Add(1)
		proc.pool.tenantCounters(proc.key.TenantID).writeBacks.Add(1)
	}
	return nil
}

// Close shuts down all active and draining pooled acp-sub processes, writing
// back any refreshed credentials and cleaning up every pod-local emptyDir.
func (p *ACPSubPool) Close() {
	p.CloseContext(p.shutdownCtx)
}

// CloseContext shuts down all active and draining pooled acp-sub processes,
// bounding credential write-back against ctx.
func (p *ACPSubPool) CloseContext(ctx context.Context) {
	var all []*pooledACPSub
	p.mu.Lock()
	p.closed = true
	for k, proc := range p.active {
		all = append(all, proc)
		delete(p.active, k)
	}
	for proc := range p.draining {
		all = append(all, proc)
		delete(p.draining, proc)
	}
	p.mu.Unlock()

	retireCtx, cancelRetire := p.retireContext(ctx)
	defer func() {
		cancelRetire()
		p.shutdownCancel()
	}()
	for _, proc := range all {
		p.retireProcess(retireCtx, proc, "shutdown")
	}
}

// Stats returns non-secret pool metrics.
func (p *ACPSubPool) Stats() ACPSubPoolStats {
	if p == nil {
		return ACPSubPoolStats{}
	}
	p.mu.Lock()
	active := len(p.active)
	draining := len(p.draining)
	p.mu.Unlock()
	return ACPSubPoolStats{
		ActiveProcesses:  active,
		DrainingCount:    draining,
		TotalSpawned:     p.totalSpawned.Load(),
		IdleReaped:       p.idleReaped.Load(),
		RecycledUptime:   p.recycledUptime.Load(),
		RecycledSessions: p.recycledSessions.Load(),
		WriteBacks:       p.writeBacks.Load(),
	}
}

// StatsForTenant returns non-secret pool metrics scoped strictly to tenantID
// (or all tenants when tenantID is empty).
func (p *ACPSubPool) StatsForTenant(tenantID string) ACPSubPoolStats {
	if p == nil {
		return ACPSubPoolStats{}
	}
	t := strings.TrimSpace(tenantID)
	if t == "" {
		return p.Stats()
	}
	p.mu.Lock()
	active := 0
	for k := range p.active {
		if k.TenantID == t {
			active++
		}
	}
	draining := 0
	for proc := range p.draining {
		if proc.key.TenantID == t {
			draining++
		}
	}
	tc := p.tenantStats[t]
	p.mu.Unlock()

	out := ACPSubPoolStats{
		ActiveProcesses: active,
		DrainingCount:   draining,
	}
	if tc != nil {
		out.TotalSpawned = tc.totalSpawned.Load()
		out.IdleReaped = tc.idleReaped.Load()
		out.RecycledUptime = tc.recycledUptime.Load()
		out.RecycledSessions = tc.recycledSessions.Load()
		out.WriteBacks = tc.writeBacks.Load()
	}
	return out
}

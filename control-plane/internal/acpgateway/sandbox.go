package acpgateway

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

const (
	// SandboxModeTunnel routes sandboxmcp tool calls over a worker's outbound
	// mTLS reverse tunnel (GET /v1/sandbox/tunnel).
	SandboxModeTunnel = "tunnel"

	// SandboxModeHTTP routes sandboxmcp tool calls over a validated
	// cluster-internal http:// URL for Talos gVisor sandboxmcp pods.
	SandboxModeHTTP = "http"

	// DefaultSandboxTTL is the default in-memory registration lease TTL.
	DefaultSandboxTTL = 4 * time.Hour

	maxSandboxRelayBodyBytes = 8 << 20
)

// DefaultClusterInternalSuffixes lists the cluster-internal DNS suffixes
// permitted for gVisor sandboxmcp HTTP registrations.
var DefaultClusterInternalSuffixes = []string{
	".svc.cluster.local",
	".pod.cluster.local",
	".svc",
	".internal",
}

var (
	// ErrSandboxNotFound reports that no active sandbox registration exists for
	// the requested (dispatch_id, job_id, attempt).
	ErrSandboxNotFound = errors.New("acp-gateway sandbox: registration not found")
	// ErrSandboxConflict reports a duplicate registration for an active key.
	ErrSandboxConflict = errors.New("acp-gateway sandbox: registration already exists")
	// ErrSandboxAlreadyClaimed reports that a single-use sandbox registration
	// has already been claimed by an active session.
	ErrSandboxAlreadyClaimed = errors.New("acp-gateway sandbox: registration already claimed")
	// ErrSandboxTenantMismatch reports that a sandbox registration for the same
	// (dispatch_id, job_id, attempt) belongs to a different tenant.
	ErrSandboxTenantMismatch = errors.New("acp-gateway sandbox: registration belongs to a different tenant")
	// ErrExternalMCPDisallowed reports that a caller-supplied external MCP URL
	// failed host allowlist or SSRF validation fail-closed.
	ErrExternalMCPDisallowed = errors.New("acp-gateway sandbox: external MCP server URL is not allowed")
)

// SandboxKey strictly keys every sandbox registration and session binding by
// (tenant_id, dispatch_id, job_id, attempt).
type SandboxKey struct {
	TenantID   string
	DispatchID string
	JobID      string
	Attempt    uint64
}

// Validate checks that all key components are present and well-formed.
func (k SandboxKey) Validate() error {
	if t := strings.TrimSpace(k.TenantID); t != "" && !validTenantSegment(t) {
		return errors.New("invalid tenant_id")
	}
	if strings.TrimSpace(k.DispatchID) == "" || strings.ContainsAny(k.DispatchID, " \t\r\n") {
		return errors.New("dispatch_id is required")
	}
	if strings.TrimSpace(k.JobID) == "" || strings.ContainsAny(k.JobID, " \t\r\n") {
		return errors.New("job_id is required")
	}
	if k.Attempt == 0 {
		return errors.New("attempt must be > 0")
	}
	return nil
}

func (k SandboxKey) normalized(tenantOverride string) SandboxKey {
	k.DispatchID = strings.TrimSpace(k.DispatchID)
	k.JobID = strings.TrimSpace(k.JobID)
	k.TenantID = strings.TrimSpace(k.TenantID)
	if t := strings.TrimSpace(tenantOverride); t != "" {
		k.TenantID = t
	}
	return k
}

// SandboxStats reports non-secret sandbox registry counters for status.
type SandboxStats struct {
	Registered  int `json:"registered"`
	TunnelCount int `json:"tunnel_count"`
	HTTPCount   int `json:"http_count"`
	Claimed     int `json:"claimed"`
}

type sandboxEntry struct {
	key          SandboxKey
	tenantID     string
	mode         string
	worker       string
	endpointURL  string
	sandboxToken []byte // strictly in-memory, zeroed on purge
	mux          *TunnelMux
	ready        chan struct{}
	readyOnce    sync.Once
	registeredAt time.Time
	expiresAt    time.Time
	claimed      bool
	closed       bool
}

func (e *sandboxEntry) markReady() {
	if e.ready != nil {
		e.readyOnce.Do(func() { close(e.ready) })
	}
}

func (e *sandboxEntry) wipeToken() {
	for i := range e.sandboxToken {
		e.sandboxToken[i] = 0
	}
	e.sandboxToken = nil
}

// SandboxRegistryConfig configures cluster-internal URL validation and clock.
type SandboxRegistryConfig struct {
	ClusterSuffixes []string
	// AllowLoopbackURL permits 127.0.0.1/::1 HTTP endpoints strictly for unit
	// and integration tests. Production must leave this false.
	AllowLoopbackURL bool
	// AllowedExternalMCPHosts is the explicit host allowlist for caller-supplied
	// external HTTP MCP servers in session/new. When empty, external MCP servers
	// are rejected fail-closed.
	AllowedExternalMCPHosts []string
	// AllowLoopbackExternalMCP permits loopback destinations for explicitly
	// allowlisted external MCP servers strictly in unit/integration tests.
	AllowLoopbackExternalMCP bool
	Now                      func() time.Time
}

// SetExternalMCPPolicy updates the external MCP host allowlist and loopback
// test override safely for this registry.
func (r *SandboxRegistry) SetExternalMCPPolicy(allowedHosts []string, allowLoopback bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.cfg.AllowedExternalMCPHosts = slices.Clone(allowedHosts)
	r.cfg.AllowLoopbackExternalMCP = allowLoopback
	r.mu.Unlock()
}

func (r *SandboxRegistry) externalMCPPolicy() ([]string, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Clone(r.cfg.AllowedExternalMCPHosts), r.cfg.AllowLoopbackExternalMCP
}

// SandboxRegistry stores single-use in-memory sandbox registrations keyed
// strictly by (dispatch_id, job_id, attempt).
type SandboxRegistry struct {
	cfg SandboxRegistryConfig
	now func() time.Time

	mu      sync.RWMutex
	entries map[SandboxKey]*sandboxEntry
}

// NewSandboxRegistry creates a new in-memory sandbox registry.
func NewSandboxRegistry(cfg SandboxRegistryConfig) *SandboxRegistry {
	if len(cfg.ClusterSuffixes) == 0 {
		cfg.ClusterSuffixes = DefaultClusterInternalSuffixes
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &SandboxRegistry{
		cfg:     cfg,
		now:     nowFn,
		entries: make(map[SandboxKey]*sandboxEntry),
	}
}

// PendingTunnel holds an in-memory sandbox tunnel reservation created before
// writing HTTP 101 Switching Protocols so concurrent session claims wait for
// activation instead of racing with ErrSandboxNotFound.
type PendingTunnel struct {
	registry *SandboxRegistry
	entry    *sandboxEntry
	once     sync.Once
}

// Activate attaches mux to the reserved sandbox entry, starts its tunnel read
// loop, and unblocks any waiting ClaimContext call.
func (p *PendingTunnel) Activate(mux *TunnelMux) error {
	if p == nil {
		return ErrTunnelClosed
	}
	if mux == nil {
		p.Abort()
		return errors.New("tunnel mux is required")
	}
	var activated bool
	p.once.Do(func() {
		p.registry.mu.Lock()
		cur, ok := p.registry.entries[p.entry.key]
		if ok && cur == p.entry && !p.entry.closed {
			p.entry.mux = mux
			mux.start()
			p.entry.markReady()
			activated = true
		} else {
			p.entry.markReady()
		}
		p.registry.mu.Unlock()
	})
	if !activated {
		return ErrTunnelClosed
	}
	return nil
}

// Abort removes an unactivated pending tunnel reservation, purges its token,
// and wakes any waiting ClaimContext with ErrSandboxNotFound.
func (p *PendingTunnel) Abort() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		p.registry.deleteEntry(p.entry)
	})
}

func (r *SandboxRegistry) purgeIfExpiredLocked(key SandboxKey, now time.Time) (*TunnelMux, error) {
	existing, ok := r.entries[key]
	if !ok {
		return nil, nil
	}
	if now.Before(existing.expiresAt) {
		return nil, ErrSandboxConflict
	}
	mux := existing.mux
	r.purgeLocked(key, existing)
	return mux, nil
}

// ReserveTunnel atomically reserves key before writing HTTP 101 Switching
// Protocols so conflicting dials are rejected prior to hijacking and concurrent
// session claims wait for Activate rather than observing ErrSandboxNotFound.
func (r *SandboxRegistry) ReserveTunnel(key SandboxKey, worker, token string, ttl time.Duration) (*PendingTunnel, error) {
	return r.ReserveTunnelForTenant(key, worker, token, "", ttl)
}

// ReserveTunnelForTenant atomically reserves key bound to a verified tenantID.
func (r *SandboxRegistry) ReserveTunnelForTenant(key SandboxKey, worker, token, tenantID string, ttl time.Duration) (*PendingTunnel, error) {
	key = key.normalized(tenantID)
	if err := key.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("sandbox_token is required")
	}
	if ttl <= 0 {
		ttl = DefaultSandboxTTL
	}
	now := r.now()

	r.mu.Lock()
	expiredMux, err := r.purgeIfExpiredLocked(key, now)
	if err != nil {
		r.mu.Unlock()
		return nil, err
	}
	e := &sandboxEntry{
		key:          key,
		tenantID:     key.TenantID,
		mode:         SandboxModeTunnel,
		worker:       strings.TrimSpace(worker),
		endpointURL:  "http://sandboxmcp.tunnel/mcp",
		sandboxToken: []byte(token),
		ready:        make(chan struct{}),
		registeredAt: now,
		expiresAt:    now.Add(ttl),
	}
	r.entries[key] = e
	r.mu.Unlock()
	if expiredMux != nil {
		_ = expiredMux.Close()
	}
	return &PendingTunnel{registry: r, entry: e}, nil
}

// RegisterTunnel registers an outbound worker reverse tunnel for key with an
// in-memory single-use sandbox_token.
func (r *SandboxRegistry) RegisterTunnel(key SandboxKey, worker, token string, mux *TunnelMux, ttl time.Duration) error {
	key = key.normalized("")
	if err := key.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(token) == "" {
		return errors.New("sandbox_token is required")
	}
	if mux == nil {
		return errors.New("tunnel mux is required")
	}
	if ttl <= 0 {
		ttl = DefaultSandboxTTL
	}
	now := r.now()

	r.mu.Lock()
	expiredMux, err := r.purgeIfExpiredLocked(key, now)
	if err != nil {
		r.mu.Unlock()
		return err
	}
	r.entries[key] = &sandboxEntry{
		key:          key,
		tenantID:     key.TenantID,
		mode:         SandboxModeTunnel,
		worker:       strings.TrimSpace(worker),
		endpointURL:  "http://sandboxmcp.tunnel/mcp",
		sandboxToken: []byte(token),
		mux:          mux,
		registeredAt: now,
		expiresAt:    now.Add(ttl),
	}
	r.mu.Unlock()
	if expiredMux != nil {
		_ = expiredMux.Close()
	}
	return nil
}

// RegisterHTTP registers a validated cluster-internal gVisor sandboxmcp HTTP
// endpoint for key with an in-memory single-use sandbox_token.
func (r *SandboxRegistry) RegisterHTTP(key SandboxKey, rawURL, token string, ttl time.Duration) error {
	return r.RegisterHTTPForTenant(key, rawURL, token, key.TenantID, ttl)
}

// RegisterHTTPForTenant registers a validated cluster-internal gVisor sandboxmcp
// HTTP endpoint for key bound to a verified tenantID.
func (r *SandboxRegistry) RegisterHTTPForTenant(key SandboxKey, rawURL, token, tenantID string, ttl time.Duration) error {
	key = key.normalized(tenantID)
	if err := key.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(token) == "" {
		return errors.New("sandbox_token is required")
	}
	cleanURL, err := ValidateClusterInternalHTTPURL(rawURL, r.cfg.ClusterSuffixes, r.cfg.AllowLoopbackURL)
	if err != nil {
		return err
	}
	if ttl <= 0 {
		ttl = DefaultSandboxTTL
	}
	now := r.now()

	r.mu.Lock()
	expiredMux, err := r.purgeIfExpiredLocked(key, now)
	if err != nil {
		r.mu.Unlock()
		return err
	}
	r.entries[key] = &sandboxEntry{
		key:          key,
		tenantID:     key.TenantID,
		mode:         SandboxModeHTTP,
		worker:       "cluster-internal",
		endpointURL:  cleanURL,
		sandboxToken: []byte(token),
		registeredAt: now,
		expiresAt:    now.Add(ttl),
	}
	r.mu.Unlock()
	if expiredMux != nil {
		_ = expiredMux.Close()
	}
	return nil
}

// SandboxLease represents a single-use claimed sandbox binding held for the
// duration of one ACP session. Releasing it immediately purges the token and
// removes the registration.
type SandboxLease struct {
	registry *SandboxRegistry
	entry    *sandboxEntry
	once     sync.Once
}

// Key returns the lease's (dispatch_id, job_id, attempt).
func (l *SandboxLease) Key() SandboxKey { return l.entry.key }

// Mode returns SandboxModeTunnel or SandboxModeHTTP.
func (l *SandboxLease) Mode() string { return l.entry.mode }

// Worker returns the worker identity associated with this lease.
func (l *SandboxLease) Worker() string { return l.entry.worker }

// TenantID returns the verified tenant identifier bound to this sandbox lease.
func (l *SandboxLease) TenantID() string {
	if l == nil || l.entry == nil {
		return ""
	}
	l.registry.mu.RLock()
	defer l.registry.mu.RUnlock()
	return l.entry.tenantID
}

// Release immediately purges the single-use sandbox_token and tears down any
// associated reverse tunnel so the credential cannot outlive the session.
func (l *SandboxLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.registry.deleteEntry(l.entry)
	})
}

// Detach releases this session's claim on the sandbox WITHOUT purging
// sandbox_token or closing the live reverse tunnel / gVisor HTTP registration.
// Used when falling back or switching across adapters (acp-sub <-> pi-http)
// against the same live sandbox via a compact transcript handoff prompt.
func (l *SandboxLease) Detach() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.registry.unclaimEntry(l.entry)
	})
}

func (l *SandboxLease) bearerHeader() (string, bool) {
	l.registry.mu.RLock()
	defer l.registry.mu.RUnlock()
	if l.entry.closed || len(l.entry.sandboxToken) == 0 {
		return "", false
	}
	return "Bearer " + string(l.entry.sandboxToken), true
}

// Claim atomically claims the single-use sandbox registration for key.
func (r *SandboxRegistry) Claim(key SandboxKey) (*SandboxLease, error) {
	return r.ClaimContext(context.Background(), key)
}

// ClaimContext atomically claims the single-use sandbox registration for key,
// waiting until any in-flight tunnel reservation completes Activate or Abort.
func (r *SandboxRegistry) ClaimContext(ctx context.Context, key SandboxKey) (*SandboxLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	key = key.normalized("")
	if err := key.Validate(); err != nil {
		return nil, err
	}

	for {
		now := r.now()
		r.mu.Lock()
		lookupKey := key
		e, ok := r.entries[lookupKey]
		if !ok {
			// Check whether another tenant owns (DispatchID, JobID, Attempt).
			var matched []*sandboxEntry
			for k, ent := range r.entries {
				if k.DispatchID == key.DispatchID && k.JobID == key.JobID && k.Attempt == key.Attempt && !ent.closed && now.Before(ent.expiresAt) {
					matched = append(matched, ent)
				}
			}
			if key.TenantID != "" {
				if len(matched) > 0 {
					r.mu.Unlock()
					return nil, ErrSandboxTenantMismatch
				}
				r.mu.Unlock()
				return nil, ErrSandboxNotFound
			}
			switch len(matched) {
			case 0:
				r.mu.Unlock()
				return nil, ErrSandboxNotFound
			case 1:
				e = matched[0]
				lookupKey = e.key
			default:
				r.mu.Unlock()
				return nil, ErrSandboxTenantMismatch
			}
		}
		if !now.Before(e.expiresAt) {
			mux := e.mux
			r.purgeLocked(lookupKey, e)
			r.mu.Unlock()
			if mux != nil {
				_ = mux.Close()
			}
			return nil, ErrSandboxNotFound
		}
		if e.claimed {
			r.mu.Unlock()
			return nil, ErrSandboxAlreadyClaimed
		}
		ready := e.ready
		if ready != nil {
			select {
			case <-ready:
			default:
				r.mu.Unlock()
				select {
				case <-ready:
					continue
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}
		if e.closed || (e.mode == SandboxModeTunnel && e.mux == nil) {
			r.mu.Unlock()
			return nil, ErrSandboxNotFound
		}
		e.claimed = true
		r.mu.Unlock()
		return &SandboxLease{registry: r, entry: e}, nil
	}
}

// HasActive reports whether key currently has an unexpired registration.
func (r *SandboxRegistry) HasActive(key SandboxKey) bool {
	key = key.normalized("")
	now := r.now()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if e, ok := r.entries[key]; ok {
		return !e.closed && now.Before(e.expiresAt)
	}
	if key.TenantID == "" {
		for k, e := range r.entries {
			if k.DispatchID == key.DispatchID && k.JobID == key.JobID && k.Attempt == key.Attempt && !e.closed && now.Before(e.expiresAt) {
				return true
			}
		}
	}
	return false
}

// Delete removes key's registration, zeroes its single-use sandbox_token, and
// closes any associated reverse tunnel.
func (r *SandboxRegistry) Delete(key SandboxKey) bool {
	deleted, _ := r.DeleteForTenant(key, key.TenantID)
	return deleted
}

// DeleteForTenant removes key's registration only if tenantID is empty or
// matches the registered entry's tenantID. When a cross-tenant mismatch is
// detected, it returns (false, true) without modifying the entry.
func (r *SandboxRegistry) DeleteForTenant(key SandboxKey, tenantID string) (deleted bool, forbidden bool) {
	wantTenant := strings.TrimSpace(tenantID)
	exactKey := key.normalized(wantTenant)
	r.mu.Lock()
	e, ok := r.entries[exactKey]
	if ok {
		if wantTenant != "" && e.tenantID != "" && e.tenantID != wantTenant {
			r.mu.Unlock()
			return false, true
		}
		r.purgeLocked(exactKey, e)
		r.mu.Unlock()
		if e.mux != nil {
			_ = e.mux.Close()
		}
		return true, false
	}
	// If exact match was not found, check if another tenant owns the same tuple.
	var otherMatch *sandboxEntry
	var otherCount int
	for k, ent := range r.entries {
		if k.DispatchID == exactKey.DispatchID && k.JobID == exactKey.JobID && k.Attempt == exactKey.Attempt {
			otherMatch = ent
			otherCount++
		}
	}
	if wantTenant != "" && otherCount > 0 {
		r.mu.Unlock()
		return false, true
	}
	if wantTenant == "" && otherCount == 1 {
		r.purgeLocked(otherMatch.key, otherMatch)
		r.mu.Unlock()
		if otherMatch.mux != nil {
			_ = otherMatch.mux.Close()
		}
		return true, false
	}
	r.mu.Unlock()
	return false, false
}

// DeleteIfMux removes key only if the currently registered entry holds mux
// (used by tunnel close callbacks so a stale callback never drops a newer entry).
func (r *SandboxRegistry) DeleteIfMux(key SandboxKey, mux *TunnelMux) {
	if mux == nil {
		return
	}
	key = key.normalized("")
	r.mu.Lock()
	if e, ok := r.entries[key]; ok && e.mux == mux {
		r.purgeLocked(key, e)
	}
	r.mu.Unlock()
}

// deleteEntry removes e from r.entries only if e is still the active entry for
// its key, while always wiping e's token and closing its tunnel.
func (r *SandboxRegistry) deleteEntry(e *sandboxEntry) {
	var mux *TunnelMux
	r.mu.Lock()
	if cur, ok := r.entries[e.key]; ok && cur == e {
		r.purgeLocked(e.key, e)
		mux = e.mux
	} else if !e.closed {
		e.closed = true
		e.wipeToken()
		e.markReady()
		mux = e.mux
	}
	r.mu.Unlock()
	if mux != nil {
		_ = mux.Close()
	}
}

func (r *SandboxRegistry) unclaimEntry(e *sandboxEntry) {
	if e == nil {
		return
	}
	r.mu.Lock()
	if cur, ok := r.entries[e.key]; ok && cur == e && !e.closed {
		e.claimed = false
	}
	r.mu.Unlock()
}

// Sweep purges expired registrations and zeroes their tokens.
func (r *SandboxRegistry) Sweep(now time.Time) {
	var toClose []*TunnelMux
	r.mu.Lock()
	for k, e := range r.entries {
		if !now.Before(e.expiresAt) {
			if e.mux != nil {
				toClose = append(toClose, e.mux)
			}
			r.purgeLocked(k, e)
		}
	}
	r.mu.Unlock()
	for _, mux := range toClose {
		_ = mux.Close()
	}
}

// Close purges every registration, zeroes every token, and closes all tunnels.
func (r *SandboxRegistry) Close() {
	var toClose []*TunnelMux
	r.mu.Lock()
	for k, e := range r.entries {
		if e.mux != nil {
			toClose = append(toClose, e.mux)
		}
		r.purgeLocked(k, e)
	}
	r.mu.Unlock()
	for _, mux := range toClose {
		_ = mux.Close()
	}
}

// Stats returns non-secret registration counts.
func (r *SandboxRegistry) Stats() SandboxStats {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var s SandboxStats
	s.Registered = len(r.entries)
	for _, e := range r.entries {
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

func (r *SandboxRegistry) purgeLocked(key SandboxKey, e *sandboxEntry) {
	e.closed = true
	e.wipeToken()
	e.markReady()
	delete(r.entries, key)
}

// ValidateClusterInternalHTTPURL verifies that rawURL is a strict
// cluster-internal http:// endpoint for Talos gVisor sandboxmcp (rejecting
// non-http schemes, userinfo, query/fragment, public IPs, metadata link-local
// 169.254.0.0/16, and external domains).
func ValidateClusterInternalHTTPURL(rawURL string, clusterSuffixes []string, allowLoopback bool) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", fmt.Errorf("invalid endpoint_url: %w", err)
	}
	if u.Scheme != "http" {
		return "", fmt.Errorf("endpoint_url scheme %q is not allowed: cluster-internal sandboxmcp must use http://", u.Scheme)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("endpoint_url must not contain userinfo, query, or fragment")
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" {
		return "", errors.New("endpoint_url is missing host")
	}
	portStr := u.Port()
	if portStr == "" {
		return "", errors.New("endpoint_url must specify an explicit port")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", fmt.Errorf("endpoint_url port %q is invalid", portStr)
	}
	if u.Path == "" {
		u.Path = "/mcp"
	}
	if !strings.HasPrefix(u.Path, "/") || strings.Contains(u.Path, "..") {
		return "", fmt.Errorf("endpoint_url path %q is invalid", u.Path)
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		if !isAllowedClusterIP(addr, allowLoopback) {
			return "", fmt.Errorf("endpoint_url IP %q is not a cluster-internal address", host)
		}
		return u.String(), nil
	}

	if strings.ContainsAny(host, " \t\r\n/\\") || strings.HasPrefix(host, ".") || strings.Contains(host, "..") {
		return "", fmt.Errorf("endpoint_url host %q is invalid", host)
	}
	allowedHost := false
	for _, suf := range clusterSuffixes {
		suf = strings.ToLower(strings.TrimSpace(suf))
		if suf != "" && strings.HasSuffix(host, suf) && len(host) > len(suf) {
			allowedHost = true
			break
		}
	}
	if !allowedHost {
		return "", fmt.Errorf("endpoint_url host %q is not a cluster-internal hostname", host)
	}
	return u.String(), nil
}

var (
	cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")
	ulaPrefix   = netip.MustParsePrefix("fc00::/7")
)

func isAllowedClusterIP(addr netip.Addr, allowLoopback bool) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || addr.IsUnspecified() || addr.IsMulticast() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() {
		return false
	}
	if addr.IsLoopback() {
		return allowLoopback
	}
	if addr.IsPrivate() {
		return true
	}
	if cgnatPrefix.Contains(addr) || ulaPrefix.Contains(addr) {
		return true
	}
	return false
}

type externalMCPTarget struct {
	name       string
	url        string
	headers    []acpclient.HTTPHeader
	viaSandbox bool
}

// sandboxRelay is a per-session internal loopback HTTP server given to agy acp
// as the `sandbox` MCP server (and for relaying declared control-plane MCP servers
// without exposing auth headers or colliding with agy's HTTP_PROXY). agy never
// receives sandbox_token; the relay injects Authorization: Bearer <sandbox_token>
// solely inside acp-gateway when forwarding over the matched reverse tunnel or
// cluster-internal HTTP endpoint.
type sandboxRelay struct {
	lease     *SandboxLease
	client    *http.Client
	extClient *http.Client
	srv       *http.Server
	baseURL   string
	url       string
	log       *slog.Logger

	extMu      sync.RWMutex
	extSeq     int
	extTargets map[string]externalMCPTarget

	closeOnce sync.Once
	done      chan struct{}
}

func refuseRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func startSandboxRelay(ctx context.Context, lease *SandboxLease, log *slog.Logger) (*sandboxRelay, error) {
	if lease == nil {
		return nil, errors.New("acp-gateway relay: sandbox lease is required")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	tr := &http.Transport{
		DisableKeepAlives:     false,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 3 * time.Minute,
	}
	switch lease.entry.mode {
	case SandboxModeTunnel:
		mux := lease.entry.mux
		tr.DialContext = func(dctx context.Context, _, _ string) (net.Conn, error) {
			return mux.OpenStream(dctx)
		}
	case SandboxModeHTTP:
		allowLoopback := lease.registry.cfg.AllowLoopbackURL
		baseDialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		tr.DialContext = func(dctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			if ip, err := netip.ParseAddr(host); err == nil {
				if !isAllowedClusterIP(ip, allowLoopback) {
					return nil, fmt.Errorf("acp-gateway relay: refused non-cluster IP %s", host)
				}
				return baseDialer.DialContext(dctx, network, net.JoinHostPort(ip.String(), port))
			}
			ips, err := net.DefaultResolver.LookupNetIP(dctx, "ip", host)
			if err != nil || len(ips) == 0 {
				return nil, fmt.Errorf("acp-gateway relay: resolve %s: %w", host, err)
			}
			for _, ip := range ips {
				if !isAllowedClusterIP(ip, allowLoopback) {
					return nil, fmt.Errorf("acp-gateway relay: %s resolved to disallowed IP %s", host, ip.String())
				}
			}
			return baseDialer.DialContext(dctx, network, net.JoinHostPort(ips[0].String(), port))
		}
	default:
		return nil, fmt.Errorf("acp-gateway relay: unknown sandbox mode %q", lease.entry.mode)
	}

	extPolicyFn := func() httpx.OutboundPolicy {
		extHosts, extAllowLoopback := lease.registry.externalMCPPolicy()
		return httpx.OutboundPolicy{
			AllowPrivateNetworks:  false,
			AllowLoopback:         extAllowLoopback,
			AllowedHosts:          extHosts,
			RequireAllowedHosts:   true,
			RedirectMode:          httpx.RedirectReject,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 3 * time.Minute,
			Timeout:               -1,
		}
	}
	extClient := httpx.NewOutboundClient(extPolicyFn())
	if extTr, ok := extClient.Transport.(*http.Transport); ok {
		extTr.DialContext = httpx.SafeDialContextDynamic(extPolicyFn)
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("acp-gateway relay: listen: %w", err)
	}
	baseURL := "http://" + ln.Addr().String()
	sr := &sandboxRelay{
		lease:      lease,
		client:     &http.Client{Transport: tr, CheckRedirect: refuseRedirect},
		extClient:  extClient,
		baseURL:    baseURL,
		url:        baseURL + "/mcp",
		log:        log,
		extTargets: make(map[string]externalMCPTarget),
		done:       make(chan struct{}),
	}
	sr.srv = httpx.NewServer("", sr, httpx.ServerOptions{
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		Streaming:         true,
	})
	go func() {
		defer close(sr.done)
		_ = sr.srv.Serve(ln)
	}()
	return sr, nil
}

func (sr *sandboxRelay) validateExternalMCPURL(rawURL string) error {
	u, err := httpx.ValidateOutboundURL(rawURL, true)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrExternalMCPDisallowed, err)
	}
	extHosts, extAllowLoopback := sr.lease.registry.externalMCPPolicy()
	if len(extHosts) == 0 {
		return fmt.Errorf("%w: no allowed external MCP hosts configured", ErrExternalMCPDisallowed)
	}
	if !httpx.HostAllowed(u.Hostname(), httpx.EffectivePort(u), extHosts) {
		return fmt.Errorf("%w: host %q is not in external MCP allowlist", ErrExternalMCPDisallowed, u.Host)
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil {
		if ipErr := httpx.CheckIPAllowed(ip, httpx.OutboundPolicy{
			AllowPrivateNetworks: false,
			AllowLoopback:        extAllowLoopback,
		}); ipErr != nil {
			return fmt.Errorf("%w: %w", ErrExternalMCPDisallowed, ipErr)
		}
	}
	return nil
}

func (sr *sandboxRelay) URL() string { return sr.url }

func (sr *sandboxRelay) ResetExternal() {
	sr.extMu.Lock()
	clear(sr.extTargets)
	sr.extMu.Unlock()
}

func (sr *sandboxRelay) RegisterExternal(srv acpclient.MCPServer) (string, error) {
	if err := sr.validateExternalMCPURL(srv.URL); err != nil {
		return "", err
	}
	sr.extMu.Lock()
	defer sr.extMu.Unlock()
	sr.extSeq++
	path := fmt.Sprintf("/mcp/ext/%d", sr.extSeq)
	sr.extTargets[path] = externalMCPTarget{
		name:    srv.Name,
		url:     srv.URL,
		headers: slices.Clone(srv.Headers),
	}
	return sr.baseURL + path, nil
}

// RegisterSandboxForward registers a guest-loopback MCP server
// (http://127.0.0.1:47800/mcp or :47802/mcp) so acp-gateway forwards calls
// over the worker's authenticated sandbox transport (legacy /sortie-mcp/* path)
// instead of dialing 127.0.0.1 inside the acp-gateway pod.
func (sr *sandboxRelay) RegisterSandboxForward(srv acpclient.MCPServer, guestURL *url.URL) string {
	targetURL := sr.buildSandboxForwardURL(guestURL)
	sr.extMu.Lock()
	defer sr.extMu.Unlock()
	sr.extSeq++
	path := fmt.Sprintf("/mcp/ext/%d", sr.extSeq)
	sr.extTargets[path] = externalMCPTarget{
		name:       srv.Name,
		url:        targetURL,
		viaSandbox: true,
	}
	return sr.baseURL + path
}

func (sr *sandboxRelay) buildSandboxForwardURL(guestURL *url.URL) string {
	base, err := url.Parse(sr.lease.entry.endpointURL)
	if err != nil {
		return ""
	}
	basePath := strings.TrimRight(base.Path, "/")
	basePath = strings.TrimSuffix(basePath, "/mcp")
	subPath := "/mcp"
	var rawQuery string
	if guestURL != nil {
		if p := strings.TrimSpace(guestURL.Path); p != "" && strings.HasPrefix(p, "/") && !strings.Contains(p, "..") {
			subPath = p
		}
		rawQuery = guestURL.RawQuery
	}
	base.Path = basePath + "/sortie-mcp" + subPath
	base.RawPath = ""
	base.RawQuery = rawQuery
	base.Fragment = ""
	return base.String()
}

func isGuestLoopbackMCPURL(u *url.URL) bool {
	if u == nil || u.Scheme != "http" {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return false
	}
	switch u.Port() {
	case "47800", "47802":
		return true
	default:
		return false
	}
}

func (sr *sandboxRelay) Close() {
	if sr == nil {
		return
	}
	sr.closeOnce.Do(func() {
		sr.ResetExternal()
		_ = sr.srv.Close()
		if tr, ok := sr.client.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
		if tr, ok := sr.extClient.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
		<-sr.done
	})
}

func (sr *sandboxRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/mcp" {
		sr.serveSandboxProxy(w, r, sr.lease.entry.endpointURL, false)
		return
	}
	sr.extMu.RLock()
	target, ok := sr.extTargets[r.URL.Path]
	sr.extMu.RUnlock()
	if ok {
		if target.viaSandbox {
			sr.serveSandboxProxy(w, r, target.url, true)
			return
		}
		sr.serveExternalMCP(w, r, target)
		return
	}
	http.NotFound(w, r)
}

func (sr *sandboxRelay) serveSandboxProxy(w http.ResponseWriter, r *http.Request, targetURL string, allowGet bool) {
	authHeader, ok := sr.lease.bearerHeader()
	if !ok {
		http.Error(w, "sandbox lease closed", http.StatusGone)
		return
	}
	if targetURL == "" {
		http.Error(w, "sandbox target unavailable", http.StatusBadGateway)
		return
	}
	sr.proxyMCPHTTP(w, r, sr.client, targetURL, []acpclient.HTTPHeader{{
		Name:  "Authorization",
		Value: authHeader,
	}}, allowGet, "sandboxmcp", "sandboxmcp unreachable")
}

func (sr *sandboxRelay) serveExternalMCP(w http.ResponseWriter, r *http.Request, target externalMCPTarget) {
	if err := sr.validateExternalMCPURL(target.url); err != nil {
		http.Error(w, "external mcp server forbidden", http.StatusForbidden)
		return
	}
	sr.proxyMCPHTTP(w, r, sr.extClient, target.url, target.headers, true, target.name, "declared mcp server unreachable")
}

func (sr *sandboxRelay) proxyMCPHTTP(
	w http.ResponseWriter,
	r *http.Request,
	client *http.Client,
	targetURL string,
	headers []acpclient.HTTPHeader,
	allowGet bool,
	targetLabel string,
	unreachableMsg string,
) {
	switch r.Method {
	case http.MethodPost, http.MethodDelete:
	case http.MethodGet:
		if !allowGet {
			w.Header().Set("Allow", "POST, DELETE")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
	default:
		allow := "POST, DELETE"
		if allowGet {
			allow = "GET, POST, DELETE"
		}
		w.Header().Set("Allow", allow)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxSandboxRelayBodyBytes)
	req, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, "bad relay request", http.StatusBadGateway)
		return
	}
	copyHeaders := []string{"Content-Type", "Accept", "Mcp-Session-Id"}
	if allowGet {
		copyHeaders = append(copyHeaders, "Last-Event-ID")
	}
	for _, hdr := range copyHeaders {
		if v := r.Header.Get(hdr); v != "" {
			req.Header.Set(hdr, v)
		}
	}
	for _, h := range headers {
		if h.Name != "" {
			req.Header.Set(h.Name, h.Value)
		}
	}

	resp, err := client.Do(req) // #nosec G704 -- targetURL is strictly validated internal sandbox or declared session MCP endpoint
	if err != nil {
		sr.log.Warn("acp-gateway relay: upstream request failed",
			slog.String("target", targetLabel),
			slog.String("mode", cmp.Or(sr.lease.entry.mode, "unknown")),
			slog.String("job_id", sr.lease.entry.key.JobID),
			slog.Uint64("attempt", sr.lease.entry.key.Attempt),
			slog.String("error", err.Error()),
		)
		http.Error(w, unreachableMsg, http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	for _, hdr := range []string{"Content-Type", "Mcp-Session-Id", "Cache-Control"} {
		if v := resp.Header.Get(hdr); v != "" {
			w.Header().Set(hdr, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, maxSandboxRelayBodyBytes))
}

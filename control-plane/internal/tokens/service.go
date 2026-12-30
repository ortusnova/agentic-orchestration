package tokens

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	tokenPrefix        = "ao_tok_" // #nosec G101 -- token format prefix, not a credential
	maxRequestBodySize = 64 << 10
)

// Config configures a control-plane attempt token [Service].
type Config struct {
	// ControlTokens supplies one or more bearer secrets authenticating internal
	// callers (control-plane services, egress, acp-gateway).
	ControlTokens []secret.Secret
	// ControlTokenFile optionally loads an additional control bearer secret from
	// disk. At least one non-empty control token is required (fail-closed).
	ControlTokenFile string
	// WorkerTokens optionally supplies least-privilege worker-fabric bearer
	// secrets admitted ONLY on POST /api/v1/tokens/mint (never revoke,
	// introspect, or forge-token).
	WorkerTokens []secret.Secret
	// Store persists active token hashes and grants. Defaults to NewMemoryStore().
	Store TokenStore
	// ForgeMinter optionally mints repository-scoped GitHub App installation
	// tokens on demand for POST /api/v1/tokens/forge-token. When nil, forge
	// hydration requests fail closed with HTTP 503.
	ForgeMinter ForgeMinter
	// DefaultTTL is the lifetime assigned when MintRequest.TTLSeconds == 0.
	// Defaults to DefaultTokenTTL (2h).
	DefaultTTL time.Duration
	// MaxTTL caps MintRequest.TTLSeconds. Defaults to DefaultMaxTokenTTL (24h).
	MaxTTL time.Duration
	// ForgeRefreshLeeway proactively refreshes cached GitHub App installation
	// tokens this far before expiry. Defaults to DefaultForgeRefreshLeeway (5m).
	ForgeRefreshLeeway time.Duration
	// Now optionally overrides the clock for deterministic tests.
	Now func() time.Time
	// Logger optionally records token lifecycle audit events (never raw tokens).
	Logger *slog.Logger
}

type cachedForgeTokens struct {
	tenantID  string
	sessionID string
	resp      ForgeTokenResponse
	expiresAt time.Time
}

// Service owns control-plane attempt-token minting, revocation, introspection,
// and HA-safe on-demand GitHub App forge token hydration.
type Service struct {
	controlDigests     [][sha256.Size]byte
	workerDigests      [][sha256.Size]byte
	store              TokenStore
	forgeMinter        ForgeMinter
	defaultTTL         time.Duration
	maxTTL             time.Duration
	forgeRefreshLeeway time.Duration
	nowFn              func() time.Time
	log                *slog.Logger

	forgeMu    sync.Mutex
	forgeCache map[[sha256.Size]byte]cachedForgeTokens
}

// NewService validates cfg and builds a ready token Service.
func NewService(cfg Config) (*Service, error) {
	var digests [][sha256.Size]byte
	for _, raw := range cfg.ControlTokens {
		if trimmed := strings.TrimSpace(raw.Expose()); trimmed != "" {
			digests = append(digests, sha256.Sum256([]byte(trimmed)))
		}
	}
	if path := strings.TrimSpace(cfg.ControlTokenFile); path != "" {
		b, err := os.ReadFile(path) // #nosec G304 -- operator-configured control token file
		if err != nil {
			return nil, fmt.Errorf("tokens: read control token file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return nil, fmt.Errorf("tokens: control token file %s is empty", path)
		}
		digests = append(digests, sha256.Sum256([]byte(tok)))
	}
	if len(digests) == 0 {
		return nil, errors.New("tokens: at least one control token or control_token_file is required")
	}
	var workerDigests [][sha256.Size]byte
	for _, raw := range cfg.WorkerTokens {
		if trimmed := strings.TrimSpace(raw.Expose()); trimmed != "" {
			workerDigests = append(workerDigests, sha256.Sum256([]byte(trimmed)))
		}
	}

	store := cfg.Store
	if store == nil {
		store = NewMemoryStore()
	}
	defaultTTL := cfg.DefaultTTL
	if defaultTTL <= 0 {
		defaultTTL = DefaultTokenTTL
	}
	maxTTL := cfg.MaxTTL
	if maxTTL <= 0 {
		maxTTL = DefaultMaxTokenTTL
	}
	if defaultTTL > maxTTL {
		defaultTTL = maxTTL
	}
	leeway := cfg.ForgeRefreshLeeway
	if leeway <= 0 {
		leeway = DefaultForgeRefreshLeeway
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	return &Service{
		controlDigests:     digests,
		workerDigests:      workerDigests,
		store:              store,
		forgeMinter:        cfg.ForgeMinter,
		defaultTTL:         defaultTTL,
		maxTTL:             maxTTL,
		forgeRefreshLeeway: leeway,
		nowFn:              nowFn,
		log:                log,
		forgeCache:         map[[sha256.Size]byte]cachedForgeTokens{},
	}, nil
}

// RegisterRoutes mounts the token endpoints on mux (ready for ao-control --role=control).
func (s *Service) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle(PathMint, s.MintAuthMiddleware(http.HandlerFunc(s.handleMint)))
	mux.Handle(PathRevoke, s.AuthMiddleware(http.HandlerFunc(s.handleRevoke)))
	mux.Handle(PathIntrospect, s.AuthMiddleware(http.HandlerFunc(s.handleIntrospect)))
	mux.Handle(PathForgeToken, s.AuthMiddleware(http.HandlerFunc(s.handleForgeToken)))
}

// ServeHTTP dispatches token API endpoints with internal bearer authentication.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case PathMint:
		s.MintAuthMiddleware(http.HandlerFunc(s.handleMint)).ServeHTTP(w, r)
	case PathRevoke:
		s.AuthMiddleware(http.HandlerFunc(s.handleRevoke)).ServeHTTP(w, r)
	case PathIntrospect:
		s.AuthMiddleware(http.HandlerFunc(s.handleIntrospect)).ServeHTTP(w, r)
	case PathForgeToken:
		s.AuthMiddleware(http.HandlerFunc(s.handleForgeToken)).ServeHTTP(w, r)
	default:
		http.NotFound(w, r)
	}
}

// MintAuthMiddleware admits control bearer tokens as well as dedicated
// least-privilege worker-fabric tokens strictly for POST /api/v1/tokens/mint.
func (s *Service) MintAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := bearerToken(r.Header.Get("Authorization"))
		if !s.authorized(tok) && !s.authorizedWorker(tok) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane"`)
			writeJSONError(w, http.StatusUnauthorized, "unauthorized", "control or worker bearer token required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// AuthMiddleware enforces constant-time internal bearer authentication.
func (s *Service) AuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := bearerToken(r.Header.Get("Authorization"))
		if !s.authorized(tok) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane"`)
			writeJSONError(w, http.StatusUnauthorized, "unauthorized", "control bearer token required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Service) authorized(tok string) bool {
	if tok == "" {
		return false
	}
	got := sha256.Sum256([]byte(tok))
	matched := 0
	for _, want := range s.controlDigests {
		matched |= subtle.ConstantTimeCompare(got[:], want[:])
	}
	return matched == 1
}

func (s *Service) authorizedWorker(tok string) bool {
	if tok == "" || len(s.workerDigests) == 0 {
		return false
	}
	got := sha256.Sum256([]byte(tok))
	matched := 0
	for _, want := range s.workerDigests {
		matched |= subtle.ConstantTimeCompare(got[:], want[:])
	}
	return matched == 1
}

// Mint validates req, generates a cryptographically random opaque attempt or
// session token, stores its SHA-256 hash and normalized Grant, and returns the
// raw token once.
func (s *Service) Mint(ctx context.Context, req MintRequest) (MintResponse, error) {
	grant, ttl, err := s.normalizeMintRequest(req)
	if err != nil {
		return MintResponse{}, err
	}

	rawBytes := make([]byte, 32)
	if _, err := rand.Read(rawBytes); err != nil {
		return MintResponse{}, fmt.Errorf("tokens: generate random token: %w", err)
	}
	rawToken := tokenPrefix + base64.RawURLEncoding.EncodeToString(rawBytes)
	hash := sha256.Sum256([]byte(rawToken))

	now := s.nowFn().UTC()
	exp := now.Add(ttl)
	grant.ExpiresAt = exp

	if err := s.store.Put(ctx, TokenRecord{
		Hash:      hash,
		Grant:     grant,
		CreatedAt: now,
		ExpiresAt: exp,
	}); err != nil {
		return MintResponse{}, fmt.Errorf("tokens: persist token: %w", err)
	}

	s.log.Info("attempt token minted",
		slog.String("tenant_id", grant.TenantID),
		slog.String("job", grant.Job),
		slog.Uint64("attempt", grant.Attempt),
		slog.String("flow", grant.Flow),
		slog.String("session_id", grant.SessionID),
		slog.Bool("has_forge_grant", grant.Forge != nil && len(grant.Forge.Repositories) > 0),
	)

	return MintResponse{
		Token:     rawToken,
		ExpiresAt: exp,
		Grant:     grant.Clone(),
	}, nil
}

func (s *Service) resolveTenantID(raw string) (string, error) {
	tid := domain.TenantID(raw).Normalized()
	if tid == "" {
		return "", fmt.Errorf("%w: tenant_id is required", ErrInvalidRequest)
	}
	if err := tid.Validate(); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	return string(tid), nil
}

func (s *Service) normalizeMintRequest(req MintRequest) (Grant, time.Duration, error) {
	tenantID, err := s.resolveTenantID(req.TenantID)
	if err != nil {
		return Grant{}, 0, err
	}
	flow := strings.ToLower(strings.TrimSpace(req.Flow))
	if !flowNameRe.MatchString(flow) {
		return Grant{}, 0, fmt.Errorf("%w: invalid flow %q", ErrInvalidRequest, req.Flow)
	}
	job := strings.TrimSpace(req.Job)
	sessionID := strings.TrimSpace(req.SessionID)
	principal := strings.TrimSpace(req.Principal)

	if flow == "session" {
		if sessionID == "" || principal == "" {
			return Grant{}, 0, fmt.Errorf("%w: session flow requires session_id and principal", ErrInvalidRequest)
		}
	} else if job == "" || req.Attempt == 0 {
		return Grant{}, 0, fmt.Errorf("%w: flow %q requires non-empty job and positive attempt", ErrInvalidRequest, flow)
	}

	if req.SpawnDepth < 0 {
		return Grant{}, 0, fmt.Errorf("%w: spawn_depth must be non-negative", ErrInvalidRequest)
	}
	if req.SessionMaxUSD < 0 || req.SessionMaxTokens < 0 || req.PrincipalMaxUSD < 0 || req.PrincipalMaxTokens < 0 {
		return Grant{}, 0, fmt.Errorf("%w: budget ceilings must be non-negative", ErrInvalidRequest)
	}

	ttl := s.defaultTTL
	if req.TTLSeconds < 0 {
		return Grant{}, 0, fmt.Errorf("%w: ttl_seconds must be positive", ErrInvalidRequest)
	}
	if req.TTLSeconds > 0 {
		ttl = time.Duration(req.TTLSeconds) * time.Second
		if ttl > s.maxTTL {
			return Grant{}, 0, fmt.Errorf("%w: ttl_seconds %d exceeds max %d", ErrInvalidRequest, req.TTLSeconds, int64(s.maxTTL/time.Second))
		}
	}

	var allowedMCP []string
	for _, m := range req.AllowedMCP {
		if trimmed := strings.TrimSpace(m); trimmed != "" && !slices.Contains(allowedMCP, trimmed) {
			allowedMCP = append(allowedMCP, trimmed)
		}
	}

	forgeGrant, err := NormalizeForgeGrant(req.Forge)
	if err != nil {
		return Grant{}, 0, err
	}
	if forgeGrant != nil && (job == "" || req.Attempt == 0) {
		return Grant{}, 0, fmt.Errorf("%w: forge grants require non-empty job and positive attempt", ErrInvalidRequest)
	}

	return Grant{
		TenantID:           tenantID,
		Job:                job,
		Attempt:            req.Attempt,
		Flow:               flow,
		WorkstreamID:       strings.TrimSpace(req.WorkstreamID),
		WorkClass:          strings.TrimSpace(req.WorkClass),
		SpawnDepth:         req.SpawnDepth,
		AllowedMCP:         allowedMCP,
		Principal:          principal,
		DelegatedBy:        strings.TrimSpace(req.DelegatedBy),
		SessionID:          sessionID,
		SessionMode:        strings.TrimSpace(req.SessionMode),
		SessionMaxUSD:      req.SessionMaxUSD,
		SessionMaxTokens:   req.SessionMaxTokens,
		PrincipalMaxUSD:    req.PrincipalMaxUSD,
		PrincipalMaxTokens: req.PrincipalMaxTokens,
		Forge:              forgeGrant,
	}, ttl, nil
}

// Revoke invalidates tokens matching req (by token, job [+ attempt], or
// session_id) and evicts any cached forge installation tokens immediately.
func (s *Service) Revoke(ctx context.Context, req RevokeRequest) (RevokeResponse, error) {
	tok := strings.TrimSpace(req.Token)
	job := strings.TrimSpace(req.Job)
	sess := strings.TrimSpace(req.SessionID)

	selectors := 0
	if tok != "" {
		selectors++
	}
	if job != "" {
		selectors++
	}
	if sess != "" {
		selectors++
	}
	if selectors != 1 {
		return RevokeResponse{}, fmt.Errorf("%w: revoke requires exactly one of token, job, or session_id", ErrInvalidRequest)
	}
	if req.Attempt > 0 && job == "" {
		return RevokeResponse{}, fmt.Errorf("%w: attempt requires job", ErrInvalidRequest)
	}

	var (
		n        int
		err      error
		tenantID string
	)
	switch {
	case tok != "":
		hash := sha256.Sum256([]byte(tok))
		tenantID, err = s.resolveTenantID(req.TenantID)
		if err != nil {
			return RevokeResponse{}, err
		}
		rec, lookupErr := s.store.Lookup(ctx, hash, s.nowFn().UTC())
		if lookupErr != nil {
			return RevokeResponse{}, fmt.Errorf("tokens: revoke: %w", lookupErr)
		}
		if rec == nil {
			s.evictForgeHash(hash)
			return RevokeResponse{Revoked: 0}, nil
		}
		if rec.Grant.TenantID != tenantID {
			return RevokeResponse{Revoked: 0}, nil
		}
		n, err = s.store.RevokeByHash(ctx, hash)
		s.evictForgeHash(hash)
	case job != "":
		tenantID, err = s.resolveTenantID(req.TenantID)
		if err != nil {
			return RevokeResponse{}, err
		}
		n, err = s.store.RevokeByJob(ctx, tenantID, job, req.Attempt)
		s.evictForgeJob(tenantID, job, req.Attempt)
	default:
		tenantID, err = s.resolveTenantID(req.TenantID)
		if err != nil {
			return RevokeResponse{}, err
		}
		n, err = s.store.RevokeBySession(ctx, tenantID, sess)
		s.evictForgeSession(tenantID, sess)
	}
	if err != nil {
		return RevokeResponse{}, fmt.Errorf("tokens: revoke: %w", err)
	}

	s.log.Info("attempt tokens revoked",
		slog.String("tenant_id", tenantID),
		slog.String("job", job),
		slog.Uint64("attempt", req.Attempt),
		slog.String("session_id", sess),
		slog.Int("revoked", n),
	)
	return RevokeResponse{Revoked: n}, nil
}

// Introspect returns the Grant for an active, unexpired token, or (nil, nil)
// when unknown, expired, or revoked.
func (s *Service) Introspect(ctx context.Context, rawToken string) (*Grant, error) {
	tok := strings.TrimSpace(rawToken)
	if tok == "" {
		return nil, nil
	}
	hash := sha256.Sum256([]byte(tok))
	rec, err := s.store.Lookup(ctx, hash, s.nowFn().UTC())
	if err != nil {
		return nil, err
	}
	if rec == nil {
		s.evictForgeHash(hash)
		return nil, nil
	}
	grant := rec.Grant.Clone()
	return &grant, nil
}

// ForgeTokens hydrates (or returns cached) repository-scoped GitHub App
// installation access tokens for an active attempt token. Any replica of an HA
// egress Deployment may call this on demand without stateful push registration.
// Revoked or expired attempt tokens always fail closed with ErrTokenNotFound.
func (s *Service) ForgeTokens(ctx context.Context, rawToken string) (*ForgeTokenResponse, error) {
	tok := strings.TrimSpace(rawToken)
	if tok == "" {
		return nil, ErrTokenNotFound
	}
	hash := sha256.Sum256([]byte(tok))
	now := s.nowFn().UTC()

	rec, err := s.store.Lookup(ctx, hash, now)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		s.evictForgeHash(hash)
		return nil, ErrTokenNotFound
	}
	if rec.Grant.Forge == nil || len(rec.Grant.Forge.Repositories) == 0 {
		return nil, ErrNoForgeGrant
	}
	if s.forgeMinter == nil {
		return nil, fmt.Errorf("%w: github app minter is not configured", ErrForgeUnavailable)
	}

	s.forgeMu.Lock()
	if cached, ok := s.forgeCache[hash]; ok && now.Add(s.forgeRefreshLeeway).Before(cached.expiresAt) {
		resp := cloneForgeTokenResponse(cached.resp)
		s.forgeMu.Unlock()
		return &resp, nil
	}
	s.forgeMu.Unlock()

	repos := make([]MintedForgeRepository, 0, len(rec.Grant.Forge.Repositories))
	earliestExp := rec.ExpiresAt
	mintCtx := ForgeMintContext{
		TenantID:  rec.Grant.TenantID,
		Principal: rec.Grant.Principal,
	}
	isSessionFlow := rec.Grant.Flow == "session"
	if isSessionFlow && (strings.TrimSpace(mintCtx.TenantID) == "" || strings.TrimSpace(mintCtx.Principal) == "") {
		return nil, fmt.Errorf("%w: session forge hydration requires verified tenant and principal", ErrForgeUnavailable)
	}
	for _, rg := range rec.Grant.Forge.Repositories {
		var (
			minted MintedForgeToken
			err    error
		)
		if cm, ok := s.forgeMinter.(ContextualForgeMinter); ok {
			minted, err = cm.MintRepositoryTokenForContext(ctx, mintCtx, rg)
		} else if isSessionFlow {
			return nil, fmt.Errorf("%w: session forge hydration requires tenant- and principal-scoped forge minter", ErrForgeUnavailable)
		} else {
			minted, err = s.forgeMinter.MintRepositoryToken(ctx, rg)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: mint %s: %w", ErrForgeUnavailable, rg.Repository, err)
		}
		exp := minted.ExpiresAt.UTC()
		if earliestExp.IsZero() || exp.Before(earliestExp) {
			earliestExp = exp
		}
		repos = append(repos, MintedForgeRepository{
			Repository:  rg.Repository,
			Access:      rg.Access,
			Permissions: maps.Clone(rg.Permissions),
			Token:       minted.Token,
			ExpiresAt:   exp,
		})
	}

	// Re-check liveness right before caching/returning so a concurrent revoke
	// during the upstream GitHub call cannot resurrect a revoked attempt.
	stillLive, err := s.store.Lookup(ctx, hash, s.nowFn().UTC())
	if err != nil {
		return nil, err
	}
	if stillLive == nil {
		s.evictForgeHash(hash)
		return nil, ErrTokenNotFound
	}

	resp := ForgeTokenResponse{
		Job:          rec.Grant.Job,
		Attempt:      rec.Grant.Attempt,
		ExpiresAt:    earliestExp,
		Repositories: repos,
	}

	s.forgeMu.Lock()
	s.forgeCache[hash] = cachedForgeTokens{
		tenantID:  rec.Grant.TenantID,
		sessionID: rec.Grant.SessionID,
		resp:      cloneForgeTokenResponse(resp),
		expiresAt: earliestExp,
	}
	s.forgeMu.Unlock()

	s.log.Info("forge installation tokens hydrated",
		slog.String("tenant_id", rec.Grant.TenantID),
		slog.String("job", resp.Job),
		slog.Uint64("attempt", resp.Attempt),
		slog.Int("repositories", len(resp.Repositories)),
	)
	return &resp, nil
}

// SweepExpired removes expired tokens and stale cached forge entries.
func (s *Service) SweepExpired(ctx context.Context) (int, error) {
	now := s.nowFn().UTC()
	n, err := s.store.SweepExpired(ctx, now)
	s.forgeMu.Lock()
	for k, v := range s.forgeCache {
		if !now.Before(v.expiresAt) {
			delete(s.forgeCache, k)
		}
	}
	s.forgeMu.Unlock()
	return n, err
}

func (s *Service) evictForgeHash(hash [sha256.Size]byte) {
	s.forgeMu.Lock()
	delete(s.forgeCache, hash)
	s.forgeMu.Unlock()
}

func (s *Service) evictForgeJob(tenantID, job string, attempt uint64) {
	s.forgeMu.Lock()
	for k, v := range s.forgeCache {
		if v.tenantID != tenantID || v.resp.Job != job {
			continue
		}
		if attempt > 0 && v.resp.Attempt != attempt {
			continue
		}
		delete(s.forgeCache, k)
	}
	s.forgeMu.Unlock()
}

func (s *Service) evictForgeSession(tenantID, sessionID string) {
	s.forgeMu.Lock()
	for k, v := range s.forgeCache {
		if v.tenantID == tenantID && v.sessionID == sessionID {
			delete(s.forgeCache, k)
		}
	}
	s.forgeMu.Unlock()
}

func cloneForgeTokenResponse(in ForgeTokenResponse) ForgeTokenResponse {
	out := ForgeTokenResponse{
		Job:          in.Job,
		Attempt:      in.Attempt,
		ExpiresAt:    in.ExpiresAt,
		Repositories: make([]MintedForgeRepository, len(in.Repositories)),
	}
	for i, r := range in.Repositories {
		out.Repositories[i] = MintedForgeRepository{
			Repository:  r.Repository,
			Access:      r.Access,
			Permissions: maps.Clone(r.Permissions),
			Token:       r.Token,
			ExpiresAt:   r.ExpiresAt,
		}
	}
	return out
}

func (s *Service) handleMint(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST only")
		return
	}
	var req MintRequest
	if err := decodeStrictJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	resp, err := s.Mint(r.Context(), req)
	if err != nil {
		if errors.Is(err, ErrInvalidRequest) {
			writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "mint_failed", "failed to mint token")
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Service) handleRevoke(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST only")
		return
	}
	var req RevokeRequest
	if err := decodeStrictJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	resp, err := s.Revoke(r.Context(), req)
	if err != nil {
		if errors.Is(err, ErrInvalidRequest) {
			writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "revoke_failed", "failed to revoke token")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Service) handleIntrospect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST only")
		return
	}
	var req IntrospectRequest
	if err := decodeStrictJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	grant, err := s.Introspect(r.Context(), req.Token)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "introspect_unavailable", "token store unavailable")
		return
	}
	if grant == nil {
		writeJSONError(w, http.StatusNotFound, "token_not_found", "unknown, expired, or revoked token")
		return
	}
	writeJSON(w, http.StatusOK, grant)
}

func (s *Service) handleForgeToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST only")
		return
	}
	var req ForgeTokenRequest
	if err := decodeStrictJSON(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	resp, err := s.ForgeTokens(r.Context(), req.Token)
	if err != nil {
		switch {
		case errors.Is(err, ErrTokenNotFound):
			writeJSONError(w, http.StatusNotFound, "token_not_found", "unknown, expired, or revoked token")
		case errors.Is(err, ErrNoForgeGrant):
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, ErrForgeUnavailable):
			s.log.Warn("forge token hydration failed", slog.String("error", err.Error()))
			writeJSONError(w, http.StatusServiceUnavailable, "forge_unavailable", "forge token minting unavailable")
		default:
			writeJSONError(w, http.StatusInternalServerError, "forge_error", "failed to hydrate forge tokens")
		}
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func decodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodySize)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after JSON body")
	}
	return nil
}

func bearerToken(header string) string {
	const prefix = "Bearer "
	if len(header) > len(prefix) && strings.EqualFold(header[:len(prefix)], prefix) {
		return strings.TrimSpace(header[len(prefix):])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{
		"error":   code,
		"message": msg,
	})
}

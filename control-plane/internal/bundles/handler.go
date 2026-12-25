package bundles

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
)

// HandlerConfig configures the authenticated HTTP handler serving
// /api/v1/bundles/{key}, /api/v1/checkpoints/{key}, and tenant-scoped
// acp-broker cross-worker transcript & snapshot endpoints in ao-control.
type HandlerConfig struct {
	// Store is the backing LocalStore or S3Store (required).
	Store Store
	// AuthTokens lists static control bearer secrets authenticating callers.
	AuthTokens []string
	// AuthTokenFile optionally loads an additional control bearer secret.
	AuthTokenFile string
	// StaticTokenTenantID optionally pins static AuthTokens/AuthTokenFile to a
	// specific tenant. Defaults to DefaultTenantID when MultiTenant is false.
	// In MultiTenant mode, static tokens without StaticTokenTenantID fail closed.
	StaticTokenTenantID string
	// IntrospectGrant validates dynamic worker attempt/session bearer tokens
	// and returns verified grant metadata including TenantID.
	IntrospectGrant func(ctx context.Context, token string) (GrantInfo, error)
	// Introspect optionally validates dynamic worker attempt/session bearer
	// tokens (returning true when the token is live and authorized). Preserved
	// for single-tenant backward compatibility; MultiTenant mode requires
	// IntrospectGrant with a non-empty verified TenantID.
	Introspect func(ctx context.Context, token string) (bool, error)
	// MultiTenant enforces fail-closed tenant binding on every request.
	MultiTenant bool
	// DefaultTenantID is used when MultiTenant is false and a credential has no
	// explicit tenant binding (defaults to DefaultTenantID).
	DefaultTenantID string
	// MaxUploadBytes bounds HTTP request upload size (defaults to DefaultMaxObjectBytes).
	MaxUploadBytes int64
	// SeedOnDemand optionally materializes a missing bundle object (such as
	// "<workstream>/seed.bundle") into Store before handleGet returns 404.
	// Returning (true, nil) signals handleGet to re-read key from Store;
	// returning (false, nil) leaves the standard 404 behavior unchanged.
	SeedOnDemand func(ctx context.Context, key string, query url.Values) (bool, error)
	// Logger optionally logs bundle/checkpoint storage operations.
	Logger *slog.Logger
}

type refCountedMutex struct {
	mu   sync.Mutex
	refs int
}

// Handler serves authenticated PUT/GET/HEAD/DELETE operations under
// /api/v1/bundles/ and /api/v1/checkpoints/, as well as tenant-scoped
// acp-broker cross-worker transcript (/v1/workstreams/*) and snapshot
// (/v1/snapshots*) routes.
type Handler struct {
	store               Store
	authDigests         [][sha256.Size]byte
	staticTokenTenantID string
	introspectGrant     func(ctx context.Context, token string) (GrantInfo, error)
	introspect          func(ctx context.Context, token string) (bool, error)
	multiTenant         bool
	defaultTenantID     string
	maxUploadBytes      int64
	seedOnDemand        func(ctx context.Context, key string, query url.Values) (bool, error)
	log                 *slog.Logger

	txLocksMu sync.Mutex
	txLocks   map[string]*refCountedMutex
}

// NewHandler validates cfg and returns a ready Handler. Fails closed when Store
// is nil or no authentication mechanism is configured.
func NewHandler(cfg HandlerConfig) (*Handler, error) {
	if cfg.Store == nil {
		return nil, errors.New("bundles: store is required")
	}
	var digests [][sha256.Size]byte
	for _, raw := range cfg.AuthTokens {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			digests = append(digests, sha256.Sum256([]byte(trimmed)))
		}
	}
	if path := strings.TrimSpace(cfg.AuthTokenFile); path != "" {
		b, err := os.ReadFile(path) // #nosec G304 -- operator-configured auth token file
		if err != nil {
			return nil, fmt.Errorf("bundles: read auth token file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return nil, fmt.Errorf("bundles: auth token file %s is empty", path)
		}
		digests = append(digests, sha256.Sum256([]byte(tok)))
	}
	if len(digests) == 0 && cfg.Introspect == nil && cfg.IntrospectGrant == nil {
		return nil, errors.New("bundles: at least one auth token, auth_token_file, or introspect hook is required")
	}
	defaultTenant := strings.TrimSpace(cfg.DefaultTenantID)
	if !cfg.MultiTenant && defaultTenant == "" {
		defaultTenant = DefaultTenantID
	}
	if defaultTenant != "" {
		if _, err := SanitizeTenantID(defaultTenant); err != nil {
			return nil, fmt.Errorf("bundles: invalid default_tenant_id: %w", err)
		}
	}
	staticTenant := strings.TrimSpace(cfg.StaticTokenTenantID)
	if staticTenant != "" {
		if _, err := SanitizeTenantID(staticTenant); err != nil {
			return nil, fmt.Errorf("bundles: invalid static_token_tenant_id: %w", err)
		}
	} else if !cfg.MultiTenant {
		staticTenant = defaultTenant
	}
	maxBytes := cfg.MaxUploadBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxObjectBytes
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Handler{
		store:               cfg.Store,
		authDigests:         digests,
		staticTokenTenantID: staticTenant,
		introspectGrant:     cfg.IntrospectGrant,
		introspect:          cfg.Introspect,
		multiTenant:         cfg.MultiTenant,
		defaultTenantID:     defaultTenant,
		maxUploadBytes:      maxBytes,
		seedOnDemand:        cfg.SeedOnDemand,
		log:                 log,
		txLocks:             make(map[string]*refCountedMutex),
	}, nil
}

// RegisterRoutes mounts /api/v1/bundles/, /api/v1/checkpoints/, and the
// tenant-scoped acp-broker cross-worker transcript & snapshot routes on mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle(BundlesPrefix, h)
	mux.Handle(CheckpointsPrefix, h)
	h.RegisterACPRoutes(mux)
}

// ServeHTTP authenticates and dispatches requests under /api/v1/bundles/ and
// /api/v1/checkpoints/.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	r = r.WithContext(ContextWithTenant(r.Context(), tenantID))
	ns, key, ok := parseRouteKey(r)
	if !ok {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", "invalid bundle or checkpoint path")
		return
	}

	switch r.Method {
	case http.MethodPut:
		h.handlePut(w, r, ns, key)
	case http.MethodGet:
		h.handleGet(w, r, ns, key)
	case http.MethodHead:
		h.handleHead(w, r, ns, key)
	case http.MethodDelete:
		h.handleDelete(w, r, ns, key)
	default:
		w.Header().Set("Allow", "GET, HEAD, PUT, DELETE")
		writeHandlerError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET, HEAD, PUT, or DELETE only")
	}
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) (string, bool) {
	tok := parseBearer(r.Header.Get("Authorization"))
	if tok == "" {
		w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane"`)
		writeHandlerError(w, http.StatusUnauthorized, "unauthorized", "bearer token required")
		return "", false
	}
	if len(h.authDigests) > 0 {
		got := sha256.Sum256([]byte(tok))
		matched := 0
		for _, want := range h.authDigests {
			matched |= subtle.ConstantTimeCompare(got[:], want[:])
		}
		if matched == 1 {
			tid := h.staticTokenTenantID
			if tid == "" && !h.multiTenant {
				tid = h.defaultTenantID
			}
			if h.multiTenant && tid == "" {
				writeHandlerError(w, http.StatusForbidden, "tenant_required", "static bearer token is not bound to a verified tenant in multi-tenant mode")
				return "", false
			}
			if tid != "" {
				if _, err := SanitizeTenantID(tid); err != nil {
					writeHandlerError(w, http.StatusForbidden, "invalid_tenant", "invalid tenant binding")
					return "", false
				}
			}
			return tid, true
		}
	}
	if h.introspectGrant != nil {
		grant, err := h.introspectGrant(r.Context(), tok)
		if err != nil {
			w.Header().Set("Retry-After", "1")
			writeHandlerError(w, http.StatusServiceUnavailable, "auth_unavailable", "token introspection unavailable")
			return "", false
		}
		if grant.Active {
			tid := strings.TrimSpace(grant.TenantID)
			if tid == "" && !h.multiTenant {
				tid = h.defaultTenantID
			}
			if h.multiTenant && tid == "" {
				writeHandlerError(w, http.StatusForbidden, "tenant_required", "token grant missing verified tenant_id in multi-tenant mode")
				return "", false
			}
			if tid != "" {
				clean, err := SanitizeTenantID(tid)
				if err != nil {
					writeHandlerError(w, http.StatusForbidden, "invalid_tenant", "token grant carries invalid tenant_id")
					return "", false
				}
				tid = clean
			}
			return tid, true
		}
	}
	if h.introspect != nil {
		ok, err := h.introspect(r.Context(), tok)
		if err != nil {
			w.Header().Set("Retry-After", "1")
			writeHandlerError(w, http.StatusServiceUnavailable, "auth_unavailable", "token introspection unavailable")
			return "", false
		}
		if ok {
			if h.multiTenant {
				writeHandlerError(w, http.StatusForbidden, "tenant_required", "tenant-unaware introspect hook cannot authorize multi-tenant requests")
				return "", false
			}
			return h.defaultTenantID, true
		}
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane"`)
	writeHandlerError(w, http.StatusUnauthorized, "unauthorized", "invalid or expired bearer token")
	return "", false
}

func parseRouteKey(r *http.Request) (Namespace, string, bool) {
	rawEscaped := r.URL.EscapedPath()
	lower := strings.ToLower(rawEscaped)
	if strings.Contains(lower, "%2e") || strings.Contains(lower, "%2f") ||
		strings.Contains(lower, "%5c") || strings.Contains(lower, "%00") ||
		strings.Contains(rawEscaped, "//") || strings.Contains(rawEscaped, `\`) ||
		strings.Contains(rawEscaped, "..") {
		return "", "", false
	}

	var (
		ns     Namespace
		rawKey string
	)
	switch {
	case strings.HasPrefix(r.URL.Path, BundlesPrefix):
		ns = NamespaceBundles
		rawKey = strings.TrimPrefix(r.URL.Path, BundlesPrefix)
	case strings.HasPrefix(r.URL.Path, CheckpointsPrefix):
		ns = NamespaceCheckpoints
		rawKey = strings.TrimPrefix(r.URL.Path, CheckpointsPrefix)
	default:
		return "", "", false
	}
	cleanKey, err := SanitizeKey(rawKey)
	if err != nil {
		return "", "", false
	}
	return ns, cleanKey, true
}

func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request, ns Namespace, key string) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxUploadBytes+1)
	meta, err := h.store.Put(r.Context(), ns, key, r.Body, PutOptions{
		ContentType:    r.Header.Get("Content-Type"),
		ExpectedSHA256: r.Header.Get(HeaderContentSHA256),
		MaxBytes:       h.maxUploadBytes,
	})
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) || errors.Is(err, ErrTooLarge) {
			writeHandlerError(w, http.StatusRequestEntityTooLarge, "too_large", "upload exceeds maximum allowed size")
			return
		}
		h.writeStoreError(w, err)
		return
	}
	h.log.Info("bundle object stored",
		slog.String("namespace", string(meta.Namespace)),
		slog.String("key", meta.Key),
		slog.Int64("size", meta.Size),
		slog.String("sha256", meta.SHA256),
	)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if meta.SHA256 != "" {
		w.Header().Set(HeaderContentSHA256, meta.SHA256)
		w.Header().Set("ETag", `"`+meta.SHA256+`"`)
	}
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(meta)
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request, ns Namespace, key string) {
	rc, meta, err := h.store.Get(r.Context(), ns, key)
	if errors.Is(err, ErrNotFound) && ns == NamespaceBundles && h.seedOnDemand != nil {
		seeded, seedErr := h.seedOnDemand(r.Context(), key, r.URL.Query())
		if seedErr != nil {
			h.log.Warn("on-demand seed bundle generation failed",
				slog.String("key", key),
				slog.String("error", seedErr.Error()),
			)
			writeHandlerError(w, http.StatusBadGateway, "seed_bundle_failed", seedErr.Error())
			return
		}
		if seeded {
			rc, meta, err = h.store.Get(r.Context(), ns, key)
		}
	}
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	defer func() { _ = rc.Close() }()

	setObjectHeaders(w, meta)
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, rc); err != nil {
		h.log.Warn("bundle object stream failed",
			slog.String("namespace", string(ns)),
			slog.String("key", key),
			slog.String("error", err.Error()),
		)
	}
}

func (h *Handler) handleHead(w http.ResponseWriter, r *http.Request, ns Namespace, key string) {
	meta, err := h.store.Head(r.Context(), ns, key)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	setObjectHeaders(w, meta)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request, ns Namespace, key string) {
	if err := h.store.Delete(r.Context(), ns, key); err != nil {
		h.writeStoreError(w, err)
		return
	}
	h.log.Info("bundle object deleted",
		slog.String("namespace", string(ns)),
		slog.String("key", key),
	)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrInvalidKey):
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
	case errors.Is(err, ErrNotFound):
		writeHandlerError(w, http.StatusNotFound, "not_found", "object not found")
	case errors.Is(err, ErrTooLarge):
		writeHandlerError(w, http.StatusRequestEntityTooLarge, "too_large", "upload exceeds maximum allowed size")
	case errors.Is(err, ErrIntegrityMismatch):
		writeHandlerError(w, http.StatusUnprocessableEntity, "integrity_mismatch", err.Error())
	default:
		h.log.Warn("bundle store operation failed", slog.String("error", err.Error()))
		writeHandlerError(w, http.StatusInternalServerError, "store_error", "bundle storage error")
	}
}

func setObjectHeaders(w http.ResponseWriter, meta ObjectMeta) {
	ct := meta.ContentType
	if ct == "" {
		ct = DefaultContentType
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", "no-store")
	if meta.Size >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	}
	if meta.SHA256 != "" {
		w.Header().Set(HeaderContentSHA256, meta.SHA256)
		w.Header().Set("ETag", `"`+meta.SHA256+`"`)
	}
}

func parseBearer(header string) string {
	const prefix = "Bearer "
	if len(header) > len(prefix) && strings.EqualFold(header[:len(prefix)], prefix) {
		return strings.TrimSpace(header[len(prefix):])
	}
	return ""
}

func writeHandlerError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":   code,
		"message": msg,
	})
}

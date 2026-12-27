package workstream

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	// EventIntakePath is the canonical internal control-plane event intake route.
	EventIntakePath = "/v1/events/intake"

	// DefaultIntakeCooldown is the default per-(source, fingerprint) suppression window.
	DefaultIntakeCooldown = 5 * time.Minute

	// DefaultIntakeMaxBodyBytes bounds incoming webhook payloads.
	DefaultIntakeMaxBodyBytes int64 = 1 << 20 // 1 MiB

	// DefaultMaxDedupeEntries caps tracked (source, fingerprint) keys in memory.
	DefaultMaxDedupeEntries = 10_000
)

// EventSource identifies the origin system of an intake event.
type EventSource string

const (
	SourceOpenObserve EventSource = "openobserve"
	SourceGitHub      EventSource = "github"
	SourceForgejo     EventSource = "forgejo"
	SourceHatchet     EventSource = "hatchet"
	SourceCron        EventSource = "cron"
)

// EventType is the canonical normalized event type forwarded to Hatchet.
type EventType string

const (
	EventAlertFired          EventType = "alert.fired"
	EventAlertResolved       EventType = "alert.resolved"
	EventPRMerged            EventType = "pr.merged"
	EventCIFailed            EventType = "ci.failed"
	EventWorkstreamCompleted EventType = "workstream.completed"
	EventWorkstreamFailed    EventType = "workstream.failed"
	EventCronTriggered       EventType = "cron.triggered"
)

// Valid reports whether t is a supported canonical EventType.
func (t EventType) Valid() bool {
	switch t {
	case EventAlertFired, EventAlertResolved, EventPRMerged, EventCIFailed,
		EventWorkstreamCompleted, EventWorkstreamFailed, EventCronTriggered:
		return true
	default:
		return false
	}
}

// Valid reports whether s is a supported canonical EventSource.
func (s EventSource) Valid() bool {
	switch s {
	case SourceOpenObserve, SourceGitHub, SourceForgejo, SourceHatchet, SourceCron:
		return true
	default:
		return false
	}
}

// NormalizedEvent is the canonical event produced by the intake normalizer.
type NormalizedEvent struct {
	TenantID     string            `json:"tenant_id,omitempty"`
	EventID      string            `json:"event_id"`
	EventType    EventType         `json:"event_type"`
	Source       EventSource       `json:"source"`
	Fingerprint  string            `json:"fingerprint"`
	Trigger      workclass.Trigger `json:"trigger"`
	OccurredAt   time.Time         `json:"occurred_at"`
	ReceivedAt   time.Time         `json:"received_at"`
	Repo         string            `json:"repo,omitempty"`
	WorkstreamID string            `json:"workstream_id,omitempty"`
	WorkClassID  string            `json:"workclass_id,omitempty"`
	Severity     string            `json:"severity,omitempty"`
	Summary      string            `json:"summary,omitempty"`
	Correlation  CorrelationMeta   `json:"correlation"`
	Payload      map[string]any    `json:"payload,omitempty"`
}

// IntakeConfig configures the authenticated internal POST /v1/events/intake handler.
type IntakeConfig struct {
	// Token is an inline bearer token for authenticating internal webhook callers.
	Token secret.Secret
	// TokenFile is a path to a secret file holding a bearer token.
	TokenFile string
	// Tokens allows configuring multiple valid bearer tokens (e.g. during rotation).
	Tokens []secret.Secret
	// TokenTenant optionally pins configured static bearer tokens (Token /
	// TokenFile / Tokens) to an explicit validated tenant ID (e.g. for
	// OpenObserve SRE alert destinations or internal CronJobs). When empty,
	// static intake tokens fail closed 403 unless request context carries a
	// verified tenant ID.
	TokenTenant string
	// UseControlToken instructs the hosting Gate to accept its control token when
	// no dedicated intake bearer token or mTLS policy was configured.
	UseControlToken bool
	// Introspect optionally validates tenant-scoped bearer tokens via control-plane
	// token introspection (required for tenant-scoped bearer intake).
	Introspect IntrospectFunc
	// AllowedFlows optionally restricts introspected tokens to specific flows.
	AllowedFlows []string

	// AllowMTLS enables verifying peer TLS client certificates as an authentication
	// mechanism.
	AllowMTLS bool
	// RequireMTLS requires a verified mTLS client certificate on every request.
	// When combined with bearer tokens, both mTLS and bearer auth must succeed.
	RequireMTLS bool
	// ClientCAs is an optional CA pool used to verify r.TLS.PeerCertificates when
	// the TLS listener did not populate r.TLS.VerifiedChains.
	ClientCAs *x509.CertPool
	// AllowedMTLSIdentities optionally restricts verified client certificates to
	// specific DNS SANs, URI SANs, or CommonNames. Empty allows any verified cert.
	AllowedMTLSIdentities []string
	// MTLSTenantMap optionally maps verified client certificate identities (DNS
	// SAN, URI SAN, CommonName, or OrganizationalUnit) to an authoritative tenant
	// identifier for mTLS-only multi-tenant event intake.
	MTLSTenantMap map[string]string

	// Cooldown sets the per-(source, fingerprint) duplicate suppression window.
	// Zero defaults to DefaultIntakeCooldown (5m).
	Cooldown time.Duration
	// MaxDedupeEntries caps the deduplication table size (default 10,000).
	MaxDedupeEntries int
	// MaxBodyBytes caps incoming request body size (default 1 MiB).
	MaxBodyBytes int64
	// DeployEnv is stamped onto emitted CorrelationMeta when set.
	DeployEnv string

	// Emitter receives normalized, deduplicated events for forwarding to Hatchet.
	Emitter HatchetEventEmitter
	// OnEvent is an optional callback invoked after an event is emitted (for
	// example, to release active workstream tracking on completion callbacks).
	OnEvent func(ctx context.Context, ev NormalizedEvent)

	// Now overrides the clock for deterministic tests (defaults to time.Now).
	Now func() time.Time
	// Logger receives structured intake logs.
	Logger *slog.Logger
}

// IntakeResponse is the JSON body returned by POST /v1/events/intake.
type IntakeResponse struct {
	Status          string           `json:"status"` // "emitted", "suppressed", "ignored", "batch"
	Deduplicated    bool             `json:"deduplicated,omitempty"`
	SuppressedCount int              `json:"suppressed_count,omitempty"`
	CooldownUntil   *time.Time       `json:"cooldown_until,omitempty"`
	EventID         string           `json:"event_id,omitempty"`
	EventType       EventType        `json:"event_type,omitempty"`
	Source          EventSource      `json:"source,omitempty"`
	Fingerprint     string           `json:"fingerprint,omitempty"`
	CorrelationID   string           `json:"correlation_id,omitempty"`
	HatchetEventID  string           `json:"hatchet_event_id,omitempty"`
	Reason          string           `json:"reason,omitempty"`
	Results         []IntakeResponse `json:"results,omitempty"`
}

type dedupeKey struct {
	tenantID    string
	source      EventSource
	fingerprint string
}

type dedupeEntry struct {
	emitting        map[EventType]bool
	lastEventType   EventType
	lastEmittedAt   time.Time
	cooldownUntil   time.Time
	suppressedCount int
}

// IntakeHandler serves POST /v1/events/intake with constant-time bearer/mTLS
// authentication, payload normalization, per-(source, fingerprint) deduplication,
// and forwarding into HatchetEventEmitter.
type IntakeHandler struct {
	tokenHashes    [][32]byte
	tokenTenant    string
	introspect     IntrospectFunc
	allowedFlows   []string
	allowMTLS      bool
	requireMTLS    bool
	clientCAs      *x509.CertPool
	allowedMTLSIDs []string
	mtlsTenantMap  map[string]string
	cooldown       time.Duration
	maxDedupe      int
	maxBodyBytes   int64
	deployEnv      string
	emitter        HatchetEventEmitter
	onEvent        func(ctx context.Context, ev NormalizedEvent)
	nowFn          func() time.Time
	log            *slog.Logger
	redactor       *secretRedactor

	mu     sync.Mutex
	dedupe map[dedupeKey]*dedupeEntry
}

// NewIntakeHandler constructs an IntakeHandler from cfg.
func NewIntakeHandler(cfg IntakeConfig) (*IntakeHandler, error) {
	var rawTokens []string
	if tok, err := resolveSecret(cfg.Token, cfg.TokenFile); err != nil {
		return nil, fmt.Errorf("event intake token: %w", err)
	} else if tok != "" {
		rawTokens = append(rawTokens, tok)
	}
	for _, t := range cfg.Tokens {
		if trimmed := strings.TrimSpace(t.Expose()); trimmed != "" {
			rawTokens = append(rawTokens, trimmed)
		}
	}
	tokenHashes := make([][32]byte, 0, len(rawTokens))
	for _, t := range rawTokens {
		tokenHashes = append(tokenHashes, sha256.Sum256([]byte(t)))
	}

	cooldown := cfg.Cooldown
	if cooldown <= 0 {
		cooldown = DefaultIntakeCooldown
	}
	maxDedupe := cfg.MaxDedupeEntries
	if maxDedupe <= 0 {
		maxDedupe = DefaultMaxDedupeEntries
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultIntakeMaxBodyBytes
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	var allowedIDs []string
	for _, id := range cfg.AllowedMTLSIdentities {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			allowedIDs = append(allowedIDs, trimmed)
		}
	}
	var mtlsTenantMap map[string]string
	if len(cfg.MTLSTenantMap) > 0 {
		mtlsTenantMap = make(map[string]string, len(cfg.MTLSTenantMap))
		for k, v := range cfg.MTLSTenantMap {
			ck := strings.TrimSpace(k)
			cv := strings.TrimSpace(v)
			if ck != "" && validMTLSTenantID(cv) {
				mtlsTenantMap[ck] = cv
			}
		}
	}

	var secretsToScrub []string
	secretsToScrub = append(secretsToScrub, rawTokens...)
	if hc, ok := cfg.Emitter.(interface{ SecretValues() []string }); ok {
		secretsToScrub = append(secretsToScrub, hc.SecretValues()...)
	}

	tokenTenant := strings.TrimSpace(cfg.TokenTenant)
	if tokenTenant != "" && !validMTLSTenantID(tokenTenant) {
		return nil, fmt.Errorf("event intake token tenant %q is invalid", cfg.TokenTenant)
	}

	return &IntakeHandler{
		tokenHashes:    tokenHashes,
		tokenTenant:    tokenTenant,
		introspect:     cfg.Introspect,
		allowedFlows:   slices.Clone(cfg.AllowedFlows),
		allowMTLS:      cfg.AllowMTLS || cfg.RequireMTLS || cfg.ClientCAs != nil || len(allowedIDs) > 0 || len(mtlsTenantMap) > 0,
		requireMTLS:    cfg.RequireMTLS,
		clientCAs:      cfg.ClientCAs,
		allowedMTLSIDs: allowedIDs,
		mtlsTenantMap:  mtlsTenantMap,
		cooldown:       cooldown,
		maxDedupe:      maxDedupe,
		maxBodyBytes:   maxBody,
		deployEnv:      strings.TrimSpace(cfg.DeployEnv),
		emitter:        cfg.Emitter,
		onEvent:        cfg.OnEvent,
		nowFn:          nowFn,
		log:            log,
		redactor:       newSecretRedactor(secretsToScrub...),
		dedupe:         make(map[dedupeKey]*dedupeEntry),
	}, nil
}

// ServeHTTP authenticates, normalizes, deduplicates, and emits internal events.
func (h *IntakeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeTypedErrorJSON(w, newTypedError(http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed, "POST is required for event intake"))
		return
	}
	callerPrincipal, tenantID, authErr := h.authenticate(r)
	if authErr != nil {
		if authErr.HTTPStatus == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane-intake"`)
		}
		if authErr.HTTPStatus == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		h.log.Info("event intake auth refused",
			slog.String("path", r.URL.Path),
			slog.String("reason", authErr.Message))
		writeTypedErrorJSON(w, authErr)
		return
	}
	reqCtx := ContextWithTenantID(r.Context(), tenantID)

	r.Body = http.MaxBytesReader(w, r.Body, h.maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeTypedErrorJSON(w, newTypedError(http.StatusRequestEntityTooLarge, ErrCodePayloadTooLarge, "event payload exceeds size limit"))
			return
		}
		writeTypedErrorJSON(w, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "failed to read request body"))
		return
	}
	if len(bytes.TrimSpace(body)) == 0 {
		writeTypedErrorJSON(w, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "event payload must not be empty"))
		return
	}

	now := h.nowFn().UTC()
	events, ignoreReason, normErr := h.normalizeRequest(r.Header, body, now)
	if normErr != nil {
		writeTypedErrorJSON(w, normErr)
		return
	}
	if ignoreReason != "" {
		writeJSON(w, http.StatusAccepted, IntakeResponse{
			Status: "ignored",
			Reason: ignoreReason,
		})
		return
	}
	if len(events) == 0 {
		writeTypedErrorJSON(w, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "no processable events found in payload"))
		return
	}

	for i := range events {
		events[i].TenantID = tenantID
		events[i].Correlation.TenantID = tenantID
	}

	if len(events) == 1 {
		resp, te := h.processEvent(reqCtx, callerPrincipal, events[0])
		if te != nil {
			writeTypedErrorJSON(w, te)
			return
		}
		writeJSON(w, http.StatusAccepted, resp)
		return
	}

	results := make([]IntakeResponse, 0, len(events))
	for _, ev := range events {
		resp, te := h.processEvent(reqCtx, callerPrincipal, ev)
		if te != nil {
			writeTypedErrorJSON(w, te)
			return
		}
		results = append(results, resp)
	}
	writeJSON(w, http.StatusAccepted, IntakeResponse{
		Status:  "batch",
		Results: results,
	})
}

func (h *IntakeHandler) authenticate(r *http.Request) (string, string, *TypedError) {
	hasStaticTokens := len(h.tokenHashes) > 0
	hasBearerConfig := hasStaticTokens || h.introspect != nil
	if !hasBearerConfig && !h.allowMTLS {
		return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "event intake authentication is not configured")
	}

	ctxTenant := TenantIDFromContext(r.Context())
	authVals := r.Header.Values("Authorization")
	bearerProvided := len(authVals) > 0
	bearerValid := false
	bearerTenant := ""
	bearerPrincipal := "bearer"
	if bearerProvided {
		tok, ok := extractSingleBearer(authVals)
		if !ok {
			return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "invalid Authorization header")
		}
		if hasStaticTokens && h.matchTokenConstantTime(tok) {
			tid, tidOK := resolveTenantID(firstNonEmpty(ctxTenant, h.tokenTenant))
			if !tidOK {
				return "", "", newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "unscoped static intake token requires verified tenant context")
			}
			bearerValid = true
			bearerTenant = tid
		} else if h.introspect != nil {
			grant, err := h.introspect(r.Context(), tok)
			if err != nil {
				return "", "", newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "token introspection temporarily unavailable")
			}
			if grant == nil {
				return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "invalid bearer token")
			}
			if len(h.allowedFlows) > 0 && !slices.Contains(h.allowedFlows, grant.Flow) {
				return "", "", newTypedError(http.StatusForbidden, ErrCodeForbiddenFlow, fmt.Sprintf("token flow %q is not permitted for event intake", grant.Flow))
			}
			tid, tidOK := resolveTenantID(grant.TenantID)
			if !tidOK {
				return "", "", newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "bearer token lacks required tenant_id")
			}
			bearerValid = true
			bearerTenant = tid
			if grant.Job != "" {
				bearerPrincipal = "token:" + grant.Job
			}
		} else {
			return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "invalid bearer token")
		}
	}

	mtlsPrincipal, mtlsTenant, mtlsValid := h.verifyMTLS(r)

	if h.requireMTLS {
		if !mtlsValid {
			return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "valid mTLS client certificate is required")
		}
		if hasBearerConfig && !bearerValid {
			return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "valid bearer token is required alongside mTLS")
		}
		if bearerValid {
			if mtlsTenant != "" && mtlsTenant != bearerTenant {
				return "", "", newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "mTLS client certificate tenant does not match bearer token tenant")
			}
			return "mtls:" + mtlsPrincipal, bearerTenant, nil
		}
		tid, tidOK := resolveTenantID(firstNonEmpty(mtlsTenant, ctxTenant))
		if !tidOK {
			return "", "", newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "mTLS intake request lacks verified tenant identity")
		}
		return "mtls:" + mtlsPrincipal, tid, nil
	}

	if bearerValid {
		if mtlsValid {
			if mtlsTenant != "" && mtlsTenant != bearerTenant {
				return "", "", newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "mTLS client certificate tenant does not match bearer token tenant")
			}
			return bearerPrincipal + "+mtls:" + mtlsPrincipal, bearerTenant, nil
		}
		return bearerPrincipal, bearerTenant, nil
	}
	if h.allowMTLS && mtlsValid {
		tid, tidOK := resolveTenantID(firstNonEmpty(mtlsTenant, ctxTenant))
		if !tidOK {
			return "", "", newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "mTLS intake request lacks verified tenant identity")
		}
		return "mtls:" + mtlsPrincipal, tid, nil
	}
	return "", "", newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "valid internal bearer token or mTLS client certificate is required")
}

func (h *IntakeHandler) matchTokenConstantTime(candidate string) bool {
	candHash := sha256.Sum256([]byte(candidate))
	matched := 0
	for i := range h.tokenHashes {
		matched |= subtle.ConstantTimeCompare(candHash[:], h.tokenHashes[i][:])
	}
	return matched == 1
}

func (h *IntakeHandler) verifyMTLS(r *http.Request) (string, string, bool) {
	if !h.allowMTLS || r.TLS == nil {
		return "", "", false
	}
	var leaf *x509.Certificate
	if len(r.TLS.VerifiedChains) > 0 && len(r.TLS.VerifiedChains[0]) > 0 {
		leaf = r.TLS.VerifiedChains[0][0]
	} else if h.clientCAs != nil && len(r.TLS.PeerCertificates) > 0 {
		cand := r.TLS.PeerCertificates[0]
		intermediates := x509.NewCertPool()
		for _, ic := range r.TLS.PeerCertificates[1:] {
			intermediates.AddCert(ic)
		}
		opts := x509.VerifyOptions{
			Roots:         h.clientCAs,
			Intermediates: intermediates,
			CurrentTime:   h.nowFn(),
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		if chains, err := cand.Verify(opts); err == nil && len(chains) > 0 && len(chains[0]) > 0 {
			leaf = chains[0][0]
		}
	}
	if leaf == nil {
		return "", "", false
	}

	identities := certIdentities(leaf)
	certTenant := extractMTLSTenant(leaf, identities, h.mtlsTenantMap)
	if len(h.allowedMTLSIDs) > 0 {
		for _, id := range identities {
			for _, allowed := range h.allowedMTLSIDs {
				if constantTimeStringEqual(id, allowed) {
					return id, certTenant, true
				}
			}
		}
		return "", "", false
	}
	if len(identities) > 0 {
		return identities[0], certTenant, true
	}
	return leaf.Subject.String(), certTenant, true
}

func extractMTLSTenant(cert *x509.Certificate, identities []string, tenantMap map[string]string) string {
	if cert == nil {
		return ""
	}
	// 1. Explicit operator-configured identity -> tenant mapping takes precedence.
	if len(tenantMap) > 0 {
		for _, id := range identities {
			if tid, ok := tenantMap[id]; ok && validMTLSTenantID(tid) {
				return tid
			}
		}
		for _, ou := range cert.Subject.OrganizationalUnit {
			if tid, ok := tenantMap[strings.TrimSpace(ou)]; ok && validMTLSTenantID(tid) {
				return tid
			}
		}
	}
	// 2. Structured URI SANs (e.g. spiffe://<domain>/tenant/<id>/..., ao://tenant/<id>, urn:ortus:tenant:<id>).
	for _, u := range cert.URIs {
		raw := strings.TrimSpace(u.String())
		if raw == "" {
			continue
		}
		if strings.EqualFold(u.Scheme, "urn") {
			lower := strings.ToLower(raw)
			if strings.HasPrefix(lower, "urn:ortus:tenant:") {
				cand := strings.TrimSpace(raw[len("urn:ortus:tenant:"):])
				cand, _, _ = strings.Cut(cand, ":")
				if validMTLSTenantID(cand) {
					return cand
				}
			}
			continue
		}
		if strings.EqualFold(u.Scheme, "ao") && strings.EqualFold(u.Host, "tenant") {
			cand := strings.Trim(u.Path, "/")
			cand, _, _ = strings.Cut(cand, "/")
			if validMTLSTenantID(cand) {
				return cand
			}
		}
		segs := strings.Split(strings.Trim(u.Path, "/"), "/")
		for i := 0; i+1 < len(segs); i++ {
			if strings.EqualFold(segs[i], "tenant") && validMTLSTenantID(segs[i+1]) {
				return segs[i+1]
			}
		}
	}
	// 3. Subject OrganizationalUnit (e.g. OU=tenant:acme or OU=tenant=acme).
	for _, ou := range cert.Subject.OrganizationalUnit {
		if tid := parseTenantTag(ou); tid != "" {
			return tid
		}
	}
	// 4. Subject CommonName (e.g. CN=tenant:acme or CN=tenant:acme/service).
	if tid := parseTenantTag(cert.Subject.CommonName); tid != "" {
		return tid
	}
	return ""
}

func parseTenantTag(raw string) string {
	s := strings.TrimSpace(raw)
	lower := strings.ToLower(s)
	var rest string
	switch {
	case strings.HasPrefix(lower, "tenant:"):
		rest = s[len("tenant:"):]
	case strings.HasPrefix(lower, "tenant="):
		rest = s[len("tenant="):]
	default:
		return ""
	}
	rest, _, _ = strings.Cut(rest, "/")
	rest = strings.TrimSpace(rest)
	if validMTLSTenantID(rest) {
		return rest
	}
	return ""
}

func validMTLSTenantID(s string) bool {
	if s == "" || len(s) > 128 || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func certIdentities(cert *x509.Certificate) []string {
	var ids []string
	for _, dns := range cert.DNSNames {
		if s := strings.TrimSpace(dns); s != "" {
			ids = append(ids, s)
		}
	}
	for _, u := range cert.URIs {
		if s := strings.TrimSpace(u.String()); s != "" {
			ids = append(ids, s)
		}
	}
	if cn := strings.TrimSpace(cert.Subject.CommonName); cn != "" && !slices.Contains(ids, cn) {
		ids = append(ids, cn)
	}
	return ids
}

func constantTimeStringEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

func extractSingleBearer(vals []string) (string, bool) {
	if len(vals) != 1 {
		return "", false
	}
	const prefix = "Bearer "
	h := vals[0]
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	tok := strings.TrimSpace(h[len(prefix):])
	if tok == "" {
		return "", false
	}
	return tok, true
}

func (h *IntakeHandler) processEvent(ctx context.Context, principal string, ev NormalizedEvent) (IntakeResponse, *TypedError) {
	now := h.nowFn().UTC()
	key := dedupeKey{tenantID: ev.TenantID, source: ev.Source, fingerprint: ev.Fingerprint}

	suppressed, suppressedCount, cooldownUntil, reason := h.reserveDedupe(key, ev.EventType, now)
	if suppressed {
		cu := cooldownUntil
		h.log.Info("event intake suppressed duplicate",
			slog.String("source", string(ev.Source)),
			slog.String("event_type", string(ev.EventType)),
			slog.String("fingerprint", ev.Fingerprint),
			slog.Int("suppressed_count", suppressedCount),
			slog.String("reason", reason))
		return IntakeResponse{
			Status:          "suppressed",
			Deduplicated:    true,
			SuppressedCount: suppressedCount,
			CooldownUntil:   &cu,
			EventID:         ev.EventID,
			EventType:       ev.EventType,
			Source:          ev.Source,
			Fingerprint:     ev.Fingerprint,
			CorrelationID:   ev.Correlation.CorrelationID,
			Reason:          reason,
		}, nil
	}

	if h.emitter == nil {
		h.rollbackDedupe(key, ev.EventType)
		return IntakeResponse{}, newTypedError(http.StatusServiceUnavailable, ErrCodeEmitFailed, "hatchet event emitter is not configured")
	}

	hatchetEv := HatchetEvent{
		TenantID:    ev.TenantID,
		Key:         string(ev.EventType),
		EventID:     ev.EventID,
		Source:      ev.Source,
		Fingerprint: ev.Fingerprint,
		Trigger:     ev.Trigger,
		OccurredAt:  ev.OccurredAt,
		Correlation: ev.Correlation,
		Payload:     ev.Payload,
	}
	res, err := h.emitter.EmitEvent(ctx, hatchetEv)
	if err != nil {
		h.rollbackDedupe(key, ev.EventType)
		h.log.Warn("event intake emit failed",
			slog.String("source", string(ev.Source)),
			slog.String("event_type", string(ev.EventType)),
			slog.String("fingerprint", ev.Fingerprint),
			slog.String("error", h.redactor.scrub(err.Error())))
		return IntakeResponse{}, newTypedError(http.StatusBadGateway, ErrCodeEmitFailed, h.redactor.scrub("failed to emit event to Hatchet: "+err.Error()))
	}

	cooldownUntil = h.commitDedupe(key, ev.EventType, now)
	if h.onEvent != nil {
		h.onEvent(ctx, ev)
	}

	h.log.Info("event intake emitted",
		slog.String("principal", principal),
		slog.String("source", string(ev.Source)),
		slog.String("event_type", string(ev.EventType)),
		slog.String("fingerprint", ev.Fingerprint),
		slog.String("correlation_id", ev.Correlation.CorrelationID),
		slog.String("hatchet_event_id", res.HatchetEventID))

	cu := cooldownUntil
	return IntakeResponse{
		Status:         "emitted",
		Deduplicated:   false,
		CooldownUntil:  &cu,
		EventID:        ev.EventID,
		EventType:      ev.EventType,
		Source:         ev.Source,
		Fingerprint:    ev.Fingerprint,
		CorrelationID:  ev.Correlation.CorrelationID,
		HatchetEventID: res.HatchetEventID,
	}, nil
}

// reserveDedupe atomically checks cooldown and in-flight status for key and
// reserves an emission slot if allowed. State transitions such as alert.fired
// -> alert.resolved bypass the firing cooldown so resolution events are never
// dropped behind an active alert storm.
func (h *IntakeHandler) reserveDedupe(key dedupeKey, eventType EventType, now time.Time) (suppressed bool, suppressedCount int, cooldownUntil time.Time, reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if entry, ok := h.dedupe[key]; ok {
		if entry.emitting[eventType] {
			entry.suppressedCount++
			cu := entry.cooldownUntil
			if cu.Before(now) {
				cu = now.Add(h.cooldown)
			}
			return true, entry.suppressedCount, cu, "in_flight_duplicate"
		}
		isResolutionTransition := eventType == EventAlertResolved &&
			(entry.emitting[EventAlertFired] || entry.lastEventType == EventAlertFired)

		if !isResolutionTransition && now.Before(entry.cooldownUntil) && entry.lastEventType == eventType {
			entry.suppressedCount++
			return true, entry.suppressedCount, entry.cooldownUntil, "cooldown_active"
		}
		if entry.emitting == nil {
			entry.emitting = make(map[EventType]bool)
		}
		entry.emitting[eventType] = true
		cu := entry.cooldownUntil
		if cu.Before(now) {
			cu = now.Add(h.cooldown)
		}
		return false, 0, cu, ""
	}

	if len(h.dedupe) >= h.maxDedupe {
		h.evictExpiredLocked(now)
	}
	cu := now.Add(h.cooldown)
	h.dedupe[key] = &dedupeEntry{
		emitting:      map[EventType]bool{eventType: true},
		cooldownUntil: cu,
	}
	return false, 0, cu, ""
}

func (h *IntakeHandler) commitDedupe(key dedupeKey, eventType EventType, now time.Time) time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()

	cu := now.Add(h.cooldown)
	entry, ok := h.dedupe[key]
	if !ok {
		h.dedupe[key] = &dedupeEntry{
			lastEventType: eventType,
			lastEmittedAt: now,
			cooldownUntil: cu,
		}
		return cu
	}
	delete(entry.emitting, eventType)
	entry.lastEventType = eventType
	entry.lastEmittedAt = now
	entry.cooldownUntil = cu
	entry.suppressedCount = 0
	return cu
}

func (h *IntakeHandler) rollbackDedupe(key dedupeKey, eventType EventType) {
	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.dedupe[key]
	if !ok {
		return
	}
	delete(entry.emitting, eventType)
	if len(entry.emitting) == 0 && entry.lastEmittedAt.IsZero() {
		delete(h.dedupe, key)
	}
}

func (h *IntakeHandler) evictExpiredLocked(now time.Time) {
	for k, e := range h.dedupe {
		if len(e.emitting) == 0 && !now.Before(e.cooldownUntil) {
			delete(h.dedupe, k)
		}
	}
	if len(h.dedupe) < h.maxDedupe {
		return
	}
	// Evict oldest non-emitting entry when table is still full.
	var oldestKey dedupeKey
	var oldestTime time.Time
	found := false
	for k, e := range h.dedupe {
		if len(e.emitting) > 0 {
			continue
		}
		if !found || e.lastEmittedAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = e.lastEmittedAt
			found = true
		}
	}
	if found {
		delete(h.dedupe, oldestKey)
	}
}

// --- Normalization ---

func (h *IntakeHandler) normalizeRequest(hdr http.Header, body []byte, now time.Time) ([]NormalizedEvent, string, *TypedError) {
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "request body must be a valid JSON object")
	}
	if raw == nil {
		return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "request body must be a JSON object")
	}

	headerCorr := firstNonEmpty(
		hdr.Get("X-Correlation-ID"),
		hdr.Get("X-Request-ID"),
		hdr.Get("X-GitHub-Delivery"),
		hdr.Get("X-Forgejo-Delivery"),
		hdr.Get("X-Gitea-Delivery"),
	)
	deliveryID := firstNonEmpty(
		hdr.Get("X-GitHub-Delivery"),
		hdr.Get("X-Forgejo-Delivery"),
		hdr.Get("X-Gitea-Delivery"),
		strField(raw, "delivery_id"),
	)

	// 1. Explicit normalized envelope (explicit event_type, or top-level type
	//    matching a canonical event type so source-specific webhooks that happen
	//    to carry a "type" field such as OpenObserve "realtime" still route to
	//    their source normalizer).
	if rawEventType := strField(raw, "event_type"); rawEventType != "" {
		ev, te := h.normalizeEnvelope(raw, rawEventType, headerCorr, deliveryID, now)
		if te != nil {
			return nil, "", te
		}
		return []NormalizedEvent{ev}, "", nil
	}
	rawType := strField(raw, "type")
	if rawType != "" && canonicalizeEventType(rawType).Valid() {
		ev, te := h.normalizeEnvelope(raw, rawType, headerCorr, deliveryID, now)
		if te != nil {
			return nil, "", te
		}
		return []NormalizedEvent{ev}, "", nil
	}

	// 2. Forgejo / GitHub webhook (header-identified or payload-identified).
	forgeEvent := firstNonEmpty(
		hdr.Get("X-Forgejo-Event"),
		hdr.Get("X-Gitea-Event"),
		hdr.Get("X-GitHub-Event"),
	)
	if forgeEvent != "" || hasAnyKey(raw, "pull_request", "workflow_run", "check_run", "check_suite") || (strField(raw, "context") != "" && strField(raw, "state") != "") {
		source := SourceGitHub
		if hdr.Get("X-Forgejo-Event") != "" || hdr.Get("X-Gitea-Event") != "" || strings.EqualFold(strField(raw, "source"), string(SourceForgejo)) {
			source = SourceForgejo
		}
		return h.normalizeForgeWebhook(source, forgeEvent, raw, headerCorr, deliveryID, now)
	}

	// 3. OpenObserve alert webhook (Alertmanager alerts[] array or flat OpenObserve object).
	if hasAnyKey(raw, "alert_name", "alert_status", "rule_name", "stream_name", "org_name", "alerts") {
		return h.normalizeOpenObserve(raw, headerCorr, deliveryID, now)
	}

	// 4. Hatchet completion callback.
	if hasAnyKey(raw, "workflow_run_id", "workflowRunId", "workstream_id") && firstNonEmpty(strField(raw, "status"), strField(raw, "state")) != "" {
		ev, ignoreReason := h.normalizeHatchetCallback(raw, headerCorr, deliveryID, now)
		if ignoreReason != "" {
			return nil, ignoreReason, nil
		}
		return []NormalizedEvent{ev}, "", nil
	}

	// 5. Cron trigger payload.
	if hasAnyKey(raw, "schedule", "cron", "schedule_name") {
		ev, te := h.normalizeCron(raw, headerCorr, deliveryID, now)
		if te != nil {
			return nil, "", te
		}
		return []NormalizedEvent{ev}, "", nil
	}

	if rawType != "" {
		return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unsupported event_type %q", rawType))
	}

	return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "unrecognized event intake payload")
}

func (h *IntakeHandler) normalizeEnvelope(raw map[string]any, rawType, headerCorr, deliveryID string, now time.Time) (NormalizedEvent, *TypedError) {
	evType := canonicalizeEventType(rawType)
	if !evType.Valid() {
		return NormalizedEvent{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unsupported event_type %q", rawType))
	}
	rawSource := strings.ToLower(strings.TrimSpace(strField(raw, "source")))
	var source EventSource
	if rawSource == "" {
		source = defaultSourceForEvent(evType)
	} else {
		source = EventSource(rawSource)
		if !source.Valid() {
			return NormalizedEvent{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unsupported event source %q", rawSource))
		}
	}

	payload := mapField(raw, "payload")
	if payload == nil {
		payload = cloneShallowMap(raw)
	}
	repo := firstNonEmpty(strField(raw, "repo"), strField(raw, "repository"), strField(payload, "repo"))
	wsID := firstNonEmpty(strField(raw, "workstream_id"), strField(payload, "workstream_id"))
	wcID := firstNonEmpty(strField(raw, "workclass_id"), strField(raw, "work_class"), strField(payload, "workclass_id"))
	parentWS := firstNonEmpty(strField(raw, "parent_workstream_id"), strField(payload, "parent_workstream_id"))
	runID := firstNonEmpty(strField(raw, "workflow_run_id"), strField(payload, "workflow_run_id"))
	alertName := firstNonEmpty(strField(raw, "alert_name"), strField(payload, "alert_name"))
	schedName := firstNonEmpty(strField(raw, "schedule_name"), strField(raw, "schedule"), strField(payload, "schedule_name"))
	sha := firstNonEmpty(strField(raw, "commit_sha"), strField(payload, "commit_sha"))
	prNum := intField(raw, "pr_number")
	if prNum == 0 {
		prNum = intField(payload, "pr_number")
	}

	fp := firstNonEmpty(strField(raw, "fingerprint"), strField(payload, "fingerprint"))
	if fp == "" {
		fp = deriveEnvelopeFingerprint(evType, source, repo, wsID, runID, alertName, schedName, sha, prNum, payload)
	}
	eventID := firstNonEmpty(strField(raw, "event_id"), "evt-"+randomID())
	corrID := firstNonEmpty(
		strField(raw, "correlation_id"),
		strField(mapField(raw, "correlation"), "correlation_id"),
		headerCorr,
		"corr-"+randomID(),
	)
	occurredAt := parseTimeOrDefault(firstNonEmpty(strField(raw, "occurred_at"), strField(raw, "timestamp")), now)

	return NormalizedEvent{
		EventID:      eventID,
		EventType:    evType,
		Source:       source,
		Fingerprint:  fp,
		Trigger:      triggerForEventType(evType),
		OccurredAt:   occurredAt,
		ReceivedAt:   now,
		Repo:         repo,
		WorkstreamID: wsID,
		WorkClassID:  wcID,
		Severity:     firstNonEmpty(strField(raw, "severity"), strField(payload, "severity")),
		Summary:      firstNonEmpty(strField(raw, "summary"), strField(raw, "title"), strField(payload, "summary")),
		Correlation: CorrelationMeta{
			CorrelationID:      corrID,
			Source:             string(source),
			Fingerprint:        fp,
			DeliveryID:         deliveryID,
			DeployEnv:          firstNonEmpty(strField(raw, "deploy_env"), h.deployEnv),
			WorkstreamID:       wsID,
			ParentWorkstreamID: parentWS,
			WorkflowRunID:      runID,
			Repo:               repo,
			PRNumber:           prNum,
			CommitSHA:          sha,
			AlertName:          alertName,
			ScheduleName:       schedName,
		},
		Payload: payload,
	}, nil
}

func (h *IntakeHandler) normalizeOpenObserve(raw map[string]any, headerCorr, deliveryID string, now time.Time) ([]NormalizedEvent, string, *TypedError) {
	// Alertmanager-compatible alerts[] payload.
	if arr, ok := raw["alerts"].([]any); ok && len(arr) > 0 {
		topStatus := strings.ToLower(strings.TrimSpace(strField(raw, "status")))
		commonLabels := mapField(raw, "commonLabels")
		out := make([]NormalizedEvent, 0, len(arr))
		for _, item := range arr {
			am, ok := item.(map[string]any)
			if !ok {
				return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "openobserve alerts entry must be a JSON object")
			}
			ev, te := h.normalizeSingleOpenObserveAlert(am, topStatus, commonLabels, headerCorr, deliveryID, now)
			if te != nil {
				return nil, "", te
			}
			out = append(out, ev)
		}
		return out, "", nil
	}

	ev, te := h.normalizeSingleOpenObserveAlert(raw, "", nil, headerCorr, deliveryID, now)
	if te != nil {
		return nil, "", te
	}
	return []NormalizedEvent{ev}, "", nil
}

func (h *IntakeHandler) normalizeSingleOpenObserveAlert(raw map[string]any, fallbackStatus string, commonLabels map[string]any, headerCorr, deliveryID string, now time.Time) (NormalizedEvent, *TypedError) {
	status := strings.ToLower(strings.TrimSpace(firstNonEmpty(
		strField(raw, "alert_status"),
		strField(raw, "status"),
		strField(raw, "state"),
		fallbackStatus,
	)))
	var evType EventType
	switch status {
	case "", "firing", "fired", "alert", "triggered", "active":
		evType = EventAlertFired
	case "resolved", "ok", "normal", "cleared":
		evType = EventAlertResolved
	default:
		return NormalizedEvent{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unsupported openobserve alert status %q", status))
	}

	labels := mergeStringMaps(commonLabels, mapField(raw, "labels"), mapField(raw, "alert_labels"))
	annotations := mergeStringMaps(mapField(raw, "annotations"))

	alertName := firstNonEmpty(
		strField(raw, "alert_name"),
		strField(raw, "rule_name"),
		strField(raw, "name"),
		labels["alertname"],
		labels["alert_name"],
	)
	if alertName == "" {
		return NormalizedEvent{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "openobserve alert payload missing alert_name")
	}
	org := firstNonEmpty(strField(raw, "org_name"), strField(raw, "org"), labels["org"])
	stream := firstNonEmpty(strField(raw, "stream_name"), strField(raw, "stream"), labels["stream"])
	severity := firstNonEmpty(strField(raw, "severity"), labels["severity"], "warning")
	summary := firstNonEmpty(
		strField(raw, "summary"),
		strField(raw, "message"),
		strField(raw, "description"),
		annotations["summary"],
		annotations["description"],
		alertName,
	)

	fp := firstNonEmpty(strField(raw, "fingerprint"), strField(raw, "alert_fingerprint"))
	if fp == "" {
		fp = hashParts("openobserve", org, stream, alertName, canonicalMapString(labels))
	}

	occurredAt := parseTimeOrDefault(firstNonEmpty(
		strField(raw, "alert_start_time"),
		strField(raw, "startsAt"),
		strField(raw, "timestamp"),
	), now)
	corrID := firstNonEmpty(strField(raw, "correlation_id"), headerCorr, "corr-"+randomID())
	eventID := firstNonEmpty(strField(raw, "event_id"), "evt-"+randomID())

	return NormalizedEvent{
		EventID:     eventID,
		EventType:   evType,
		Source:      SourceOpenObserve,
		Fingerprint: fp,
		Trigger:     workclass.TriggerAlert,
		OccurredAt:  occurredAt,
		ReceivedAt:  now,
		Severity:    severity,
		Summary:     summary,
		Correlation: CorrelationMeta{
			CorrelationID: corrID,
			Source:        string(SourceOpenObserve),
			Fingerprint:   fp,
			DeliveryID:    deliveryID,
			DeployEnv:     firstNonEmpty(labels["deploy_env"], strField(raw, "deploy_env"), h.deployEnv),
			AlertName:     alertName,
		},
		Payload: map[string]any{
			"alert_name":  alertName,
			"status":      status,
			"org":         org,
			"stream":      stream,
			"severity":    severity,
			"summary":     summary,
			"labels":      labels,
			"annotations": annotations,
			"alert_url":   firstNonEmpty(strField(raw, "alert_url"), strField(raw, "generatorURL")),
		},
	}, nil
}

func (h *IntakeHandler) normalizeForgeWebhook(source EventSource, eventHeader string, raw map[string]any, headerCorr, deliveryID string, now time.Time) ([]NormalizedEvent, string, *TypedError) {
	evName := strings.ToLower(strings.TrimSpace(eventHeader))
	if evName == "" {
		switch {
		case raw["pull_request"] != nil:
			evName = "pull_request"
		case raw["workflow_run"] != nil:
			evName = "workflow_run"
		case raw["check_run"] != nil:
			evName = "check_run"
		case raw["check_suite"] != nil:
			evName = "check_suite"
		case strField(raw, "context") != "" && strField(raw, "state") != "":
			evName = "status"
		}
	}

	repoObj := mapField(raw, "repository")
	repo := firstNonEmpty(strField(repoObj, "full_name"), strField(raw, "repo"), strField(raw, "repository"))
	corrID := firstNonEmpty(headerCorr, deliveryID, "corr-"+randomID())
	eventID := "evt-" + randomID()

	switch evName {
	case "pull_request":
		pr := mapField(raw, "pull_request")
		if pr == nil {
			return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "pull_request webhook missing pull_request object")
		}
		action := strings.ToLower(strings.TrimSpace(strField(raw, "action")))
		merged := boolField(pr, "merged") || action == "merged"
		if (action != "closed" && action != "merged") || !merged {
			return nil, fmt.Sprintf("pull_request action=%q merged=%t is not pr.merged", action, merged), nil
		}
		prNum := intField(pr, "number")
		if prNum == 0 {
			prNum = intField(raw, "number")
		}
		head := mapField(pr, "head")
		base := mapField(pr, "base")
		sha := firstNonEmpty(strField(pr, "merge_commit_sha"), strField(head, "sha"))
		title := strField(pr, "title")
		fp := fmt.Sprintf("pr.merged:%s#%d", repo, prNum)
		if sha != "" {
			fp += "@" + sha
		}
		occurredAt := parseTimeOrDefault(firstNonEmpty(strField(pr, "merged_at"), strField(pr, "updated_at")), now)
		return []NormalizedEvent{{
			EventID:     eventID,
			EventType:   EventPRMerged,
			Source:      source,
			Fingerprint: fp,
			Trigger:     workclass.TriggerWebhook,
			OccurredAt:  occurredAt,
			ReceivedAt:  now,
			Repo:        repo,
			Summary:     title,
			Correlation: CorrelationMeta{
				CorrelationID: corrID,
				Source:        string(source),
				Fingerprint:   fp,
				DeliveryID:    deliveryID,
				DeployEnv:     h.deployEnv,
				Repo:          repo,
				PRNumber:      prNum,
				CommitSHA:     sha,
			},
			Payload: map[string]any{
				"repo":             repo,
				"pr_number":        prNum,
				"title":            title,
				"merge_commit_sha": sha,
				"head_ref":         strField(head, "ref"),
				"base_ref":         strField(base, "ref"),
				"html_url":         strField(pr, "html_url"),
			},
		}}, "", nil

	case "workflow_run", "check_run", "check_suite":
		obj := mapField(raw, evName)
		if obj == nil {
			return nil, "", newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("%s webhook missing %s object", evName, evName))
		}
		action := strings.ToLower(strings.TrimSpace(strField(raw, "action")))
		conclusion := strings.ToLower(strings.TrimSpace(strField(obj, "conclusion")))
		if action != "" && action != "completed" {
			return nil, fmt.Sprintf("%s action=%q is not completed", evName, action), nil
		}
		if conclusion != "failure" && conclusion != "timed_out" && conclusion != "startup_failure" {
			return nil, fmt.Sprintf("%s conclusion=%q is not a CI failure", evName, conclusion), nil
		}
		name := firstNonEmpty(strField(obj, "name"), evName)
		sha := firstNonEmpty(strField(obj, "head_sha"), strField(raw, "sha"))
		branch := strField(obj, "head_branch")
		keyRef := firstNonEmpty(sha, branch, strconv.Itoa(intField(obj, "id")))
		fp := fmt.Sprintf("ci.failed:%s:%s:%s", repo, name, keyRef)
		occurredAt := parseTimeOrDefault(firstNonEmpty(strField(obj, "completed_at"), strField(obj, "updated_at")), now)
		return []NormalizedEvent{{
			EventID:     eventID,
			EventType:   EventCIFailed,
			Source:      source,
			Fingerprint: fp,
			Trigger:     workclass.TriggerCIFailure,
			OccurredAt:  occurredAt,
			ReceivedAt:  now,
			Repo:        repo,
			Severity:    "error",
			Summary:     fmt.Sprintf("CI %s %s on %s", name, conclusion, repo),
			Correlation: CorrelationMeta{
				CorrelationID: corrID,
				Source:        string(source),
				Fingerprint:   fp,
				DeliveryID:    deliveryID,
				DeployEnv:     h.deployEnv,
				Repo:          repo,
				CommitSHA:     sha,
			},
			Payload: map[string]any{
				"repo":       repo,
				"check_kind": evName,
				"name":       name,
				"conclusion": conclusion,
				"head_sha":   sha,
				"branch":     branch,
				"html_url":   strField(obj, "html_url"),
			},
		}}, "", nil

	case "status":
		state := strings.ToLower(strings.TrimSpace(strField(raw, "state")))
		if state != "failure" && state != "error" {
			return nil, fmt.Sprintf("commit status state=%q is not a CI failure", state), nil
		}
		ctxName := firstNonEmpty(strField(raw, "context"), "ci")
		sha := strField(raw, "sha")
		fp := fmt.Sprintf("ci.failed:%s:%s:%s", repo, ctxName, sha)
		occurredAt := parseTimeOrDefault(firstNonEmpty(strField(raw, "updated_at"), strField(raw, "created_at")), now)
		return []NormalizedEvent{{
			EventID:     eventID,
			EventType:   EventCIFailed,
			Source:      source,
			Fingerprint: fp,
			Trigger:     workclass.TriggerCIFailure,
			OccurredAt:  occurredAt,
			ReceivedAt:  now,
			Repo:        repo,
			Severity:    "error",
			Summary:     firstNonEmpty(strField(raw, "description"), fmt.Sprintf("CI status %s %s on %s", ctxName, state, repo)),
			Correlation: CorrelationMeta{
				CorrelationID: corrID,
				Source:        string(source),
				Fingerprint:   fp,
				DeliveryID:    deliveryID,
				DeployEnv:     h.deployEnv,
				Repo:          repo,
				CommitSHA:     sha,
			},
			Payload: map[string]any{
				"repo":        repo,
				"context":     ctxName,
				"state":       state,
				"sha":         sha,
				"target_url":  strField(raw, "target_url"),
				"description": strField(raw, "description"),
			},
		}}, "", nil

	default:
		return nil, fmt.Sprintf("forge webhook event %q is not handled by intake", evName), nil
	}
}

func (h *IntakeHandler) normalizeHatchetCallback(raw map[string]any, headerCorr, deliveryID string, now time.Time) (NormalizedEvent, string) {
	status := strings.ToUpper(strings.TrimSpace(firstNonEmpty(strField(raw, "status"), strField(raw, "state"))))
	var evType EventType
	switch status {
	case "COMPLETED", "SUCCEEDED", "SUCCESS":
		evType = EventWorkstreamCompleted
	case "FAILED", "CANCELLED", "CANCELED", "TIMED_OUT", "ERROR":
		evType = EventWorkstreamFailed
	default:
		return NormalizedEvent{}, fmt.Sprintf("hatchet callback status=%q is not terminal", status)
	}

	runID := firstNonEmpty(strField(raw, "workflow_run_id"), strField(raw, "workflowRunId"), strField(raw, "run_id"))
	wsID := firstNonEmpty(strField(raw, "workstream_id"), runID)
	wcID := firstNonEmpty(strField(raw, "workclass_id"), strField(raw, "work_class"))
	parentWS := strField(raw, "parent_workstream_id")
	repo := strField(raw, "repo")
	fp := firstNonEmpty(strField(raw, "fingerprint"), fmt.Sprintf("%s:%s:%s", evType, wsID, runID))
	corrID := firstNonEmpty(strField(raw, "correlation_id"), headerCorr, "corr-"+randomID())
	occurredAt := parseTimeOrDefault(firstNonEmpty(strField(raw, "finished_at"), strField(raw, "completed_at"), strField(raw, "timestamp")), now)

	return NormalizedEvent{
		EventID:      firstNonEmpty(strField(raw, "event_id"), "evt-"+randomID()),
		EventType:    evType,
		Source:       SourceHatchet,
		Fingerprint:  fp,
		Trigger:      workclass.TriggerWebhook,
		OccurredAt:   occurredAt,
		ReceivedAt:   now,
		Repo:         repo,
		WorkstreamID: wsID,
		WorkClassID:  wcID,
		Summary:      firstNonEmpty(strField(raw, "summary"), strField(raw, "error"), fmt.Sprintf("workstream %s %s", wsID, status)),
		Correlation: CorrelationMeta{
			CorrelationID:      corrID,
			Source:             string(SourceHatchet),
			Fingerprint:        fp,
			DeliveryID:         deliveryID,
			DeployEnv:          firstNonEmpty(strField(raw, "deploy_env"), h.deployEnv),
			WorkstreamID:       wsID,
			ParentWorkstreamID: parentWS,
			WorkflowRunID:      runID,
			Repo:               repo,
		},
		Payload: cloneShallowMap(raw),
	}, ""
}

func (h *IntakeHandler) normalizeCron(raw map[string]any, headerCorr, deliveryID string, now time.Time) (NormalizedEvent, *TypedError) {
	schedName := firstNonEmpty(strField(raw, "schedule_name"), strField(raw, "name"), strField(raw, "schedule"), strField(raw, "cron"))
	if schedName == "" {
		return NormalizedEvent{}, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "cron trigger payload missing schedule name")
	}
	wcID := firstNonEmpty(strField(raw, "workclass_id"), strField(raw, "work_class"))
	window := firstNonEmpty(strField(raw, "window"), strField(raw, "scheduled_at"), now.Truncate(time.Minute).Format(time.RFC3339))
	fp := firstNonEmpty(strField(raw, "fingerprint"), fmt.Sprintf("cron.triggered:%s:%s", schedName, window))
	corrID := firstNonEmpty(strField(raw, "correlation_id"), headerCorr, "corr-"+randomID())
	occurredAt := parseTimeOrDefault(firstNonEmpty(strField(raw, "scheduled_at"), strField(raw, "timestamp")), now)

	return NormalizedEvent{
		EventID:     firstNonEmpty(strField(raw, "event_id"), "evt-"+randomID()),
		EventType:   EventCronTriggered,
		Source:      SourceCron,
		Fingerprint: fp,
		Trigger:     workclass.TriggerSchedule,
		OccurredAt:  occurredAt,
		ReceivedAt:  now,
		WorkClassID: wcID,
		Summary:     firstNonEmpty(strField(raw, "summary"), "cron trigger "+schedName),
		Correlation: CorrelationMeta{
			CorrelationID: corrID,
			Source:        string(SourceCron),
			Fingerprint:   fp,
			DeliveryID:    deliveryID,
			DeployEnv:     firstNonEmpty(strField(raw, "deploy_env"), h.deployEnv),
			ScheduleName:  schedName,
		},
		Payload: cloneShallowMap(raw),
	}, nil
}

func canonicalizeEventType(raw string) EventType {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "alert.fired":
		return EventAlertFired
	case "alert.resolved":
		return EventAlertResolved
	case "pr.merged":
		return EventPRMerged
	case "ci.failed":
		return EventCIFailed
	case "workstream.completed":
		return EventWorkstreamCompleted
	case "workstream.failed":
		return EventWorkstreamFailed
	case "cron.triggered", "schedule.triggered", "cron":
		return EventCronTriggered
	default:
		return EventType(strings.ToLower(strings.TrimSpace(raw)))
	}
}

func defaultSourceForEvent(t EventType) EventSource {
	switch t {
	case EventAlertFired, EventAlertResolved:
		return SourceOpenObserve
	case EventPRMerged, EventCIFailed:
		return SourceForgejo
	case EventWorkstreamCompleted, EventWorkstreamFailed:
		return SourceHatchet
	case EventCronTriggered:
		return SourceCron
	default:
		return ""
	}
}

func triggerForEventType(t EventType) workclass.Trigger {
	switch t {
	case EventAlertFired, EventAlertResolved:
		return workclass.TriggerAlert
	case EventCIFailed:
		return workclass.TriggerCIFailure
	case EventCronTriggered:
		return workclass.TriggerSchedule
	default:
		return workclass.TriggerWebhook
	}
}

func deriveEnvelopeFingerprint(evType EventType, source EventSource, repo, wsID, runID, alertName, schedName, sha string, prNum int, payload map[string]any) string {
	switch evType {
	case EventAlertFired, EventAlertResolved:
		if alertName != "" {
			return hashParts(string(source), alertName, canonicalMapString(mergeStringMaps(mapField(payload, "labels"))))
		}
	case EventPRMerged:
		if repo != "" && prNum > 0 {
			if sha != "" {
				return fmt.Sprintf("pr.merged:%s#%d@%s", repo, prNum, sha)
			}
			return fmt.Sprintf("pr.merged:%s#%d", repo, prNum)
		}
	case EventCIFailed:
		if repo != "" {
			name := firstNonEmpty(strField(payload, "name"), strField(payload, "workflow"), strField(payload, "context"), "ci")
			return fmt.Sprintf("ci.failed:%s:%s:%s", repo, name, sha)
		}
	case EventWorkstreamCompleted, EventWorkstreamFailed:
		if wsID != "" || runID != "" {
			return fmt.Sprintf("%s:%s:%s", evType, wsID, runID)
		}
	case EventCronTriggered:
		if schedName != "" {
			return fmt.Sprintf("cron.triggered:%s:%s", schedName, strField(payload, "window"))
		}
	}
	b, _ := json.Marshal(payload)
	return hashParts(string(source), string(evType), string(b))
}

func hashParts(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:24]
}

func randomID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b[:])
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func hasAnyKey(m map[string]any, keys ...string) bool {
	for _, k := range keys {
		if _, ok := m[k]; ok {
			return true
		}
	}
	return false
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func boolField(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	b, _ := m[key].(bool)
	return b
}

func intField(m map[string]any, key string) int {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case json.Number:
		i, _ := v.Int64()
		return int(i)
	default:
		return 0
	}
}

func mapField(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	sub, _ := m[key].(map[string]any)
	return sub
}

func cloneShallowMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	maps.Copy(out, m)
	return out
}

func mergeStringMaps(mapsIn ...map[string]any) map[string]string {
	out := make(map[string]string)
	for _, m := range mapsIn {
		for k, v := range m {
			if s, ok := v.(string); ok {
				out[k] = s
			} else if v != nil {
				out[k] = fmt.Sprint(v)
			}
		}
	}
	return out
}

func canonicalMapString(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(m[k])
		b.WriteByte(';')
	}
	return b.String()
}

func parseTimeOrDefault(raw string, fallback time.Time) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC()
		}
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
		switch {
		case n > 1e15:
			return time.UnixMicro(n).UTC()
		case n > 1e12:
			return time.UnixMilli(n).UTC()
		default:
			return time.Unix(n, 0).UTC()
		}
	}
	return fallback
}

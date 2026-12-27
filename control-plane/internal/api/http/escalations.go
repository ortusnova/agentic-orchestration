package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

const (
	// PushoverAPIURL is the default Pushover Messages API endpoint.
	PushoverAPIURL = "https://api.pushover.net/1/messages.json"

	defaultEscalationMaxRetries  = 3
	defaultEscalationBackoffBase = 250 * time.Millisecond
	defaultEscalationBackoffMax  = 4 * time.Second
	defaultEscalationDedupTTL    = 1 * time.Hour
	defaultEscalationTimeout     = 10 * time.Second
)

var ntfyPriorityBySeverity = map[domain.AttentionSeverity]string{
	domain.SeverityCritical: "urgent",
	domain.SeverityHigh:     "high",
	domain.SeverityMedium:   "default",
	domain.SeverityLow:      "low",
}

var pushoverPriorityBySeverity = map[domain.AttentionSeverity]string{
	domain.SeverityCritical: "1",
	domain.SeverityHigh:     "1",
	domain.SeverityMedium:   "0",
	domain.SeverityLow:      "-1",
}

var ntfyTagsByKind = map[domain.AttentionKind]string{
	domain.AttentionKindIncidentBrief:    "rotating_light,ops-triage",
	domain.AttentionKindEscalation:       "rotating_light,escalation",
	domain.AttentionKindReleasePromotion: "rocket,release-steward",
	domain.AttentionKindArchBoundary:     "triangular_ruler,arch-boundary",
	domain.AttentionKindHITLGate:         "hand,hitl",
}

// PreparedEscalationPost is one HTTP POST request formatted by an EscalationBackend.
type PreparedEscalationPost struct {
	URL         string
	Headers     map[string]string
	ContentType string
	Body        []byte
}

// EscalationBackend formats a domain.Escalation into an HTTP POST request.
type EscalationBackend interface {
	Kind() string
	Prepare(esc domain.Escalation, dedupKey string) (PreparedEscalationPost, error)
}

// EscalationDedupStore optionally backs escalation deduplication against api_store
// across process restarts. *store.Store implements this interface directly.
type EscalationDedupStore interface {
	store.TenantTxRunner
}

// EmitResult summarizes the outcome of emitting (or suppressing) an escalation.
type EmitResult struct {
	Sent         bool   `json:"sent"`
	Deduplicated bool   `json:"deduplicated"`
	Attempts     int    `json:"attempts"`
	StatusCode   *int   `json:"status_code"`
	Reason       string `json:"reason"`
	DedupKey     string `json:"dedup_key"`
	Error        string `json:"error,omitempty"`
}

// EscalationBackendConfig configures one of the built-in escalation backends
// ("webhook", "ntfy", or "pushover").
type EscalationBackendConfig struct {
	Kind    string
	URL     string
	Token   string
	User    string
	Headers map[string]string
}

// BuildEscalationBackend instantiates a built-in webhook, ntfy, or pushover backend.
func BuildEscalationBackend(cfg EscalationBackendConfig) (EscalationBackend, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Kind)) {
	case "webhook":
		return NewWebhookEscalationBackend(cfg.URL, cfg.Token, cfg.Headers)
	case "ntfy":
		return NewNtfyEscalationBackend(cfg.URL, cfg.Token, cfg.Headers)
	case "pushover":
		return NewPushoverEscalationBackend(cfg.Token, cfg.User, cfg.URL)
	default:
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("unknown escalation backend %q", cfg.Kind))
	}
}

// FormatEscalationTitle returns the canonical "[SEVERITY] kind: title" heading.
func FormatEscalationTitle(esc domain.Escalation) string {
	kind := strings.ToLower(strings.TrimSpace(string(esc.Kind)))
	if kind == "" {
		kind = "attention"
	}
	sev := strings.ToUpper(string(domain.NormalizeSeverity(string(esc.Severity))))
	title := strings.TrimSpace(esc.Title)
	if title == "" {
		title = strings.TrimSpace(esc.ID)
	}
	if title == "" {
		title = "Human attention required"
	}
	return fmt.Sprintf("[%s] %s: %s", sev, kind, title)
}

// FormatEscalationMessage builds the human-readable notification body.
func FormatEscalationMessage(esc domain.Escalation) string {
	var lines []string
	if summary := strings.TrimSpace(esc.Summary); summary != "" {
		lines = append(lines, summary)
	}
	var details []string
	if id := strings.TrimSpace(esc.ID); id != "" {
		details = append(details, "id="+id)
	}
	if src := strings.TrimSpace(esc.Source); src != "" {
		details = append(details, "source="+src)
	}
	if ws := esc.WorkstreamID.Normalized().String(); ws != "" {
		details = append(details, "workstream="+ws)
	}
	if gid := strings.TrimSpace(esc.GateID); gid != "" {
		details = append(details, "gate="+gid)
	}
	if len(details) > 0 {
		lines = append(lines, strings.Join(details, " | "))
	}
	if u := strings.TrimSpace(esc.URL); u != "" {
		lines = append(lines, u)
	}
	if len(lines) == 0 {
		if t := strings.TrimSpace(esc.Title); t != "" {
			return t
		}
		return "Human attention required"
	}
	return strings.Join(lines, "\n")
}

// WebhookEscalationBackend posts structured JSON payloads to an HTTP(S) webhook.
type WebhookEscalationBackend struct {
	targetURL string
	token     string
	headers   map[string]string
}

// NewWebhookEscalationBackend validates targetURL and builds a WebhookEscalationBackend.
func NewWebhookEscalationBackend(targetURL, token string, headers map[string]string) (*WebhookEscalationBackend, error) {
	clean, err := validateHTTPURL(targetURL)
	if err != nil {
		return nil, err
	}
	hdrs := make(map[string]string, len(headers))
	maps.Copy(hdrs, headers)
	return &WebhookEscalationBackend{
		targetURL: clean,
		token:     strings.TrimSpace(token),
		headers:   hdrs,
	}, nil
}

// Kind returns "webhook".
func (b *WebhookEscalationBackend) Kind() string { return "webhook" }

// Prepare serializes esc into a JSON HTTP POST payload.
func (b *WebhookEscalationBackend) Prepare(esc domain.Escalation, dedupKey string) (PreparedEscalationPost, error) {
	headers := map[string]string{
		"Content-Type":   "application/json",
		"X-AO-Dedup-Key": dedupKey,
	}
	maps.Copy(headers, b.headers)
	if b.token != "" {
		if _, exists := headers["Authorization"]; !exists {
			headers["Authorization"] = "Bearer " + b.token
		}
	}
	payload := map[string]any{
		"event_type":    "attention.created",
		"dedup_key":     dedupKey,
		"id":            esc.ID,
		"kind":          string(esc.Kind),
		"source":        esc.Source,
		"severity":      string(domain.NormalizeSeverity(string(esc.Severity))),
		"title":         esc.Title,
		"summary":       esc.Summary,
		"workstream_id": esc.WorkstreamID.String(),
		"gate_id":       esc.GateID,
		"project":       esc.Project,
		"url":           esc.URL,
		"created_at":    timeToUnixFloat(esc.CreatedAt),
		"text":          FormatEscalationMessage(esc),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return PreparedEscalationPost{}, err
	}
	return PreparedEscalationPost{
		URL:         b.targetURL,
		Headers:     headers,
		ContentType: "application/json",
		Body:        raw,
	}, nil
}

// NtfyEscalationBackend posts plain-text notifications with standard ntfy headers.
type NtfyEscalationBackend struct {
	topicURL string
	token    string
	headers  map[string]string
}

// NewNtfyEscalationBackend validates topicURL and builds an NtfyEscalationBackend.
func NewNtfyEscalationBackend(topicURL, token string, headers map[string]string) (*NtfyEscalationBackend, error) {
	clean, err := validateHTTPURL(topicURL)
	if err != nil {
		return nil, err
	}
	hdrs := make(map[string]string, len(headers))
	maps.Copy(hdrs, headers)
	return &NtfyEscalationBackend{
		topicURL: clean,
		token:    strings.TrimSpace(token),
		headers:  hdrs,
	}, nil
}

// Kind returns "ntfy".
func (b *NtfyEscalationBackend) Kind() string { return "ntfy" }

// Prepare formats esc as an ntfy HTTP POST request.
func (b *NtfyEscalationBackend) Prepare(esc domain.Escalation, dedupKey string) (PreparedEscalationPost, error) {
	sev := domain.NormalizeSeverity(string(esc.Severity))
	prio := ntfyPriorityBySeverity[sev]
	if prio == "" {
		prio = "default"
	}
	tags := ntfyTagsByKind[esc.Kind]
	if tags == "" {
		tags = "bell"
	}
	title := strings.NewReplacer("\r", " ", "\n", " ").Replace(FormatEscalationTitle(esc))
	headers := map[string]string{
		"Title":          title,
		"Priority":       prio,
		"Tags":           tags,
		"X-AO-Dedup-Key": dedupKey,
	}
	maps.Copy(headers, b.headers)
	if u := strings.TrimSpace(esc.URL); strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://") {
		headers["Click"] = u
	}
	if b.token != "" {
		if _, exists := headers["Authorization"]; !exists {
			headers["Authorization"] = "Bearer " + b.token
		}
	}
	return PreparedEscalationPost{
		URL:         b.topicURL,
		Headers:     headers,
		ContentType: "text/plain; charset=utf-8",
		Body:        []byte(FormatEscalationMessage(esc)),
	}, nil
}

// PushoverEscalationBackend posts form-encoded notifications to Pushover.
type PushoverEscalationBackend struct {
	targetURL string
	token     string
	user      string
}

// NewPushoverEscalationBackend validates credentials and URL for Pushover.
func NewPushoverEscalationBackend(token, user, targetURL string) (*PushoverEscalationBackend, error) {
	tok := strings.TrimSpace(token)
	usr := strings.TrimSpace(user)
	if tok == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "pushover backend requires an application token")
	}
	if usr == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "pushover backend requires a user key")
	}
	rawURL := strings.TrimSpace(targetURL)
	if rawURL == "" {
		rawURL = PushoverAPIURL
	}
	clean, err := validateHTTPURL(rawURL)
	if err != nil {
		return nil, err
	}
	return &PushoverEscalationBackend{
		targetURL: clean,
		token:     tok,
		user:      usr,
	}, nil
}

// Kind returns "pushover".
func (b *PushoverEscalationBackend) Kind() string { return "pushover" }

// Prepare encodes esc as application/x-www-form-urlencoded for Pushover.
func (b *PushoverEscalationBackend) Prepare(esc domain.Escalation, dedupKey string) (PreparedEscalationPost, error) {
	sev := domain.NormalizeSeverity(string(esc.Severity))
	prio := pushoverPriorityBySeverity[sev]
	if prio == "" {
		prio = "0"
	}
	title := FormatEscalationTitle(esc)
	if len(title) > 250 {
		title = title[:250]
	}
	msg := FormatEscalationMessage(esc)
	if len(msg) > 1024 {
		msg = msg[:1024]
	}
	form := url.Values{}
	form.Set("token", b.token)
	form.Set("user", b.user)
	form.Set("title", title)
	form.Set("message", msg)
	form.Set("priority", prio)
	if u := strings.TrimSpace(esc.URL); strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://") {
		form.Set("url", u)
	}
	return PreparedEscalationPost{
		URL:         b.targetURL,
		Headers:     map[string]string{"X-AO-Dedup-Key": dedupKey, "Content-Type": "application/x-www-form-urlencoded"},
		ContentType: "application/x-www-form-urlencoded",
		Body:        []byte(form.Encode()),
	}, nil
}

// EscalationEmitterConfig configures EscalationEmitter.
type EscalationEmitterConfig struct {
	Backend     EscalationBackend
	Store       EscalationDedupStore
	HTTPClient  *http.Client
	MaxRetries  int
	BackoffBase time.Duration
	BackoffMax  time.Duration
	DedupTTL    time.Duration
	Now         func() time.Time
	Sleep       func(ctx context.Context, d time.Duration) error
	Logger      *slog.Logger
}

// EscalationEmitter sends push notifications for newly created human-attention
// items with strict filtering, bounded exponential-backoff retries, and TTL +
// store-backed deduplication.
type EscalationEmitter struct {
	backend     EscalationBackend
	store       EscalationDedupStore
	client      *http.Client
	maxRetries  int
	backoffBase time.Duration
	backoffMax  time.Duration
	dedupTTL    time.Duration
	nowFn       func() time.Time
	sleepFn     func(ctx context.Context, d time.Duration) error
	log         *slog.Logger

	mu        sync.Mutex
	delivered map[string]time.Time
	inFlight  map[string]chan struct{}
}

// NewEscalationEmitter validates cfg and constructs an EscalationEmitter.
func NewEscalationEmitter(cfg EscalationEmitterConfig) (*EscalationEmitter, error) {
	if cfg.Backend == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "escalation emitter requires Backend")
	}
	if cfg.MaxRetries < 0 {
		return nil, domain.NewError(domain.ErrCodeValidation, "max_retries must be >= 0")
	}
	if cfg.DedupTTL < 0 {
		return nil, domain.NewError(domain.ErrCodeValidation, "dedup_ttl must be >= 0")
	}
	maxRetries := cfg.MaxRetries
	if maxRetries == 0 && cfg.BackoffBase == 0 {
		maxRetries = defaultEscalationMaxRetries
	}
	backoffBase := cfg.BackoffBase
	if backoffBase <= 0 {
		backoffBase = defaultEscalationBackoffBase
	}
	backoffMax := cfg.BackoffMax
	if backoffMax <= 0 {
		backoffMax = defaultEscalationBackoffMax
	}
	dedupTTL := cfg.DedupTTL
	if dedupTTL == 0 {
		dedupTTL = defaultEscalationDedupTTL
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newSSRFGuardedHTTPClient(defaultEscalationTimeout, false)
	} else {
		client = hardenInjectedHTTPClient(client)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := cfg.Sleep
	if sleepFn == nil {
		sleepFn = sleepContext
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &EscalationEmitter{
		backend:     cfg.Backend,
		store:       cfg.Store,
		client:      client,
		maxRetries:  maxRetries,
		backoffBase: backoffBase,
		backoffMax:  backoffMax,
		dedupTTL:    dedupTTL,
		nowFn:       nowFn,
		sleepFn:     sleepFn,
		log:         log,
		delivered:   make(map[string]time.Time),
		inFlight:    make(map[string]chan struct{}),
	}, nil
}

// Emit evaluates esc against domain.Escalation.ShouldNotify, deduplicates
// against both in-memory TTL and api_store, and delivers via the configured
// backend with bounded exponential-backoff retries.
func (e *EscalationEmitter) Emit(ctx context.Context, esc domain.Escalation, event string) EmitResult {
	ok, reason := esc.ShouldNotify(event)
	if !ok {
		return EmitResult{Sent: false, Deduplicated: false, Attempts: 0, Reason: reason}
	}
	key := esc.EffectiveDedupKey()
	tenantID, tidErr := tenantIDFromContext(ctx)
	if tidErr != nil {
		return EmitResult{Sent: false, Reason: "tenant_required", DedupKey: key, Error: tidErr.Error()}
	}
	memKey := string(tenantID) + ":" + key

	var (
		now      time.Time
		myFlight chan struct{}
	)
	for {
		e.mu.Lock()
		now = e.nowFn().UTC()
		e.pruneLocked(now)
		if prev, exists := e.delivered[memKey]; exists && e.dedupTTL > 0 && now.Sub(prev) < e.dedupTTL {
			e.mu.Unlock()
			return EmitResult{
				Sent:         false,
				Deduplicated: true,
				Attempts:     0,
				Reason:       "deduplicated",
				DedupKey:     key,
			}
		}
		if e.inFlight == nil {
			e.inFlight = make(map[string]chan struct{})
		}
		if existingCh, busy := e.inFlight[memKey]; busy {
			e.mu.Unlock()
			select {
			case <-existingCh:
				continue
			case <-ctx.Done():
				return EmitResult{
					Sent:     false,
					Reason:   "canceled",
					DedupKey: key,
					Error:    ctx.Err().Error(),
				}
			}
		}
		myFlight = make(chan struct{})
		e.inFlight[memKey] = myFlight
		e.mu.Unlock()
		break
	}
	defer func() {
		e.mu.Lock()
		delete(e.inFlight, memKey)
		close(myFlight)
		e.mu.Unlock()
	}()

	// Cross-restart deduplication backed by api_store attention_items: perform
	// DB read WITHOUT holding e.mu so one tenant's slow store/webhook never
	// stalls other tenants.
	if e.store != nil && e.dedupTTL > 0 && tidErr == nil {
		if dup := e.hasStoreDuplicate(ctx, tenantID, esc, key, now); dup {
			e.mu.Lock()
			e.delivered[memKey] = now
			e.mu.Unlock()
			return EmitResult{
				Sent:         false,
				Deduplicated: true,
				Attempts:     0,
				Reason:       "deduplicated",
				DedupKey:     key,
			}
		}
	}

	post, err := e.backend.Prepare(esc, key)
	if err != nil {
		return EmitResult{
			Sent:     false,
			Reason:   "prepare_failed",
			DedupKey: key,
			Error:    fmt.Sprintf("%s: prepare failed", e.backend.Kind()),
		}
	}

	maxAttempts := e.maxRetries + 1
	var lastStatus *int
	lastErr := ""

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		statusCode, postErr := e.doPost(ctx, post)
		if postErr != nil {
			lastStatus = nil
			lastErr = fmt.Sprintf("%s: transport error", e.backend.Kind())
			if attempt < maxAttempts {
				delay := e.backoffForAttempt(attempt)
				if err := e.sleepFn(ctx, delay); err != nil {
					return EmitResult{
						Sent:     false,
						Attempts: attempt,
						Reason:   "canceled",
						DedupKey: key,
						Error:    err.Error(),
					}
				}
				continue
			}
			e.log.Warn("escalation delivery failed",
				slog.String("backend", e.backend.Kind()),
				slog.String("dedup_key", key),
				slog.Int("attempts", attempt),
			)
			return EmitResult{
				Sent:     false,
				Attempts: attempt,
				Reason:   "delivery_failed",
				DedupKey: key,
				Error:    lastErr,
			}
		}

		sc := statusCode
		lastStatus = &sc
		if statusCode >= 200 && statusCode < 300 {
			e.mu.Lock()
			e.delivered[memKey] = e.nowFn().UTC()
			e.mu.Unlock()
			e.log.Info("escalation delivered",
				slog.String("backend", e.backend.Kind()),
				slog.String("dedup_key", key),
				slog.Int("attempts", attempt),
				slog.Int("status_code", statusCode),
			)
			return EmitResult{
				Sent:       true,
				Attempts:   attempt,
				StatusCode: &sc,
				Reason:     "delivered",
				DedupKey:   key,
			}
		}

		lastErr = fmt.Sprintf("%s: endpoint returned HTTP %d", e.backend.Kind(), statusCode)
		if isRetryableHTTPStatus(statusCode) && attempt < maxAttempts {
			delay := e.backoffForAttempt(attempt)
			if err := e.sleepFn(ctx, delay); err != nil {
				return EmitResult{
					Sent:       false,
					Attempts:   attempt,
					StatusCode: lastStatus,
					Reason:     "canceled",
					DedupKey:   key,
					Error:      err.Error(),
				}
			}
			continue
		}
		e.log.Warn("escalation delivery refused",
			slog.String("backend", e.backend.Kind()),
			slog.String("dedup_key", key),
			slog.Int("status_code", statusCode),
			slog.Int("attempts", attempt),
		)
		return EmitResult{
			Sent:       false,
			Attempts:   attempt,
			StatusCode: lastStatus,
			Reason:     "delivery_failed",
			DedupKey:   key,
			Error:      lastErr,
		}
	}

	return EmitResult{
		Sent:       false,
		Attempts:   maxAttempts,
		StatusCode: lastStatus,
		Reason:     "delivery_failed",
		DedupKey:   key,
		Error:      lastErr,
	}
}

func (e *EscalationEmitter) hasStoreDuplicate(ctx context.Context, tenantID domain.TenantID, esc domain.Escalation, key string, now time.Time) bool {
	var items []domain.AttentionItem
	err := e.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		items, listErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{
			Kind:            esc.Kind,
			Category:        domain.AttentionCategoryRuntime,
			IncludeResolved: true,
		})
		return listErr
	})
	if err != nil {
		return false
	}
	cutoff := now.Add(-e.dedupTTL)
	for _, it := range items {
		if it.ID == esc.ID {
			continue
		}
		itKey := strings.TrimSpace(it.DedupKey)
		if itKey == "" {
			itKey = domain.Escalation{ID: it.ID, Kind: it.Kind, GateID: it.GateID, WorkstreamID: it.WorkstreamID, Title: it.Title}.EffectiveDedupKey()
		}
		if itKey == key && it.CreatedAt.After(cutoff) {
			return true
		}
	}
	return false
}

func (e *EscalationEmitter) doPost(ctx context.Context, post PreparedEscalationPost) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, post.URL, bytes.NewReader(post.Body)) // #nosec G704 -- URL validated at backend construction by operator config
	if err != nil {
		return 0, err
	}
	for k, v := range post.Headers {
		req.Header.Set(k, v)
	}
	if post.ContentType != "" && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", post.ContentType)
	}
	resp, err := e.client.Do(req) // #nosec G704 -- URL validated at backend construction by operator config
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	return resp.StatusCode, nil
}

func (e *EscalationEmitter) pruneLocked(now time.Time) {
	if e.dedupTTL <= 0 {
		clear(e.delivered)
		return
	}
	cutoff := now.Add(-e.dedupTTL)
	for k, ts := range e.delivered {
		if !ts.After(cutoff) {
			delete(e.delivered, k)
		}
	}
}

func (e *EscalationEmitter) backoffForAttempt(attempt int) time.Duration {
	shift := min(max(attempt-1, 0), 10)
	d := e.backoffBase << shift
	if d > e.backoffMax {
		return e.backoffMax
	}
	return d
}

func isRetryableHTTPStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func validateHTTPURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", domain.NewError(domain.ErrCodeValidation, "escalation backend requires a valid http(s) URL")
	}
	return trimmed, nil
}

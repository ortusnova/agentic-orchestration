package intake

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
)

const (
	// DefaultWebhookTimestampHeader carries the Unix epoch seconds timestamp.
	DefaultWebhookTimestampHeader = "X-Intake-Timestamp"
	// DefaultWebhookNonceHeader carries a unique per-delivery nonce for replay protection.
	DefaultWebhookNonceHeader = "X-Intake-Nonce"
	// DefaultWebhookSignatureHeader carries "sha256=<hex>" HMAC-SHA256 signature.
	DefaultWebhookSignatureHeader = "X-Intake-Signature"

	// DefaultWebhookMaxSkew is the maximum allowed timestamp skew (past or future).
	DefaultWebhookMaxSkew = 5 * time.Minute
	// DefaultWebhookReplayTTL is the replay cache retention duration.
	DefaultWebhookReplayTTL = 10 * time.Minute
	// DefaultWebhookMaxReplayEntries caps replay cache entries in memory.
	DefaultWebhookMaxReplayEntries = 50_000
	// DefaultWebhookMaxBodyBytes caps incoming webhook payload size (1 MiB).
	DefaultWebhookMaxBodyBytes int64 = 1 << 20
)

// WebhookAdapter translates a bridge-specific HTTP webhook payload (such as a
// Microsoft Teams bridge or an email-to-HTTP bridge) into a canonical
// InboundRequest and optionally delivers outbound thread status callbacks.
type WebhookAdapter interface {
	Name() string
	Parse(hdr http.Header, body []byte, now time.Time) (InboundRequest, error)
	PostStatus(ctx context.Context, cb StatusCallback) error
}

// SignWebhook computes the canonical HMAC-SHA256 timestamp and signature header
// values ("sha256=<hex>") over "<unix_ts>.<nonce>.<body>".
func SignWebhook(secret string, ts time.Time, nonce string, body []byte) (timestampHeader, signatureHeader string) {
	tsStr := strconv.FormatInt(ts.UTC().Unix(), 10)
	sig := computeWebhookHMAC(secret, tsStr, nonce, body)
	return tsStr, "sha256=" + hex.EncodeToString(sig)
}

func computeWebhookHMAC(secret, tsStr, nonce string, body []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(tsStr))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write([]byte(nonce))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return mac.Sum(nil)
}

// HMACWebhookConfig configures an opt-in HMAC-SHA256 replay-protected webhook
// connector wrapping a WebhookAdapter (e.g. Teams or email bridge).
type HMACWebhookConfig struct {
	Name             string
	Secret           string
	SecretFile       string
	Secrets          []string
	Adapter          WebhookAdapter
	Router           *Router
	TimestampHeader  string
	NonceHeader      string
	SignatureHeader  string
	MaxTimestampSkew time.Duration
	ReplayTTL        time.Duration
	MaxReplayEntries int
	MaxBodyBytes     int64
	Now              func() time.Time
	Logger           *slog.Logger
}

// HMACWebhookConnector implements IntakeConnector and http.Handler with
// fail-closed HMAC-SHA256 signature verification and bounded replay protection.
// It is strictly opt-in and never binds a network port on its own.
type HMACWebhookConnector struct {
	name             string
	secrets          []string
	adapter          WebhookAdapter
	router           *Router
	timestampHeader  string
	nonceHeader      string
	signatureHeader  string
	maxTimestampSkew time.Duration
	replayTTL        time.Duration
	maxReplayEntries int
	maxBodyBytes     int64
	nowFn            func() time.Time
	log              *slog.Logger
	redactor         *secretRedactor

	handlerMu sync.RWMutex
	handler   IntakeHandlerFunc

	replayMu sync.Mutex
	replays  map[string]time.Time
}

// NewHMACWebhookConnector validates cfg and constructs an HMACWebhookConnector.
// Fails closed if no HMAC secret or adapter is configured.
func NewHMACWebhookConnector(cfg HMACWebhookConfig) (*HMACWebhookConnector, error) {
	if cfg.Adapter == nil {
		return nil, errors.New("hmac webhook connector requires a non-nil WebhookAdapter")
	}

	var secrets []string
	primary, err := resolveSecret(cfg.Secret, cfg.SecretFile)
	if err != nil {
		return nil, fmt.Errorf("webhook hmac secret: %w", err)
	}
	if primary != "" {
		secrets = append(secrets, primary)
	}
	for _, s := range cfg.Secrets {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			secrets = append(secrets, trimmed)
		}
	}
	if len(secrets) == 0 {
		return nil, errors.New("webhook hmac secret or secret_file is required")
	}

	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = strings.TrimSpace(cfg.Adapter.Name())
	}
	if name == "" {
		name = string(SourceWebhook)
	}

	tsHeader := firstNonEmpty(cfg.TimestampHeader, DefaultWebhookTimestampHeader)
	nonceHeader := firstNonEmpty(cfg.NonceHeader, DefaultWebhookNonceHeader)
	sigHeader := firstNonEmpty(cfg.SignatureHeader, DefaultWebhookSignatureHeader)

	maxSkew := cfg.MaxTimestampSkew
	if maxSkew <= 0 {
		maxSkew = DefaultWebhookMaxSkew
	}
	replayTTL := cfg.ReplayTTL
	if replayTTL <= 0 {
		replayTTL = max(DefaultWebhookReplayTTL, 2*maxSkew)
	}
	maxReplay := cfg.MaxReplayEntries
	if maxReplay <= 0 {
		maxReplay = DefaultWebhookMaxReplayEntries
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultWebhookMaxBodyBytes
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	return &HMACWebhookConnector{
		name:             name,
		secrets:          secrets,
		adapter:          cfg.Adapter,
		router:           cfg.Router,
		timestampHeader:  tsHeader,
		nonceHeader:      nonceHeader,
		signatureHeader:  sigHeader,
		maxTimestampSkew: maxSkew,
		replayTTL:        replayTTL,
		maxReplayEntries: maxReplay,
		maxBodyBytes:     maxBody,
		nowFn:            nowFn,
		log:              log,
		redactor:         newSecretRedactor(secrets...),
		replays:          make(map[string]time.Time),
	}, nil
}

// Name implements IntakeConnector.
func (c *HMACWebhookConnector) Name() string { return c.name }

// Source implements IntakeConnector.
func (c *HMACWebhookConnector) Source() Source { return SourceWebhook }

// SecretValues returns raw HMAC secrets for upstream log/error redaction.
func (c *HMACWebhookConnector) SecretValues() []string {
	if c == nil {
		return nil
	}
	return append([]string(nil), c.secrets...)
}

// Start binds handler and blocks until ctx is canceled. HTTP traffic is only
// served if the operator explicitly mounts this connector on an HTTP mux.
func (c *HMACWebhookConnector) Start(ctx context.Context, handler IntakeHandlerFunc) error {
	if handler == nil {
		return errors.New("hmac webhook connector requires a non-nil intake handler")
	}
	c.handlerMu.Lock()
	c.handler = handler
	c.handlerMu.Unlock()

	<-ctx.Done()
	return ctx.Err()
}

// PostStatus delegates status callbacks to the underlying WebhookAdapter.
func (c *HMACWebhookConnector) PostStatus(ctx context.Context, cb StatusCallback) error {
	if c == nil || c.adapter == nil {
		return nil
	}
	return c.adapter.PostStatus(ctx, cb)
}

// ServeHTTP enforces HMAC-SHA256 signature verification, timestamp skew bounds,
// and replay protection fail-closed before parsing and routing the webhook.
func (c *HMACWebhookConnector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErrorJSON(w, newIntakeError(http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed, "POST is required for webhook intake"))
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, c.maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeErrorJSON(w, newIntakeError(http.StatusRequestEntityTooLarge, ErrCodePayloadTooLarge, "webhook payload exceeds size limit"))
			return
		}
		writeErrorJSON(w, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "failed to read webhook body"))
		return
	}
	if len(bytes.TrimSpace(body)) == 0 {
		writeErrorJSON(w, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "webhook body must not be empty"))
		return
	}

	now := c.nowFn().UTC()
	if authErr := c.verifyHMACAndReplay(r.Header, body, now); authErr != nil {
		c.log.Warn("webhook authentication rejected",
			slog.String("connector", c.name),
			slog.String("code", string(authErr.Code)),
			slog.String("reason", authErr.Message))
		writeErrorJSON(w, authErr)
		return
	}

	req, err := c.adapter.Parse(r.Header, body, now)
	if err != nil {
		writeErrorJSON(w, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, c.redactor.scrub(err.Error())))
		return
	}
	req.Source = SourceWebhook
	if !req.Thread.Source.Valid() {
		req.Thread.Source = SourceWebhook
	}
	req.Connector = c.name
	if req.Trigger == "" {
		req.Trigger = workclass.TriggerWebhook
	}
	if req.ReceivedAt.IsZero() {
		req.ReceivedAt = now
	}

	handler := c.resolveHandler()
	if handler == nil {
		writeErrorJSON(w, newIntakeError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "webhook intake handler is not ready"))
		return
	}

	res, err := handler(r.Context(), req)
	if err != nil {
		if ie, ok := errors.AsType[*IntakeError](err); ok {
			writeErrorJSON(w, ie)
			return
		}
		writeErrorJSON(w, newIntakeError(http.StatusBadGateway, ErrCodeSubmitFailed, c.redactor.scrub(err.Error())))
		return
	}
	writeJSON(w, http.StatusAccepted, res)
}

func (c *HMACWebhookConnector) resolveHandler() IntakeHandlerFunc {
	c.handlerMu.RLock()
	h := c.handler
	c.handlerMu.RUnlock()
	if h != nil {
		return h
	}
	if c.router != nil {
		return c.router.Route
	}
	return nil
}

func (c *HMACWebhookConnector) verifyHMACAndReplay(hdr http.Header, body []byte, now time.Time) *IntakeError {
	if len(c.secrets) == 0 {
		return newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "webhook HMAC secret is not configured")
	}

	tsStr := strings.TrimSpace(hdr.Get(c.timestampHeader))
	if tsStr == "" {
		return newIntakeError(http.StatusUnauthorized, ErrCodeInvalidSignature, fmt.Sprintf("missing %s header", c.timestampHeader))
	}
	tsSec, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return newIntakeError(http.StatusUnauthorized, ErrCodeTimestampSkew, fmt.Sprintf("invalid %s header", c.timestampHeader))
	}
	ts := time.Unix(tsSec, 0).UTC()
	skew := now.Sub(ts)
	if skew < 0 {
		skew = -skew
	}
	if skew > c.maxTimestampSkew {
		return newIntakeError(http.StatusUnauthorized, ErrCodeTimestampSkew, fmt.Sprintf("webhook timestamp skew %s exceeds limit %s", skew, c.maxTimestampSkew))
	}

	nonce := strings.TrimSpace(hdr.Get(c.nonceHeader))
	if nonce == "" || len(nonce) > 256 || hasControlChars(nonce) {
		return newIntakeError(http.StatusUnauthorized, ErrCodeInvalidSignature, fmt.Sprintf("missing or invalid %s header", c.nonceHeader))
	}

	sigRaw := strings.TrimSpace(hdr.Get(c.signatureHeader))
	if sigRaw == "" {
		return newIntakeError(http.StatusUnauthorized, ErrCodeInvalidSignature, fmt.Sprintf("missing %s header", c.signatureHeader))
	}
	sigHex := sigRaw
	if strings.HasPrefix(strings.ToLower(sigHex), "sha256=") {
		sigHex = sigHex[len("sha256="):]
	} else {
		return newIntakeError(http.StatusUnauthorized, ErrCodeInvalidSignature, "webhook signature must carry sha256= prefix")
	}
	gotMAC, err := hex.DecodeString(sigHex)
	if err != nil || len(gotMAC) != sha256.Size {
		return newIntakeError(http.StatusUnauthorized, ErrCodeInvalidSignature, "malformed webhook HMAC-SHA256 signature")
	}

	matched := false
	for _, sec := range c.secrets {
		expected := computeWebhookHMAC(sec, tsStr, nonce, body)
		if hmac.Equal(gotMAC, expected) {
			matched = true
			break
		}
	}
	if !matched {
		return newIntakeError(http.StatusUnauthorized, ErrCodeInvalidSignature, "webhook HMAC-SHA256 signature verification failed")
	}

	// Only record replay token after cryptographic verification succeeds so
	// unauthenticated callers cannot fill the replay table.
	replaySum := sha256.Sum256([]byte(tsStr + "|" + nonce + "|" + strings.ToLower(sigHex)))
	replayKey := hex.EncodeToString(replaySum[:])

	c.replayMu.Lock()
	defer c.replayMu.Unlock()

	if exp, seen := c.replays[replayKey]; seen && now.Before(exp) {
		return newIntakeError(http.StatusUnauthorized, ErrCodeReplayDetected, "replayed webhook delivery rejected")
	}
	if len(c.replays) >= c.maxReplayEntries {
		c.evictReplaysLocked(now)
	}
	c.replays[replayKey] = now.Add(c.replayTTL)
	return nil
}

func (c *HMACWebhookConnector) evictReplaysLocked(now time.Time) {
	for k, exp := range c.replays {
		if !now.Before(exp) {
			delete(c.replays, k)
		}
	}
	if len(c.replays) < c.maxReplayEntries {
		return
	}
	var oldestKey string
	var oldestExp time.Time
	found := false
	for k, exp := range c.replays {
		if !found || exp.Before(oldestExp) {
			oldestKey = k
			oldestExp = exp
			found = true
		}
	}
	if found {
		delete(c.replays, oldestKey)
	}
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// --- Built-in Teams & Email Bridge WebhookAdapters ---

// BridgeAdapterConfig configures the built-in Teams or Email WebhookAdapter.
type BridgeAdapterConfig struct {
	Name             string
	DefaultWorkClass string
	DefaultTrigger   workclass.Trigger
	CallbackURL      string
	CallbackSecret   string
	HTTPClient       *http.Client
}

type bridgeCallbackClient struct {
	callbackURL    *url.URL
	callbackSecret string
	httpClient     *http.Client
	redactor       *secretRedactor
}

func newBridgeCallbackClient(cfg BridgeAdapterConfig) (*bridgeCallbackClient, error) {
	var parsedURL *url.URL
	if raw := strings.TrimSpace(cfg.CallbackURL); raw != "" {
		u, err := parseHTTPBaseURL(raw)
		if err != nil {
			return nil, fmt.Errorf("bridge callback_url: %w", err)
		}
		parsedURL = u
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &bridgeCallbackClient{
		callbackURL:    parsedURL,
		callbackSecret: strings.TrimSpace(cfg.CallbackSecret),
		httpClient:     hc,
		redactor:       newSecretRedactor(cfg.CallbackSecret),
	}, nil
}

func (b *bridgeCallbackClient) post(ctx context.Context, bridgeName string, cb StatusCallback) error {
	if b == nil || b.callbackURL == nil {
		return nil
	}
	payload := map[string]any{
		"bridge":              bridgeName,
		"workstream_id":       cb.WorkstreamID,
		"workflow_run_id":     cb.WorkflowRunID,
		"workclass_id":        cb.WorkClassID,
		"deliverable_adapter": cb.DeliverableAdapter,
		"status":              cb.Status,
		"deduplicated":        cb.Deduplicated,
		"message":             FormatStatusMessage(cb),
		"reason":              cb.Reason,
		"correlation_id":      cb.CorrelationID,
		"thread":              cb.Thread,
		"updated_at":          cb.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal %s callback: %w", bridgeName, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.callbackURL.String(), bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build %s callback request: %w", bridgeName, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if b.callbackSecret != "" {
		nonce := randomID()
		tsHdr, sigHdr := SignWebhook(b.callbackSecret, time.Now().UTC(), nonce, raw)
		req.Header.Set(DefaultWebhookTimestampHeader, tsHdr)
		req.Header.Set(DefaultWebhookNonceHeader, nonce)
		req.Header.Set(DefaultWebhookSignatureHeader, sigHdr)
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return errors.New(b.redactor.scrub(fmt.Sprintf("%s callback failed: %v", bridgeName, err)))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s callback returned HTTP %d", bridgeName, resp.StatusCode)
	}
	return nil
}

// TeamsWebhookAdapter parses Microsoft Teams bridge webhook JSON payloads.
type TeamsWebhookAdapter struct {
	name             string
	defaultWorkClass string
	defaultTrigger   workclass.Trigger
	callback         *bridgeCallbackClient
}

// NewTeamsWebhookAdapter constructs a TeamsWebhookAdapter.
func NewTeamsWebhookAdapter(cfg BridgeAdapterConfig) (*TeamsWebhookAdapter, error) {
	cb, err := newBridgeCallbackClient(cfg)
	if err != nil {
		return nil, err
	}
	name := firstNonEmpty(cfg.Name, "teams")
	trig := cfg.DefaultTrigger
	if trig == "" {
		trig = workclass.TriggerWebhook
	}
	return &TeamsWebhookAdapter{
		name:             name,
		defaultWorkClass: strings.TrimSpace(cfg.DefaultWorkClass),
		defaultTrigger:   trig,
		callback:         cb,
	}, nil
}

// Name implements WebhookAdapter.
func (a *TeamsWebhookAdapter) Name() string { return a.name }

// Parse implements WebhookAdapter for Microsoft Teams bridge payloads.
func (a *TeamsWebhookAdapter) Parse(hdr http.Header, body []byte, now time.Time) (InboundRequest, error) {
	var payload struct {
		ID           string `json:"id"`
		ChannelID    string `json:"channel_id"`
		Conversation struct {
			ID string `json:"id"`
		} `json:"conversation"`
		ThreadID  string `json:"thread_id"`
		ReplyToID string `json:"reply_to_id"`
		WorkClass string `json:"workclass"`
		Trigger   string `json:"trigger"`
		Repo      string `json:"repo"`
		Subject   string `json:"subject"`
		Title     string `json:"title"`
		Text      string `json:"text"`
		Body      string `json:"body"`
		From      struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"from"`
		TargetPaths  []string          `json:"target_paths"`
		EstimatedUSD float64           `json:"estimated_usd"`
		Metadata     map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return InboundRequest{}, fmt.Errorf("invalid teams webhook JSON: %w", err)
	}

	rawText := firstNonEmpty(payload.Text, payload.Body)
	dir := ParseMentionDirective(rawText)
	channelID := firstNonEmpty(payload.ChannelID, payload.Conversation.ID, "teams-default")
	threadID := firstNonEmpty(payload.ThreadID, payload.ReplyToID, payload.ID)
	if threadID == "" {
		return InboundRequest{}, errors.New("teams webhook requires thread_id, reply_to_id, or id")
	}

	wcID := firstNonEmpty(payload.WorkClass, dir.WorkClassID, a.defaultWorkClass)
	trigger := workclass.Trigger(strings.TrimSpace(payload.Trigger))
	if trigger == "" {
		trigger = dir.Trigger
	}
	if trigger == "" {
		trigger = a.defaultTrigger
	}
	title := firstNonEmpty(payload.Title, payload.Subject, dir.Title)
	desc := firstNonEmpty(dir.Description, rawText, title)

	return InboundRequest{
		Source:      SourceWebhook,
		Connector:   a.name,
		Trigger:     trigger,
		WorkClassID: wcID,
		Title:       title,
		Description: desc,
		Body:        rawText,
		Repo:        firstNonEmpty(payload.Repo, dir.Repo),
		ActorID:     payload.From.ID,
		ActorName:   payload.From.Name,
		Thread: ThreadRef{
			Source:    SourceWebhook,
			ChannelID: channelID,
			ThreadID:  threadID,
			MessageID: payload.ID,
		},
		ExternalEventID: firstNonEmpty(hdr.Get(DefaultWebhookNonceHeader), payload.ID),
		TargetPaths:     payload.TargetPaths,
		EstimatedUSD:    payload.EstimatedUSD,
		Metadata:        payload.Metadata,
		ReceivedAt:      now,
	}, nil
}

// PostStatus implements WebhookAdapter.
func (a *TeamsWebhookAdapter) PostStatus(ctx context.Context, cb StatusCallback) error {
	return a.callback.post(ctx, a.name, cb)
}

// EmailWebhookAdapter parses email-to-HTTP bridge webhook JSON payloads using
// RFC 5322 threading headers (thread_id, references, in_reply_to, message_id).
type EmailWebhookAdapter struct {
	name             string
	defaultWorkClass string
	defaultTrigger   workclass.Trigger
	callback         *bridgeCallbackClient
}

// NewEmailWebhookAdapter constructs an EmailWebhookAdapter.
func NewEmailWebhookAdapter(cfg BridgeAdapterConfig) (*EmailWebhookAdapter, error) {
	cb, err := newBridgeCallbackClient(cfg)
	if err != nil {
		return nil, err
	}
	name := firstNonEmpty(cfg.Name, "email")
	trig := cfg.DefaultTrigger
	if trig == "" {
		trig = workclass.TriggerWebhook
	}
	return &EmailWebhookAdapter{
		name:             name,
		defaultWorkClass: strings.TrimSpace(cfg.DefaultWorkClass),
		defaultTrigger:   trig,
		callback:         cb,
	}, nil
}

// Name implements WebhookAdapter.
func (a *EmailWebhookAdapter) Name() string { return a.name }

// Parse implements WebhookAdapter for email bridge payloads.
func (a *EmailWebhookAdapter) Parse(hdr http.Header, body []byte, now time.Time) (InboundRequest, error) {
	var payload struct {
		MessageID    string            `json:"message_id"`
		ThreadID     string            `json:"thread_id"`
		InReplyTo    string            `json:"in_reply_to"`
		References   []string          `json:"references"`
		From         string            `json:"from"`
		To           string            `json:"to"`
		Mailbox      string            `json:"mailbox"`
		Subject      string            `json:"subject"`
		Text         string            `json:"text"`
		Body         string            `json:"body"`
		WorkClass    string            `json:"workclass"`
		Trigger      string            `json:"trigger"`
		Repo         string            `json:"repo"`
		TargetPaths  []string          `json:"target_paths"`
		EstimatedUSD float64           `json:"estimated_usd"`
		Metadata     map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return InboundRequest{}, fmt.Errorf("invalid email webhook JSON: %w", err)
	}

	firstRef := ""
	for _, ref := range payload.References {
		if trimmed := strings.TrimSpace(ref); trimmed != "" {
			firstRef = trimmed
			break
		}
	}
	threadID := firstNonEmpty(payload.ThreadID, firstRef, payload.InReplyTo, payload.MessageID)
	if threadID == "" {
		return InboundRequest{}, errors.New("email webhook requires thread_id, references, in_reply_to, or message_id")
	}
	channelID := firstNonEmpty(payload.Mailbox, payload.To, "email-default")
	rawBody := firstNonEmpty(payload.Text, payload.Body)
	dir := ParseMentionDirective(rawBody)

	wcID := firstNonEmpty(payload.WorkClass, dir.WorkClassID, a.defaultWorkClass)
	trigger := workclass.Trigger(strings.TrimSpace(payload.Trigger))
	if trigger == "" {
		trigger = dir.Trigger
	}
	if trigger == "" {
		trigger = a.defaultTrigger
	}
	title := firstNonEmpty(payload.Subject, dir.Title)
	desc := firstNonEmpty(dir.Description, rawBody, title)

	return InboundRequest{
		Source:      SourceWebhook,
		Connector:   a.name,
		Trigger:     trigger,
		WorkClassID: wcID,
		Title:       title,
		Description: desc,
		Body:        rawBody,
		Repo:        firstNonEmpty(payload.Repo, dir.Repo),
		ActorID:     strings.TrimSpace(payload.From),
		ActorName:   strings.TrimSpace(payload.From),
		Thread: ThreadRef{
			Source:    SourceWebhook,
			ChannelID: channelID,
			ThreadID:  threadID,
			MessageID: strings.TrimSpace(payload.MessageID),
		},
		ExternalEventID: firstNonEmpty(hdr.Get(DefaultWebhookNonceHeader), payload.MessageID),
		TargetPaths:     payload.TargetPaths,
		EstimatedUSD:    payload.EstimatedUSD,
		Metadata:        payload.Metadata,
		ReceivedAt:      now,
	}, nil
}

// PostStatus implements WebhookAdapter.
func (a *EmailWebhookAdapter) PostStatus(ctx context.Context, cb StatusCallback) error {
	return a.callback.post(ctx, a.name, cb)
}

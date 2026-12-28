// Package sessionclient delivers neutral ao-control session callbacks from
// acp-broker: live viewer metadata registration (POST /api/v1/sessions/{id}/broker)
// and attention_items escalations (POST /api/v1/sessions/{id}/escalate).
//
// Calls authenticate with the session's scoped bearer token and never block
// the caller: one background worker delivers queued escalations with capped
// backoff. Durable step liveness is owned by the orchestrator, so hold/release
// polling locks are unnecessary.
package sessionclient

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Source identifies acp-broker as the origin of runtime attention_items escalations.
const Source = "acp-broker"

// Defaults for retry and request bounds.
const (
	DefaultMinBackoff     = 500 * time.Millisecond
	DefaultMaxBackoff     = 30 * time.Second
	DefaultRequestTimeout = 10 * time.Second
	maxQueuedEscalations  = 32
)

// Config configures a session callback client targeting ao-control.
type Config struct {
	// BaseURL is ao-control's HTTP base URL (from AO_CONTROL_URL / fallbacks).
	BaseURL string

	// SessionID identifies the session targeted by /api/v1/sessions/{id}/...
	SessionID string

	// WorkstreamID optionally tags escalations and viewer registrations with
	// their owning workstream.
	WorkstreamID string

	// Token is the session's scoped bearer token.
	Token secret.Secret

	HTTP           *http.Client
	Logger         *slog.Logger
	MinBackoff     time.Duration
	MaxBackoff     time.Duration
	RequestTimeout time.Duration
}

// Escalation is the attention_items escalation payload posted to
// POST /api/v1/sessions/{id}/escalate.
type Escalation struct {
	SessionID    string `json:"session_id,omitempty"`
	WorkstreamID string `json:"workstream_id,omitempty"`
	Kind         string `json:"kind"`
	Category     string `json:"category,omitempty"`
	Source       string `json:"source,omitempty"`
	Severity     string `json:"severity,omitempty"`
	Title        string `json:"title,omitempty"`
	Message      string `json:"message"`
	URL          string `json:"url,omitempty"`
	DecisionMode string `json:"decision_mode,omitempty"`
}

// BrokerRegistration is the live viewer metadata payload posted to
// POST /api/v1/sessions/{id}/broker.
type BrokerRegistration struct {
	SessionID    string        `json:"session_id,omitempty"`
	WorkstreamID string        `json:"workstream_id,omitempty"`
	HTTPURL      string        `json:"http_url"`
	ViewerToken  secret.Secret `json:"-"`
}

// Client delivers escalations and live viewer registrations to ao-control.
// Construct with New and start with Run.
type Client struct {
	cfg Config
	log *slog.Logger

	mu          sync.Mutex
	escalations []Escalation
	wake        chan struct{}
	stopped     chan struct{}
}

// New returns a Client for cfg.
func New(cfg Config) *Client {
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = DefaultMinBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = DefaultMaxBackoff
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	if cfg.HTTP == nil {
		cfg.HTTP = &http.Client{Timeout: cfg.RequestTimeout}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Client{
		cfg:     cfg,
		log:     log,
		wake:    make(chan struct{}, 1),
		stopped: make(chan struct{}),
	}
}

// Escalate queues an attention_items escalation for asynchronous delivery to
// POST /api/v1/sessions/{id}/escalate. It returns immediately; when too many
// escalations are queued, the oldest is dropped.
func (c *Client) Escalate(e Escalation) {
	e = c.normalizeEscalation(e)
	c.mu.Lock()
	if len(c.escalations) >= maxQueuedEscalations {
		c.log.Warn("dropping a queued escalation", slog.String("kind", c.escalations[0].Kind))
		c.escalations = c.escalations[1:]
	}
	c.escalations = append(c.escalations, e)
	c.mu.Unlock()
	c.signal()
}

func (c *Client) normalizeEscalation(e Escalation) Escalation {
	if e.SessionID == "" {
		e.SessionID = c.cfg.SessionID
	}
	if e.WorkstreamID == "" {
		e.WorkstreamID = c.cfg.WorkstreamID
	}
	if e.Category == "" {
		e.Category = "runtime"
	}
	if e.Source == "" {
		e.Source = Source
	}
	if e.Severity == "" {
		if strings.EqualFold(e.Kind, "permission") {
			e.Severity = "high"
		} else {
			e.Severity = "medium"
		}
	}
	if e.Title == "" {
		e.Title = e.Message
	}
	if e.DecisionMode == "" {
		e.DecisionMode = "runtime_hitl"
	}
	return e
}

func (c *Client) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Run delivers queued escalations until ctx ends.
func (c *Client) Run(ctx context.Context) {
	defer close(c.stopped)
	backoff := time.Duration(0)
	for {
		switch {
		case backoff > 0:
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		case !c.pending():
			select {
			case <-ctx.Done():
				return
			case <-c.wake:
			}
		}
		if ctx.Err() != nil {
			return
		}
		if c.step(ctx) {
			backoff = 0
		} else {
			backoff = c.nextBackoff(backoff)
		}
	}
}

func (c *Client) nextBackoff(current time.Duration) time.Duration {
	if current <= 0 {
		return c.cfg.MinBackoff
	}
	return min(2*current, c.cfg.MaxBackoff)
}

func (c *Client) pending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.escalations) > 0
}

func (c *Client) step(ctx context.Context) bool {
	c.mu.Lock()
	if len(c.escalations) == 0 {
		c.mu.Unlock()
		return true
	}
	esc := c.escalations[0]
	c.mu.Unlock()

	err := c.post(ctx, "escalate", esc)
	if err != nil && retryable(err) {
		c.log.Warn("control-plane escalation failed; retrying", slog.String("kind", esc.Kind), slog.Any("error", err))
		return false
	}
	c.mu.Lock()
	if len(c.escalations) > 0 {
		c.escalations = c.escalations[1:]
	}
	c.mu.Unlock()
	if err != nil {
		c.log.Warn("control-plane refused an escalation", slog.String("kind", esc.Kind), slog.Any("error", err))
	} else {
		c.log.Info("escalated to control plane", slog.String("kind", esc.Kind))
	}
	return true
}

// Close stops Run and waits for the worker goroutine to exit, bounded by ctx.
func (c *Client) Close(ctx context.Context, stopRun context.CancelFunc) {
	if stopRun != nil {
		stopRun()
	}
	select {
	case <-c.stopped:
	case <-ctx.Done():
	}
}

type statusError struct {
	status int
	body   string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("control plane answered %d: %s", e.status, e.body)
}

// retryable reports whether a failed call may succeed later: a transport
// failure or a 5xx answer. A 4xx answer is final.
func retryable(err error) bool {
	if se, ok := errors.AsType[*statusError](err); ok {
		return se.status >= 500
	}
	return true
}

func (c *Client) post(ctx context.Context, action string, body any) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	var payload io.Reader = http.NoBody
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(data)
	}
	endpoint := strings.TrimRight(c.cfg.BaseURL, "/") + "/api/v1/sessions/" + url.PathEscape(c.cfg.SessionID) + "/" + action
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, payload)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.Token.Expose())
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.cfg.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close() //nolint:errcheck // the body is read below; a close error changes nothing
	if resp.StatusCode/100 == 2 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return &statusError{status: resp.StatusCode, body: strings.TrimSpace(string(data))}
}

const (
	brokerReportMaxDelay   = 30 * time.Second
	brokerReportFirstDelay = time.Second
)

// ReportBroker registers the broker's live HTTP viewer address and token with
// ao-control at POST /api/v1/sessions/{id}/broker. It retries transport or 5xx
// errors with capped backoff until it succeeds, a 4xx ends retries, or ctx ends.
func (c *Client) ReportBroker(ctx context.Context, httpURL string, viewerToken secret.Secret) {
	delay := cmp.Or(c.cfg.MinBackoff, brokerReportFirstDelay)
	wirePayload := struct {
		SessionID    string `json:"session_id,omitempty"`
		WorkstreamID string `json:"workstream_id,omitempty"`
		HTTPURL      string `json:"http_url"`
		ViewerToken  string `json:"viewer_token,omitempty"`
	}{
		SessionID:    c.cfg.SessionID,
		WorkstreamID: c.cfg.WorkstreamID,
		HTTPURL:      httpURL,
		ViewerToken:  viewerToken.Expose(),
	}
	for {
		err := c.post(ctx, "broker", wirePayload)
		switch {
		case err == nil:
			c.log.Info("broker address reported to control plane", slog.String("http_url", httpURL))
			return
		case !retryable(err):
			c.log.Warn("control plane refused the broker address", slog.Any("error", err))
			return
		case ctx.Err() != nil:
			return
		}
		c.log.Warn("broker address report failed, retrying", slog.Any("error", err), slog.Duration("retry_in", delay))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(delay*2, brokerReportMaxDelay)
	}
}

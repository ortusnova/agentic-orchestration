// Package intake implements the Go-stdlib-only control-plane workstream
// intake framework: outbound Slack Socket Mode and Discord Gateway WebSocket
// connectors, an opt-in HMAC-SHA256 replay-protected webhook adapter interface
// for Teams/email bridges, a WorkClass policy router with per-thread
// deduplication and thread status callbacks, and an authenticated MCP intake
// server (submit_workstream, get_workstream_intake_status).
package intake

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
)

// Source identifies the canonical intake channel type.
type Source string

const (
	SourceSlack   Source = "slack"
	SourceDiscord Source = "discord"
	SourceWebhook Source = "webhook"
	SourceMCP     Source = "mcp"
)

// Valid reports whether s is a recognized intake source.
func (s Source) Valid() bool {
	switch s {
	case SourceSlack, SourceDiscord, SourceWebhook, SourceMCP:
		return true
	default:
		return false
	}
}

// WorkstreamStatus tracks the lifecycle state of an intake workstream.
type WorkstreamStatus string

const (
	StatusSubmitted    WorkstreamStatus = "submitted"
	StatusDeduplicated WorkstreamStatus = "deduplicated"
	StatusRunning      WorkstreamStatus = "running"
	StatusCompleted    WorkstreamStatus = "completed"
	StatusFailed       WorkstreamStatus = "failed"
	StatusRejected     WorkstreamStatus = "rejected"
)

// Terminal reports whether s represents a completed lifecycle state.
func (s WorkstreamStatus) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusRejected
}

// Valid reports whether s is a supported WorkstreamStatus.
func (s WorkstreamStatus) Valid() bool {
	switch s {
	case StatusSubmitted, StatusDeduplicated, StatusRunning, StatusCompleted, StatusFailed, StatusRejected:
		return true
	default:
		return false
	}
}

// ThreadRef identifies the originating conversation thread for deduplication
// and thread status callbacks.
type ThreadRef struct {
	Source      Source `json:"source"`
	ChannelID   string `json:"channel_id"`
	ThreadID    string `json:"thread_id"`
	MessageID   string `json:"message_id,omitempty"`
	GuildID     string `json:"guild_id,omitempty"`
	WorkspaceID string `json:"workspace_id,omitempty"`
}

// Key returns the canonical per-thread deduplication key.
func (t ThreadRef) Key() string {
	src := strings.TrimSpace(string(t.Source))
	ch := strings.TrimSpace(t.ChannelID)
	th := strings.TrimSpace(t.ThreadID)
	if th == "" {
		th = strings.TrimSpace(t.MessageID)
	}
	if src == "" && ch == "" && th == "" {
		return ""
	}
	return src + ":" + ch + ":" + th
}

// InboundRequest is the normalized workstream request emitted by an
// IntakeConnector or authenticated MCP tool call.
type InboundRequest struct {
	Source          Source            `json:"source"`
	Connector       string            `json:"connector,omitempty"`
	Trigger         workclass.Trigger `json:"trigger"`
	WorkClassID     string            `json:"workclass_id"`
	Title           string            `json:"title"`
	Description     string            `json:"description,omitempty"`
	Body            string            `json:"body,omitempty"`
	Repo            string            `json:"repo,omitempty"`
	ActorID         string            `json:"actor_id,omitempty"`
	ActorName       string            `json:"actor_name,omitempty"`
	Thread          ThreadRef         `json:"thread"`
	ExternalEventID string            `json:"external_event_id,omitempty"`
	CorrelationID   string            `json:"correlation_id,omitempty"`
	WorkflowName    string            `json:"workflow_name,omitempty"`
	TargetPaths     []string          `json:"target_paths,omitempty"`
	EstimatedUSD    float64           `json:"estimated_usd,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	Input           map[string]any    `json:"input,omitempty"`
	ReceivedAt      time.Time         `json:"received_at,omitempty"`
}

// StatusCallback describes a status update posted back to the originating
// conversation thread via IntakeConnector.PostStatus.
type StatusCallback struct {
	WorkstreamID       string           `json:"workstream_id,omitempty"`
	WorkflowRunID      string           `json:"workflow_run_id,omitempty"`
	WorkClassID        string           `json:"workclass_id,omitempty"`
	DeliverableAdapter string           `json:"deliverable_adapter,omitempty"`
	Status             WorkstreamStatus `json:"status"`
	Deduplicated       bool             `json:"deduplicated,omitempty"`
	Message            string           `json:"message"`
	Reason             string           `json:"reason,omitempty"`
	CorrelationID      string           `json:"correlation_id,omitempty"`
	Thread             ThreadRef        `json:"thread"`
	UpdatedAt          time.Time        `json:"updated_at"`
}

// IntakeResult is returned by Router.Route after policy evaluation,
// per-thread deduplication, Hatchet submission, and thread callback dispatch.
type IntakeResult struct {
	Status             WorkstreamStatus  `json:"status"`
	Deduplicated       bool              `json:"deduplicated"`
	WorkstreamID       string            `json:"workstream_id,omitempty"`
	WorkflowRunID      string            `json:"workflow_run_id,omitempty"`
	WorkflowName       string            `json:"workflow_name,omitempty"`
	WorkClassID        string            `json:"workclass_id"`
	DeliverableAdapter string            `json:"deliverable_adapter,omitempty"`
	ThreadKey          string            `json:"thread_key,omitempty"`
	CorrelationID      string            `json:"correlation_id,omitempty"`
	Trigger            workclass.Trigger `json:"trigger,omitempty"`
	Message            string            `json:"message,omitempty"`
	CallbackPosted     bool              `json:"callback_posted,omitempty"`
	CallbackError      string            `json:"callback_error,omitempty"`
	CreatedAt          time.Time         `json:"created_at"`
	UpdatedAt          time.Time         `json:"updated_at"`
}

// IntakeRecord stores the tracked state of an intake-submitted workstream for
// per-thread deduplication and get_workstream_intake_status queries.
type IntakeRecord struct {
	WorkstreamID       string            `json:"workstream_id"`
	WorkflowRunID      string            `json:"workflow_run_id,omitempty"`
	WorkflowName       string            `json:"workflow_name,omitempty"`
	WorkClassID        string            `json:"workclass_id"`
	DeliverableAdapter string            `json:"deliverable_adapter,omitempty"`
	Source             Source            `json:"source"`
	Connector          string            `json:"connector,omitempty"`
	Trigger            workclass.Trigger `json:"trigger"`
	Title              string            `json:"title"`
	Repo               string            `json:"repo,omitempty"`
	ActorID            string            `json:"actor_id,omitempty"`
	ActorName          string            `json:"actor_name,omitempty"`
	Thread             ThreadRef         `json:"thread"`
	ThreadKey          string            `json:"thread_key,omitempty"`
	CorrelationID      string            `json:"correlation_id,omitempty"`
	Status             WorkstreamStatus  `json:"status"`
	Message            string            `json:"message,omitempty"`
	DuplicateCount     int               `json:"duplicate_count"`
	CreatedAt          time.Time         `json:"created_at"`
	UpdatedAt          time.Time         `json:"updated_at"`
}

// IntakeHandlerFunc processes an inbound workstream request from a connector.
type IntakeHandlerFunc func(ctx context.Context, req InboundRequest) (IntakeResult, error)

// IntakeConnector is the transport abstraction implemented by outbound
// Socket Mode / Gateway WebSocket adapters and opt-in HMAC webhook bridges.
type IntakeConnector interface {
	Name() string
	Source() Source
	Start(ctx context.Context, handler IntakeHandlerFunc) error
	PostStatus(ctx context.Context, cb StatusCallback) error
}

// ErrorCode is a stable, machine-readable fail-closed rejection code.
type ErrorCode string

const (
	ErrCodeUnauthorized      ErrorCode = "unauthorized"
	ErrCodeInvalidSignature  ErrorCode = "invalid_signature"
	ErrCodeReplayDetected    ErrorCode = "replay_detected"
	ErrCodeTimestampSkew     ErrorCode = "timestamp_skew"
	ErrCodePolicyUnavailable ErrorCode = "policy_unavailable"
	ErrCodeInvalidRequest    ErrorCode = "invalid_request"
	ErrCodeUnknownWorkClass  ErrorCode = "unknown_workclass"
	ErrCodeTriggerNotAllowed ErrorCode = "trigger_not_allowed"
	ErrCodeGateDenied        ErrorCode = "gate_denied"
	ErrCodeRepoOutOfScope    ErrorCode = "repo_out_of_scope"
	ErrCodePathViolation     ErrorCode = "protected_path_violation"
	ErrCodeLimitExceeded     ErrorCode = "limit_exceeded"
	ErrCodeSubmitFailed      ErrorCode = "hatchet_submit_failed"
	ErrCodeNotFound          ErrorCode = "not_found"
	ErrCodeMethodNotAllowed  ErrorCode = "method_not_allowed"
	ErrCodePayloadTooLarge   ErrorCode = "payload_too_large"
)

// IntakeError is a typed fail-closed error returned by intake connectors,
// policy routing, and the MCP intake server.
type IntakeError struct {
	Code         ErrorCode                  `json:"code"`
	HTTPStatus   int                        `json:"http_status"`
	Message      string                     `json:"message"`
	WorkClassID  string                     `json:"workclass_id,omitempty"`
	DenialReason workclass.DenialReason     `json:"denial_reason,omitempty"`
	Escalation   workclass.EscalationAction `json:"escalation,omitempty"`
	Violations   []workclass.PathViolation  `json:"violations,omitempty"`
}

// Error implements error.
func (e *IntakeError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return string(e.Code)
}

func newIntakeError(status int, code ErrorCode, msg string) *IntakeError {
	return &IntakeError{
		Code:       code,
		HTTPStatus: status,
		Message:    msg,
	}
}

// MentionDirective holds parsed WorkClass/repo/trigger directives and cleaned
// text extracted from a Slack or Discord mention message.
type MentionDirective struct {
	WorkClassID string
	Repo        string
	Trigger     workclass.Trigger
	Title       string
	Description string
}

// ParseMentionDirective strips leading bot mentions (<@U123>, <@!123>) and
// extracts optional inline directives (workclass:..., repo:..., trigger:...)
// from a chat mention body.
func ParseMentionDirective(raw string) MentionDirective {
	cleaned := strings.TrimSpace(raw)
	for {
		trimmed := stripLeadingMention(cleaned)
		if trimmed == cleaned {
			break
		}
		cleaned = strings.TrimSpace(trimmed)
	}

	var dir MentionDirective
	tokens := strings.Fields(cleaned)
	consumed := 0
	for i, tok := range tokens {
		key, val, ok := splitDirectiveToken(tok)
		if !ok {
			break
		}
		switch key {
		case "workclass", "wc", "class":
			if dir.WorkClassID == "" {
				dir.WorkClassID = val
			}
		case "repo", "repository":
			if dir.Repo == "" {
				dir.Repo = val
			}
		case "trigger":
			if dir.Trigger == "" {
				dir.Trigger = workclass.Trigger(val)
			}
		default:
			consumed = i
			goto doneDirectives
		}
		consumed = i + 1
	}

doneDirectives:
	body := strings.TrimSpace(strings.Join(tokens[consumed:], " "))
	if body == "" {
		body = cleaned
	}
	dir.Description = body
	dir.Title = summarizeTitle(body)
	return dir
}

func stripLeadingMention(s string) string {
	if !strings.HasPrefix(s, "<@") {
		return s
	}
	end := strings.IndexByte(s, '>')
	if end <= 2 {
		return s
	}
	rest := strings.TrimLeft(s[end+1:], ":, \t")
	return rest
}

func splitDirectiveToken(tok string) (key, val string, ok bool) {
	sep := strings.IndexAny(tok, ":=")
	if sep <= 0 || sep >= len(tok)-1 {
		return "", "", false
	}
	key = strings.ToLower(strings.TrimSpace(tok[:sep]))
	val = strings.TrimSpace(tok[sep+1:])
	if val == "" {
		return "", "", false
	}
	switch key {
	case "workclass", "wc", "class", "repo", "repository", "trigger":
		return key, val, true
	default:
		return "", "", false
	}
}

func summarizeTitle(body string) string {
	line := strings.TrimSpace(body)
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	const maxTitleLen = 120
	if len(line) > maxTitleLen {
		line = strings.TrimSpace(line[:maxTitleLen-3]) + "..."
	}
	return line
}

// FormatStatusMessage renders a concise human-readable thread callback message
// for Slack, Discord, and webhook bridges.
func FormatStatusMessage(cb StatusCallback) string {
	if strings.TrimSpace(cb.Message) != "" {
		return strings.TrimSpace(cb.Message)
	}
	switch cb.Status {
	case StatusSubmitted:
		if cb.WorkflowRunID != "" {
			return fmt.Sprintf("Workstream %s submitted (workclass=%s, run=%s).", cb.WorkstreamID, cb.WorkClassID, cb.WorkflowRunID)
		}
		return fmt.Sprintf("Workstream %s submitted (workclass=%s).", cb.WorkstreamID, cb.WorkClassID)
	case StatusDeduplicated:
		return fmt.Sprintf("Thread already tracked by active workstream %s (workclass=%s).", cb.WorkstreamID, cb.WorkClassID)
	case StatusRunning:
		return fmt.Sprintf("Workstream %s is running (workclass=%s).", cb.WorkstreamID, cb.WorkClassID)
	case StatusCompleted:
		return fmt.Sprintf("Workstream %s completed (workclass=%s).", cb.WorkstreamID, cb.WorkClassID)
	case StatusFailed:
		return fmt.Sprintf("Workstream %s failed (workclass=%s).", cb.WorkstreamID, cb.WorkClassID)
	case StatusRejected:
		if cb.Reason != "" {
			return fmt.Sprintf("Workstream request rejected (%s).", cb.Reason)
		}
		return "Workstream request rejected by policy."
	default:
		return fmt.Sprintf("Workstream %s status: %s.", cb.WorkstreamID, cb.Status)
	}
}

// Manager coordinates multiple registered IntakeConnectors against a Router.
type Manager struct {
	router     *Router
	connectors []IntakeConnector
	log        *slog.Logger
}

// NewManager creates a Manager wired to router.
func NewManager(router *Router, log *slog.Logger) *Manager {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Manager{
		router: router,
		log:    log,
	}
}

// Register adds conn to the manager and registers it with the router for
// thread status callbacks.
func (m *Manager) Register(conn IntakeConnector) error {
	if conn == nil {
		return errors.New("intake connector must not be nil")
	}
	name := strings.TrimSpace(conn.Name())
	if name == "" {
		return errors.New("intake connector name must not be empty")
	}
	for _, existing := range m.connectors {
		if existing.Name() == name {
			return fmt.Errorf("duplicate intake connector %q", name)
		}
	}
	m.connectors = append(m.connectors, conn)
	if m.router != nil {
		m.router.RegisterConnector(conn)
	}
	return nil
}

// Connectors returns a copy of the registered connectors.
func (m *Manager) Connectors() []IntakeConnector {
	return slices.Clone(m.connectors)
}

// Run starts every registered connector concurrently and waits for all to exit
// after ctx is canceled or a fatal error occurs.
func (m *Manager) Run(ctx context.Context) error {
	if m.router == nil {
		return errors.New("intake manager requires a router")
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)

	handler := func(hctx context.Context, req InboundRequest) (IntakeResult, error) {
		return m.router.Route(hctx, req)
	}

	for _, conn := range m.connectors {
		wg.Add(1)
		go func(c IntakeConnector) {
			defer wg.Done()
			m.log.Info("intake connector starting",
				slog.String("connector", c.Name()),
				slog.String("source", string(c.Source())))
			err := c.Start(runCtx, handler)
			if err != nil && !errors.Is(err, context.Canceled) && runCtx.Err() == nil {
				m.log.Error("intake connector exited with error",
					slog.String("connector", c.Name()),
					slog.String("source", string(c.Source())),
					slog.String("error", err.Error()))
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("connector %s: %w", c.Name(), err)
				}
				errMu.Unlock()
				cancel()
			}
		}(conn)
	}

	wg.Wait()
	return firstErr
}

// --- shared internal helpers ---

type secretRedactor struct {
	secrets []string
}

func newSecretRedactor(secrets ...string) *secretRedactor {
	var clean []string
	for _, s := range secrets {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			clean = append(clean, trimmed)
		}
	}
	return &secretRedactor{secrets: clean}
}

func (r *secretRedactor) scrub(s string) string {
	if r == nil || s == "" || len(r.secrets) == 0 {
		return s
	}
	out := s
	for _, sec := range r.secrets {
		out = strings.ReplaceAll(out, sec, "[REDACTED]")
	}
	return out
}

func resolveSecret(inline, file string) (string, error) {
	if s := strings.TrimSpace(inline); s != "" {
		return s, nil
	}
	file = strings.TrimSpace(file)
	if file == "" {
		return "", nil
	}
	b, err := os.ReadFile(file) // #nosec G304 -- operator-configured secret file path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("secret file %q is empty", file)
	}
	return s, nil
}

func randomID() string {
	var buf [12]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErrorJSON(w http.ResponseWriter, ie *IntakeError) {
	status := http.StatusInternalServerError
	if ie != nil && ie.HTTPStatus >= 400 && ie.HTTPStatus < 600 {
		status = ie.HTTPStatus
	}
	writeJSON(w, status, map[string]any{"error": ie})
}

package apihttp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	defaultSessionIdleTimeoutSecs = 900
	defaultGrantTTLSeconds        = 900
	maxBrokerResponseBytes        = 256 << 10
	subscriberChannelBuffer       = 256
	maxPendingSessionPermissions  = 64
)

// InteractiveSessionStore abstracts tenant-scoped CNPG/SQLite persistence for
// interactive sandbox sessions, grants, and ordered lifecycle events.
// *store.Store satisfies this interface directly.
type InteractiveSessionStore interface {
	store.TenantTxRunner
}

// EscalationStore optionally persists runtime attention_items produced by
// POST /api/v1/sessions/{id}/escalate. *store.Store satisfies this interface.
type EscalationStore interface {
	store.TenantTxRunner
}

// OTLPSpan describes one interactive-session trace span exported to OpenObserve.
type OTLPSpan struct {
	Name        string
	SessionID   string
	Principal   string
	Profile     string
	Backend     string
	Model       string
	StartTime   time.Time
	EndTime     time.Time
	StatusError string
	ExtraAttrs  map[string]any
}

// OTLPSpanExporter emits OTLP trace spans for interactive sessions.
type OTLPSpanExporter interface {
	EmitSpan(ctx context.Context, span OTLPSpan) error
	Close() error
}

// HTTPOTLPInteractiveExporter posts OTLP/HTTP JSON trace spans tagged with
// session.mode=interactive by delegating to ports.OTLPObservabilityProvider.
type HTTPOTLPInteractiveExporter struct {
	provider *ports.OTLPObservabilityProvider
	log      *slog.Logger
}

// NewHTTPOTLPInteractiveExporter creates an OTLP/HTTP trace exporter. An empty
// endpoint acts as a structured-log-only no-op exporter.
func NewHTTPOTLPInteractiveExporter(endpoint string, headers map[string]string, client *http.Client, log *slog.Logger) *HTTPOTLPInteractiveExporter {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &HTTPOTLPInteractiveExporter{
		provider: ports.NewOTLPObservabilityProvider(ports.OTLPConfig{
			Endpoint:    endpoint,
			Headers:     headers,
			ServiceName: "ao-control",
			HTTPClient:  client,
			Logger:      log,
		}),
		log: log,
	}
}

// Close releases idle HTTP connections.
func (e *HTTPOTLPInteractiveExporter) Close() error {
	if e == nil || e.provider == nil {
		return nil
	}
	return e.provider.Close()
}

// EmitSpan maps an interactive-session span to ports.TraceSpan tagged with
// session.mode=interactive and exports it via ports.OTLPObservabilityProvider.
func (e *HTTPOTLPInteractiveExporter) EmitSpan(ctx context.Context, span OTLPSpan) error {
	if e == nil || e.provider == nil {
		return nil
	}
	attrs := make(map[string]any, 8+len(span.ExtraAttrs))
	for k, v := range span.ExtraAttrs {
		if k == "" || v == nil {
			continue
		}
		if s, ok := v.(string); ok && s == "" {
			continue
		}
		attrs[k] = v
	}
	attrs["session.mode"] = SessionModeInteractive
	if span.SessionID != "" {
		attrs["acp.session.id"] = span.SessionID
	}
	if span.Principal != "" {
		attrs["ao.principal"] = span.Principal
	}
	if span.Profile != "" {
		attrs["ao.profile"] = span.Profile
	}
	if span.Backend != "" {
		attrs["ao.backend"] = span.Backend
	}
	if span.Model != "" {
		attrs["gen_ai.request.model"] = span.Model
	}
	tid, _ := tenantIDFromContext(ctx)
	if err := e.provider.EmitSpan(ctx, ports.TraceSpan{
		Name:        span.Name,
		ServiceName: "ao-control",
		TenantID:    tid,
		SessionID:   span.SessionID,
		Principal:   span.Principal,
		StartTime:   span.StartTime,
		EndTime:     span.EndTime,
		StatusError: span.StatusError,
		Attributes:  attrs,
	}); err != nil {
		e.log.Debug("interactive session otlp export failed",
			slog.String("span", span.Name),
			slog.String("session_id", span.SessionID),
			slog.String("error", err.Error()),
		)
	}
	return nil
}

// PromptRunner executes one interactive prompt turn against an agent backend,
// invoking onUpdate for streaming ACP session/update notifications.
type PromptRunner func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error)

// InteractiveSessionConfig configures InteractiveSessionManager.
type InteractiveSessionConfig struct {
	Service             *service.InteractiveSessionService
	Store               InteractiveSessionStore
	Escalations         EscalationStore
	FilesPolicy         *filespolicy.Engine
	Catalog             *workclass.Catalog
	Hatchet             HatchetLeaseClient
	OTLP                OTLPSpanExporter
	PromptRunner        PromptRunner
	DisableEchoFallback bool
	BrokerClient        *http.Client
	DeployEnv           string
	DefaultModel        string
	Logger              *slog.Logger
	Clock               func() time.Time
	AllowedModelsFn     func(ctx context.Context, principal domain.Principal, profile string) ([]string, error)
	SnapshotStore       WorkspaceSnapshotStore
}

// ForgeRepoSpec declares one opt-in zero-credential GitHub repository grant
// (enforced by ao-egress -> nono) for an interactive sandbox session.
type ForgeRepoSpec struct {
	Repository string `json:"repository"`
	Access     string `json:"access"`
}

// CreateSessionRequest is the wire payload for POST /api/v1/sessions.
type CreateSessionRequest struct {
	Mode               domain.SessionMode           `json:"mode,omitempty"`
	WorkstreamID       string                       `json:"workstream_id,omitempty"`
	Profile            string                       `json:"profile"`
	WorkspaceURI       string                       `json:"workspace_uri"`
	SeedCheckpointRef  string                       `json:"seed_checkpoint_ref,omitempty"`
	LocalCoWHost       string                       `json:"local_cow_host,omitempty"`
	Bindings           []filespolicy.BindingRequest `json:"bindings"`
	ForgeRepos         []ForgeRepoSpec              `json:"forge_repos,omitempty"`
	Model              string                       `json:"model"`
	Provider           string                       `json:"provider"`
	Nested             *bool                        `json:"nested"`
	IdleTimeoutSeconds *int                         `json:"idle_timeout_seconds"`
	RequestedScopes    []string                     `json:"requested_scopes"`
	Packs              []string                     `json:"packs"`
	WarmBaselines      []string                     `json:"warm_baselines"`
	Metadata           map[string]any               `json:"metadata"`
	SessionID          string                       `json:"session_id"`
}

// SessionDTO is the JSON wire representation of a persisted interactive session,
// matching workbench/src/workbench/interactive_sessions.py and ao_cli.py.
type SessionDTO struct {
	ID                 string             `json:"id"`
	Mode               domain.SessionMode `json:"mode"`
	WorkstreamID       string             `json:"workstream_id,omitempty"`
	OwnerPrincipal     string             `json:"owner_principal"`
	OwnerKey           string             `json:"owner_key"`
	OwnerGroups        []string           `json:"owner_groups"`
	Profile            string             `json:"profile"`
	WorkClass          string             `json:"workclass"`
	Status             string             `json:"status"`
	WorkspaceURI       string             `json:"workspace_uri"`
	WorkspaceBindings  []map[string]any   `json:"workspace_bindings"`
	Model              string             `json:"model"`
	Provider           string             `json:"provider"`
	Nested             bool               `json:"nested"`
	Backend            string             `json:"backend"`
	WorkerID           string             `json:"worker_id"`
	HatchetRunID       string             `json:"hatchet_run_id"`
	SandboxID          string             `json:"sandbox_id"`
	BrokerURL          string             `json:"broker_url"`
	ACPSessionID       string             `json:"acp_session_id"`
	CheckpointRef      string             `json:"checkpoint_ref"`
	CapabilityGrant    map[string]any     `json:"capability_grant"`
	IdleTimeoutSeconds int                `json:"idle_timeout_seconds"`
	LastActivityAt     float64            `json:"last_activity_at"`
	HibernatedAt       *float64           `json:"hibernated_at"`
	CreatedAt          float64            `json:"created_at"`
	UpdatedAt          float64            `json:"updated_at"`
	StoppedAt          *float64           `json:"stopped_at"`
	Metadata           map[string]any     `json:"metadata"`
	ActiveGrants       []GrantDTO         `json:"active_grants,omitempty"`
	Usage              *SessionUsageDTO   `json:"usage,omitempty"`
}

// SessionUsageDTO summarizes cumulative token and USD spend recorded for a session.
type SessionUsageDTO struct {
	RecordCount  int64   `json:"record_count"`
	InputTokens  int64   `json:"input_tokens"`
	OutputTokens int64   `json:"output_tokens"`
	CachedTokens int64   `json:"cached_tokens"`
	TotalTokens  int64   `json:"total_tokens"`
	TotalCostUSD float64 `json:"total_cost_usd"`
}

// GrantDTO is the JSON wire representation of one interactive_session_grants record.
type GrantDTO struct {
	ID        string   `json:"id"`
	SessionID string   `json:"session_id"`
	GrantKind string   `json:"grant_kind"`
	Target    string   `json:"target"`
	GrantedBy string   `json:"granted_by"`
	Reason    string   `json:"reason"`
	ExpiresAt float64  `json:"expires_at"`
	CreatedAt float64  `json:"created_at"`
	RevokedAt *float64 `json:"revoked_at"`
}

// ConfigOptionItem is one selectable option in an ACP ConfigOptionDTO.
type ConfigOptionItem struct {
	Value string `json:"value"`
	Name  string `json:"name"`
}

// ConfigOptionDTO represents an ACP session config option.
type ConfigOptionDTO struct {
	ID           string             `json:"id"`
	Name         string             `json:"name"`
	Category     string             `json:"category"`
	Type         string             `json:"type"`
	CurrentValue string             `json:"currentValue"`
	Options      []ConfigOptionItem `json:"options,omitempty"`
}

// CreateSessionResponse is the JSON response of POST /api/v1/sessions.
type CreateSessionResponse struct {
	Session         SessionDTO        `json:"session"`
	CapabilityToken string            `json:"capability_token"`
	CapabilityGrant map[string]any    `json:"capability_grant"`
	ConfigOptions   []ConfigOptionDTO `json:"config_options"`
	WSPath          string            `json:"ws_path"`
	EventsPath      string            `json:"events_path"`
	CommandsPath    string            `json:"commands_path"`
}

// SessionListOptions filters List results.
type SessionListOptions struct {
	Status     string
	Profile    string
	IncludeAll bool
	Limit      int
}

// DeleteSessionResponse is returned by DELETE /api/v1/sessions/{id}.
type DeleteSessionResponse struct {
	Deleted bool   `json:"deleted"`
	ID      string `json:"id"`
}

// CheckpointSessionResponse is returned by POST /api/v1/sessions/{id}/checkpoint.
type CheckpointSessionResponse struct {
	Session       SessionDTO `json:"session"`
	CheckpointRef string     `json:"checkpoint_ref"`
	Hibernated    bool       `json:"hibernated"`
	BytesSynced   int64      `json:"bytes_synced"`
}

// StopSessionResponse is returned by POST /api/v1/sessions/{id}/stop.
type StopSessionResponse struct {
	Session       SessionDTO `json:"session"`
	CheckpointRef string     `json:"checkpoint_ref"`
}

// GrantSessionRequest is the payload for POST /api/v1/sessions/{id}/grant.
type GrantSessionRequest struct {
	GrantKind            string                       `json:"grant_kind"`
	Target               string                       `json:"target"`
	TTLSeconds           int                          `json:"ttl_seconds"`
	Reason               string                       `json:"reason"`
	Bindings             []filespolicy.BindingRequest `json:"bindings,omitempty"`
	IssueCapabilityGrant bool                         `json:"issue_capability_grant,omitempty"`
}

// GrantSessionResponse is returned by POST /api/v1/sessions/{id}/grant.
type GrantSessionResponse struct {
	Grant           GrantDTO                     `json:"grant"`
	ActiveGrants    []GrantDTO                   `json:"active_grants"`
	SessionID       string                       `json:"session_id"`
	CapabilityGrant *filespolicy.CapabilityGrant `json:"capability_grant,omitempty"`
}

// BrokerCommandRequest is the payload for POST /api/v1/sessions/{id}/commands.
type BrokerCommandRequest struct {
	Op           string           `json:"op"`
	Text         string           `json:"text"`
	ID           string           `json:"id"`
	Option       string           `json:"option"`
	ToolRequests []map[string]any `json:"tool_requests"`
}

// PromptRequest describes one interactive prompt turn.
type PromptRequest struct {
	PromptText   string
	ToolRequests []map[string]any
	// OnPermission is invoked when a live sandbox acp-broker emits a pending
	// ACP session/request_permission prompt during the turn.
	OnPermission func(reqID string, params map[string]any)
}

// ResolvePermissionRequest captures an audited permission decision for a
// pending ACP session/request_permission prompt.
type ResolvePermissionRequest struct {
	RequestID   string
	Outcome     string // "selected" or "cancelled"
	OptionID    string
	OptionKind  string
	ToolTitle   string
	ToolKind    string
	ToolPaths   []string
	ToolScopes  []string
	Source      string
	SkipForward bool // true when the caller forwards the raw JSON-RPC response on an ACPStreamDialer
}

// ResolvePermissionResult returns the committed audit ID and forwarding status
// for a resolved permission request.
type ResolvePermissionResult struct {
	SessionID       string
	ACPSessionID    string
	RequestID       string
	Outcome         string
	OptionID        string
	Decision        string
	ApprovalAuditID int64
	Forwarded       bool
}

// SessionEscalationRequest is the payload for POST /api/v1/sessions/{id}/escalate,
// matching acp-broker/internal/sessionclient.Escalation and worker-daemon callbacks.
type SessionEscalationRequest struct {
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

// SessionEscalationResponse is returned by POST /api/v1/sessions/{id}/escalate.
type SessionEscalationResponse struct {
	Escalated       bool   `json:"escalated"`
	SessionID       string `json:"session_id"`
	EventSeq        int64  `json:"event_seq"`
	AttentionItemID string `json:"attention_item_id,omitempty"`
	Deduplicated    bool   `json:"deduplicated,omitempty"`
}

// BrokerCallbackRequest is the payload for POST /api/v1/sessions/{id}/broker,
// supporting both acp-broker/internal/sessionclient.BrokerRegistration and
// worker-daemon/internal/interactive/runtime.go lease lifecycle callbacks.
type BrokerCallbackRequest struct {
	SessionID     string `json:"session_id,omitempty"`
	WorkstreamID  string `json:"workstream_id,omitempty"`
	HTTPURL       string `json:"http_url,omitempty"`
	BrokerURL     string `json:"broker_url,omitempty"`
	ViewerToken   string `json:"viewer_token,omitempty"`
	WorkerID      string `json:"worker_id,omitempty"`
	SandboxID     string `json:"sandbox_id,omitempty"`
	Backend       string `json:"backend,omitempty"`
	State         string `json:"state,omitempty"`
	CheckpointRef string `json:"checkpoint_ref,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// BrokerCallbackResponse is returned by POST /api/v1/sessions/{id}/broker.
type BrokerCallbackResponse struct {
	Recorded bool       `json:"recorded"`
	Session  SessionDTO `json:"session"`
}

type tenantSessionKey struct {
	tenantID  domain.TenantID
	sessionID string
}

func makeTenantSessionKey(tenantID domain.TenantID, sessionID string) tenantSessionKey {
	return tenantSessionKey{
		tenantID:  tenantID.Normalized(),
		sessionID: strings.TrimSpace(sessionID),
	}
}

type pendingBrokerPermission struct {
	requestID string
	params    map[string]any
}

// InteractiveSessionManager coordinates durable interactive sandbox sessions,
// capability grants, Hatchet v1 leases, event fanout, and telemetry.
type InteractiveSessionManager struct {
	svc                 *service.InteractiveSessionService
	filesPolicy         *filespolicy.Engine
	catalog             *workclass.Catalog
	hatchet             HatchetLeaseClient
	otlp                OTLPSpanExporter
	promptRunner        PromptRunner
	disableEchoFallback bool
	brokerClient        *http.Client
	brokerDialFn        func(ctx context.Context, network, addr string) (net.Conn, error)
	deployEnv           string
	defaultModel        string
	log                 *slog.Logger
	clock               func() time.Time
	allowedModelsFn     func(ctx context.Context, principal domain.Principal, profile string) ([]string, error)
	snapshots           WorkspaceSnapshotStore

	subMu       sync.RWMutex
	subscribers map[tenantSessionKey]map[chan domain.SessionEvent]struct{}

	turnMu      sync.Mutex
	activeTurns map[tenantSessionKey]*activePromptTurn

	brokerTokensMu sync.RWMutex
	brokerTokens   map[tenantSessionKey]secret.Secret
	brokerLastSeq  map[tenantSessionKey]int64

	pendingPermsMu sync.Mutex
	pendingPerms   map[tenantSessionKey]map[string]pendingBrokerPermission
}

type activePromptTurn struct {
	cancel context.CancelFunc
}

// NewInteractiveSessionManager builds a configured InteractiveSessionManager.
func NewInteractiveSessionManager(cfg InteractiveSessionConfig) (*InteractiveSessionManager, error) {
	if cfg.Service == nil && cfg.Store == nil {
		return nil, errors.New("apihttp: interactive session store is required")
	}
	hatchet := cfg.Hatchet
	if hatchet == nil {
		hatchet = NewLocalHatchetLeaseClient()
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	svc := cfg.Service
	if svc == nil {
		var escalations store.TenantTxRunner
		if cfg.Escalations != nil {
			escalations = cfg.Escalations
		} else if es, ok := cfg.Store.(EscalationStore); ok {
			escalations = es
		}
		var sysStore service.SystemStore
		if ss, ok := cfg.Store.(service.SystemStore); ok {
			sysStore = ss
		}
		svc = service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{
			Store:       cfg.Store,
			Escalations: escalations,
			SystemStore: sysStore,
			Logger:      log,
		})
	}
	otlp := cfg.OTLP
	if otlp == nil {
		otlp = NewHTTPOTLPInteractiveExporter("", nil, nil, log)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}
	defModel := strings.TrimSpace(cfg.DefaultModel)
	brokerClient := cfg.BrokerClient
	var brokerDialFn func(ctx context.Context, network, addr string) (net.Conn, error)
	if brokerClient == nil {
		policy := httpx.OutboundPolicy{
			Timeout:              30 * time.Second,
			AllowPrivateNetworks: true,
			AllowLoopback:        false,
			RedirectMode:         httpx.RedirectReject,
		}
		brokerClient = httpx.NewOutboundClient(policy)
		brokerDialFn = httpx.SafeDialContext(policy)
	} else {
		cloned := *brokerClient
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		brokerClient = &cloned
		if tr, ok := brokerClient.Transport.(*http.Transport); ok && tr != nil && tr.DialContext != nil {
			brokerDialFn = tr.DialContext
		} else {
			brokerDialFn = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
		}
	}
	return &InteractiveSessionManager{
		svc:                 svc,
		filesPolicy:         cfg.FilesPolicy,
		catalog:             cfg.Catalog,
		hatchet:             hatchet,
		otlp:                otlp,
		promptRunner:        cfg.PromptRunner,
		disableEchoFallback: cfg.DisableEchoFallback,
		brokerClient:        brokerClient,
		brokerDialFn:        brokerDialFn,
		deployEnv:           strings.TrimSpace(cfg.DeployEnv),
		defaultModel:        defModel,
		log:                 log,
		clock:               clk,
		allowedModelsFn:     cfg.AllowedModelsFn,
		snapshots:           cfg.SnapshotStore,
		subscribers:         make(map[tenantSessionKey]map[chan domain.SessionEvent]struct{}),
		activeTurns:         make(map[tenantSessionKey]*activePromptTurn),
		brokerTokens:        make(map[tenantSessionKey]secret.Secret),
		brokerLastSeq:       make(map[tenantSessionKey]int64),
		pendingPerms:        make(map[tenantSessionKey]map[string]pendingBrokerPermission),
	}, nil
}

// SetPromptRunner installs or replaces the live PromptRunner used by ExecutePrompt.
func (m *InteractiveSessionManager) SetPromptRunner(fn PromptRunner) {
	if m == nil {
		return
	}
	m.promptRunner = fn
}

// Close shuts down underlying lease and telemetry clients.
func (m *InteractiveSessionManager) Close() error {
	var firstErr error
	if m.hatchet != nil {
		if err := m.hatchet.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if m.otlp != nil {
		if err := m.otlp.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// FilesPolicy returns the configured filespolicy Engine (may be nil).
func (m *InteractiveSessionManager) FilesPolicy() *filespolicy.Engine {
	if m == nil {
		return nil
	}
	return m.filesPolicy
}

func (m *InteractiveSessionManager) requireAccess(ctx context.Context, principal domain.Principal, sessionID string) (domain.Session, domain.TenantID, error) {
	if !principal.IsAuthenticated() {
		return domain.Session{}, "", newSessionError(http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal)
	if err != nil {
		return domain.Session{}, "", mapPolicyOrStoreErr(err)
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return domain.Session{}, "", newSessionError(http.StatusBadRequest, "missing_session_id", "session_id is required")
	}
	sess, err := m.svc.GetSession(ctx, tenantID, sid)
	if err != nil {
		return domain.Session{}, "", mapPolicyOrStoreErr(err)
	}
	if sess.OwnerPrincipal != principal.CanonicalID() && !principal.CanApprove() && !isSessionCallbackPrincipal(principal, sid) {
		return domain.Session{}, "", newSessionError(http.StatusForbidden, "session_forbidden", fmt.Sprintf("principal %q cannot access session %q", principal.CanonicalID(), sid))
	}
	return sess, tenantID, nil
}

func (m *InteractiveSessionManager) emitSpan(ctx context.Context, span OTLPSpan) {
	if m.otlp == nil {
		return
	}
	_ = m.otlp.EmitSpan(ctx, span)
}

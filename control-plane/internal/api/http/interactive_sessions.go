package apihttp

import (
	"bufio"
	"bytes"
	"context"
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

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	defaultInteractiveModel       = "anthropic/claude-sonnet-4-5"
	defaultSessionIdleTimeoutSecs = 900
	defaultGrantTTLSeconds        = 900
	maxBrokerResponseBytes        = 256 << 10
	subscriberChannelBuffer       = 256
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
// session.mode=interactive to an OpenObserve / OTel collector endpoint.
type HTTPOTLPInteractiveExporter struct {
	endpoint string
	headers  map[string]string
	client   *http.Client
	log      *slog.Logger
}

// NewHTTPOTLPInteractiveExporter creates an OTLP/HTTP trace exporter. An empty
// endpoint acts as a structured-log-only no-op exporter.
func NewHTTPOTLPInteractiveExporter(endpoint string, headers map[string]string, client *http.Client, log *slog.Logger) *HTTPOTLPInteractiveExporter {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	return &HTTPOTLPInteractiveExporter{
		endpoint: strings.TrimRight(strings.TrimSpace(endpoint), "/"),
		headers:  maps.Clone(headers),
		client:   client,
		log:      log,
	}
}

// Close releases idle HTTP connections.
func (e *HTTPOTLPInteractiveExporter) Close() error {
	if e != nil && e.client != nil {
		e.client.CloseIdleConnections()
	}
	return nil
}

// EmitSpan builds and exports an OTLP/HTTP JSON span tagged with session.mode=interactive.
func (e *HTTPOTLPInteractiveExporter) EmitSpan(ctx context.Context, span OTLPSpan) error {
	if e == nil || e.endpoint == "" {
		return nil
	}
	payload := buildOTLPTracePayload(span)
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	target := e.endpoint
	if !strings.HasSuffix(target, "/v1/traces") {
		target += "/v1/traces"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw)) // #nosec G704 -- operator-configured OTLP collector endpoint
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req) // #nosec G704 -- operator-configured OTLP collector endpoint
	if err != nil {
		e.log.Debug("interactive session otlp export failed", slog.String("span", span.Name), slog.String("session_id", span.SessionID), slog.String("error", err.Error()))
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func buildOTLPTracePayload(span OTLPSpan) map[string]any {
	otlpKV := func(k string, v any) map[string]any {
		switch val := v.(type) {
		case nil:
			return nil
		case string:
			if val == "" {
				return nil
			}
			return map[string]any{"key": k, "value": map[string]any{"stringValue": val}}
		case bool:
			return map[string]any{"key": k, "value": map[string]any{"boolValue": val}}
		case int:
			return map[string]any{"key": k, "value": map[string]any{"intValue": strconv.Itoa(val)}}
		case int64:
			return map[string]any{"key": k, "value": map[string]any{"intValue": strconv.FormatInt(val, 10)}}
		default:
			return map[string]any{"key": k, "value": map[string]any{"stringValue": fmt.Sprint(val)}}
		}
	}

	attrs := make([]map[string]any, 0, 8+len(span.ExtraAttrs))
	addAttr := func(k string, v any) {
		if kv := otlpKV(k, v); kv != nil {
			attrs = append(attrs, kv)
		}
	}
	addAttr("session.mode", SessionModeInteractive)
	addAttr("acp.session.id", span.SessionID)
	addAttr("ao.principal", span.Principal)
	addAttr("ao.profile", span.Profile)
	addAttr("ao.backend", span.Backend)
	addAttr("gen_ai.request.model", span.Model)
	addAttr("langfuse.session.id", span.SessionID)
	addAttr("langfuse.trace.metadata.session_mode", SessionModeInteractive)

	extraKeys := make([]string, 0, len(span.ExtraAttrs))
	for k := range span.ExtraAttrs {
		extraKeys = append(extraKeys, k)
	}
	slices.Sort(extraKeys)
	for _, k := range extraKeys {
		addAttr(k, span.ExtraAttrs[k])
	}

	spanObj := map[string]any{
		"traceId":           randomHexToken(16),
		"spanId":            randomHexToken(8),
		"name":              span.Name,
		"kind":              1,
		"startTimeUnixNano": strconv.FormatInt(span.StartTime.UTC().UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(span.EndTime.UTC().UnixNano(), 10),
		"attributes":        attrs,
	}
	if span.StatusError != "" {
		spanObj["status"] = map[string]any{"code": 2, "message": span.StatusError}
	}
	return map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{
				"attributes": []map[string]any{
					{"key": "service.name", "value": map[string]any{"stringValue": "ao-control"}},
					{"key": "session.mode", "value": map[string]any{"stringValue": SessionModeInteractive}},
				},
			},
			"scopeSpans": []map[string]any{{
				"scope": map[string]any{"name": "ao_control.interactive"},
				"spans": []map[string]any{spanObj},
			}},
		}},
	}
}

// PromptRunner executes one interactive prompt turn against an agent backend,
// invoking onUpdate for streaming ACP session/update notifications.
type PromptRunner func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error)

// InteractiveSessionConfig configures InteractiveSessionManager.
type InteractiveSessionConfig struct {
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
	MultiTenant         bool
	DefaultTenantID     domain.TenantID
	Logger              *slog.Logger
	Clock               func() time.Time
	AllowedModelsFn     func(ctx context.Context, principal domain.Principal, profile string) ([]string, error)
}

// CreateSessionRequest is the wire payload for POST /api/v1/sessions.
type CreateSessionRequest struct {
	Profile            string                       `json:"profile"`
	WorkspaceURI       string                       `json:"workspace_uri"`
	Bindings           []filespolicy.BindingRequest `json:"bindings"`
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
	ID                 string           `json:"id"`
	OwnerPrincipal     string           `json:"owner_principal"`
	OwnerKey           string           `json:"owner_key"`
	OwnerGroups        []string         `json:"owner_groups"`
	Profile            string           `json:"profile"`
	WorkClass          string           `json:"workclass"`
	Status             string           `json:"status"`
	WorkspaceURI       string           `json:"workspace_uri"`
	WorkspaceBindings  []map[string]any `json:"workspace_bindings"`
	Model              string           `json:"model"`
	Provider           string           `json:"provider"`
	Nested             bool             `json:"nested"`
	Backend            string           `json:"backend"`
	WorkerID           string           `json:"worker_id"`
	HatchetRunID       string           `json:"hatchet_run_id"`
	SandboxID          string           `json:"sandbox_id"`
	BrokerURL          string           `json:"broker_url"`
	ACPSessionID       string           `json:"acp_session_id"`
	CheckpointRef      string           `json:"checkpoint_ref"`
	CapabilityGrant    map[string]any   `json:"capability_grant"`
	IdleTimeoutSeconds int              `json:"idle_timeout_seconds"`
	LastActivityAt     float64          `json:"last_activity_at"`
	HibernatedAt       *float64         `json:"hibernated_at"`
	CreatedAt          float64          `json:"created_at"`
	UpdatedAt          float64          `json:"updated_at"`
	StoppedAt          *float64         `json:"stopped_at"`
	Metadata           map[string]any   `json:"metadata"`
	ActiveGrants       []GrantDTO       `json:"active_grants,omitempty"`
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

// InteractiveSessionManager coordinates durable interactive sandbox sessions,
// capability grants, Hatchet v1 leases, event fanout, and telemetry.
type InteractiveSessionManager struct {
	store               InteractiveSessionStore
	escalations         EscalationStore
	filesPolicy         *filespolicy.Engine
	catalog             *workclass.Catalog
	hatchet             HatchetLeaseClient
	otlp                OTLPSpanExporter
	promptRunner        PromptRunner
	disableEchoFallback bool
	brokerClient        *http.Client
	deployEnv           string
	defaultModel        string
	defaultTenantID     domain.TenantID
	log                 *slog.Logger
	clock               func() time.Time
	allowedModelsFn     func(ctx context.Context, principal domain.Principal, profile string) ([]string, error)

	subMu       sync.RWMutex
	subscribers map[string]map[chan domain.SessionEvent]struct{}

	turnMu      sync.Mutex
	activeTurns map[string]*activePromptTurn

	brokerTokensMu sync.RWMutex
	brokerTokens   map[string]string
}

type activePromptTurn struct {
	cancel context.CancelFunc
}

// NewInteractiveSessionManager builds a configured InteractiveSessionManager.
func NewInteractiveSessionManager(cfg InteractiveSessionConfig) (*InteractiveSessionManager, error) {
	if cfg.Store == nil {
		return nil, errors.New("apihttp: interactive session store is required")
	}
	escalations := cfg.Escalations
	if escalations == nil {
		if es, ok := cfg.Store.(EscalationStore); ok {
			escalations = es
		}
	}
	hatchet := cfg.Hatchet
	if hatchet == nil {
		hatchet = NewLocalHatchetLeaseClient()
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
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
	if defModel == "" {
		defModel = defaultInteractiveModel
	}
	brokerClient := cfg.BrokerClient
	if brokerClient == nil {
		brokerClient = &http.Client{Timeout: 30 * time.Second}
	}
	defTenant := cfg.DefaultTenantID.Normalized()
	if cfg.MultiTenant {
		defTenant = ""
	} else if defTenant.IsEmpty() {
		defTenant = domain.DefaultTenantID
	}
	return &InteractiveSessionManager{
		store:               cfg.Store,
		escalations:         escalations,
		filesPolicy:         cfg.FilesPolicy,
		catalog:             cfg.Catalog,
		hatchet:             hatchet,
		otlp:                otlp,
		promptRunner:        cfg.PromptRunner,
		disableEchoFallback: cfg.DisableEchoFallback,
		brokerClient:        brokerClient,
		deployEnv:           strings.TrimSpace(cfg.DeployEnv),
		defaultModel:        defModel,
		defaultTenantID:     defTenant,
		log:                 log,
		clock:               clk,
		allowedModelsFn:     cfg.AllowedModelsFn,
		subscribers:         make(map[string]map[chan domain.SessionEvent]struct{}),
		activeTurns:         make(map[string]*activePromptTurn),
		brokerTokens:        make(map[string]string),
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

// Create validates workspace bindings and group-scoped session profile rules,
// mints an HMAC-signed capability grant, starts a capability-placed Hatchet v1
// interactive:sandbox-lease, and persists the session.
func (m *InteractiveSessionManager) Create(ctx context.Context, principal domain.Principal, req CreateSessionRequest) (CreateSessionResponse, error) {
	if !principal.IsAuthenticated() {
		return CreateSessionResponse{}, newSessionError(http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal, m.defaultTenantID)
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if m.filesPolicy == nil {
		return CreateSessionResponse{}, newSessionError(http.StatusForbidden, "files_policy_unconfigured", "session files policy is not configured")
	}

	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		sid = "isess-" + randomHexToken(6)
	} else if !isSafePathSegment(sid) {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_session_id", "session_id contains invalid characters")
	}

	profileName := strings.TrimSpace(req.Profile)
	if profileName == "" {
		profileName = "standard"
	}

	caller := callerFromPrincipal(principal)
	startTime := m.clock().UTC()

	validated, err := m.filesPolicy.ValidateBindings(filespolicy.ValidateBindingsRequest{
		Caller:          caller,
		Profile:         profileName,
		WorkspaceURI:    strings.TrimSpace(req.WorkspaceURI),
		Bindings:        req.Bindings,
		Nested:          req.Nested,
		RequestedScopes: req.RequestedScopes,
		Model:           strings.TrimSpace(req.Model),
		FilesOnly:       false,
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if len(validated.Bindings) == 0 {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "missing_workspace", "workspace_uri or at least one binding is required")
	}

	capGrant, err := m.filesPolicy.MintCapabilityGrant(filespolicy.MintGrantRequest{
		Caller:          caller,
		Profile:         profileName,
		SessionID:       sid,
		WorkspaceURI:    strings.TrimSpace(req.WorkspaceURI),
		Bindings:        req.Bindings,
		Nested:          req.Nested,
		RequestedScopes: req.RequestedScopes,
		Model:           strings.TrimSpace(req.Model),
		FilesOnly:       false,
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	effIdle := defaultSessionIdleTimeoutSecs
	if profCfg, ok := m.filesPolicy.Policy().SessionProfiles[profileName]; ok && profCfg.IdleTimeoutSeconds > 0 {
		effIdle = profCfg.IdleTimeoutSeconds
	}
	if req.IdleTimeoutSeconds != nil {
		effIdle = *req.IdleTimeoutSeconds
	}
	if effIdle <= 0 {
		return CreateSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_idle_timeout", "idle_timeout_seconds must be positive")
	}

	effModel := strings.TrimSpace(req.Model)
	if effModel == "" {
		effModel = m.defaultModel
	}
	effProvider := strings.TrimSpace(req.Provider)
	if effProvider == "" {
		if prov, _, ok := strings.Cut(effModel, "/"); ok {
			effProvider = prov
		}
	}

	primaryURI := validated.Bindings[0].URI
	placement := BuildLeasePlacement(m.deployEnv, m.catalog, validated, req.Packs, req.WarmBaselines, "")

	leaseSpec := LeaseSpec{
		SessionID:          sid,
		Principal:          principal.CanonicalID(),
		Profile:            validated.Profile,
		WorkClass:          validated.WorkClass,
		DeployEnv:          placement.DeployEnv,
		Nested:             placement.Nested,
		WorkspaceURI:       primaryURI,
		Bindings:           validated.Bindings,
		Model:              effModel,
		CapabilityGrantID:  capGrant.GrantID,
		IdleTimeoutSeconds: effIdle,
		SessionMode:        SessionModeInteractive,
		Placement:          placement,
	}

	grantSummary := buildCapabilityGrantSummary(capGrant, validated)
	bindingsMaps := validatedBindingsToMaps(validated.Bindings)

	meta := make(map[string]any, len(req.Metadata)+4)
	maps.Copy(meta, req.Metadata)
	meta["session_mode"] = SessionModeInteractive
	if len(placement.Packs) > 0 {
		meta["packs"] = placement.Packs
	}
	if len(placement.WarmBaselines) > 0 {
		meta["warm_baselines"] = placement.WarmBaselines
	}

	// Persist the session row BEFORE triggering Hatchet interactive:sandbox-lease
	// so fast worker callbacks (POST /api/v1/sessions/{id}/broker) never race
	// ahead of the initial INSERT and hit 404 session_not_found.
	var created domain.Session
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Sessions.CreateSession(ctx, domain.Session{
			ID:                 sid,
			OwnerPrincipal:     principal.CanonicalID(),
			OwnerKey:           principal.Key(),
			OwnerGroups:        slices.Clone(principal.Groups),
			Profile:            validated.Profile,
			WorkClass:          validated.WorkClass,
			Status:             domain.SessionStatusCreating,
			WorkspaceURI:       primaryURI,
			WorkspaceBindings:  bindingsMaps,
			Model:              effModel,
			Provider:           effProvider,
			Nested:             placement.Nested,
			Backend:            placement.Backend,
			ACPSessionID:       sid,
			CapabilityGrant:    grantSummary,
			IdleTimeoutSeconds: effIdle,
			Metadata:           meta,
		})
		return txErr
	})
	if err != nil {
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	handle, err := m.hatchet.StartLease(ctx, leaseSpec)
	if err != nil {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if delErr := m.store.WithTx(delCtx, tenantID, func(repos store.Repos) error {
			_, derr := repos.Sessions.DeleteSession(delCtx, sid)
			return derr
		}); delErr != nil {
			m.log.Warn("interactive session cleanup failed after StartLease error",
				slog.String("session_id", sid),
				slog.String("error", delErr.Error()),
			)
		}
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}

	// Atomically merge lease handle fields without clobbering BrokerURL/SandboxID/WorkerID
	// already registered by an in-flight worker callback, and emit the initial state event.
	var stateEv domain.SessionEvent
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		cur, curErr := repos.Sessions.GetSession(ctx, sid)
		mergedMeta := make(map[string]any, len(meta)+1)
		maps.Copy(mergedMeta, meta)
		if curErr == nil && len(cur.Metadata) > 0 {
			maps.Copy(mergedMeta, cur.Metadata)
		}
		mergedMeta["warm_pool"] = handle.WarmPool

		runningStatus := domain.SessionStatusRunning
		patch := store.InteractiveSessionUpdate{
			Status:   &runningStatus,
			Metadata: mergedMeta,
		}
		if handle.Backend != "" && (curErr != nil || cur.Backend == "") {
			b := handle.Backend
			patch.Backend = &b
		}
		if handle.WorkerID != "" && (curErr != nil || cur.WorkerID == "") {
			w := handle.WorkerID
			patch.WorkerID = &w
		}
		if handle.HatchetRunID != "" {
			r := handle.HatchetRunID
			patch.HatchetRunID = &r
		}
		if handle.SandboxID != "" && (curErr != nil || cur.SandboxID == "") {
			sb := handle.SandboxID
			patch.SandboxID = &sb
		}
		if handle.BrokerURL != "" && (curErr != nil || cur.BrokerURL == "") {
			bu := handle.BrokerURL
			patch.BrokerURL = &bu
		}
		if acpID := strings.TrimSpace(handle.ACPSessionID); acpID != "" {
			patch.ACPSessionID = &acpID
		}
		var updErr error
		created, updErr = repos.Sessions.UpdateSession(ctx, sid, patch)
		if updErr != nil {
			return updErr
		}
		stateEv, _ = repos.Sessions.AppendSessionEvent(ctx, sid, "state", map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   created.ACPSessionID,
			"sessionMode": SessionModeInteractive,
			"status":      string(created.Status),
			"backend":     created.Backend,
			"workerId":    created.WorkerID,
		})
		return nil
	})
	if err != nil {
		// Best-effort cleanup of the started Hatchet lease and row so no orphan sandbox leaks.
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, stopErr := m.hatchet.StopLease(stopCtx, sid, handle.HatchetRunID, "create_failed"); stopErr != nil {
			m.log.Warn("interactive session cleanup failed after store error",
				slog.String("session_id", sid),
				slog.String("hatchet_run_id", handle.HatchetRunID),
				slog.String("error", stopErr.Error()),
			)
		}
		_ = m.store.WithTx(stopCtx, tenantID, func(repos store.Repos) error {
			_, derr := repos.Sessions.DeleteSession(stopCtx, sid)
			return derr
		})
		return CreateSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if stateEv.Seq > 0 {
		m.broadcastEvent(sid, stateEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.create",
		SessionID: sid,
		Principal: created.OwnerPrincipal,
		Profile:   created.Profile,
		Backend:   created.Backend,
		Model:     created.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.nested":        created.Nested,
			"ao.workspace_uri": created.WorkspaceURI,
		},
	})
	m.log.Info("interactive session created",
		slog.String("session_id", sid),
		slog.String("principal", created.OwnerPrincipal),
		slog.String("profile", created.Profile),
		slog.String("backend", created.Backend),
		slog.Bool("nested", created.Nested),
	)

	dto := sessionToDTO(created, nil)
	return CreateSessionResponse{
		Session:         dto,
		CapabilityToken: capGrant.GrantToken,
		CapabilityGrant: grantSummary,
		ConfigOptions:   m.ConfigOptions(created, nil),
		WSPath:          "/api/v1/acp",
		EventsPath:      "/api/v1/sessions/" + sid + "/events",
		CommandsPath:    "/api/v1/sessions/" + sid + "/commands",
	}, nil
}

// List lists interactive sessions scoped to principal unless IncludeAll && CanApprove.
func (m *InteractiveSessionManager) List(ctx context.Context, principal domain.Principal, opts SessionListOptions) ([]SessionDTO, error) {
	if !principal.IsAuthenticated() {
		return nil, newSessionError(http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal, m.defaultTenantID)
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}
	filter := store.InteractiveSessionFilter{
		OwnerPrincipal: principal.CanonicalID(),
		Profile:        strings.TrimSpace(opts.Profile),
		Limit:          opts.Limit,
	}
	if opts.IncludeAll && principal.CanApprove() {
		filter.OwnerPrincipal = ""
	}
	if st := strings.TrimSpace(opts.Status); st != "" {
		ds := domain.SessionStatus(st)
		if !domain.IsValidSessionStatus(ds) {
			return nil, newSessionError(http.StatusBadRequest, "invalid_status", fmt.Sprintf("invalid session status %q", st))
		}
		filter.Status = ds
	}
	var rows []domain.Session
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Sessions.ListSessions(ctx, filter)
		return listErr
	})
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}
	out := make([]SessionDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, sessionToDTO(r, nil))
	}
	return out, nil
}

// Get returns a session and its active grants after enforcing owner/approver ACLs.
func (m *InteractiveSessionManager) Get(ctx context.Context, principal domain.Principal, sessionID string) (SessionDTO, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return SessionDTO{}, err
	}
	var grants []domain.SessionGrant
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		grants, listErr = repos.Sessions.ListSessionGrants(ctx, sess.ID, true, m.clock().UTC())
		return listErr
	})
	if err != nil {
		return SessionDTO{}, mapPolicyOrStoreErr(err)
	}
	return sessionToDTO(sess, grants), nil
}

// GetDomainSession returns the raw domain.Session after enforcing owner/approver ACLs.
func (m *InteractiveSessionManager) GetDomainSession(ctx context.Context, principal domain.Principal, sessionID string) (domain.Session, error) {
	sess, _, err := m.requireAccess(ctx, principal, sessionID)
	return sess, err
}

// Delete stops any running lease and removes the session, its grants, and events.
func (m *InteractiveSessionManager) Delete(ctx context.Context, principal domain.Principal, sessionID string) (DeleteSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return DeleteSessionResponse{}, err
	}
	if sess.Status == domain.SessionStatusRunning || sess.Status == domain.SessionStatusResuming {
		if _, err := m.hatchet.StopLease(ctx, sess.ID, sess.HatchetRunID, "deleted by user"); err != nil {
			return DeleteSessionResponse{}, mapPolicyOrStoreErr(err)
		}
	}
	if err := m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		_, derr := repos.Sessions.DeleteSession(ctx, sess.ID)
		return derr
	}); err != nil {
		return DeleteSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	m.cancelActiveTurn(sess.ID)
	m.deleteBrokerToken(sess.ID)
	m.dropSubscribers(sess.ID)
	m.log.Info("interactive session deleted", slog.String("session_id", sess.ID), slog.String("principal", principal.CanonicalID()))
	return DeleteSessionResponse{Deleted: true, ID: sess.ID}, nil
}

// Checkpoint checkpoints a running/hibernated session and optionally hibernates it.
func (m *InteractiveSessionManager) Checkpoint(ctx context.Context, principal domain.Principal, sessionID string, hibernate bool) (CheckpointSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return CheckpointSessionResponse{}, err
	}
	if sess.Status == domain.SessionStatusStopped || sess.Status == domain.SessionStatusFailed {
		return CheckpointSessionResponse{}, newSessionError(http.StatusConflict, "session_not_active", fmt.Sprintf("cannot checkpoint session in status %q", sess.Status))
	}
	startTime := m.clock().UTC()
	res, err := m.hatchet.CheckpointLease(ctx, sess.ID, sess.HatchetRunID, hibernate)
	if err != nil {
		return CheckpointSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	nextStatus := sess.Status
	if hibernate || res.Hibernated {
		nextStatus = domain.SessionStatusHibernated
	}
	patch := store.InteractiveSessionUpdate{
		Status:        &nextStatus,
		CheckpointRef: &res.CheckpointRef,
		TouchActivity: !hibernate,
	}
	if nextStatus == domain.SessionStatusHibernated {
		m.deleteBrokerToken(sess.ID)
		empty := ""
		patch.SandboxID = &empty
		patch.BrokerURL = &empty
	}
	var (
		updated domain.Session
		ckptEv  domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, patch)
		if txErr != nil {
			return txErr
		}
		ckptEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "checkpoint", map[string]any{
			"type":          "checkpoint",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": res.CheckpointRef,
			"hibernated":    nextStatus == domain.SessionStatusHibernated,
			"status":        string(nextStatus),
		})
		return nil
	})
	if err != nil {
		return CheckpointSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if ckptEv.Seq > 0 {
		m.broadcastEvent(sess.ID, ckptEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.checkpoint",
		SessionID: sess.ID,
		Principal: principal.CanonicalID(),
		Profile:   updated.Profile,
		Backend:   updated.Backend,
		Model:     updated.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.hibernated":     nextStatus == domain.SessionStatusHibernated,
			"ao.checkpoint_ref": res.CheckpointRef,
		},
	})
	return CheckpointSessionResponse{
		Session:       sessionToDTO(updated, nil),
		CheckpointRef: res.CheckpointRef,
		Hibernated:    nextStatus == domain.SessionStatusHibernated,
		BytesSynced:   res.BytesSynced,
	}, nil
}

// Hibernate checkpoints and hibernates sessionID cleanly.
func (m *InteractiveSessionManager) Hibernate(ctx context.Context, principal domain.Principal, sessionID string) (CheckpointSessionResponse, error) {
	return m.Checkpoint(ctx, principal, sessionID, true)
}

// Resume ensures sessionID is running, transparently resuming hibernated
// sessions via Hatchet v1 with capability-only placement.
func (m *InteractiveSessionManager) Resume(ctx context.Context, principal domain.Principal, sessionID string) (domain.Session, bool, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return domain.Session{}, false, err
	}
	if sess.Status == domain.SessionStatusRunning {
		return sess, false, nil
	}
	if sess.Status == domain.SessionStatusStopped {
		return domain.Session{}, false, newSessionError(http.StatusConflict, "session_stopped", fmt.Sprintf("session %q is stopped", sessionID))
	}
	if sess.Status != domain.SessionStatusHibernated && sess.Status != domain.SessionStatusCreating && sess.Status != domain.SessionStatusResuming {
		return domain.Session{}, false, newSessionError(http.StatusConflict, "session_unavailable", fmt.Sprintf("session %q is in status %q", sessionID, sess.Status))
	}

	startTime := m.clock().UTC()
	resumingStatus := domain.SessionStatusResuming
	if err := m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		_, updErr := repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{Status: &resumingStatus})
		return updErr
	}); err != nil {
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}

	placement := LeasePlacement{
		DeployEnv:         m.deployEnv,
		Nested:            sess.Nested,
		Backend:           sess.Backend,
		WorkClass:         sess.WorkClass,
		Packs:             extractStringSlice(sess.Metadata, "packs"),
		WarmBaselines:     extractStringSlice(sess.Metadata, "warm_baselines"),
		PreferredWorkerID: sess.WorkerID,
	}
	resumeSpec := LeaseSpec{
		SessionID:           sess.ID,
		Principal:           sess.OwnerPrincipal,
		Profile:             sess.Profile,
		WorkClass:           sess.WorkClass,
		DeployEnv:           m.deployEnv,
		Nested:              sess.Nested,
		WorkspaceURI:        sess.WorkspaceURI,
		Bindings:            mapsToValidatedBindings(sess.WorkspaceBindings),
		Model:               sess.Model,
		IdleTimeoutSeconds:  sess.IdleTimeoutSeconds,
		ResumeCheckpointRef: sess.CheckpointRef,
		PreferredWorkerID:   sess.WorkerID,
		SessionMode:         SessionModeInteractive,
		Placement:           placement,
	}
	handle, err := m.hatchet.ResumeLease(ctx, resumeSpec, sess.CheckpointRef)
	if err != nil {
		// Revert to hibernated on lease failure if previously hibernated.
		if sess.Status == domain.SessionStatusHibernated {
			hib := domain.SessionStatusHibernated
			_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
				_, updErr := repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{Status: &hib})
				return updErr
			})
		}
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}

	runningStatus := domain.SessionStatusRunning
	var (
		updated  domain.Session
		resumeEv domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{
			Status:        &runningStatus,
			Backend:       &handle.Backend,
			WorkerID:      &handle.WorkerID,
			HatchetRunID:  &handle.HatchetRunID,
			SandboxID:     &handle.SandboxID,
			BrokerURL:     &handle.BrokerURL,
			TouchActivity: true,
			Metadata:      map[string]any{"resumed_from": sess.CheckpointRef},
		})
		if txErr != nil {
			return txErr
		}
		resumeEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "resumed", map[string]any{
			"type":          "resumed",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": sess.CheckpointRef,
			"backend":       updated.Backend,
			"workerId":      updated.WorkerID,
			"status":        string(updated.Status),
		})
		return nil
	})
	if err != nil {
		return domain.Session{}, false, mapPolicyOrStoreErr(err)
	}
	if resumeEv.Seq > 0 {
		m.broadcastEvent(sess.ID, resumeEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.resume",
		SessionID: sess.ID,
		Principal: principal.CanonicalID(),
		Profile:   updated.Profile,
		Backend:   updated.Backend,
		Model:     updated.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.resumed_from": sess.CheckpointRef,
		},
	})
	return updated, true, nil
}

// Stop stops a running session via Hatchet v1 and marks it stopped.
func (m *InteractiveSessionManager) Stop(ctx context.Context, principal domain.Principal, sessionID, reason string) (StopSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return StopSessionResponse{}, err
	}
	cleanReason := strings.TrimSpace(reason)
	if cleanReason == "" {
		cleanReason = "stopped by user"
	}
	ckptRef := sess.CheckpointRef
	if sess.Status == domain.SessionStatusRunning || sess.Status == domain.SessionStatusResuming {
		res, err := m.hatchet.StopLease(ctx, sess.ID, sess.HatchetRunID, cleanReason)
		if err != nil {
			return StopSessionResponse{}, mapPolicyOrStoreErr(err)
		}
		if res.CheckpointRef != "" {
			ckptRef = res.CheckpointRef
		}
	}
	m.cancelActiveTurn(sess.ID)
	m.deleteBrokerToken(sess.ID)
	stoppedStatus := domain.SessionStatusStopped
	empty := ""
	var (
		updated domain.Session
		endedEv domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{
			Status:        &stoppedStatus,
			CheckpointRef: &ckptRef,
			SandboxID:     &empty,
			BrokerURL:     &empty,
			Metadata:      map[string]any{"stop_reason": cleanReason},
		})
		if txErr != nil {
			return txErr
		}
		endedEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "ended", map[string]any{
			"type":          "ended",
			"sessionId":     updated.ACPSessionID,
			"status":        string(updated.Status),
			"checkpointRef": ckptRef,
			"reason":        cleanReason,
		})
		return nil
	})
	if err != nil {
		return StopSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	if endedEv.Seq > 0 {
		m.broadcastEvent(sess.ID, endedEv)
	}
	m.log.Info("interactive session stopped", slog.String("session_id", sess.ID), slog.String("reason", cleanReason))
	return StopSessionResponse{
		Session:       sessionToDTO(updated, nil),
		CheckpointRef: ckptRef,
	}, nil
}

// Grant records a time-bounded runtime grant on sessionID and optionally issues
// a group-scoped HMAC-signed filespolicy capability grant (fg1.*).
func (m *InteractiveSessionManager) Grant(ctx context.Context, principal domain.Principal, sessionID string, req GrantSessionRequest) (GrantSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return GrantSessionResponse{}, err
	}

	kindRaw := strings.ToLower(strings.TrimSpace(req.GrantKind))
	if kindRaw == "" {
		kindRaw = string(domain.SessionGrantScope)
	}

	var issuedCapGrant *filespolicy.CapabilityGrant
	storeKind := domain.SessionGrantKind(kindRaw)

	// Support issuing a fresh group-scoped HMAC files:// capability grant.
	if kindRaw == "files" || len(req.Bindings) > 0 || req.IssueCapabilityGrant {
		if m.filesPolicy == nil {
			return GrantSessionResponse{}, newSessionError(http.StatusForbidden, "files_policy_unconfigured", "files policy engine is not configured")
		}
		bindings := req.Bindings
		if len(bindings) == 0 && strings.TrimSpace(req.Target) != "" {
			bindings = []filespolicy.BindingRequest{{URI: strings.TrimSpace(req.Target), Mode: filespolicy.ModeReadOnly}}
		}
		cg, cerr := m.filesPolicy.MintCapabilityGrant(filespolicy.MintGrantRequest{
			Caller:    callerFromPrincipal(principal),
			Profile:   sess.Profile,
			SessionID: sess.ID,
			Bindings:  bindings,
			FilesOnly: len(bindings) > 0 && strings.HasPrefix(strings.ToLower(strings.TrimSpace(bindings[0].URI)), "files://"),
		})
		if cerr != nil {
			return GrantSessionResponse{}, mapPolicyOrStoreErr(cerr)
		}
		issuedCapGrant = cg
		if kindRaw == "files" {
			storeKind = domain.SessionGrantPermission
			if strings.TrimSpace(req.Target) == "" && len(cg.Bindings) > 0 {
				req.Target = cg.Bindings[0].URI
			}
		}
	}

	// Protected path overrides and extra external scopes require APPROVER role fail-closed.
	if storeKind == domain.SessionGrantPath && !principal.CanApprove() {
		return GrantSessionResponse{}, newSessionError(http.StatusForbidden, "approver_required", "granting protected path exceptions requires the approver role")
	}
	if storeKind == domain.SessionGrantScope && !principal.CanApprove() {
		return GrantSessionResponse{}, newSessionError(http.StatusForbidden, "approver_required", "granting additional external scopes requires the approver role")
	}

	ttl := req.TTLSeconds
	if ttl == 0 {
		ttl = defaultGrantTTLSeconds
	}
	if ttl <= 0 {
		return GrantSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_ttl", "ttl_seconds must be positive")
	}

	now := m.clock().UTC()
	var (
		rec     domain.SessionGrant
		active  []domain.SessionGrant
		grantEv domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		rec, txErr = repos.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
			SessionID: sess.ID,
			GrantKind: storeKind,
			Target:    strings.TrimSpace(req.Target),
			GrantedBy: principal.Key(),
			Reason:    strings.TrimSpace(req.Reason),
			ExpiresAt: now.Add(time.Duration(ttl) * time.Second),
		})
		if txErr != nil {
			return txErr
		}
		active, txErr = repos.Sessions.ListSessionGrants(ctx, sess.ID, true, now)
		if txErr != nil {
			return txErr
		}
		grantEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "grant", map[string]any{
			"type":      "grant",
			"sessionId": sess.ACPSessionID,
			"grant":     grantToDTO(rec),
		})
		return nil
	})
	if err != nil {
		return GrantSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	grantDTO := grantToDTO(rec)
	activeDTOs := grantsToDTOs(active)
	if grantEv.Seq > 0 {
		m.broadcastEvent(sess.ID, grantEv)
	}
	return GrantSessionResponse{
		Grant:           grantDTO,
		ActiveGrants:    activeDTOs,
		SessionID:       sess.ID,
		CapabilityGrant: issuedCapGrant,
	}, nil
}

// RecordCommand handles human-first acp-broker commands (state, prompt, steer,
// interrupt, cancel, takeover, permit).
func (m *InteractiveSessionManager) RecordCommand(ctx context.Context, principal domain.Principal, sessionID string, cmd BrokerCommandRequest) (map[string]any, error) {
	op := strings.ToLower(strings.TrimSpace(cmd.Op))
	if op == "" {
		return nil, newSessionError(http.StatusBadRequest, "invalid_command", "command op is required")
	}
	switch op {
	case "state":
		sess, _, err := m.requireAccess(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   sess.ACPSessionID,
			"sessionMode": SessionModeInteractive,
			"status":      string(sess.Status),
			"backend":     sess.Backend,
		}, nil

	case "prompt":
		res, err := m.ExecutePrompt(ctx, principal, sessionID, PromptRequest{
			PromptText:   cmd.Text,
			ToolRequests: cmd.ToolRequests,
		}, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":   "result",
			"op":     "prompt",
			"result": res,
		}, nil

	case "steer":
		text := strings.TrimSpace(cmd.Text)
		if text == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_command", "steer requires text")
		}
		tenantID, err := tenantIDFromPrincipal(principal, m.defaultTenantID)
		if err != nil {
			return nil, mapPolicyOrStoreErr(err)
		}
		sess, resumed, err := m.Resume(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		var steerEv domain.SessionEvent
		_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			_, _ = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{TouchActivity: true})
			steerEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "steer", map[string]any{
				"type":      "steer",
				"sessionId": sess.ACPSessionID,
				"text":      text,
			})
			return nil
		})
		if steerEv.Seq > 0 {
			m.broadcastEvent(sess.ID, steerEv)
		}
		return map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   sess.ACPSessionID,
			"sessionMode": SessionModeInteractive,
			"resumed":     resumed,
		}, nil

	case "interrupt", "cancel", "takeover":
		if _, err := m.CancelPrompt(ctx, principal, sessionID); err != nil {
			return nil, err
		}
		sess, _, err := m.requireAccess(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   sess.ACPSessionID,
			"sessionMode": SessionModeInteractive,
		}, nil

	case "permit":
		sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		reqID := strings.TrimSpace(cmd.ID)
		opt := strings.TrimSpace(cmd.Option)
		if reqID == "" || opt == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_command", "permit requires id and option")
		}
		var permEv domain.SessionEvent
		_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			_, _ = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{TouchActivity: true})
			permEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "permission_resolved", map[string]any{
				"type":       "permission_resolved",
				"id":         reqID,
				"option":     opt,
				"resolvedBy": principal.CanonicalID(),
			})
			return nil
		})
		if permEv.Seq > 0 {
			m.broadcastEvent(sess.ID, permEv)
		}
		return map[string]any{
			"type":      "permission_resolved",
			"id":        reqID,
			"option":    opt,
			"sessionId": sess.ACPSessionID,
		}, nil

	default:
		return nil, newSessionError(http.StatusBadRequest, "unknown_command", fmt.Sprintf("unsupported command op %q", op))
	}
}

// ExecutePrompt runs one interactive prompt turn, transparently resuming a
// hibernated session, enforcing capability policy on requested tool actions,
// and streaming ACP session/update notifications.
func (m *InteractiveSessionManager) ExecutePrompt(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	req PromptRequest,
	onUpdate func(map[string]any),
) (map[string]any, error) {
	cleanText := strings.TrimSpace(req.PromptText)
	if cleanText == "" {
		return nil, newSessionError(http.StatusBadRequest, "empty_prompt", "prompt text is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal, m.defaultTenantID)
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}

	sess, resumed, err := m.Resume(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		sess, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{TouchActivity: true})
		return txErr
	})
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}

	startTime := m.clock().UTC()
	turnCtx, turnCancel := context.WithCancel(ctx)
	turn := &activePromptTurn{cancel: turnCancel}
	m.setActiveTurn(sess.ID, turn)
	defer func() {
		turnCancel()
		m.clearActiveTurn(sess.ID, turn)
	}()

	emitUpdate := func(updateObj map[string]any) {
		m.emitEvent(ctx, tenantID, sess.ID, "update", map[string]any{
			"type":      "update",
			"sessionId": sess.ACPSessionID,
			"update":    updateObj,
		})
		if onUpdate != nil {
			onUpdate(updateObj)
		}
	}

	var denied []map[string]any
	var allowed []map[string]any
	capCtx := ContextWithTenantID(ctx, tenantID)
	for idx, treq := range req.ToolRequests {
		toolName := firstNonEmpty(asString(treq["tool"]), "workspace_tool")
		toolPath := asString(treq["path"])
		extScope := asString(treq["external_scope"])
		callID := firstNonEmpty(asString(treq["call_id"]), fmt.Sprintf("call-%d", idx+1))

		ok, reason := m.CheckCapability(capCtx, sess, toolName, toolPath, extScope)
		entry := map[string]any{
			"call_id":        callID,
			"tool":           toolName,
			"path":           toolPath,
			"external_scope": extScope,
			"reason":         reason,
		}
		if !ok {
			denied = append(denied, entry)
			emitUpdate(map[string]any{
				"sessionUpdate": "tool_call_update",
				"toolCallId":    callID,
				"title":         toolName,
				"status":        "failed",
				"content":       []map[string]any{{"type": "content", "content": map[string]any{"type": "text", "text": "denied: " + reason}}},
			})
		} else {
			allowed = append(allowed, entry)
			emitUpdate(map[string]any{
				"sessionUpdate": "tool_call_update",
				"toolCallId":    callID,
				"title":         toolName,
				"status":        "completed",
				"content":       []map[string]any{{"type": "content", "content": map[string]any{"type": "text", "text": reason}}},
			})
		}
	}

	if len(denied) > 0 {
		m.emitSpan(ctx, OTLPSpan{
			Name:        "interactive.turn.denied",
			SessionID:   sess.ID,
			Principal:   principal.CanonicalID(),
			Profile:     sess.Profile,
			Backend:     sess.Backend,
			Model:       sess.Model,
			StartTime:   startTime,
			EndTime:     m.clock().UTC(),
			StatusError: asString(denied[0]["reason"]),
			ExtraAttrs: map[string]any{
				"ao.resumed":      resumed,
				"ao.denied_count": len(denied),
			},
		})
		return map[string]any{
			"stopReason":  "refusal",
			"resumed":     resumed,
			"denied":      denied,
			"allowed":     allowed,
			"sessionMode": SessionModeInteractive,
		}, nil
	}

	if turnCtx.Err() != nil {
		return map[string]any{"stopReason": "cancelled", "resumed": resumed, "sessionMode": SessionModeInteractive}, nil
	}

	var result map[string]any
	switch {
	case m.promptRunner != nil:
		r, rerr := m.promptRunner(turnCtx, sess, cleanText, emitUpdate)
		if rerr != nil {
			if errors.Is(rerr, context.Canceled) || turnCtx.Err() != nil {
				result = map[string]any{"stopReason": "cancelled"}
			} else {
				return nil, mapPolicyOrStoreErr(rerr)
			}
		} else {
			result = maps.Clone(r)
		}
	case strings.TrimSpace(sess.BrokerURL) != "":
		r, rerr := m.ForwardPromptToBroker(turnCtx, sess, cleanText, emitUpdate)
		if rerr != nil {
			if errors.Is(rerr, context.Canceled) || turnCtx.Err() != nil {
				result = map[string]any{"stopReason": "cancelled"}
			} else {
				return nil, rerr
			}
		} else {
			result = r
		}
	case m.disableEchoFallback:
		return nil, newSessionError(http.StatusServiceUnavailable, "interactive_backend_unavailable", "no live interactive prompt backend or sandbox broker is available for this session")
	default:
		replyText := fmt.Sprintf("[%s:%s] %s", sess.Backend, sess.Profile, cleanText)
		emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": replyText},
		})
		stopReason := "end_turn"
		if turnCtx.Err() != nil {
			stopReason = "cancelled"
		}
		result = map[string]any{
			"stopReason": stopReason,
			"output":     replyText,
			"usage": map[string]any{
				"inputTokens":  max(1, len(strings.Fields(cleanText))),
				"outputTokens": max(1, len(strings.Fields(replyText))),
			},
		}
	}

	if result == nil {
		result = map[string]any{}
	}
	if turnCtx.Err() != nil {
		result["stopReason"] = "cancelled"
	}

	var resultEv domain.SessionEvent
	_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		_, _ = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{TouchActivity: true})
		resultEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "result", map[string]any{
			"type":      "result",
			"op":        "prompt",
			"sessionId": sess.ACPSessionID,
			"result":    result,
		})
		return nil
	})
	if resultEv.Seq > 0 {
		m.broadcastEvent(sess.ID, resultEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.turn",
		SessionID: sess.ID,
		Principal: principal.CanonicalID(),
		Profile:   sess.Profile,
		Backend:   sess.Backend,
		Model:     sess.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.resumed":           resumed,
			"acp.turn.stop_reason": firstNonEmpty(asString(result["stopReason"]), "end_turn"),
		},
	})

	result["resumed"] = resumed
	result["allowed"] = allowed
	result["sessionMode"] = SessionModeInteractive
	return result, nil
}

// CancelPrompt cancels any in-flight prompt turn for sessionID and notifies the
// sandbox broker if running.
func (m *InteractiveSessionManager) CancelPrompt(ctx context.Context, principal domain.Principal, sessionID string) (map[string]any, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	m.cancelActiveTurn(sess.ID)
	if strings.TrimSpace(sess.BrokerURL) != "" && sess.Status == domain.SessionStatusRunning {
		bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = m.postBrokerCommand(bctx, sess.ID, sess.BrokerURL, map[string]any{"op": "interrupt"})
	}
	m.emitEvent(ctx, tenantID, sess.ID, "cancelled", map[string]any{
		"type":      "cancelled",
		"sessionId": sess.ACPSessionID,
	})
	return map[string]any{"cancelled": true, "session_id": sess.ID}, nil
}

// SetConfigOption updates a session's mutable ACP config option (model or
// idle_timeout_seconds) and emits a config_option_update event.
func (m *InteractiveSessionManager) SetConfigOption(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	configID string,
	value any,
) ([]ConfigOptionDTO, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	cid := strings.TrimSpace(configID)
	switch cid {
	case "model":
		modelVal := strings.TrimSpace(asString(value))
		if modelVal == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_model", "model value must not be empty")
		}
		if m.filesPolicy != nil {
			if prof, ok := m.filesPolicy.Policy().SessionProfiles[sess.Profile]; ok {
				if len(prof.AllowedModels) > 0 && !slices.Contains(prof.AllowedModels, modelVal) {
					return nil, newSessionError(http.StatusForbidden, "model_forbidden", fmt.Sprintf("model %q is not allowed by profile %q", modelVal, prof.Name))
				}
			}
		}
		var catalogModels []string
		if m.allowedModelsFn != nil {
			var cerr error
			catalogModels, cerr = m.allowedModelsFn(ctx, principal, sess.Profile)
			if cerr != nil {
				return nil, mapPolicyOrStoreErr(cerr)
			}
			if !slices.Contains(catalogModels, modelVal) {
				return nil, newSessionError(http.StatusForbidden, "model_not_entitled", fmt.Sprintf("model %q is not entitled for %s", modelVal, principal.CanonicalID()))
			}
		}
		prov := sess.Provider
		if p, _, ok := strings.Cut(modelVal, "/"); ok {
			prov = p
		}
		var updated domain.Session
		err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			var txErr error
			updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{
				Model:         &modelVal,
				Provider:      &prov,
				TouchActivity: true,
			})
			return txErr
		})
		if err != nil {
			return nil, mapPolicyOrStoreErr(err)
		}
		opts := m.ConfigOptions(updated, catalogModels)
		m.emitEvent(ctx, tenantID, sess.ID, "update", map[string]any{
			"sessionId": updated.ACPSessionID,
			"update": map[string]any{
				"sessionUpdate": "config_option_update",
				"configOptions": opts,
			},
		})
		return opts, nil

	case "idle_timeout_seconds":
		secs, ok := parseIntAny(value)
		if !ok || secs <= 0 {
			return nil, newSessionError(http.StatusBadRequest, "invalid_idle_timeout", "idle_timeout_seconds must be a positive integer")
		}
		var updated domain.Session
		err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			var txErr error
			updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{
				IdleTimeoutSeconds: &secs,
				TouchActivity:      true,
			})
			return txErr
		})
		if err != nil {
			return nil, mapPolicyOrStoreErr(err)
		}
		return m.ConfigOptions(updated, nil), nil

	default:
		return nil, newSessionError(http.StatusBadRequest, "unknown_config_option", fmt.Sprintf("unsupported config option %q", cid))
	}
}

// Escalate records a runtime escalation from acp-broker, worker-daemon, or an
// operator, appending a session event and persisting a runtime AttentionItem.
func (m *InteractiveSessionManager) Escalate(ctx context.Context, sessionID string, req SessionEscalationRequest) (SessionEscalationResponse, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return SessionEscalationResponse{}, newSessionError(http.StatusBadRequest, "missing_session_id", "session_id is required")
	}
	tenantID, err := tenantIDFromContext(ctx, m.defaultTenantID)
	if err != nil {
		return SessionEscalationResponse{}, mapPolicyOrStoreErr(err)
	}
	kind := strings.TrimSpace(req.Kind)
	msg := strings.TrimSpace(req.Message)
	if kind == "" && msg == "" {
		return SessionEscalationResponse{}, newSessionError(http.StatusBadRequest, "invalid_escalation", "kind or message is required")
	}
	if kind == "" {
		kind = "escalation"
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = firstNonEmpty(msg, kind)
	}
	source := firstNonEmpty(req.Source, "acp-broker")
	severity := domain.NormalizeSeverity(req.Severity)
	if strings.TrimSpace(req.Severity) == "" && strings.EqualFold(kind, "permission") {
		severity = domain.SeverityHigh
	}
	decisionMode := domain.DecisionMode(strings.TrimSpace(req.DecisionMode))
	if !domain.IsValidDecisionMode(decisionMode) {
		decisionMode = domain.DecisionModeRuntimeHITL
	}

	var (
		sess    domain.Session
		ev      domain.SessionEvent
		resp    SessionEscalationResponse
		sameEsc = m.escalations != nil && any(m.escalations) == any(m.store)
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		sess, txErr = repos.Sessions.GetSession(ctx, sid)
		if txErr != nil {
			return txErr
		}
		ev, txErr = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "escalation", map[string]any{
			"type":          "escalation",
			"sessionId":     sess.ACPSessionID,
			"kind":          kind,
			"source":        source,
			"severity":      string(severity),
			"title":         title,
			"message":       msg,
			"url":           strings.TrimSpace(req.URL),
			"decision_mode": string(decisionMode),
		})
		if txErr != nil {
			return txErr
		}
		resp = SessionEscalationResponse{
			Escalated: true,
			SessionID: sess.ID,
			EventSeq:  ev.Seq,
		}
		if sameEsc {
			attID := fmt.Sprintf("esc-%s-%d", sess.ID, ev.Seq)
			item, created, aerr := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
				ID:           attID,
				Kind:         domain.AttentionKindEscalation,
				Category:     domain.AttentionCategoryRuntime,
				Source:       source,
				Severity:     severity,
				Title:        title,
				Summary:      msg,
				Status:       domain.AttentionStatusPending,
				DecisionMode: decisionMode,
				WorkstreamID: firstNonEmpty(req.WorkstreamID, sess.ID),
				URL:          strings.TrimSpace(req.URL),
				Metadata: map[string]any{
					"session_id": sess.ID,
					"kind":       kind,
					"url":        strings.TrimSpace(req.URL),
					"principal":  sess.OwnerPrincipal,
				},
			})
			if aerr != nil {
				m.log.Warn("interactive session escalation failed to persist attention item",
					slog.String("session_id", sess.ID),
					slog.String("error", aerr.Error()),
				)
			} else {
				resp.AttentionItemID = item.ID
				resp.Deduplicated = !created
			}
		}
		return nil
	})
	if err != nil {
		return SessionEscalationResponse{}, mapPolicyOrStoreErr(err)
	}
	m.broadcastEvent(sess.ID, ev)

	if m.escalations != nil && !sameEsc {
		attID := fmt.Sprintf("esc-%s-%d", sess.ID, ev.Seq)
		var (
			item    domain.AttentionItem
			created bool
		)
		aerr := m.escalations.WithTx(ctx, tenantID, func(repos store.Repos) error {
			var txErr error
			item, created, txErr = repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
				ID:           attID,
				Kind:         domain.AttentionKindEscalation,
				Category:     domain.AttentionCategoryRuntime,
				Source:       source,
				Severity:     severity,
				Title:        title,
				Summary:      msg,
				Status:       domain.AttentionStatusPending,
				DecisionMode: decisionMode,
				WorkstreamID: firstNonEmpty(req.WorkstreamID, sess.ID),
				URL:          strings.TrimSpace(req.URL),
				Metadata: map[string]any{
					"session_id": sess.ID,
					"kind":       kind,
					"url":        strings.TrimSpace(req.URL),
					"principal":  sess.OwnerPrincipal,
				},
			})
			return txErr
		})
		if aerr != nil {
			m.log.Warn("interactive session escalation failed to persist attention item",
				slog.String("session_id", sess.ID),
				slog.String("error", aerr.Error()),
			)
		} else {
			resp.AttentionItemID = item.ID
			resp.Deduplicated = !created
		}
	}
	return resp, nil
}

// HandleBrokerCallback processes acp-broker sessionclient registrations and
// worker-daemon interactive lease lifecycle updates.
func (m *InteractiveSessionManager) HandleBrokerCallback(ctx context.Context, sessionID string, cb BrokerCallbackRequest) (BrokerCallbackResponse, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return BrokerCallbackResponse{}, newSessionError(http.StatusBadRequest, "missing_session_id", "session_id is required")
	}
	tenantID, err := tenantIDFromContext(ctx, m.defaultTenantID)
	if err != nil {
		return BrokerCallbackResponse{}, mapPolicyOrStoreErr(err)
	}
	brokerURL := firstNonEmpty(cb.BrokerURL, cb.HTTPURL)
	if brokerURL != "" {
		if _, uerr := parseStrictHTTPURL(brokerURL); uerr != nil {
			return BrokerCallbackResponse{}, newSessionError(http.StatusBadRequest, "invalid_broker_url", "broker http_url must be a valid http(s) URL without embedded credentials")
		}
	}

	state := strings.ToLower(strings.TrimSpace(cb.State))
	var (
		updated  domain.Session
		brokerEv domain.SessionEvent
		clearTok bool
		setTok   string
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		sess, getErr := repos.Sessions.GetSession(ctx, sid)
		if getErr != nil {
			return getErr
		}
		patch := store.InteractiveSessionUpdate{
			TouchActivity: true,
			Metadata:      map[string]any{},
		}
		if brokerURL != "" {
			patch.BrokerURL = &brokerURL
		}
		if w := strings.TrimSpace(cb.WorkerID); w != "" {
			patch.WorkerID = &w
		}
		if sb := strings.TrimSpace(cb.SandboxID); sb != "" {
			patch.SandboxID = &sb
		}
		if b := strings.TrimSpace(cb.Backend); b != "" {
			patch.Backend = &b
		}
		if ckpt := strings.TrimSpace(cb.CheckpointRef); ckpt != "" {
			patch.CheckpointRef = &ckpt
		}
		if wsID := strings.TrimSpace(cb.WorkstreamID); wsID != "" {
			patch.Metadata["workstream_id"] = wsID
		}
		if tok := strings.TrimSpace(cb.ViewerToken); tok != "" {
			// Record only presence in Postgres metadata; keep ephemeral viewer token strictly in memory.
			patch.Metadata["viewer_token_configured"] = true
			setTok = tok
		}
		if reason := strings.TrimSpace(cb.Reason); reason != "" {
			patch.Metadata["lease_reason"] = reason
		}
		switch state {
		case "running", "hibernated", "stopped", "failed":
			target := domain.SessionStatus(state)
			if domain.CanTransitionSessionStatus(sess.Status, target) {
				patch.Status = &target
				if target == domain.SessionStatusHibernated || target == domain.SessionStatusStopped || target == domain.SessionStatusFailed {
					clearTok = true
					if target != domain.SessionStatusFailed {
						empty := ""
						patch.SandboxID = &empty
						patch.BrokerURL = &empty
					}
				}
			}
		}
		var updErr error
		updated, updErr = repos.Sessions.UpdateSession(ctx, sess.ID, patch)
		if updErr != nil {
			return updErr
		}
		brokerEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "broker", map[string]any{
			"type":          "broker",
			"sessionId":     updated.ACPSessionID,
			"workerId":      updated.WorkerID,
			"sandboxId":     updated.SandboxID,
			"backend":       updated.Backend,
			"brokerUrl":     updated.BrokerURL,
			"checkpointRef": updated.CheckpointRef,
			"state":         firstNonEmpty(state, string(updated.Status)),
		})
		return nil
	})
	if err != nil {
		return BrokerCallbackResponse{}, mapPolicyOrStoreErr(err)
	}
	if setTok != "" {
		m.setBrokerToken(updated.ID, setTok)
	}
	if clearTok {
		m.deleteBrokerToken(updated.ID)
	}
	if brokerEv.Seq > 0 {
		m.broadcastEvent(updated.ID, brokerEv)
	}
	m.log.Info("interactive session broker callback recorded",
		slog.String("session_id", updated.ID),
		slog.String("worker_id", updated.WorkerID),
		slog.String("state", firstNonEmpty(state, string(updated.Status))),
	)
	return BrokerCallbackResponse{
		Recorded: true,
		Session:  sessionToDTO(updated, nil),
	}, nil
}

// SubscribeEvents replays session events with seq > afterSeq and (when follow
// is true) streams live events until ctx is cancelled or an "ended" event arrives.
func (m *InteractiveSessionManager) SubscribeEvents(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	afterSeq int64,
	follow bool,
) (<-chan domain.SessionEvent, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}

	var liveCh chan domain.SessionEvent
	if follow {
		liveCh = make(chan domain.SessionEvent, subscriberChannelBuffer)
		m.addSubscriber(sess.ID, liveCh)
	}

	var history []domain.SessionEvent
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		history, listErr = repos.Sessions.ListSessionEvents(ctx, sess.ID, afterSeq, 2000)
		return listErr
	})
	if err != nil {
		if liveCh != nil {
			m.removeSubscriber(sess.ID, liveCh)
		}
		return nil, mapPolicyOrStoreErr(err)
	}

	out := make(chan domain.SessionEvent, 64)
	go func() {
		defer close(out)
		if liveCh != nil {
			defer m.removeSubscriber(sess.ID, liveCh)
		}

		seenSeq := afterSeq
		for _, ev := range history {
			if ev.Seq <= seenSeq {
				continue
			}
			seenSeq = ev.Seq
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
		if !follow {
			return
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-liveCh:
				if !ok {
					return
				}
				if ev.Seq <= seenSeq {
					continue
				}
				seenSeq = ev.Seq
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
				if ev.EventType == "ended" {
					return
				}
			}
		}
	}()
	return out, nil
}

// ListHistoryEvents returns historical events for sessionID with seq > afterSeq.
func (m *InteractiveSessionManager) ListHistoryEvents(ctx context.Context, principal domain.Principal, sessionID string, afterSeq int64) ([]domain.SessionEvent, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	var events []domain.SessionEvent
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		events, listErr = repos.Sessions.ListSessionEvents(ctx, sess.ID, afterSeq, 2000)
		return listErr
	})
	return events, err
}

// CheckCapability evaluates a tool/path/external_scope request against the
// session's capability grant and active runtime grants fail-closed.
func (m *InteractiveSessionManager) CheckCapability(ctx context.Context, sess domain.Session, tool, targetPath, externalScope string) (bool, string) {
	tenantID, err := tenantIDFromContext(ctx, m.defaultTenantID)
	if err != nil {
		return false, "tenant context is required"
	}
	now := m.clock().UTC()
	var grants []domain.SessionGrant
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		grants, listErr = repos.Sessions.ListSessionGrants(ctx, sess.ID, true, now)
		return listErr
	})
	if err != nil {
		return false, "failed to load active session grants"
	}
	explicit := make([]filespolicy.ExplicitGrant, 0, len(grants))
	for _, g := range grants {
		eg := filespolicy.ExplicitGrant{
			GrantKind: string(g.GrantKind),
			Target:    g.Target,
			ExpiresAt: g.ExpiresAt.UTC().Unix(),
		}
		if g.RevokedAt != nil {
			rv := g.RevokedAt.UTC().Unix()
			eg.RevokedAt = &rv
		}
		explicit = append(explicit, eg)
	}
	claims := capabilityClaimsFromSummary(sess.CapabilityGrant, sess)
	return filespolicy.EvaluateCapabilityAction(claims, tool, targetPath, externalScope, explicit, now)
}

// ConfigOptions renders ACP configOptions for sess.
func (m *InteractiveSessionManager) ConfigOptions(sess domain.Session, availableModels []string) []ConfigOptionDTO {
	currentModel := firstNonEmpty(sess.Model, m.defaultModel)
	seen := make(map[string]struct{}, len(availableModels)+1)
	modelOpts := make([]ConfigOptionItem, 0, len(availableModels)+1)
	for _, mod := range availableModels {
		mod = strings.TrimSpace(mod)
		if mod == "" {
			continue
		}
		if _, dup := seen[mod]; dup {
			continue
		}
		seen[mod] = struct{}{}
		modelOpts = append(modelOpts, ConfigOptionItem{Value: mod, Name: mod})
	}
	if currentModel != "" {
		if _, dup := seen[currentModel]; !dup {
			modelOpts = append(modelOpts, ConfigOptionItem{Value: currentModel, Name: currentModel})
		}
	}

	var profileOpts []ConfigOptionItem
	if m.filesPolicy != nil {
		profs := m.filesPolicy.Policy().SessionProfiles
		names := make([]string, 0, len(profs))
		for name := range profs {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			profileOpts = append(profileOpts, ConfigOptionItem{Value: name, Name: name})
		}
	}

	idle := sess.IdleTimeoutSeconds
	if idle <= 0 {
		idle = defaultSessionIdleTimeoutSecs
	}
	return []ConfigOptionDTO{
		{
			ID:           "model",
			Name:         "Model",
			Category:     "model",
			Type:         "select",
			CurrentValue: currentModel,
			Options:      modelOpts,
		},
		{
			ID:           "idle_timeout_seconds",
			Name:         "Idle hibernation timeout (seconds)",
			Category:     "session",
			Type:         "number",
			CurrentValue: strconv.Itoa(idle),
		},
		{
			ID:           "profile",
			Name:         "Session Profile",
			Category:     "policy",
			Type:         "select",
			CurrentValue: firstNonEmpty(sess.Profile, "standard"),
			Options:      profileOpts,
		},
	}
}

// ReapIdleSessions checkpoints and hibernates all running sessions past their
// idle_timeout_seconds across all active tenants (via Store.System when
// supported, or the context/configured tenant binding). Failures on individual
// sessions are logged cleanly with the actual error and session_id and recorded
// without aborting the sweep.
func (m *InteractiveSessionManager) ReapIdleSessions(ctx context.Context) ReaperSweepResult {
	now := m.clock().UTC()
	res := ReaperSweepResult{
		SweptAt: now,
		Errors:  make(map[string]error),
	}

	var tenantIDs []domain.TenantID
	if pinned, err := tenantIDFromContext(ctx, ""); err == nil {
		tenantIDs = []domain.TenantID{pinned}
	} else if sys, ok := m.store.(SystemStore); ok {
		var tenants []domain.Tenant
		if err := sys.System(ctx, func(sysRepos system.Repos) error {
			var listErr error
			tenants, listErr = sysRepos.Tenants.ListTenants(ctx)
			return listErr
		}); err != nil {
			m.log.Error("interactive session reaper: failed to list tenants", slog.String("error", err.Error()))
			res.ListError = err
			return res
		}
		for _, t := range tenants {
			if t.Status == domain.TenantStatusActive {
				tenantIDs = append(tenantIDs, t.ID)
			}
		}
	} else {
		tid, tidErr := tenantIDFromContext(ctx, m.defaultTenantID)
		if tidErr != nil {
			res.ListError = tidErr
			return res
		}
		tenantIDs = []domain.TenantID{tid}
	}

	for _, tenantID := range tenantIDs {
		if ctx.Err() != nil {
			res.ListError = ctx.Err()
			return res
		}
		var idleRows []domain.Session
		err := m.store.Read(ctx, tenantID, func(repos store.Repos) error {
			var listErr error
			idleRows, listErr = repos.Sessions.ListIdleSessions(ctx, now)
			return listErr
		})
		if err != nil {
			m.log.Error("interactive session reaper: failed to list idle sessions",
				slog.String("tenant_id", string(tenantID)),
				slog.String("error", err.Error()),
			)
			res.ListError = err
			continue
		}
		for _, sess := range idleRows {
			if ctx.Err() != nil {
				res.ListError = ctx.Err()
				return res
			}
			if err := m.hibernateOneIdleSession(ctx, tenantID, sess); err != nil {
				m.log.Error("interactive session reaper: failed to hibernate idle session",
					slog.String("tenant_id", string(tenantID)),
					slog.String("session_id", sess.ID),
					slog.String("hatchet_run_id", sess.HatchetRunID),
					slog.String("error", err.Error()),
				)
				res.Errors[sess.ID] = err
				continue
			}
			res.Hibernated = append(res.Hibernated, sess.ID)
		}
	}
	return res
}

func (m *InteractiveSessionManager) hibernateOneIdleSession(ctx context.Context, tenantID domain.TenantID, sess domain.Session) error {
	startTime := m.clock().UTC()
	ckpt, err := m.hatchet.CheckpointLease(ctx, sess.ID, sess.HatchetRunID, true)
	if err != nil {
		return fmt.Errorf("checkpoint lease: %w", err)
	}
	hibStatus := domain.SessionStatusHibernated
	empty := ""
	var (
		updated domain.Session
		hibEv   domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID, store.InteractiveSessionUpdate{
			Status:        &hibStatus,
			CheckpointRef: &ckpt.CheckpointRef,
			SandboxID:     &empty,
			BrokerURL:     &empty,
			Metadata:      map[string]any{"hibernation_reason": "idle_timeout"},
		})
		if txErr != nil {
			return txErr
		}
		hibEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID, "hibernated", map[string]any{
			"type":          "hibernated",
			"sessionId":     updated.ACPSessionID,
			"checkpointRef": ckpt.CheckpointRef,
			"reason":        "idle_timeout",
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("update hibernated session: %w", err)
	}
	m.cancelActiveTurn(sess.ID)
	if hibEv.Seq > 0 {
		m.broadcastEvent(sess.ID, hibEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.session.hibernate",
		SessionID: sess.ID,
		Principal: updated.OwnerPrincipal,
		Profile:   updated.Profile,
		Backend:   updated.Backend,
		Model:     updated.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.checkpoint_ref": ckpt.CheckpointRef,
			"ao.reason":         "idle_timeout",
		},
	})
	m.log.Info("interactive session hibernated due to idle timeout",
		slog.String("tenant_id", string(tenantID)),
		slog.String("session_id", sess.ID),
		slog.String("checkpoint_ref", ckpt.CheckpointRef),
	)
	return nil
}

func (m *InteractiveSessionManager) requireAccess(ctx context.Context, principal domain.Principal, sessionID string) (domain.Session, domain.TenantID, error) {
	if !principal.IsAuthenticated() {
		return domain.Session{}, "", newSessionError(http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal, m.defaultTenantID)
	if err != nil {
		return domain.Session{}, "", mapPolicyOrStoreErr(err)
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return domain.Session{}, "", newSessionError(http.StatusBadRequest, "missing_session_id", "session_id is required")
	}
	var sess domain.Session
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var getErr error
		sess, getErr = repos.Sessions.GetSession(ctx, sid)
		return getErr
	})
	if err != nil {
		return domain.Session{}, "", mapPolicyOrStoreErr(err)
	}
	if sess.OwnerPrincipal != principal.CanonicalID() && !principal.CanApprove() {
		return domain.Session{}, "", newSessionError(http.StatusForbidden, "session_forbidden", fmt.Sprintf("principal %q cannot access session %q", principal.CanonicalID(), sid))
	}
	return sess, tenantID, nil
}

func (m *InteractiveSessionManager) setBrokerToken(sessionID, token string) {
	m.brokerTokensMu.Lock()
	m.brokerTokens[sessionID] = token
	m.brokerTokensMu.Unlock()
}

func (m *InteractiveSessionManager) getBrokerToken(sessionID string) string {
	m.brokerTokensMu.RLock()
	tok := m.brokerTokens[sessionID]
	m.brokerTokensMu.RUnlock()
	return tok
}

func (m *InteractiveSessionManager) deleteBrokerToken(sessionID string) {
	m.brokerTokensMu.Lock()
	delete(m.brokerTokens, sessionID)
	m.brokerTokensMu.Unlock()
}

// ForwardPromptToBroker delivers a prompt turn to the session's registered
// acp-broker endpoint (authenticated with the in-memory ephemeral viewer token
// when present), streaming live session/update events from GET /events SSE
// until the prompt result arrives (or handling synchronous mock responses).
func (m *InteractiveSessionManager) ForwardPromptToBroker(
	ctx context.Context,
	sess domain.Session,
	text string,
	emitUpdate func(map[string]any),
) (map[string]any, error) {
	base := strings.TrimRight(strings.TrimSpace(sess.BrokerURL), "/")
	tok := m.getBrokerToken(sess.ID)

	// Best-effort attach to GET /events SSE before posting /commands so fast
	// updates and prompt results from a real acp-broker are never missed.
	var sseResp *http.Response
	var sseScanner *bufio.Scanner
	sseCtx, sseCancel := context.WithCancel(ctx)
	defer sseCancel()
	if evReq, evErr := http.NewRequestWithContext(sseCtx, http.MethodGet, base+"/events", nil); evErr == nil { // #nosec G704 -- broker URL validated on registration
		evReq.Header.Set("Accept", "text/event-stream")
		if tok != "" {
			evReq.Header.Set("Authorization", "Bearer "+tok)
		}
		streamClient := &http.Client{Transport: m.brokerClient.Transport}
		if r, rerr := streamClient.Do(evReq); rerr == nil { // #nosec G704 -- broker URL validated on registration
			if r.StatusCode == http.StatusOK && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "text/event-stream") {
				sseResp = r
				sseScanner = bufio.NewScanner(r.Body)
				sseScanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
				// Wait for the initial ": connected" comment line so the viewer is attached.
				_ = sseScanner.Scan()
			} else {
				_ = r.Body.Close()
			}
		}
	}
	if sseResp != nil {
		defer func() { _ = sseResp.Body.Close() }()
	}

	endpoint := base + "/commands"
	raw, err := json.Marshal(map[string]any{"op": "prompt", "text": text})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw)) // #nosec G704 -- broker URL validated on registration
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := m.brokerClient.Do(req) // #nosec G704 -- broker URL validated on registration
	if err != nil {
		return nil, newSessionError(http.StatusBadGateway, "broker_unreachable", fmt.Sprintf("acp-broker unreachable: %v", err))
	}
	defer func() { _ = resp.Body.Close() }()
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxBrokerResponseBytes))
	if err != nil {
		return nil, newSessionError(http.StatusBadGateway, "broker_read_error", fmt.Sprintf("failed reading broker response: %v", err))
	}
	if resp.StatusCode >= 400 {
		return nil, newSessionError(http.StatusBadGateway, "broker_error", fmt.Sprintf("acp-broker rejected prompt (%d): %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes))))
	}
	var body map[string]any
	if len(bytes.TrimSpace(bodyBytes)) > 0 {
		_ = json.Unmarshal(bodyBytes, &body)
	}
	if ctx.Err() != nil {
		return map[string]any{"stopReason": "cancelled"}, nil
	}
	if msg := asString(body["message"]); msg != "" {
		emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": msg},
		})
		return map[string]any{"stopReason": "end_turn", "output": msg, "broker_state": body}, nil
	}
	if sseScanner == nil {
		return map[string]any{"stopReason": "end_turn", "broker_state": body}, nil
	}

	// Stream real acp-broker SSE events until the prompt result arrives.
	var outChunks []string
	var lastUsage map[string]any
	for sseScanner.Scan() {
		line := sseScanner.Text()
		after, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		payload := strings.TrimSpace(after)
		if payload == "" {
			continue
		}
		var ev map[string]any
		if json.Unmarshal([]byte(payload), &ev) != nil {
			continue
		}
		switch asString(ev["type"]) {
		case "update":
			updMap, _ := ev["update"].(map[string]any)
			if inner, ok := updMap["update"].(map[string]any); ok {
				updMap = inner
			}
			if updMap != nil {
				emitUpdate(updMap)
				if asString(updMap["sessionUpdate"]) == "agent_message_chunk" {
					if content, ok := updMap["content"].(map[string]any); ok {
						if txt := asString(content["text"]); txt != "" {
							outChunks = append(outChunks, txt)
						}
					}
					if u, ok := updMap["usage"].(map[string]any); ok && len(u) > 0 {
						lastUsage = u
					}
				}
			}
		case "result":
			if asString(ev["op"]) != "prompt" {
				continue
			}
			if errObj := ev["error"]; errObj != nil {
				return nil, newSessionError(http.StatusBadGateway, "broker_prompt_failed", fmt.Sprintf("acp-broker prompt error: %v", errObj))
			}
			resMap, _ := ev["result"].(map[string]any)
			stopReason := firstNonEmpty(asString(resMap["stopReason"]), "end_turn")
			out := map[string]any{
				"stopReason":   stopReason,
				"output":       strings.Join(outChunks, ""),
				"broker_state": body,
			}
			if u, ok := resMap["usage"].(map[string]any); ok && len(u) > 0 {
				out["usage"] = u
			} else if len(lastUsage) > 0 {
				out["usage"] = lastUsage
			}
			return out, nil
		}
	}
	if ctx.Err() != nil {
		return map[string]any{"stopReason": "cancelled"}, nil
	}
	return map[string]any{
		"stopReason":   "end_turn",
		"output":       strings.Join(outChunks, ""),
		"broker_state": body,
	}, nil
}

func (m *InteractiveSessionManager) postBrokerCommand(ctx context.Context, sessionID, brokerURL string, payload map[string]any) error {
	endpoint := strings.TrimRight(strings.TrimSpace(brokerURL), "/") + "/commands"
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw)) // #nosec G704 -- validated broker URL
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := m.getBrokerToken(sessionID); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := m.brokerClient.Do(req) // #nosec G704 -- validated broker URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func (m *InteractiveSessionManager) emitEvent(ctx context.Context, tenantID domain.TenantID, sessionID, eventType string, payload map[string]any) {
	var ev domain.SessionEvent
	err := m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		ev, txErr = repos.Sessions.AppendSessionEvent(ctx, sessionID, eventType, payload)
		return txErr
	})
	if err != nil {
		m.log.Warn("interactive session failed to append event",
			slog.String("session_id", sessionID),
			slog.String("event_type", eventType),
			slog.String("error", err.Error()),
		)
		return
	}
	m.broadcastEvent(sessionID, ev)
}

func (m *InteractiveSessionManager) broadcastEvent(sessionID string, ev domain.SessionEvent) {
	m.subMu.RLock()
	subs := m.subscribers[sessionID]
	targets := make([]chan domain.SessionEvent, 0, len(subs))
	for ch := range subs {
		targets = append(targets, ch)
	}
	m.subMu.RUnlock()

	for _, ch := range targets {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *InteractiveSessionManager) addSubscriber(sessionID string, ch chan domain.SessionEvent) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if m.subscribers[sessionID] == nil {
		m.subscribers[sessionID] = make(map[chan domain.SessionEvent]struct{})
	}
	m.subscribers[sessionID][ch] = struct{}{}
}

func (m *InteractiveSessionManager) removeSubscriber(sessionID string, ch chan domain.SessionEvent) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if subs, ok := m.subscribers[sessionID]; ok {
		delete(subs, ch)
		if len(subs) == 0 {
			delete(m.subscribers, sessionID)
		}
	}
}

func (m *InteractiveSessionManager) dropSubscribers(sessionID string) {
	m.subMu.Lock()
	subs := m.subscribers[sessionID]
	delete(m.subscribers, sessionID)
	m.subMu.Unlock()
	for ch := range subs {
		close(ch)
	}
}

func (m *InteractiveSessionManager) setActiveTurn(sessionID string, turn *activePromptTurn) {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if prev, ok := m.activeTurns[sessionID]; ok && prev != nil {
		prev.cancel()
	}
	m.activeTurns[sessionID] = turn
}

func (m *InteractiveSessionManager) clearActiveTurn(sessionID string, turn *activePromptTurn) {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if cur, ok := m.activeTurns[sessionID]; ok && cur == turn {
		delete(m.activeTurns, sessionID)
	}
}

func (m *InteractiveSessionManager) cancelActiveTurn(sessionID string) {
	m.turnMu.Lock()
	turn := m.activeTurns[sessionID]
	delete(m.activeTurns, sessionID)
	m.turnMu.Unlock()
	if turn != nil {
		turn.cancel()
	}
}

func (m *InteractiveSessionManager) emitSpan(ctx context.Context, span OTLPSpan) {
	if m.otlp == nil {
		return
	}
	_ = m.otlp.EmitSpan(ctx, span)
}

func callerFromPrincipal(p domain.Principal) filespolicy.Caller {
	return filespolicy.Caller{
		Principal:  p.CanonicalID(),
		Username:   p.Username,
		Groups:     slices.Clone(p.Groups),
		IsApprover: p.CanApprove(),
		AuthMode:   uiModeForAuthMethod(p.AuthMethod),
	}
}

func buildCapabilityGrantSummary(cg *filespolicy.CapabilityGrant, res *filespolicy.ValidateBindingsResult) map[string]any {
	return map[string]any{
		"grant_id":                   cg.GrantID,
		"session_id":                 cg.SessionID,
		"profile":                    cg.Profile,
		"workclass":                  res.WorkClass,
		"principal":                  cg.Principal,
		"groups":                     nonEmptyStringSlice(cg.Groups),
		"bindings":                   validatedBindingsToMaps(cg.Bindings),
		"auto_allow_workspace_tools": res.AutoAllowWorkspaceTools,
		"auto_allow_paths":           nonEmptyStringSlice(res.AutoAllowPaths),
		"protected_paths":            nonEmptyStringSlice(res.ProtectedPaths),
		"external_scopes":            nonEmptyStringSlice(res.ExternalScopes),
		"backend":                    res.Backend,
		"nested":                     res.Nested,
		"issued_at":                  cg.IssuedAt,
		"expires_at":                 cg.ExpiresAt,
	}
}

func capabilityClaimsFromSummary(summary map[string]any, sess domain.Session) *filespolicy.CapabilityGrantClaims {
	if summary == nil {
		return nil
	}
	autoAllow := true
	if b, ok := summary["auto_allow_workspace_tools"].(bool); ok {
		autoAllow = b
	}
	return &filespolicy.CapabilityGrantClaims{
		GrantID:                 asString(summary["grant_id"]),
		SessionID:               firstNonEmpty(asString(summary["session_id"]), sess.ID),
		Profile:                 firstNonEmpty(asString(summary["profile"]), sess.Profile),
		WorkClass:               firstNonEmpty(asString(summary["workclass"]), sess.WorkClass),
		Principal:               firstNonEmpty(asString(summary["principal"]), sess.OwnerPrincipal),
		Groups:                  extractStringSlice(summary, "groups"),
		AutoAllowWorkspaceTools: &autoAllow,
		AutoAllowPaths:          extractStringSlice(summary, "auto_allow_paths"),
		ProtectedPaths:          extractStringSlice(summary, "protected_paths"),
		ExternalScopes:          extractStringSlice(summary, "external_scopes"),
		Backend:                 firstNonEmpty(asString(summary["backend"]), sess.Backend),
		Nested:                  sess.Nested,
	}
}

func validatedBindingsToMaps(bindings []filespolicy.ValidatedBinding) []map[string]any {
	out := make([]map[string]any, 0, len(bindings))
	for _, b := range bindings {
		entry := map[string]any{
			"uri":              b.URI,
			"space":            b.Space,
			"subpath":          b.Subpath,
			"mode":             b.Mode,
			"mount_path":       b.MountPath,
			"max_workspace_mb": b.MaxWorkspaceMB,
		}
		if b.Scheme != "" {
			entry["scheme"] = b.Scheme
		}
		out = append(out, entry)
	}
	return out
}

func mapsToValidatedBindings(raw []map[string]any) []filespolicy.ValidatedBinding {
	out := make([]filespolicy.ValidatedBinding, 0, len(raw))
	for _, m := range raw {
		maxMB, _ := parseIntAny(m["max_workspace_mb"])
		out = append(out, filespolicy.ValidatedBinding{
			Scheme:         asString(m["scheme"]),
			URI:            asString(m["uri"]),
			Space:          asString(m["space"]),
			Subpath:        asString(m["subpath"]),
			Mode:           asString(m["mode"]),
			MountPath:      asString(m["mount_path"]),
			MaxWorkspaceMB: maxMB,
		})
	}
	return out
}

func sessionToDTO(s domain.Session, activeGrants []domain.SessionGrant) SessionDTO {
	groups := s.OwnerGroups
	if groups == nil {
		groups = []string{}
	}
	bindings := s.WorkspaceBindings
	if bindings == nil {
		bindings = []map[string]any{}
	}
	capGrant := s.CapabilityGrant
	if capGrant == nil {
		capGrant = map[string]any{}
	}
	meta := s.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	dto := SessionDTO{
		ID:                 s.ID,
		OwnerPrincipal:     s.OwnerPrincipal,
		OwnerKey:           s.OwnerKey,
		OwnerGroups:        groups,
		Profile:            s.Profile,
		WorkClass:          s.WorkClass,
		Status:             string(s.Status),
		WorkspaceURI:       s.WorkspaceURI,
		WorkspaceBindings:  bindings,
		Model:              s.Model,
		Provider:           s.Provider,
		Nested:             s.Nested,
		Backend:            s.Backend,
		WorkerID:           s.WorkerID,
		HatchetRunID:       s.HatchetRunID,
		SandboxID:          s.SandboxID,
		BrokerURL:          s.BrokerURL,
		ACPSessionID:       s.ACPSessionID,
		CheckpointRef:      s.CheckpointRef,
		CapabilityGrant:    capGrant,
		IdleTimeoutSeconds: s.IdleTimeoutSeconds,
		LastActivityAt:     timeToEpochSeconds(s.LastActivityAt),
		HibernatedAt:       timePtrToEpochSeconds(s.HibernatedAt),
		CreatedAt:          timeToEpochSeconds(s.CreatedAt),
		UpdatedAt:          timeToEpochSeconds(s.UpdatedAt),
		StoppedAt:          timePtrToEpochSeconds(s.StoppedAt),
		Metadata:           meta,
	}
	if activeGrants != nil {
		dto.ActiveGrants = grantsToDTOs(activeGrants)
	}
	return dto
}

func grantToDTO(g domain.SessionGrant) GrantDTO {
	return GrantDTO{
		ID:        g.ID,
		SessionID: g.SessionID,
		GrantKind: string(g.GrantKind),
		Target:    g.Target,
		GrantedBy: g.GrantedBy,
		Reason:    g.Reason,
		ExpiresAt: timeToEpochSeconds(g.ExpiresAt),
		CreatedAt: timeToEpochSeconds(g.CreatedAt),
		RevokedAt: timePtrToEpochSeconds(g.RevokedAt),
	}
}

func grantsToDTOs(in []domain.SessionGrant) []GrantDTO {
	out := make([]GrantDTO, 0, len(in))
	for _, g := range in {
		out = append(out, grantToDTO(g))
	}
	return out
}

func timeToEpochSeconds(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}

func timePtrToEpochSeconds(t *time.Time) *float64 {
	if t == nil || t.IsZero() {
		return nil
	}
	v := timeToEpochSeconds(*t)
	return &v
}

func mapPolicyOrStoreErr(err error) error {
	if err == nil {
		return nil
	}
	if se, ok := errors.AsType[*InteractiveSessionError](err); ok {
		return se
	}
	if pe, ok := errors.AsType[*filespolicy.PolicyError](err); ok {
		status := pe.Status
		if status == 0 {
			status = http.StatusForbidden
		}
		return newSessionError(status, pe.Code, pe.Message)
	}
	if de, ok := errors.AsType[*domain.Error](err); ok {
		switch de.Code {
		case domain.ErrCodeNotFound:
			return newSessionError(http.StatusNotFound, "session_not_found", de.Message)
		case domain.ErrCodeConflict, domain.ErrCodeInvalidTransition:
			return newSessionError(http.StatusConflict, string(de.Code), de.Message)
		case domain.ErrCodeValidation:
			return newSessionError(http.StatusBadRequest, string(de.Code), de.Message)
		case domain.ErrCodeUnauthorized:
			return newSessionError(http.StatusUnauthorized, string(de.Code), de.Message)
		case domain.ErrCodeForbidden:
			return newSessionError(http.StatusForbidden, string(de.Code), de.Message)
		default:
			return newSessionError(http.StatusInternalServerError, string(de.Code), de.Message)
		}
	}
	return newSessionError(http.StatusInternalServerError, "internal_error", err.Error())
}

func nonEmptyStringSlice(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func extractStringSlice(m map[string]any, key string) []string {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	switch typed := v.(type) {
	case []string:
		return slices.Clone(typed)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	default:
		return nil
	}
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	default:
		return fmt.Sprint(v)
	}
}

func parseIntAny(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), float64(int(n)) == n
	case json.Number:
		iv, err := n.Int64()
		return int(iv), err == nil
	case string:
		iv, err := strconv.Atoi(strings.TrimSpace(n))
		return iv, err == nil
	default:
		return 0, false
	}
}

package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
)

const (
	headerOrtusPrincipal   = "X-Ortus-Principal"
	headerOrtusDelegatedBy = "X-Ortus-Delegated-By"
	headerOrtusGroups      = "X-Ortus-Groups"
	headerOrtusSessionMode = "X-Ortus-Session-Mode"
	headerOrtusTenantID    = "X-Ortus-Tenant-ID"
	headerTenantID         = "X-Tenant-ID"

	sessionModeAutonomous = "autonomous"

	maxGatewayResponseBytes = 1 << 20
)

var providerSlugRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// GatewayProvidersRequest queries acp-gateway GET /v1/providers for a caller.
type GatewayProvidersRequest struct {
	TenantID    string
	Principal   string
	DelegatedBy string
	Groups      []string
	SessionMode string
}

// GatewayProviderEntry matches one entry from acp-gateway GET /v1/providers.
type GatewayProviderEntry struct {
	ID              string   `json:"id"`
	Adapter         string   `json:"adapter,omitempty"`
	Driver          string   `json:"driver,omitempty"`
	Scope           string   `json:"scope,omitempty"`
	BillingMode     string   `json:"billing_mode,omitempty"`
	Models          []string `json:"models"`
	AllowedGroups   []string `json:"allowed_groups,omitempty"`
	FallbackTarget  string   `json:"fallback_provider,omitempty"`
	Available       bool     `json:"available"`
	CredentialOwner string   `json:"credential_owner,omitempty"`
	Delegated       bool     `json:"delegated,omitempty"`
}

// GatewayCatalogResponse matches acp-gateway GET /v1/providers.
type GatewayCatalogResponse struct {
	Principal   string                 `json:"principal,omitempty"`
	DelegatedBy string                 `json:"delegated_by,omitempty"`
	SessionMode string                 `json:"session_mode,omitempty"`
	Providers   map[string][]string    `json:"providers"`
	Entries     []GatewayProviderEntry `json:"entries"`
}

// GatewayConnectProviderRequest is forwarded to acp-gateway
// POST /v1/auth/providers/{provider}/connect. Raw credentials are sent strictly
// to acp-gateway (OpenBao custody) and are never persisted in Postgres.
type GatewayConnectProviderRequest struct {
	TenantID        string            `json:"tenant_id,omitempty"`
	Principal       string            `json:"principal"`
	Provider        string            `json:"provider"`
	Credential      string            `json:"credential,omitempty"`
	Account         string            `json:"account,omitempty"`
	OptInAutonomous bool              `json:"opt_in_autonomous,omitempty"`
	Scopes          []string          `json:"scopes,omitempty"`
	Files           map[string]string `json:"files,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
}

// GatewayRevokeProviderRequest is forwarded to acp-gateway
// POST /v1/auth/providers/{provider}/revoke.
type GatewayRevokeProviderRequest struct {
	TenantID  string `json:"tenant_id,omitempty"`
	Principal string `json:"principal"`
	Provider  string `json:"provider"`
}

// ACPGatewayClient communicates with acp-gateway strictly over a clean boundary
// interface without importing control-plane/internal/acpgateway.
type ACPGatewayClient interface {
	ListProviders(ctx context.Context, req GatewayProvidersRequest) (GatewayCatalogResponse, error)
	ConnectProvider(ctx context.Context, req GatewayConnectProviderRequest) (map[string]any, error)
	RevokeProvider(ctx context.Context, req GatewayRevokeProviderRequest) (map[string]any, error)
}

// HTTPACPGatewayConfig configures HTTPACPGatewayClient.
type HTTPACPGatewayConfig struct {
	BaseURL      string
	ControlToken string
	TokenFile    string
	HTTPClient   *http.Client
	Timeout      time.Duration
}

// HTTPACPGatewayClient implements ACPGatewayClient over HTTP against
// acp-gateway's /v1/providers and /v1/auth/providers/{provider}/{connect,revoke}.
type HTTPACPGatewayClient struct {
	baseURL *url.URL
	token   string
	client  *http.Client
}

// NewHTTPACPGatewayClient validates cfg and returns an HTTPACPGatewayClient.
func NewHTTPACPGatewayClient(cfg HTTPACPGatewayConfig) (*HTTPACPGatewayClient, error) {
	u, err := parseStrictHTTPURL(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway url: %w", err)
	}
	tok, err := resolveTokenOrFile(cfg.ControlToken, cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway control token: %w", err)
	}
	if tok == "" {
		return nil, errors.New("acp-gateway control_token or token_file is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &HTTPACPGatewayClient{
		baseURL: u,
		token:   tok,
		client:  client,
	}, nil
}

// ListProviders calls GET /v1/providers on acp-gateway.
func (c *HTTPACPGatewayClient) ListProviders(ctx context.Context, req GatewayProvidersRequest) (GatewayCatalogResponse, error) {
	if c == nil {
		return GatewayCatalogResponse{}, newSessionError(http.StatusBadGateway, "acp_gateway_unconfigured", "acp-gateway client is not configured")
	}
	endpoint := c.buildPath("/v1/providers")
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil) // #nosec G704 -- operator-configured acp-gateway base URL
	if err != nil {
		return GatewayCatalogResponse{}, err
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.token)
	httpReq.Header.Set("Accept", "application/json")
	if p := strings.TrimSpace(req.Principal); p != "" {
		httpReq.Header.Set(headerOrtusPrincipal, p)
	}
	if d := strings.TrimSpace(req.DelegatedBy); d != "" {
		httpReq.Header.Set(headerOrtusDelegatedBy, d)
	}
	if len(req.Groups) > 0 {
		httpReq.Header.Set(headerOrtusGroups, strings.Join(req.Groups, ","))
	}
	if tid := firstNonEmpty(req.TenantID, contextTenantString(ctx)); tid != "" {
		httpReq.Header.Set(headerOrtusTenantID, tid)
		httpReq.Header.Set(headerTenantID, tid)
	}
	mode := strings.TrimSpace(req.SessionMode)
	if mode == "" {
		mode = SessionModeInteractive
	}
	httpReq.Header.Set(headerOrtusSessionMode, mode)

	resp, err := c.client.Do(httpReq) // #nosec G704 -- operator-configured acp-gateway base URL
	if err != nil {
		slog.Error("acp-gateway catalog request failed", slog.String("error", scrubSecretValues(err.Error(), c.token)))
		return GatewayCatalogResponse{}, newSessionError(http.StatusBadGateway, "acp_gateway_unreachable", "acp-gateway unreachable")
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxGatewayResponseBytes))
	if err != nil {
		return GatewayCatalogResponse{}, newSessionError(http.StatusBadGateway, "acp_gateway_read_error", "failed reading acp-gateway response")
	}
	if resp.StatusCode >= 400 {
		return GatewayCatalogResponse{}, gatewayHTTPError(resp.StatusCode, raw, c.token)
	}
	var out GatewayCatalogResponse
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return GatewayCatalogResponse{}, newSessionError(http.StatusBadGateway, "acp_gateway_invalid_response", "invalid JSON from acp-gateway /v1/providers")
		}
	}
	if out.Providers == nil {
		out.Providers = map[string][]string{}
	}
	return out, nil
}

// ConnectProvider calls POST /v1/auth/providers/{provider}/connect on acp-gateway.
func (c *HTTPACPGatewayClient) ConnectProvider(ctx context.Context, req GatewayConnectProviderRequest) (map[string]any, error) {
	if c == nil {
		return nil, newSessionError(http.StatusBadGateway, "acp_gateway_unconfigured", "acp-gateway client is not configured")
	}
	prov := strings.ToLower(strings.TrimSpace(req.Provider))
	if !isValidProviderSlug(prov) {
		return nil, newSessionError(http.StatusBadRequest, "invalid_provider", fmt.Sprintf("invalid provider %q", req.Provider))
	}
	req.Provider = prov
	endpoint := c.buildPath("/v1/auth/providers/" + url.PathEscape(prov) + "/connect")
	secretsToScrub := []string{c.token, req.Credential}
	for _, v := range req.Files {
		secretsToScrub = append(secretsToScrub, v)
	}
	for _, v := range req.Env {
		secretsToScrub = append(secretsToScrub, v)
	}
	return c.postAuthJSON(ctx, endpoint, req.Principal, req.TenantID, req, secretsToScrub)
}

// RevokeProvider calls POST /v1/auth/providers/{provider}/revoke on acp-gateway.
func (c *HTTPACPGatewayClient) RevokeProvider(ctx context.Context, req GatewayRevokeProviderRequest) (map[string]any, error) {
	if c == nil {
		return nil, newSessionError(http.StatusBadGateway, "acp_gateway_unconfigured", "acp-gateway client is not configured")
	}
	prov := strings.ToLower(strings.TrimSpace(req.Provider))
	if !isValidProviderSlug(prov) {
		return nil, newSessionError(http.StatusBadRequest, "invalid_provider", fmt.Sprintf("invalid provider %q", req.Provider))
	}
	req.Provider = prov
	endpoint := c.buildPath("/v1/auth/providers/" + url.PathEscape(prov) + "/revoke")
	return c.postAuthJSON(ctx, endpoint, req.Principal, req.TenantID, req, []string{c.token})
}

func (c *HTTPACPGatewayClient) postAuthJSON(ctx context.Context, endpoint, principal, tenantID string, payload any, secrets []string) (map[string]any, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal acp-gateway request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes)) // #nosec G704 -- operator-configured acp-gateway URL with validated provider slug
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.token)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if p := strings.TrimSpace(principal); p != "" {
		httpReq.Header.Set(headerOrtusPrincipal, p)
	}
	if tid := firstNonEmpty(tenantID, contextTenantString(ctx)); tid != "" {
		httpReq.Header.Set(headerOrtusTenantID, tid)
		httpReq.Header.Set(headerTenantID, tid)
	}

	resp, err := c.client.Do(httpReq) // #nosec G704 -- operator-configured acp-gateway URL with validated provider slug
	if err != nil {
		slog.Error("acp-gateway auth request failed", slog.String("error", scrubSecretValues(err.Error(), secrets...)))
		return nil, newSessionError(http.StatusBadGateway, "acp_gateway_unreachable", "acp-gateway unreachable")
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxGatewayResponseBytes))
	if err != nil {
		return nil, newSessionError(http.StatusBadGateway, "acp_gateway_read_error", "failed reading acp-gateway response")
	}
	if resp.StatusCode >= 400 {
		return nil, gatewayHTTPError(resp.StatusCode, raw, secrets...)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{}, nil
	}
	return out, nil
}

func (c *HTTPACPGatewayClient) buildPath(suffix string) string {
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + suffix
	return u.String()
}

func gatewayHTTPError(status int, raw []byte, secrets ...string) error {
	var parsed map[string]any
	msg := ""
	if json.Unmarshal(raw, &parsed) == nil {
		msg = extractFirstString(parsed, "error.message", "message", "error")
	}
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}
	msg = scrubSecretValues(msg, secrets...)
	if len(msg) > 256 {
		msg = msg[:256]
	}
	if msg == "" {
		msg = fmt.Sprintf("acp-gateway returned HTTP %d", status)
	}
	mappedStatus := status
	if mappedStatus >= 500 || mappedStatus == http.StatusUnauthorized {
		slog.Error("acp-gateway upstream error",
			slog.Int("status", status),
			slog.String("error", msg),
		)
		return newSessionError(http.StatusBadGateway, "acp_gateway_error", "acp-gateway upstream error")
	}
	return newSessionError(mappedStatus, "acp_gateway_error", msg)
}

// ProviderConnectionStore abstracts tenant-scoped CNPG/SQLite persistence for
// per-user provider custody metadata (never raw secrets). *store.Store
// satisfies this interface directly.
type ProviderConnectionStore interface {
	store.TenantTxRunner
}

// ProviderConnectionDTO is the JSON wire representation of one user_provider_connections record.
type ProviderConnectionDTO struct {
	Principal       string         `json:"principal"`
	Provider        string         `json:"provider"`
	Account         string         `json:"account"`
	Status          string         `json:"status"`
	OptInAutonomous bool           `json:"opt_in_autonomous"`
	Scopes          []string       `json:"scopes"`
	ConnectedAt     float64        `json:"connected_at"`
	RevokedAt       *float64       `json:"revoked_at"`
	UpdatedAt       float64        `json:"updated_at"`
	Metadata        map[string]any `json:"metadata"`
}

// ModelCatalogItem is one flattened model record returned by GET /api/v1/models.
type ModelCatalogItem struct {
	ID          string `json:"id"`
	Model       string `json:"model"`
	Provider    string `json:"provider"`
	Scope       string `json:"scope"`
	BillingMode string `json:"billing_mode"`
	Adapter     string `json:"adapter"`
	Available   bool   `json:"available"`
	Connected   bool   `json:"connected,omitempty"`
}

// ModelsResponse is the wire payload of GET /api/v1/models.
type ModelsResponse struct {
	Principal          string                  `json:"principal"`
	SessionMode        string                  `json:"session_mode"`
	Providers          map[string][]string     `json:"providers"`
	Entries            []GatewayProviderEntry  `json:"entries"`
	Models             []ModelCatalogItem      `json:"models"`
	ConnectedProviders []ProviderConnectionDTO `json:"connected_providers"`
}

// AuthConnectRequest is the wire payload of POST /api/v1/auth/connect.
type AuthConnectRequest struct {
	Provider        string            `json:"provider"`
	Credential      string            `json:"credential"`
	Account         string            `json:"account"`
	OptInAutonomous bool              `json:"opt_in_autonomous"`
	Scopes          []string          `json:"scopes"`
	Files           map[string]string `json:"files,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
}

// AuthRevokeRequest is the wire payload of POST /api/v1/auth/revoke.
type AuthRevokeRequest struct {
	Provider string `json:"provider"`
}

// ProviderAuthRouteDeps configures RegisterProviderAuthRoutes.
type ProviderAuthRouteDeps struct {
	Store           ProviderConnectionStore
	ACPGateway      ACPGatewayClient
	FilesPolicy     *filespolicy.Engine
	DefaultModel    string
	MultiTenant     bool
	DefaultTenantID domain.TenantID
	Logger          *slog.Logger
}

// ProviderAuthRouter serves GET /api/v1/models and /api/v1/auth/{providers,connect,revoke}.
type ProviderAuthRouter struct {
	auth            *Authenticator
	store           ProviderConnectionStore
	gateway         ACPGatewayClient
	filesPolicy     *filespolicy.Engine
	defaultModel    string
	defaultTenantID domain.TenantID
	log             *slog.Logger
}

// RegisterProviderAuthRoutes mounts GET /api/v1/models and
// /api/v1/auth/{providers,connect,revoke} onto mux with Authenticator + RequireOrigin.
func RegisterProviderAuthRoutes(mux *http.ServeMux, auth *Authenticator, deps ProviderAuthRouteDeps) *ProviderAuthRouter {
	rt := NewProviderAuthRouter(auth, deps)
	rt.RegisterRoutes(mux)
	return rt
}

// NewProviderAuthRouter constructs a ProviderAuthRouter.
func NewProviderAuthRouter(auth *Authenticator, deps ProviderAuthRouteDeps) *ProviderAuthRouter {
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	defModel := strings.TrimSpace(deps.DefaultModel)
	multiTenant := deps.MultiTenant || (auth != nil && auth.MultiTenant())
	defTenant := deps.DefaultTenantID.Normalized()
	if multiTenant {
		defTenant = ""
	} else if defTenant.IsEmpty() {
		if auth != nil {
			defTenant = auth.DefaultTenantID()
		} else {
			defTenant = domain.DefaultTenantID
		}
	}
	return &ProviderAuthRouter{
		auth:            auth,
		store:           deps.Store,
		gateway:         deps.ACPGateway,
		filesPolicy:     deps.FilesPolicy,
		defaultModel:    defModel,
		defaultTenantID: defTenant,
		log:             log,
	}
}

// RegisterRoutes mounts the model catalog and provider custody endpoints onto mux.
func (rt *ProviderAuthRouter) RegisterRoutes(mux *http.ServeMux) {
	requireRead := func(h http.HandlerFunc) http.Handler {
		if rt.auth == nil {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeError(w, http.StatusUnauthorized, "unauthorized", "authenticator is not configured")
			})
		}
		return rt.auth.RequireOperator(h)
	}
	requireMutation := func(h http.HandlerFunc) http.Handler {
		if rt.auth == nil {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeError(w, http.StatusUnauthorized, "unauthorized", "authenticator is not configured")
			})
		}
		return rt.auth.RequireOrigin(rt.auth.RequireOperator(h))
	}

	mux.Handle("GET /api/v1/models", requireRead(rt.handleListModels))
	mux.Handle("GET /api/v1/auth/providers", requireRead(rt.handleListProviders))
	mux.Handle("POST /api/v1/auth/connect", requireMutation(rt.handleConnectProvider))
	mux.Handle("POST /api/v1/auth/revoke", requireMutation(rt.handleRevokeProvider))
}

// ListModels aggregates entitled models from acp-gateway and connected provider
// metadata from api_store, optionally filtered by session profile allowed_models.
func (rt *ProviderAuthRouter) ListModels(ctx context.Context, p domain.Principal, profile string) (ModelsResponse, error) {
	if !p.IsAuthenticated() {
		return ModelsResponse{}, newSessionError(http.StatusUnauthorized, "unauthorized", "sign in first")
	}

	var allowedModels map[string]struct{}
	if profName := strings.TrimSpace(profile); profName != "" && rt.filesPolicy != nil {
		prof, ok := rt.filesPolicy.Policy().SessionProfiles[profName]
		if !ok {
			return ModelsResponse{}, newSessionError(http.StatusForbidden, "unknown_session_profile", fmt.Sprintf("session profile %q is not configured", profName))
		}
		if len(prof.AllowedModels) > 0 {
			allowedModels = make(map[string]struct{}, len(prof.AllowedModels))
			for _, m := range prof.AllowedModels {
				allowedModels[m] = struct{}{}
			}
		}
	}

	var connectedDTOs []ProviderConnectionDTO
	connectedSet := make(map[string]struct{})
	if rt.store != nil {
		tenantID, err := tenantIDFromPrincipal(p, rt.defaultTenantID)
		if err != nil {
			return ModelsResponse{}, mapPolicyOrStoreErr(err)
		}
		var conns []domain.UserProviderConnection
		err = rt.store.Read(ctx, tenantID, func(repos store.Repos) error {
			var listErr error
			conns, listErr = repos.Connections.ListProviderConnections(ctx, p.CanonicalID(), false)
			return listErr
		})
		if err != nil {
			return ModelsResponse{}, mapPolicyOrStoreErr(err)
		}
		connectedDTOs = providerConnectionsToDTOs(conns)
		for _, c := range conns {
			if c.Status == domain.ProviderConnectionConnected {
				connectedSet[strings.ToLower(strings.TrimSpace(c.Provider))] = struct{}{}
			}
		}
	}
	if connectedDTOs == nil {
		connectedDTOs = []ProviderConnectionDTO{}
	}

	providersMap := make(map[string][]string)
	var entries []GatewayProviderEntry

	if rt.gateway != nil {
		resolvedTid, _ := tenantIDFromPrincipal(p, rt.defaultTenantID)
		cat, err := rt.gateway.ListProviders(ctx, GatewayProvidersRequest{
			TenantID:    string(resolvedTid),
			Principal:   p.CanonicalID(),
			Groups:      p.Groups,
			SessionMode: SessionModeInteractive,
		})
		if err != nil {
			return ModelsResponse{}, mapPolicyOrStoreErr(err)
		}
		if len(cat.Entries) > 0 {
			for _, entry := range cat.Entries {
				provID := strings.TrimSpace(entry.ID)
				if provID == "" {
					continue
				}
				models := filterAllowedModels(provID, entry.Models, allowedModels)
				if len(models) == 0 {
					continue
				}
				providersMap[provID] = models
				entryCopy := entry
				entryCopy.Models = models
				entries = append(entries, entryCopy)
			}
		} else if len(cat.Providers) > 0 {
			provNames := make([]string, 0, len(cat.Providers))
			for provID := range cat.Providers {
				provNames = append(provNames, provID)
			}
			slices.Sort(provNames)
			for _, provID := range provNames {
				models := filterAllowedModels(provID, cat.Providers[provID], allowedModels)
				if len(models) == 0 {
					continue
				}
				providersMap[provID] = models
				entries = append(entries, GatewayProviderEntry{
					ID:        provID,
					Models:    models,
					Available: true,
				})
			}
		}
	} else if rt.defaultModel != "" {
		defProv := "default"
		if prov, _, ok := strings.Cut(rt.defaultModel, "/"); ok && prov != "" {
			defProv = prov
		}
		models := filterAllowedModels(defProv, []string{rt.defaultModel}, allowedModels)
		if len(models) > 0 {
			providersMap[defProv] = models
			entries = append(entries, GatewayProviderEntry{
				ID:          defProv,
				Adapter:     "pi-http",
				Scope:       "org",
				BillingMode: "api",
				Models:      models,
				Available:   true,
			})
		}
	}

	if entries == nil {
		entries = []GatewayProviderEntry{}
	}
	flat := make([]ModelCatalogItem, 0, len(entries)*2)
	for _, entry := range entries {
		provID := strings.TrimSpace(entry.ID)
		_, isConnected := connectedSet[strings.ToLower(provID)]
		scope := firstNonEmpty(entry.Scope, "org")
		billingMode := firstNonEmpty(entry.BillingMode, "api")
		for _, m := range entry.Models {
			modelID := m
			if !strings.Contains(m, "/") && provID != "" {
				modelID = provID + "/" + m
			}
			flat = append(flat, ModelCatalogItem{
				ID:          modelID,
				Model:       m,
				Provider:    provID,
				Scope:       scope,
				BillingMode: billingMode,
				Adapter:     entry.Adapter,
				Available:   entry.Available,
				Connected:   isConnected,
			})
		}
	}

	return ModelsResponse{
		Principal:          p.CanonicalID(),
		SessionMode:        SessionModeInteractive,
		Providers:          providersMap,
		Entries:            entries,
		Models:             flat,
		ConnectedProviders: connectedDTOs,
	}, nil
}

func (rt *ProviderAuthRouter) handleListModels(w http.ResponseWriter, r *http.Request) {
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	resp, err := rt.ListModels(r.Context(), p, strings.TrimSpace(r.URL.Query().Get("profile")))
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (rt *ProviderAuthRouter) handleListProviders(w http.ResponseWriter, r *http.Request) {
	p, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	if rt.store == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"principal": p.CanonicalID(),
			"providers": []ProviderConnectionDTO{},
			"total":     0,
		})
		return
	}
	includeRevoked := parseBoolParam(r.URL.Query().Get("include_revoked"))
	var conns []domain.UserProviderConnection
	err := rt.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var listErr error
		conns, listErr = repos.Connections.ListProviderConnections(r.Context(), p.CanonicalID(), includeRevoked)
		return listErr
	})
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	dtos := providerConnectionsToDTOs(conns)
	writeJSON(w, http.StatusOK, map[string]any{
		"principal": p.CanonicalID(),
		"providers": dtos,
		"total":     len(dtos),
	})
}

func (rt *ProviderAuthRouter) handleConnectProvider(w http.ResponseWriter, r *http.Request) {
	p, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var body AuthConnectRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	prov := strings.ToLower(strings.TrimSpace(body.Provider))
	if !isValidProviderSlug(prov) {
		writeError(w, http.StatusBadRequest, "invalid_provider", "valid provider slug is required")
		return
	}

	gwMeta := map[string]any{}
	if rt.gateway != nil {
		res, err := rt.gateway.ConnectProvider(ContextWithTenantID(r.Context(), tenantID), GatewayConnectProviderRequest{
			TenantID:        string(tenantID),
			Principal:       p.CanonicalID(),
			Provider:        prov,
			Credential:      body.Credential,
			Account:         strings.TrimSpace(body.Account),
			OptInAutonomous: body.OptInAutonomous,
			Scopes:          slices.Clone(body.Scopes),
			Files:           maps.Clone(body.Files),
			Env:             maps.Clone(body.Env),
		})
		if err != nil {
			writeSessionErr(w, err)
			return
		}
		if res != nil {
			gwMeta = res
		}
	}

	// Never persist raw credentials, files, or env secrets in Postgres; record metadata only.
	account := firstNonEmpty(strings.TrimSpace(body.Account), asString(gwMeta["account"]), p.Username, p.Subject)
	var connDTO any
	if rt.store != nil {
		var rec domain.UserProviderConnection
		err := rt.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
			var txErr error
			rec, txErr = repos.Connections.UpsertProviderConnection(r.Context(), domain.UserProviderConnection{
				Principal:       p.CanonicalID(),
				Provider:        prov,
				Account:         account,
				Status:          domain.ProviderConnectionConnected,
				OptInAutonomous: body.OptInAutonomous,
				Scopes:          slices.Clone(body.Scopes),
				Metadata: map[string]any{
					"gateway_synced": rt.gateway != nil,
				},
			})
			return txErr
		})
		if err != nil {
			writeSessionErr(w, err)
			return
		}
		connDTO = providerConnectionToDTO(rec)
	}

	rt.log.Info("provider connection stored",
		slog.String("principal", p.CanonicalID()),
		slog.String("provider", prov),
		slog.Bool("gateway_synced", rt.gateway != nil),
	)
	writeJSON(w, http.StatusOK, map[string]any{
		"connection": connDTO,
		"gateway":    gwMeta,
	})
}

func (rt *ProviderAuthRouter) handleRevokeProvider(w http.ResponseWriter, r *http.Request) {
	p, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var body AuthRevokeRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	prov := strings.ToLower(strings.TrimSpace(body.Provider))
	if !isValidProviderSlug(prov) {
		writeError(w, http.StatusBadRequest, "invalid_provider", "valid provider slug is required")
		return
	}

	gwMeta := map[string]any{}
	if rt.gateway != nil {
		res, err := rt.gateway.RevokeProvider(ContextWithTenantID(r.Context(), tenantID), GatewayRevokeProviderRequest{
			TenantID:  string(tenantID),
			Principal: p.CanonicalID(),
			Provider:  prov,
		})
		if err != nil {
			writeSessionErr(w, err)
			return
		}
		if res != nil {
			gwMeta = res
		}
	}

	var connDTO any
	if rt.store != nil {
		var rec domain.UserProviderConnection
		err := rt.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
			var txErr error
			rec, txErr = repos.Connections.RevokeProviderConnection(r.Context(), p.CanonicalID(), prov)
			return txErr
		})
		if err != nil {
			if !domain.IsCode(err, domain.ErrCodeNotFound) {
				writeSessionErr(w, err)
				return
			}
		} else {
			connDTO = providerConnectionToDTO(rec)
		}
	}

	rt.log.Info("provider connection revoked",
		slog.String("principal", p.CanonicalID()),
		slog.String("provider", prov),
		slog.Bool("gateway_synced", rt.gateway != nil),
	)
	writeJSON(w, http.StatusOK, map[string]any{
		"revoked":    true,
		"provider":   prov,
		"connection": connDTO,
		"gateway":    gwMeta,
	})
}

func isValidProviderSlug(prov string) bool {
	return prov != "" && !strings.Contains(prov, "..") && providerSlugRe.MatchString(prov)
}

func contextTenantString(ctx context.Context) string {
	if tid, err := tenantIDFromContext(ctx, ""); err == nil && !tid.IsEmpty() {
		return string(tid)
	}
	return ""
}

func filterAllowedModels(provID string, models []string, allowed map[string]struct{}) []string {
	out := make([]string, 0, len(models))
	for _, raw := range models {
		m := strings.TrimSpace(raw)
		if m == "" {
			continue
		}
		if allowed != nil {
			_, direct := allowed[m]
			_, qualified := allowed[provID+"/"+m]
			if !direct && !qualified {
				continue
			}
		}
		out = append(out, m)
	}
	return out
}

func providerConnectionToDTO(c domain.UserProviderConnection) ProviderConnectionDTO {
	scopes := c.Scopes
	if scopes == nil {
		scopes = []string{}
	}
	meta := c.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	return ProviderConnectionDTO{
		Principal:       c.Principal,
		Provider:        c.Provider,
		Account:         c.Account,
		Status:          string(c.Status),
		OptInAutonomous: c.OptInAutonomous,
		Scopes:          scopes,
		ConnectedAt:     timeToEpochSeconds(c.ConnectedAt),
		RevokedAt:       timePtrToEpochSeconds(c.RevokedAt),
		UpdatedAt:       timeToEpochSeconds(c.UpdatedAt),
		Metadata:        meta,
	}
}

func providerConnectionsToDTOs(in []domain.UserProviderConnection) []ProviderConnectionDTO {
	out := make([]ProviderConnectionDTO, 0, len(in))
	for _, c := range in {
		out = append(out, providerConnectionToDTO(c))
	}
	return out
}

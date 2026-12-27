package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
)

// ---------------------------------------------------------------------------
// In-process ACP gateway adapters (used in --role=all; zero loopback hops)
// ---------------------------------------------------------------------------

type memResponseWriter struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func newMemResponseWriter() *memResponseWriter {
	return &memResponseWriter{header: make(http.Header), code: http.StatusOK}
}

func (w *memResponseWriter) Header() http.Header         { return w.header }
func (w *memResponseWriter) WriteHeader(statusCode int)  { w.code = statusCode }
func (w *memResponseWriter) Write(p []byte) (int, error) { return w.body.Write(p) }

type inProcessACPClient struct {
	gw           *acpgateway.Gateway
	controlToken string
}

func (c *inProcessACPClient) doJSON(ctx context.Context, method, path string, headers map[string]string, body any) (int, []byte, error) {
	if c == nil || c.gw == nil {
		return http.StatusServiceUnavailable, nil, &apihttp.UpstreamClientError{
			Status:  http.StatusServiceUnavailable,
			Code:    "acp_unavailable",
			Message: "acp-gateway is not active",
		}
	}
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://in-process"+path, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.controlToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.controlToken)
	}
	for k, v := range headers {
		if strings.TrimSpace(v) != "" {
			req.Header.Set(k, v)
		}
	}
	rec := newMemResponseWriter()
	c.gw.ServeHTTP(rec, req)
	return rec.code, rec.body.Bytes(), nil
}

func (c *inProcessACPClient) Status(ctx context.Context) (map[string]any, error) {
	hdrs := map[string]string{}
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := string(p.TenantID.Normalized())
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	code, raw, err := c.doJSON(ctx, http.MethodGet, acpgateway.PathACPStatus, hdrs, nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, &apihttp.UpstreamClientError{Status: code, Code: "acp_status_error", Message: strings.TrimSpace(string(raw))}
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *inProcessACPClient) ListProviders(ctx context.Context, req apihttp.GatewayProvidersRequest) (apihttp.GatewayCatalogResponse, error) {
	hdrs := map[string]string{
		"X-Ortus-Principal":    req.Principal,
		"X-Ortus-Groups":       strings.Join(req.Groups, ","),
		"X-Ortus-Session-Mode": req.SessionMode,
	}
	if d := strings.TrimSpace(req.DelegatedBy); d != "" {
		hdrs["X-Ortus-Delegated-By"] = d
	}
	tid := strings.TrimSpace(req.TenantID)
	if tid == "" {
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tid = string(p.TenantID.Normalized())
		}
	}
	if tid != "" {
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	code, raw, err := c.doJSON(ctx, http.MethodGet, acpgateway.PathProviders, hdrs, nil)
	if err != nil {
		return apihttp.GatewayCatalogResponse{}, err
	}
	if code != http.StatusOK {
		return apihttp.GatewayCatalogResponse{}, &apihttp.UpstreamClientError{Status: code, Code: "acp_providers_error", Message: strings.TrimSpace(string(raw))}
	}
	var out apihttp.GatewayCatalogResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return apihttp.GatewayCatalogResponse{}, err
	}
	return out, nil
}

func (c *inProcessACPClient) ConnectProvider(ctx context.Context, req apihttp.GatewayConnectProviderRequest) (map[string]any, error) {
	hdrs := map[string]string{
		"X-Ortus-Principal": req.Principal,
	}
	tid := strings.TrimSpace(req.TenantID)
	if tid == "" {
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tid = string(p.TenantID.Normalized())
		}
	}
	if tid != "" {
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	path := acpgateway.PathAuthProvidersPrefix + url.PathEscape(req.Provider) + "/connect"
	code, raw, err := c.doJSON(ctx, http.MethodPost, path, hdrs, req)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if code < 200 || code >= 300 {
		return nil, &apihttp.UpstreamClientError{Status: code, Code: "acp_connect_error", Message: strings.TrimSpace(string(raw)), Body: out}
	}
	return out, nil
}

func (c *inProcessACPClient) RevokeProvider(ctx context.Context, req apihttp.GatewayRevokeProviderRequest) (map[string]any, error) {
	hdrs := map[string]string{
		"X-Ortus-Principal": req.Principal,
	}
	tid := strings.TrimSpace(req.TenantID)
	if tid == "" {
		if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
			tid = string(p.TenantID.Normalized())
		}
	}
	if tid != "" {
		hdrs["X-Ortus-Tenant-ID"] = tid
		hdrs["X-Tenant-ID"] = tid
	}
	path := acpgateway.PathAuthProvidersPrefix + url.PathEscape(req.Provider) + "/revoke"
	code, raw, err := c.doJSON(ctx, http.MethodPost, path, hdrs, req)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if code < 200 || code >= 300 {
		return nil, &apihttp.UpstreamClientError{Status: code, Code: "acp_revoke_error", Message: strings.TrimSpace(string(raw)), Body: out}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// In-process tokens -> egress hydration, provider routes & session callbacks
// ---------------------------------------------------------------------------

func inProcessIntrospectFn(svc *tokens.Service) func(ctx context.Context, token string) (*egress.Grant, error) {
	return func(ctx context.Context, rawToken string) (*egress.Grant, error) {
		g, err := svc.Introspect(ctx, rawToken)
		if err != nil || g == nil {
			return nil, err
		}
		out := &egress.Grant{
			TenantID:           g.TenantID,
			Job:                g.Job,
			Attempt:            g.Attempt,
			Flow:               g.Flow,
			WorkstreamID:       g.WorkstreamID,
			WorkClass:          g.WorkClass,
			SpawnDepth:         g.SpawnDepth,
			AllowedMCP:         g.AllowedMCP,
			Principal:          g.Principal,
			DelegatedBy:        g.DelegatedBy,
			SessionID:          g.SessionID,
			SessionMode:        g.SessionMode,
			SessionMaxUSD:      g.SessionMaxUSD,
			SessionMaxTokens:   g.SessionMaxTokens,
			PrincipalMaxUSD:    g.PrincipalMaxUSD,
			PrincipalMaxTokens: g.PrincipalMaxTokens,
			ExpiresAt:          g.ExpiresAt,
		}
		if g.Forge != nil && len(g.Forge.Repositories) > 0 {
			repos := make([]egress.ForgeRepository, 0, len(g.Forge.Repositories))
			for _, r := range g.Forge.Repositories {
				repos = append(repos, egress.ForgeRepository{
					Repository:  r.Repository,
					Access:      r.Access,
					Permissions: r.Permissions,
				})
			}
			out.Forge = &egress.GrantForge{Repositories: repos}
		}
		return out, nil
	}
}

func inProcessForgeTokenFn(svc *tokens.Service) func(ctx context.Context, rawToken string) (*egress.ForgeRegistration, time.Time, bool, error) {
	return func(ctx context.Context, rawToken string) (*egress.ForgeRegistration, time.Time, bool, error) {
		resp, err := svc.ForgeTokens(ctx, rawToken)
		if err != nil {
			if errors.Is(err, tokens.ErrTokenNotFound) {
				return nil, time.Time{}, false, nil
			}
			if errors.Is(err, tokens.ErrNoForgeGrant) {
				return nil, time.Time{}, true, nil
			}
			return nil, time.Time{}, false, err
		}
		if resp == nil {
			return nil, time.Time{}, true, nil
		}
		repos := make([]egress.ForgeRepository, 0, len(resp.Repositories))
		for _, r := range resp.Repositories {
			repos = append(repos, egress.ForgeRepository{
				Repository:  r.Repository,
				Access:      r.Access,
				Permissions: r.Permissions,
				Token:       r.Token,
			})
		}
		return &egress.ForgeRegistration{
			Job:          resp.Job,
			Attempt:      resp.Attempt,
			Repositories: repos,
		}, resp.ExpiresAt.UTC(), true, nil
	}
}

func inProcessEgressProviderRouteLookup(st *store.Store) func(ctx context.Context, tenantID, alias string) ([]egress.TenantProviderRoute, error) {
	return func(ctx context.Context, tenantID, alias string) ([]egress.TenantProviderRoute, error) {
		if st == nil {
			return nil, nil
		}
		tid := domain.TenantID(tenantID).Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		var rows []domain.ProviderRoute
		if err := st.Read(ctx, tid, func(repos store.Repos) error {
			var err error
			rows, err = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{
				Alias:       strings.TrimSpace(alias),
				EnabledOnly: true,
			})
			return err
		}); err != nil {
			return nil, err
		}
		out := make([]egress.TenantProviderRoute, 0, len(rows))
		for _, r := range rows {
			out = append(out, egress.TenantProviderRoute{
				Alias:         r.Alias,
				Provider:      r.Provider,
				Model:         r.Model,
				BillingMode:   r.BillingMode,
				Priority:      r.Priority,
				Enabled:       r.Enabled,
				FallbackAlias: r.FallbackAlias,
			})
		}
		return out, nil
	}
}

func inProcessACPProviderRouteLookup(st *store.Store) func(ctx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
	return func(ctx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
		if st == nil {
			return nil, nil
		}
		tid := domain.TenantID(tenantID).Normalized()
		if err := tid.Validate(); err != nil {
			return nil, err
		}
		var rows []domain.ProviderRoute
		if err := st.Read(ctx, tid, func(repos store.Repos) error {
			var err error
			rows, err = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{EnabledOnly: true})
			return err
		}); err != nil {
			return nil, err
		}
		out := make([]acpgateway.TenantProviderRoute, 0, len(rows))
		for _, r := range rows {
			out = append(out, acpgateway.TenantProviderRoute{
				Alias:         r.Alias,
				Provider:      r.Provider,
				Model:         r.Model,
				BillingMode:   r.BillingMode,
				Priority:      r.Priority,
				Enabled:       r.Enabled,
				FallbackAlias: r.FallbackAlias,
			})
		}
		return out, nil
	}
}

// ---------------------------------------------------------------------------
// Interactive session callback token verifier backed by tokens.Service
// ---------------------------------------------------------------------------

var _ apihttp.CallbackTokenVerifier = (*sessionCallbackTokenVerifier)(nil)

type sessionCallbackTokenVerifier struct {
	tokens *tokens.Service
}

func (v *sessionCallbackTokenVerifier) VerifySessionCallbackToken(ctx context.Context, sessionID, rawToken string) (apihttp.SessionCallbackIdentity, bool) {
	if v == nil || v.tokens == nil {
		return apihttp.SessionCallbackIdentity{}, false
	}
	cand := strings.TrimSpace(rawToken)
	if cand == "" {
		return apihttp.SessionCallbackIdentity{}, false
	}
	grant, err := v.tokens.Introspect(ctx, cand)
	if err != nil || grant == nil {
		return apihttp.SessionCallbackIdentity{}, false
	}
	if sid := strings.TrimSpace(grant.SessionID); sid != "" && sid != sessionID {
		return apihttp.SessionCallbackIdentity{}, false
	}
	tid := domain.TenantID(grant.TenantID).Normalized()
	if tid.IsEmpty() || tid.Validate() != nil {
		return apihttp.SessionCallbackIdentity{}, false
	}
	return apihttp.SessionCallbackIdentity{
		TenantID:  tid,
		SessionID: sessionID,
		WorkerID:  strings.TrimSpace(grant.Job),
	}, true
}

package egress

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
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const internalProviderRoutesPath = "/api/v1/internal/provider-routes"

// TenantProviderRoute is a transport-level projection of a persisted tenant
// `provider_routes` entry consumed by cp_egress without importing SQL stores
// (PRODUCT.md Invariant 11).
type TenantProviderRoute struct {
	Alias         string `json:"alias"`
	Provider      string `json:"provider"`
	Model         string `json:"model"`
	BillingMode   string `json:"billing_mode,omitempty"`
	Priority      int    `json:"priority"`
	Enabled       bool   `json:"enabled"`
	FallbackAlias string `json:"fallback_alias,omitempty"`
}

// gatewayErrorBody is the OpenAI-compatible error envelope.
type gatewayErrorBody struct {
	Error gatewayErrorDetail `json:"error"`
}

type gatewayErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

// writeGatewayError answers err as an OpenAI-compatible JSON error: a
// *GatewayError's status (400 for an unknown alias), else 500.
func writeGatewayError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	detail := gatewayErrorDetail{Message: "the gateway failed to answer", Type: "server_error"}
	if ge, ok := errors.AsType[*GatewayError](err); ok {
		status = ge.Status
		detail = gatewayErrorDetail{Message: ge.Message, Type: ge.Type, Code: ge.Code}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(gatewayErrorBody{Error: detail})
}

type gatewayCaller struct {
	worker   string
	grant    Grant
	internal bool
}

func (g *Gate) matchesInternalGatewayToken(token string) bool {
	if token == "" {
		return false
	}
	cand := secret.New(token)
	matched := !g.controlToken.IsEmpty() && g.controlToken.Equal(cand)
	for _, expected := range g.gatewayInternalTokens {
		if !expected.IsEmpty() && expected.Equal(cand) {
			matched = true
		}
	}
	return matched
}

// extractGatewayToken pulls a caller's job or session token from standard
// HTTP auth headers (Authorization Bearer, Proxy-Authorization, X-Session-Token
// when allowSessionTokens is enabled, or Anthropic SDK's X-Api-Key). Real
// provider keys never enter egress from clients; these headers only carry
// short-lived control-plane/session tokens.
func extractGatewayToken(r *http.Request, allowSessionTokens bool) string {
	if allowSessionTokens {
		if t := strings.TrimSpace(r.Header.Get("X-Session-Token")); t != "" {
			return t
		}
	}
	if t := bearer(r.Header.Get("Authorization")); t != "" {
		return t
	}
	if t := proxyToken(r); t != "" {
		return t
	}
	if t := strings.TrimSpace(r.Header.Get("X-Api-Key")); t != "" {
		return t
	}
	return ""
}

// internalGatewayTenantHeader extracts the tenant ID from canonical
// "X-Tenant-ID" or legacy "X-Ortus-Tenant-ID", failing closed if both headers
// are present with conflicting values.
func internalGatewayTenantHeader(h http.Header) (string, bool) {
	canonical := strings.TrimSpace(h.Get("X-Tenant-ID"))
	legacy := strings.TrimSpace(h.Get("X-Ortus-Tenant-ID"))
	if canonical != "" && legacy != "" && canonical != legacy {
		return "", false
	}
	if canonical != "" {
		return canonical, true
	}
	return legacy, true
}

// authenticateGateway verifies Pomerium's worker identity header and a live
// control-plane job/session token admitting the llm, session, or egress flow before
// serving any /v1/llm/* route, or (strictly when the worker identity header is
// absent) an internal control-plane bearer token or verified interactive
// session token (strictly when AllowSessionTokens is enabled).
func (g *Gate) authenticateGateway(w http.ResponseWriter, r *http.Request) (gatewayCaller, bool) {
	worker := strings.TrimSpace(r.Header.Get(g.identityHeader))
	if worker == "" {
		authVals := r.Header.Values("Authorization")
		if len(authVals) == 1 {
			if token := bearer(authVals[0]); g.matchesInternalGatewayToken(token) {
				tenantID, ok := internalGatewayTenantHeader(r.Header)
				if !ok {
					g.log.Warn("egress gateway refused",
						slog.String("path", r.URL.Path),
						slog.String("reason", "conflicting_tenant_headers"))
					writeGatewayError(w, &GatewayError{
						Status:  http.StatusBadRequest,
						Type:    "invalid_request_error",
						Message: "conflicting X-Tenant-ID and X-Ortus-Tenant-ID headers",
					})
					return gatewayCaller{}, false
				}
				grant := Grant{
					TenantID:     tenantID,
					Job:          "control-plane",
					Attempt:      1,
					Flow:         GatewayFlow,
					WorkstreamID: "control-plane",
				}
				if !g.normalizeGrantTenant(&grant) {
					g.log.Warn("egress gateway refused",
						slog.String("path", r.URL.Path),
						slog.String("reason", "missing_internal_tenant_id"))
					writeGatewayError(w, &GatewayError{
						Status:  http.StatusBadRequest,
						Type:    "invalid_request_error",
						Message: "X-Tenant-ID is required for internal gateway calls in multi-tenant mode",
					})
					return gatewayCaller{}, false
				}
				return gatewayCaller{
					worker:   "control-plane",
					grant:    grant,
					internal: true,
				}, true
			}
		}
		if g.cfg.AllowSessionTokens {
			if token := extractGatewayToken(r, true); token != "" {
				grant, ok, err := g.admitSession(r.Context(), token)
				if err != nil {
					unavailable(w)
					return gatewayCaller{}, false
				}
				if ok {
					if grant.Job == "" {
						grant.Job = grant.SessionID
					}
					return gatewayCaller{worker: "session:" + grant.SessionID, grant: grant}, true
				}
				g.log.Info("egress gateway refused",
					slog.String("path", r.URL.Path),
					slog.String("reason", "no live session token"))
				writeGatewayError(w, &GatewayError{
					Status:  http.StatusUnauthorized,
					Type:    "invalid_request_error",
					Message: "the session token is invalid or does not carry a verified principal and session_id",
				})
				return gatewayCaller{}, false
			}
		}
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusUnauthorized,
			Type:    "invalid_request_error",
			Message: "the gateway needs Pomerium's worker identity: the identity header is missing or empty",
		})
		return gatewayCaller{}, false
	}
	token := extractGatewayToken(r, g.cfg.AllowSessionTokens)
	grant, ok, err := g.admitGateway(r.Context(), token)
	if err != nil {
		unavailable(w)
		return gatewayCaller{}, false
	}
	if !ok && g.cfg.AllowSessionTokens && g.sessionIntrospect != nil && token != "" {
		grant, ok, err = g.admitSession(r.Context(), token)
		if err != nil {
			unavailable(w)
			return gatewayCaller{}, false
		}
	}
	if !ok {
		g.log.Info("egress gateway refused",
			slog.String("worker", worker),
			slog.String("path", r.URL.Path),
			slog.String("reason", "no live llm or egress token"))
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusUnauthorized,
			Type:    "invalid_request_error",
			Message: "the job token does not admit the llm or egress flow",
		})
		return gatewayCaller{}, false
	}
	if grant.Job == "" && grant.SessionID != "" {
		grant.Job = grant.SessionID
	}
	return gatewayCaller{worker: worker, grant: grant}, true
}

// serveGatewayModels serves GET /v1/llm/models: the OpenAI-compatible catalog of
// the configured logical aliases (including enabled tenant-scoped provider
// routes), in deterministic sorted order, never fetching an upstream catalog
// or naming an upstream URL, host or vendor.
func (g *Gate) serveGatewayModels(w http.ResponseWriter, r *http.Request) {
	if g.cfg.LLMGateway == nil {
		http.NotFound(w, r)
		return
	}
	caller, ok := g.authenticateGateway(w, r)
	if !ok {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusMethodNotAllowed,
			Type:    "invalid_request_error",
			Message: "GET only",
		})
		return
	}
	list, err := g.gatewayModelsForTenant(r.Context(), caller.grant.TenantID)
	if err != nil {
		g.log.Warn("tenant provider_routes lookup failed on models listing; failing closed",
			slog.String("tenant_id", caller.grant.TenantID),
			slog.Any("err", err))
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusServiceUnavailable,
			Type:    "server_error",
			Code:    "provider_routes_unavailable",
			Message: "tenant provider route lookup unavailable",
		})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(list)
}

func (g *Gate) gatewayModelsForTenant(ctx context.Context, tenantID string) (gatewayModelList, error) {
	if strings.TrimSpace(tenantID) == "" {
		return g.cfg.LLMGateway.gatewayModels(), nil
	}
	routes, err := g.lookupTenantProviderRoutes(ctx, tenantID, "")
	if err != nil {
		return gatewayModelList{}, err
	}
	seen := make(map[string]string)
	for _, a := range g.cfg.LLMGateway.Aliases() {
		name := strings.TrimSpace(a.Name)
		if name != "" {
			seen[strings.ToLower(name)] = name
		}
	}
	for _, r := range routes {
		if !r.Enabled {
			continue
		}
		alias := strings.TrimSpace(r.Alias)
		prov := strings.TrimSpace(r.Provider)
		mdl := strings.TrimSpace(r.Model)
		if alias == "" || prov == "" || mdl == "" {
			continue
		}
		if _, ok := g.cfg.LLMGateway.Lookup(prov); !ok {
			continue
		}
		seen[strings.ToLower(alias)] = alias
	}
	names := make([]string, 0, len(seen))
	for _, name := range seen {
		names = append(names, name)
	}
	slices.Sort(names)
	list := gatewayModelList{Object: "list", Data: make([]gatewayModelRecord, 0, len(names))}
	for _, name := range names {
		list.Data = append(list.Data, gatewayModelRecord{ID: name, Object: "model", OwnedBy: "control-plane"})
	}
	return list, nil
}

// gatewayRefusal resolves a gateway request's model against the configured
// aliases, failing closed with an OpenAI-compatible 400 JSON error on any
// undeclared alias or raw upstream model ID before an upstream or nono is
// dialed. An unconfigured gateway refuses every model the same way.
func (g *Gate) gatewayRefusal(w http.ResponseWriter, r *http.Request, model string) (*GatewayAlias, *GatewayTarget, bool) {
	return g.gatewayRefusalForTenant(w, r, "", model)
}

func (g *Gate) gatewayRefusalForTenant(w http.ResponseWriter, r *http.Request, tenantID, model string) (*GatewayAlias, *GatewayTarget, bool) {
	refuse := func(err *GatewayError) (*GatewayAlias, *GatewayTarget, bool) {
		g.log.Info("egress gateway refused",
			slog.String("worker", r.Header.Get(g.identityHeader)),
			slog.String("tenant_id", tenantID),
			slog.String("path", r.URL.Path),
			slog.String("model", model),
			slog.String("reason", err.Message))
		writeGatewayError(w, err)
		return nil, nil, false
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return refuse(&GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: "the gateway request names no model: name a configured alias",
		})
	}
	if g.cfg.LLMGateway == nil {
		return refuse(&GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: fmt.Sprintf("the model %q is not a configured alias: the gateway has no aliases configured", model),
		})
	}
	if strings.TrimSpace(tenantID) != "" {
		if tAlias, tTarget, found, err := g.resolveTenantGatewayAlias(r.Context(), tenantID, model); err != nil {
			g.log.Warn("tenant provider_routes lookup failed; failing closed",
				slog.String("tenant_id", tenantID),
				slog.String("alias", model),
				slog.Any("err", err))
			return refuse(&GatewayError{
				Status:  http.StatusServiceUnavailable,
				Type:    "server_error",
				Code:    "provider_routes_unavailable",
				Message: "tenant provider route lookup unavailable",
			})
		} else if found {
			return tAlias, tTarget, true
		}
	}
	alias, target, err := g.cfg.LLMGateway.Resolve(model)
	if err != nil {
		ge := &GatewayError{Status: http.StatusInternalServerError, Type: "server_error", Message: err.Error()}
		if asGe, ok := errors.AsType[*GatewayError](err); ok {
			ge = asGe
		}
		return refuse(ge)
	}
	return &alias, &target, true
}

func (g *Gate) lookupTenantProviderRoutes(ctx context.Context, tenantID, alias string) ([]TenantProviderRoute, error) {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return nil, nil
	}
	if g.cfg.ProviderRouteLookupFunc != nil {
		return g.cfg.ProviderRouteLookupFunc(ctx, tid, alias)
	}
	if g.controlPlane == nil || g.controlToken.IsEmpty() {
		return nil, nil
	}
	endpoint := g.controlPlane.JoinPath(internalProviderRoutesPath)
	q := url.Values{}
	q.Set("tenant_id", tid)
	if strings.TrimSpace(alias) != "" {
		q.Set("alias", strings.TrimSpace(alias))
	}
	endpoint.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+g.controlToken.Expose())
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("internal provider-routes HTTP %d", resp.StatusCode)
	}
	var payload struct {
		ProviderRoutes []TenantProviderRoute `json:"provider_routes"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.ProviderRoutes, nil
}

func (g *Gate) resolveTenantGatewayAlias(ctx context.Context, tenantID, model string) (*GatewayAlias, *GatewayTarget, bool, error) {
	reqModel := strings.TrimSpace(model)
	routes, err := g.lookupTenantProviderRoutes(ctx, tenantID, reqModel)
	if err != nil {
		return nil, nil, false, err
	}
	enabled := make([]TenantProviderRoute, 0, len(routes))
	for _, r := range routes {
		if r.Enabled && strings.EqualFold(strings.TrimSpace(r.Alias), reqModel) {
			enabled = append(enabled, r)
		}
	}
	// Also resolve exact upstream model IDs (e.g. "deepseek-ai/DeepSeek-V4.1-Flash-1214"
	// or "deepinfra/deepseek-ai/DeepSeek-V4.1-Flash-1214") advertised by
	// acp-gateway GET /v1/providers from the tenant's enabled provider_routes.
	if len(enabled) == 0 && reqModel != "" {
		allRoutes, allErr := g.lookupTenantProviderRoutes(ctx, tenantID, "")
		if allErr != nil {
			return nil, nil, false, allErr
		}
		for _, r := range allRoutes {
			if !r.Enabled {
				continue
			}
			prov := strings.TrimSpace(r.Provider)
			mdl := strings.TrimSpace(r.Model)
			if strings.EqualFold(mdl, reqModel) || (prov != "" && strings.EqualFold(prov+"/"+mdl, reqModel)) {
				enabled = append(enabled, r)
			}
		}
	}
	if len(enabled) == 0 {
		return nil, nil, false, nil
	}
	slices.SortFunc(enabled, func(a, b TenantProviderRoute) int {
		if c := cmp.Compare(a.Priority, b.Priority); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Provider, b.Provider); c != 0 {
			return c
		}
		return cmp.Compare(a.Model, b.Model)
	})
	targets := make([]GatewayTarget, 0, len(enabled))
	seen := make(map[string]bool)
	appendRoute := func(r TenantProviderRoute) {
		prov := strings.TrimSpace(r.Provider)
		mdl := strings.TrimSpace(r.Model)
		if prov == "" || mdl == "" {
			return
		}
		if _, ok := g.cfg.LLMGateway.Lookup(prov); !ok {
			return
		}
		k := prov + "\x00" + mdl
		if seen[k] {
			return
		}
		seen[k] = true
		targets = append(targets, GatewayTarget{Backend: prov, Model: mdl})
	}
	var fallbackAliases []string
	for _, r := range enabled {
		appendRoute(r)
		if fb := strings.TrimSpace(r.FallbackAlias); fb != "" && !strings.EqualFold(fb, model) {
			fallbackAliases = append(fallbackAliases, fb)
		}
	}
	for _, fb := range fallbackAliases {
		if fbRoutes, fbErr := g.lookupTenantProviderRoutes(ctx, tenantID, fb); fbErr == nil {
			for _, r := range fbRoutes {
				if r.Enabled && strings.EqualFold(strings.TrimSpace(r.Alias), fb) {
					appendRoute(r)
				}
			}
		}
		if fbAlias, _, fbErr := g.cfg.LLMGateway.Resolve(fb); fbErr == nil {
			for _, t := range fbAlias.Targets {
				k := t.Backend + "\x00" + t.Model
				if !seen[k] {
					seen[k] = true
					targets = append(targets, t)
				}
			}
		}
	}
	if len(targets) == 0 {
		return nil, nil, false, nil
	}
	alias := GatewayAlias{
		Name:    model,
		Targets: targets,
	}
	first := targets[0]
	return &alias, &first, true, nil
}

// rewriteGatewayModel rewrites a gateway request body's model to the upstream
// model ID the alias's target declares, leaving every other field (stream,
// messages, stream_options, system, thinking, cache_control, ...) as it was
// while preserving numeric precision via json.Number. It never invents a field.
func rewriteGatewayModel(body []byte, upstreamModel string) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return nil, fmt.Errorf("the gateway request body is not a JSON object: %w", err)
	}
	obj["model"] = upstreamModel
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("the gateway request body cannot be rewritten: %w", err)
	}
	return out, nil
}

// gatewayAliasReroute is the error a gateway target of another transport or
// backend than the one the CONNECT reached: resolution succeeds — the alias is
// configured — but the forwarding that follows is a later story's, so the
// gateway fails closed instead of sending the request to the wrong upstream.
type gatewayAliasReroute struct {
	// Alias is the requested logical alias.
	Alias string
	// Target is its first declared target.
	Target GatewayTarget
	// Host is the host the CONNECT reached.
	Host string
}

func (e *gatewayAliasReroute) Error() string {
	return fmt.Sprintf("the alias %q resolves to backend %q, which cp-egress cannot forward to from the host %q", e.Alias, e.Target.Backend, e.Host)
}

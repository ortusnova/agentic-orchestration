package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	internalProviderRoutesPath  = "/api/v1/internal/provider-routes"
	maxProviderRoutesRespBytes  = 1 << 20
	providerRoutesLookupTimeout = 5 * time.Second
)

// newHTTPACPProviderRouteLookup queries ao-control's control-token-authenticated
// GET /api/v1/internal/provider-routes endpoint for split --role=acp pods so
// tenant-scoped DB provider_routes surface in GET /v1/providers without giving
// --role=acp any database credentials (PRODUCT.md Invariant #11).
func newHTTPACPProviderRouteLookup(controlURL string, controlToken secret.Secret) (func(context.Context, string) ([]acpgateway.TenantProviderRoute, error), error) {
	base, err := url.Parse(strings.TrimSpace(controlURL))
	if err != nil || base.Host == "" || base.User != nil || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, fmt.Errorf("invalid control plane URL %q", controlURL)
	}
	client := httpx.NewOutboundClient(httpx.OutboundPolicy{
		Timeout:              providerRoutesLookupTimeout,
		AllowPrivateNetworks: true,
		AllowLoopback:        true,
		AllowedHosts:         []string{base.Host},
		RequireAllowedHosts:  true,
		RedirectMode:         httpx.RedirectReject,
	})
	tok := secret.New(strings.TrimSpace(controlToken.Expose()))
	return func(ctx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
		tid := strings.TrimSpace(tenantID)
		if tid == "" {
			return nil, nil
		}
		endpoint := base.JoinPath(internalProviderRoutesPath)
		q := endpoint.Query()
		q.Set("tenant_id", tid)
		endpoint.RawQuery = q.Encode()

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil) // #nosec G704 -- operator-configured control-plane URL
		if reqErr != nil {
			return nil, reqErr
		}
		if rawTok := tok.Expose(); rawTok != "" {
			req.Header.Set("Authorization", "Bearer "+rawTok)
		}
		req.Header.Set("Accept", "application/json")
		resp, doErr := client.Do(req) // #nosec G704 -- operator-configured control-plane URL
		if doErr != nil {
			return nil, doErr
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			return nil, fmt.Errorf("provider routes lookup returned HTTP %d", resp.StatusCode)
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxProviderRoutesRespBytes))
		if readErr != nil {
			return nil, readErr
		}
		var payload struct {
			ProviderRoutes []acpgateway.TenantProviderRoute `json:"provider_routes"`
		}
		if decErr := json.Unmarshal(raw, &payload); decErr != nil {
			return nil, decErr
		}
		return payload.ProviderRoutes, nil
	}, nil
}

// buildACPGateway constructs the isolated ACP provider gateway for --role=acp
// or --role=all. It holds ZERO database, Hatchet, or Kubernetes credentials.
// In --role=acp, -acp-gateway-config is required fail-closed; in --role=all,
// when -acp-gateway-config is empty, an empty default policy is initialized so
// the single-box monolith starts cleanly out of the box.
func buildACPGateway(ctx context.Context, cfg Config, controlURL, resolvedControlToken string, log *slog.Logger) (*acpgateway.Gateway, http.Handler, error) {
	acpCfg := cfg.ACP
	acpCfg.RequireStatusAuth = true
	if strings.TrimSpace(acpCfg.ControlToken.Expose()) == "" && resolvedControlToken != "" {
		acpCfg.ControlToken = secret.New(resolvedControlToken)
	}
	if strings.TrimSpace(acpCfg.WorkerToken.Expose()) == "" && strings.TrimSpace(acpCfg.WorkerTokenFile) == "" {
		wtok, err := cfg.resolveWorkerToken()
		if err != nil {
			return nil, nil, fmt.Errorf("acp gateway worker token: %w", err)
		}
		if wtok != "" {
			acpCfg.WorkerToken = secret.New(wtok)
		}
	}
	if strings.TrimSpace(acpCfg.ControlPlaneURL) == "" && strings.TrimSpace(controlURL) != "" {
		acpCfg.ControlPlaneURL = controlURL
	}
	if acpCfg.ProviderRouteLookupFunc == nil && strings.TrimSpace(acpCfg.ControlPlaneURL) != "" {
		lookupFn, lookupErr := newHTTPACPProviderRouteLookup(acpCfg.ControlPlaneURL, acpCfg.ControlToken)
		if lookupErr != nil {
			return nil, nil, fmt.Errorf("acp gateway provider routes lookup: %w", lookupErr)
		}
		acpCfg.ProviderRouteLookupFunc = lookupFn
	}
	if strings.TrimSpace(acpCfg.ConfigFile) == "" {
		if cfg.Role == RoleACP {
			return nil, nil, fmt.Errorf("acp role requires -acp-gateway-config (or AO_ACP_GATEWAY_CONFIG)")
		}
		acpCfg.PolicyStore = acpgateway.NewPolicyStore(&acpgateway.Policy{Version: 1}, nil)
	}
	gw, err := acpgateway.NewContext(ctx, acpCfg, log)
	if err != nil {
		return nil, nil, fmt.Errorf("acp gateway: %w", err)
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				w.Header().Set("Allow", "GET, HEAD")
				http.Error(w, "GET or HEAD only", http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodHead {
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "ready",
				"role":   "acp",
			})
			return
		}
		gw.ServeHTTP(w, r)
	})
	return gw, handler, nil
}

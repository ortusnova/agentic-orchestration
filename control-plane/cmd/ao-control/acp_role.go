package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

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

package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
)

// buildEgressGate constructs the pure egress Gate for --role=egress or
// --role=all. It NEVER opens DB, Hatchet, OpenObserve-UI, or Kubernetes
// connections. When tokenSvc is non-nil (--role=all), introspection and
// ForgeTokens hydration run in-process without loopback HTTP hops.
func buildEgressGate(cfg Config, tokenSvc *tokens.Service, log *slog.Logger) (*egress.Gate, error) {
	egCfg := cfg.Egress
	egCfg.MultiTenant = cfg.MultiTenant
	if strings.TrimSpace(egCfg.DefaultTenantID) == "" {
		egCfg.DefaultTenantID = cfg.DefaultTenantID
	}
	if tokenSvc != nil {
		egCfg.IntrospectFunc = inProcessIntrospectFn(tokenSvc)
		egCfg.ForgeTokenFunc = inProcessForgeTokenFn(tokenSvc)
		if strings.TrimSpace(egCfg.ControlToken) == "" && strings.TrimSpace(egCfg.ControlTokenFile) == "" {
			// Ensure Gate has a non-empty control secret matching control-plane.
			if tok, err := cfg.resolveControlToken(); err == nil && tok != "" {
				egCfg.ControlToken = tok
			}
		}
	} else if strings.TrimSpace(egCfg.ControlPlane) == "" && strings.TrimSpace(egCfg.Sortie) == "" {
		// Split --role=egress requires --control-plane / CP_CONTROL_PLANE_URL
		// for HA-safe token introspection and on-demand ForgeTokens hydration.
		return nil, fmt.Errorf("egress role requires -control-plane (or CP_CONTROL_PLANE_URL) for token introspection")
	}

	g, err := egress.New(egCfg, log)
	if err != nil {
		return nil, fmt.Errorf("egress gate: %w", err)
	}
	return g, nil
}

// runEgressBackground runs the egress gate's background forge sweep & OTLP
// flush loop until ctx is canceled.
func runEgressBackground(ctx context.Context, g *egress.Gate) {
	if g == nil {
		return
	}
	g.Run(ctx)
}

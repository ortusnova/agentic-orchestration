package e2e

import (
	"context"
	"fmt"
	"net/http"
)

func probeRuntimeTokensAndFilespolicySecurity(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	// 1. Fail-closed auth checks on internal token service routes.
	tokenRoutes := []string{
		"/api/v1/tokens/mint",
		"/api/v1/tokens/revoke",
		"/api/v1/tokens/introspect",
		"/api/v1/tokens/forge-token",
	}
	for _, path := range tokenRoutes {
		st, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+path, nil, nil, map[string]any{})
		if err != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", path, err)
		}
		if st != http.StatusUnauthorized && st != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401/403, got %d", path, st)
		}
	}

	// 2. Fail-closed auth checks on filespolicy session callback routes.
	fpRoutes := []string{
		"/api/v1/sessions/validate-bindings",
		"/api/v1/sessions/capability-grants",
	}
	for _, path := range fpRoutes {
		st, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+path, nil, nil, map[string]any{})
		if err != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", path, err)
		}
		if st != http.StatusUnauthorized && st != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401/403, got %d", path, st)
		}
	}

	// 3. Fail-closed auth checks on bundle & checkpoint artifact routes.
	for _, path := range []string{"/api/v1/bundles/nonexistent-e2e", "/api/v1/checkpoints/nonexistent-e2e"} {
		st, _, _, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+path, nil, nil, nil)
		if err != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s: %w", path, err)
		}
		if st != http.StatusUnauthorized && st != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s expected HTTP 401/403, got %d", path, st)
		}
	}

	return ProbeResult{
		Detail: "tokens/*, sessions/validate-bindings, sessions/capability-grants, bundles/*, checkpoints/* fail-closed 401/403 verified",
		Artifacts: map[string]any{
			"token_routes_checked":       len(tokenRoutes),
			"filespolicy_routes_checked": len(fpRoutes),
		},
	}, nil
}

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

func probeAuthProviderCustodyAndModels(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Fail-closed unauthenticated checks on /api/v1/models and /api/v1/auth/providers.
	for _, path := range []string{"/api/v1/models", "/api/v1/auth/providers"} {
		st, _, _, uerr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+path, nil, nil, nil)
		if uerr != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s: %w", path, uerr)
		}
		if st != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s expected HTTP 401, got %d", path, st)
		}
	}

	// 2. CSRF / Origin check on cookie-authenticated POST /api/v1/auth/connect.
	if operator.Cookie != "" {
		csrfHdrs := map[string]string{
			"Cookie": "workbench_session=" + operator.Cookie,
			"Origin": "https://evil.example",
		}
		cst, _, _, cerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/auth/connect", nil, csrfHdrs, map[string]any{ //nolint:gosec // G101: synthetic e2e test fixture
			"provider":   "openai",
			"credential": "sk-csrf-check",
		})
		if cerr != nil {
			return ProbeResult{}, fmt.Errorf("CSRF POST /api/v1/auth/connect: %w", cerr)
		}
		if cst != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("cross-origin POST /api/v1/auth/connect expected HTTP 403, got %d", cst)
		}
	}

	// 3. `ao auth models --json` (or HTTP GET /api/v1/models).
	modelCount := -1
	var outBuf, errBuf bytes.Buffer
	modelArgs := append([]string{"auth", "models", "--url", r.cfg.ControlURL, "--json"}, operator.aoAuthArgs()...)
	if code := r.runAO(ctx, modelArgs, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var mdoc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &mdoc) == nil {
			if models, ok := mdoc["models"].([]any); ok {
				modelCount = len(models)
			}
		}
	}
	if modelCount < 0 {
		mst, mdoc, mraw, merr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/models", operator, nil, nil)
		if merr != nil {
			return ProbeResult{}, fmt.Errorf("GET /api/v1/models: %w", merr)
		}
		if mst != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("GET /api/v1/models returned HTTP %d: %s", mst, truncateStr(string(mraw), 200))
		}
		if models, ok := mdoc["models"].([]any); ok {
			modelCount = len(models)
		} else {
			modelCount = 0
		}
	}

	// 4. Read-only custody status check; mutate via connect/revoke only when fake-fixtures is active.
	const testProvider = "openai"
	if !r.HasCapability("fake-fixtures") {
		pst, _, praw, perr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/auth/providers", operator, nil, nil)
		if perr != nil {
			return ProbeResult{}, fmt.Errorf("GET /api/v1/auth/providers: %w", perr)
		}
		if pst != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("GET /api/v1/auth/providers returned HTTP %d: %s", pst, truncateStr(string(praw), 200))
		}
		return ProbeResult{
			Detail: fmt.Sprintf("models=%d; /api/v1/auth/providers read-only ok (401 fail-closed ok; mutating connect/revoke skipped without fake-fixtures)", modelCount),
			Artifacts: map[string]any{
				"model_count":             modelCount,
				"mutating_checks_skipped": true,
			},
		}, nil
	}

	// `ao auth connect` -> `ao auth status` -> `ao auth revoke` lifecycle.
	// In environments without OpenBao (like local kind `ao-dev`), acp-gateway
	// returns 502 `openbao credential custody is not configured` fail-closed.
	custodyConfigured := true
	connectOut, connectErr := bytes.Buffer{}, bytes.Buffer{}
	connArgs := append([]string{
		"auth", "connect", testProvider,
		"--credential", "sk-e2e-synthetic-custody",
		"--account", "e2e-custody@example.local",
		"--url", r.cfg.ControlURL,
		"--json",
	}, operator.aoAuthArgs()...)
	if code := r.runAO(ctx, connArgs, strings.NewReader(""), &connectOut, &connectErr); code != 0 {
		st, _, raw, cerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/auth/connect", operator, nil, map[string]any{ //nolint:gosec // G101: synthetic e2e test fixture
			"provider":   testProvider,
			"credential": "sk-e2e-synthetic-custody",
			"account":    "e2e-custody@example.local",
		})
		if cerr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/auth/connect: %w", cerr)
		}
		if st == http.StatusBadGateway && strings.Contains(string(raw), "openbao credential custody is not configured") {
			if r.cfg.Env == "local" {
				return ProbeResult{}, errors.New("expected OpenBao credential custody to be configured in local kind stack")
			}
			custodyConfigured = false
		} else if st < 200 || st >= 300 {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/auth/connect returned HTTP %d: %s", st, truncateStr(string(raw), 200))
		}
	}

	// Verify GET /api/v1/auth/providers succeeds (and shows connected if custody is configured).
	pst, pdoc, praw, perr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/auth/providers", operator, nil, nil)
	if perr != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/auth/providers: %w", perr)
	}
	if pst != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/auth/providers returned HTTP %d: %s", pst, truncateStr(string(praw), 200))
	}
	if custodyConfigured && !providerIsConnected(pdoc, testProvider) {
		return ProbeResult{}, fmt.Errorf("expected provider %q connected in /api/v1/auth/providers (%s)", testProvider, truncateStr(string(praw), 300))
	}

	// Revoke via `ao auth revoke` (or HTTP POST /api/v1/auth/revoke).
	revOut, revErr := bytes.Buffer{}, bytes.Buffer{}
	revArgs := append([]string{"auth", "revoke", testProvider, "--url", r.cfg.ControlURL, "--json"}, operator.aoAuthArgs()...)
	if code := r.runAO(ctx, revArgs, strings.NewReader(""), &revOut, &revErr); code != 0 {
		rst, _, rraw, rerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/auth/revoke", operator, nil, map[string]any{
			"provider": testProvider,
		})
		if rerr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/auth/revoke: %w", rerr)
		}
		if !custodyConfigured && rst == http.StatusBadGateway && strings.Contains(string(rraw), "openbao credential custody is not configured") {
			// expected fail-closed when OpenBao is not configured
		} else if rst < 200 || rst >= 300 {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/auth/revoke returned HTTP %d: %s", rst, truncateStr(string(rraw), 200))
		}
	}

	return ProbeResult{
		Detail: fmt.Sprintf("models=%d; provider %s custody_configured=%v (401/403 fail-closed ok)", modelCount, testProvider, custodyConfigured),
		Artifacts: map[string]any{
			"model_count":        modelCount,
			"provider":           testProvider,
			"custody_configured": custodyConfigured,
		},
	}, nil
}

func providerIsConnected(doc map[string]any, provider string) bool {
	for _, key := range []string{"providers", "connections"} {
		if arr, ok := doc[key].([]any); ok {
			for _, item := range arr {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				if strings.EqualFold(asString(m["provider"]), provider) {
					st := strings.ToLower(asString(m["status"]))
					if st == "" || st == "connected" || st == "active" {
						return true
					}
				}
			}
		}
	}
	return false
}

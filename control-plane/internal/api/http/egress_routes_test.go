package apihttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEgressRoutesMergedHTTPAdaptersAndGracefulDegradation(t *testing.T) {
	auth := newTestAuthenticator(t)

	var gotEgressAuth string
	var gotOverrideReq BudgetOverrideRequest
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEgressAuth = r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/v1/usage":
			writeJSON(w, http.StatusOK, map[string]any{
				"jobs": map[string]any{
					"job-api": map[string]any{
						"billing_mode":  "metered",
						"input_tokens":  1000,
						"output_tokens": 500,
						"cost_usd":      0.125,
						"requests":      2,
					},
					"job-sub": map[string]any{
						"billing_mode":  "subscription",
						"input_tokens":  2000,
						"output_tokens": 1000,
						"cost_usd":      9.99, // MUST be nulled for subscription
						"requests":      3,
					},
				},
				"workstreams": map[string]any{},
				"overrides":   []any{},
				"subscription_quotas": []any{
					map[string]any{
						"provider":                  "anthropic",
						"account":                   "team-a",
						"model":                     "claude-sonnet",
						"tokens_consumed_in_window": 3000,
						"estimated_window_tokens":   10000,
						"calibration_samples":       0,
					},
				},
			})
		case "/v1/budget-override":
			_ = json.NewDecoder(r.Body).Decode(&gotOverrideReq)
			writeJSON(w, http.StatusOK, map[string]any{
				"subject": map[string]any{
					"id":           gotOverrideReq.Job,
					"scope":        "job",
					"billing_mode": "api",
					"override_usd": gotOverrideReq.AddUSD,
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer egressSrv.Close()

	var gotACPAuth string
	acpFail := false
	acpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotACPAuth = r.Header.Get("Authorization")
		if acpFail {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"acp unavailable"}`))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"breaker": map[string]any{"state": "closed", "failures": 0},
			"billing_modes": map[string]any{
				"subscription": map[string]any{
					"billing_mode": "subscription",
					"input_tokens": 500,
					"total_tokens": 500,
					"requests":     1,
					"job_count":    1,
				},
			},
			"subscription_quotas": []any{
				map[string]any{
					"provider":                  "openai",
					"account":                   "plus",
					"model":                     "codex",
					"tokens_consumed_in_window": 500,
					"calibration_samples":       4,
				},
			},
		})
	}))
	defer acpSrv.Close()

	egressClient, err := NewHTTPEgressUsageClient(egressSrv.URL, "egress-tok", nil)
	if err != nil {
		t.Fatalf("NewHTTPEgressUsageClient: %v", err)
	}
	acpClient, err := NewHTTPACPStatusClient(acpSrv.URL, "acp-tok", nil)
	if err != nil {
		t.Fatalf("NewHTTPACPStatusClient: %v", err)
	}

	mux := http.NewServeMux()
	RegisterEgressRoutes(mux, auth, EgressRouteDeps{
		Egress: egressClient,
		ACP:    acpClient,
		CheckProject: func(_ context.Context, slug string) (bool, bool, error) {
			if slug == "missing" {
				return false, false, nil
			}
			return true, slug == "readonly", nil
		},
	})

	// 1. Merged GET /api/egress/usage combines both sources and preserves null cost_usd on subscription.
	reqUsage := httptest.NewRequest(http.MethodGet, "/api/egress/usage", http.NoBody)
	reqUsage.Header.Set("Authorization", "Bearer op-token")
	recUsage := httptest.NewRecorder()
	mux.ServeHTTP(recUsage, reqUsage)
	if recUsage.Code != http.StatusOK {
		t.Fatalf("GET /api/egress/usage status = %d, want 200; body=%s", recUsage.Code, recUsage.Body.String())
	}
	if gotEgressAuth != "Bearer egress-tok" || gotACPAuth != "Bearer acp-tok" {
		t.Fatalf("unexpected upstream bearer headers: egress=%q acp=%q", gotEgressAuth, gotACPAuth)
	}

	var usageResp map[string]any
	if err := json.Unmarshal(recUsage.Body.Bytes(), &usageResp); err != nil {
		t.Fatalf("decode usage: %v", err)
	}
	if usageResp["configured"] != true || usageResp["acp_gateway_configured"] != true {
		t.Fatalf("expected both configured flags true: %#v", usageResp)
	}
	if breaker, ok := usageResp["acp_breaker"].(map[string]any); !ok || breaker["state"] != "closed" {
		t.Fatalf("missing acp_breaker: %#v", usageResp["acp_breaker"])
	}
	jobs := usageResp["jobs"].(map[string]any)
	subJob := jobs["job-sub"].(map[string]any)
	if subJob["cost_usd"] != nil {
		t.Fatalf("subscription job must have null cost_usd, got %#v", subJob["cost_usd"])
	}
	apiJob := jobs["job-api"].(map[string]any)
	if apiJob["billing_mode"] != "api" || apiJob["cost_usd"].(float64) != 0.125 {
		t.Fatalf("api job normalization mismatch: %#v", apiJob)
	}
	quotas := usageResp["subscription_quotas"].([]any)
	if len(quotas) != 2 {
		t.Fatalf("expected 2 merged subscription quotas, got %d: %#v", len(quotas), quotas)
	}
	modes := usageResp["billing_modes"].(map[string]any)
	subMode := modes["subscription"].(map[string]any)
	if subMode["cost_usd"] != nil || int(subMode["total_tokens"].(float64)) != 3500 {
		t.Fatalf("unexpected merged subscription billing_mode: %#v", subMode)
	}

	// 2. Graceful degradation when acp-gateway is unavailable: returns 200 with warnings.
	acpFail = true
	reqDeg := httptest.NewRequest(http.MethodGet, "/api/projects/ao/egress/usage", http.NoBody)
	reqDeg.Header.Set("Authorization", "Bearer op-token")
	recDeg := httptest.NewRecorder()
	mux.ServeHTTP(recDeg, reqDeg)
	if recDeg.Code != http.StatusOK {
		t.Fatalf("degraded usage status = %d, want 200; body=%s", recDeg.Code, recDeg.Body.String())
	}
	if !strings.Contains(recDeg.Body.String(), `"warnings"`) {
		t.Fatalf("expected warnings in degraded response: %s", recDeg.Body.String())
	}

	// 3. Unknown project returns 404; operator budget-override fails closed 403; readonly project rejects approver override with 409.
	reqMissing := httptest.NewRequest(http.MethodGet, "/api/projects/missing/egress/usage", http.NoBody)
	reqMissing.Header.Set("Authorization", "Bearer op-token")
	recMissing := httptest.NewRecorder()
	mux.ServeHTTP(recMissing, reqMissing)
	if recMissing.Code != http.StatusNotFound {
		t.Fatalf("missing project usage status = %d, want 404", recMissing.Code)
	}

	reqOpDenied := httptest.NewRequest(http.MethodPost, "/api/egress/budget-override", strings.NewReader(`{"job":"job-api","add_usd":5,"reason":"op attempt"}`))
	reqOpDenied.Header.Set("Authorization", "Bearer op-token")
	recOpDenied := httptest.NewRecorder()
	mux.ServeHTTP(recOpDenied, reqOpDenied)
	if recOpDenied.Code != http.StatusForbidden {
		t.Fatalf("operator POST /api/egress/budget-override status = %d, want 403 (fail-closed approver default)", recOpDenied.Code)
	}

	reqRO := httptest.NewRequest(http.MethodPost, "/api/projects/readonly/egress/budget-override", strings.NewReader(`{"job":"j1","add_usd":5,"reason":"bump"}`))
	reqRO.Header.Set("Authorization", "Bearer appr-token")
	recRO := httptest.NewRecorder()
	mux.ServeHTTP(recRO, reqRO)
	if recRO.Code != http.StatusConflict {
		t.Fatalf("readonly project override status = %d, want 409", recRO.Code)
	}

	// 4. Budget override validates inputs and passes authenticated approver identity & reason.
	reqBad := httptest.NewRequest(http.MethodPost, "/api/egress/budget-override", strings.NewReader(`{"job":"j1","workstream_id":"ws1","add_usd":5,"reason":"both"}`))
	reqBad.Header.Set("Authorization", "Bearer appr-token")
	recBad := httptest.NewRecorder()
	mux.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("invalid override status = %d, want 400", recBad.Code)
	}

	reqOv := httptest.NewRequest(http.MethodPost, "/api/egress/budget-override", strings.NewReader(`{"job":"job-api","add_usd":10.5,"reason":"approved extra budget"}`))
	reqOv.Header.Set("Authorization", "Bearer appr-token")
	recOv := httptest.NewRecorder()
	mux.ServeHTTP(recOv, reqOv)
	if recOv.Code != http.StatusOK {
		t.Fatalf("POST /api/egress/budget-override status = %d, want 200; body=%s", recOv.Code, recOv.Body.String())
	}
	if gotOverrideReq.Operator != "Carol" || gotOverrideReq.Reason != "approved extra budget" || gotOverrideReq.AddUSD != 10.5 {
		t.Fatalf("unexpected forwarded override request: %+v", gotOverrideReq)
	}
}

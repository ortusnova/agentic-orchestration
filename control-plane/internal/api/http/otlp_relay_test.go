package apihttp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func TestOTLPHTTPExporter_AppendsV1TracesAndPreservesExistingSuffix(t *testing.T) {
	var paths []string
	var mu sync.Mutex
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp1 := NewOTLPHTTPExporter(OTLPHTTPExporterConfig{
		Endpoint:  collector.URL,
		DeployEnv: "staging",
		Redactor:  NewSecretRedactor("super-secret-tok"),
	})
	exp2 := NewOTLPHTTPExporter(OTLPHTTPExporterConfig{
		Endpoint:  collector.URL + "/v1/traces",
		DeployEnv: "staging",
		Redactor:  NewSecretRedactor("super-secret-tok"),
	})
	tc := ResolveTraceContext("", "corr-1", "req-1")
	ctx := ContextWithTenantID(context.Background(), "tenant-a")
	span := SpanRecord{
		Name:      "test.span",
		Trace:     tc,
		StartTime: time.Now().UTC(),
		EndTime:   time.Now().UTC(),
		StatusOK:  true,
	}
	exp1.EmitSpan(ctx, span)
	exp2.EmitSpan(ctx, span)

	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 2 || paths[0] != "/v1/traces" || paths[1] != "/v1/traces" {
		t.Fatalf("OTLP exporter paths = %v, want [/v1/traces /v1/traces]", paths)
	}
}

func TestOTLPRelay_AuthTenantEnrichmentScrubbingAndTraceparent(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotTraceparent string
	var gotBody []byte

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotPath = r.URL.Path
		gotTraceparent = r.Header.Get("traceparent")
		gotBody = raw
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	mux := http.NewServeMux()
	RegisterOTLPRelayRoutes(mux, OTLPRelayConfig{
		UpstreamEndpoint: collector.URL,
		DeployEnv:        "prod-eu",
		ControlTokens:    []string{"ctrl-relay-secret"},
		MultiTenant:      true,
		Redactor:         NewSecretRedactor("ghp_topsecretvalue123456"),
		IntrospectGrant: func(_ context.Context, tok string) (*OTLPRelayGrant, error) {
			switch tok {
			case "worker-tok-a":
				return &OTLPRelayGrant{
					TenantID:     "tenant-a",
					WorkstreamID: "ws-42",
					Job:          "story-7",
					Attempt:      3,
					Flow:         "engineering",
				}, nil
			case "worker-tok-notenant":
				return &OTLPRelayGrant{Job: "story-x", Flow: "engineering"}, nil
			default:
				return nil, nil
			}
		},
	})

	sampleTrace := `{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"forged-tenant"}},{"key":"secret.note","value":{"stringValue":"leak ghp_topsecretvalue123456 here"}}]},"scopeSpans":[]}]}`

	// 1. Missing Authorization fails closed 401.
	req := httptest.NewRequest(http.MethodPost, OTLPRelayTracesPath, strings.NewReader(sampleTrace))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated relay status = %d, want 401", rec.Code)
	}

	// 2. Grant missing tenant_id fails closed 403 in MultiTenant mode.
	req = httptest.NewRequest(http.MethodPost, OTLPRelayTracesPath, strings.NewReader(sampleTrace))
	req.Header.Set("Authorization", "Bearer worker-tok-notenant")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing tenant grant relay status = %d, want 403", rec.Code)
	}

	// 3. Control token without X-Tenant-ID fails closed 403 in MultiTenant mode.
	req = httptest.NewRequest(http.MethodPost, OTLPRelayTracesPath, strings.NewReader(sampleTrace))
	req.Header.Set("Authorization", "Bearer ctrl-relay-secret")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("control token without X-Tenant-ID status = %d, want 403", rec.Code)
	}

	// 4. Verified worker token enriches authoritative tenant.id/workstream.id/job.id/attempt/deploy.env,
	//    overwrites forged tenant.id, scrubs secrets, and preserves W3C traceparent.
	const wantTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req = httptest.NewRequest(http.MethodPost, OTLPRelayTracesPath, strings.NewReader(sampleTrace))
	req.Header.Set("Authorization", "Bearer worker-tok-a")
	req.Header.Set("traceparent", wantTP)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("authenticated trace relay status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	bodyStr := string(gotBody)
	pathCopy := gotPath
	tpCopy := gotTraceparent
	mu.Unlock()

	if pathCopy != "/v1/traces" {
		t.Fatalf("upstream path = %q, want /v1/traces", pathCopy)
	}
	if tpCopy != wantTP {
		t.Fatalf("upstream traceparent = %q, want %q", tpCopy, wantTP)
	}
	if strings.Contains(bodyStr, "ghp_topsecretvalue123456") {
		t.Fatalf("secret leaked through OTLP relay: %s", bodyStr)
	}
	if strings.Contains(bodyStr, "forged-tenant") {
		t.Fatalf("forged tenant.id was not overwritten: %s", bodyStr)
	}
	for _, want := range []string{`"tenant-a"`, `"ws-42"`, `"story-7"`, `"prod-eu"`, `"attempt"`, `"3"`} {
		if !strings.Contains(bodyStr, want) {
			t.Errorf("forwarded OTLP payload missing %s: %s", want, bodyStr)
		}
	}

	// 5. Metrics endpoint forwards to /v1/metrics with control token + X-Tenant-ID.
	sampleMetrics := `{"resourceMetrics":[{"resource":{"attributes":[]},"scopeMetrics":[]}]}`
	req = httptest.NewRequest(http.MethodPost, OTLPRelayMetricsPath, strings.NewReader(sampleMetrics))
	req.Header.Set("Authorization", "Bearer ctrl-relay-secret")
	req.Header.Set("X-Tenant-ID", "tenant-b")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("metrics relay status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	mPath := gotPath
	mBody := string(gotBody)
	mu.Unlock()
	if mPath != "/v1/metrics" || !strings.Contains(mBody, `"tenant-b"`) {
		t.Fatalf("metrics relay upstream mismatch: path=%q body=%s", mPath, mBody)
	}
}

func TestOTLPRelayScrubsNestedSpanEventScopeAndMetricDataPointTenantSpoofing(t *testing.T) {
	var (
		mu         sync.Mutex
		traceBytes []byte
		metricBody []byte
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		if strings.HasSuffix(r.URL.Path, "/v1/traces") {
			traceBytes = append([]byte(nil), raw...)
		} else {
			metricBody = append([]byte(nil), raw...)
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	mux := http.NewServeMux()
	RegisterOTLPRelayRoutes(mux, OTLPRelayConfig{
		UpstreamEndpoint: collector.URL,
		MultiTenant:      true,
		DeployEnv:        "prod-us",
		IntrospectGrant: func(_ context.Context, token string) (*OTLPRelayGrant, error) {
			if token == "worker-tok-a" {
				return &OTLPRelayGrant{
					TenantID:     "tenant-a",
					WorkstreamID: "ws-real",
					Job:          "job-real",
					Attempt:      2,
				}, nil
			}
			return nil, nil
		},
	})

	// Inbound trace carrying spoofed tenant.id / ao.tenant_id / workstream.id / job.id / deploy.env
	// in resource, scope, span, span event, and span link attributes.
	spoofedTrace := `{
		"resourceSpans": [{
			"resource": {"attributes": [{"key":"tenant.id","value":{"stringValue":"tenant-b"}}]},
			"scopeSpans": [{
				"scope": {
					"name": "agent",
					"attributes": [
						{"key":"tenant.id","value":{"stringValue":"tenant-b"}},
						{"key":"ao.tenant_id","value":{"stringValue":"tenant-b"}},
						{"key":"safe.scope","value":{"stringValue":"keep-me"}}
					]
				},
				"spans": [{
					"name": "llm.call",
					"attributes": [
						{"key":"tenant.id","value":{"stringValue":"tenant-b"}},
						{"key":"workstream.id","value":{"stringValue":"ws-spoofed"}},
						{"key":"job.id","value":{"stringValue":"job-spoofed"}},
						{"key":"deploy.env","value":{"stringValue":"spoofed-env"}},
						{"key":"attempt","value":{"intValue":"99"}},
						{"key":"custom.attr","value":{"stringValue":"ok"}}
					],
					"events": [{
						"name": "tool.exec",
						"attributes": [
							{"key":"tenant.id","value":{"stringValue":"tenant-b"}},
							{"key":"TENANT.ID","value":{"stringValue":"tenant-b"}}
						]
					}],
					"links": [{
						"attributes": [
							{"key":"tenant.id","value":{"stringValue":"tenant-b"}}
						]
					}]
				}]
			}]
		}]
	}`
	req := httptest.NewRequest(http.MethodPost, OTLPRelayTracesPath, strings.NewReader(spoofedTrace))
	req.Header.Set("Authorization", "Bearer worker-tok-a")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("trace relay status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	trStr := string(traceBytes)
	mu.Unlock()
	for _, forbidden := range []string{"tenant-b", "ws-spoofed", "job-spoofed", "spoofed-env", `"99"`} {
		if strings.Contains(trStr, forbidden) {
			t.Fatalf("spoofed value %q survived in relayed trace payload: %s", forbidden, trStr)
		}
	}
	if !strings.Contains(trStr, `"safe.scope"`) || !strings.Contains(trStr, `"custom.attr"`) {
		t.Fatalf("non-identity attributes were unexpectedly dropped: %s", trStr)
	}
	// Verify span/event/scope attributes were overwritten to tenant-a.
	if strings.Count(trStr, `"tenant-a"`) < 5 {
		t.Fatalf("expected tenant-a stamped/overwritten across resource, scope, span, event, and link: %s", trStr)
	}

	// Inbound metric carrying spoofed tenant.id in scope, gauge/sum/histogram dataPoints, and exemplars.
	spoofedMetric := `{
		"resourceMetrics": [{
			"resource": {"attributes": [{"key":"tenant.id","value":{"stringValue":"tenant-b"}}]},
			"scopeMetrics": [{
				"scope": {
					"name": "meter",
					"attributes": [{"key":"tenant.id","value":{"stringValue":"tenant-b"}}]
				},
				"metrics": [{
					"name": "tokens.used",
					"sum": {
						"dataPoints": [{
							"asInt": "42",
							"attributes": [
								{"key":"tenant.id","value":{"stringValue":"tenant-b"}},
								{"key":"ao.tenant_id","value":{"stringValue":"tenant-b"}},
								{"key":"model","value":{"stringValue":"gpt-5"}}
							],
							"exemplars": [{
								"filteredAttributes": [
									{"key":"tenant.id","value":{"stringValue":"tenant-b"}}
								]
							}]
						}]
					}
				}]
			}]
		}]
	}`
	req = httptest.NewRequest(http.MethodPost, OTLPRelayMetricsPath, strings.NewReader(spoofedMetric))
	req.Header.Set("Authorization", "Bearer worker-tok-a")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("metric relay status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	mStr := string(metricBody)
	mu.Unlock()
	if strings.Contains(mStr, "tenant-b") {
		t.Fatalf("spoofed tenant-b survived in relayed metric payload: %s", mStr)
	}
	if !strings.Contains(mStr, `"gpt-5"`) {
		t.Fatalf("non-identity metric attribute dropped: %s", mStr)
	}
	if strings.Count(mStr, `"tenant-a"`) < 5 {
		t.Fatalf("expected tenant-a overwritten across resource, scope, dataPoint, and exemplar: %s", mStr)
	}
}

func TestForgeSync_AOBranchPrefixAndLegacyFallback(t *testing.T) {
	prAO := ForgePR{Number: 10, Merged: true, HeadBranch: "ao/auth-hardening--s1"}
	attrsAO := ExtractPRStoryAttributions(prAO, "org/repo", "", nil)
	if len(attrsAO) != 1 || attrsAO[0].PlanKey != "auth-hardening/s1" || attrsAO[0].Attribution != domain.AttributionBranch {
		t.Fatalf("ao/ branch attribution = %+v, want auth-hardening/s1", attrsAO)
	}

	prLegacy := ForgePR{Number: 11, Merged: true, HeadBranch: "sortie/legacy-change--s2"}
	attrsLegacy := ExtractPRStoryAttributions(prLegacy, "org/repo", "", nil)
	if len(attrsLegacy) != 1 || attrsLegacy[0].PlanKey != "legacy-change/s2" || attrsLegacy[0].Attribution != domain.AttributionBranch {
		t.Fatalf("legacy sortie/ branch attribution = %+v, want legacy-change/s2", attrsLegacy)
	}
}

func TestEgressRoutes_ApproverMFAAndTenantForwarding(t *testing.T) {
	var seenTenant, seenOverrideTenant string
	egressBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/usage":
			seenTenant = r.Header.Get("X-Tenant-ID")
			_ = json.NewEncoder(w).Encode(map[string]any{"jobs": map[string]any{}, "workstreams": map[string]any{}})
		case "/v1/budget-override":
			seenOverrideTenant = r.Header.Get("X-Tenant-ID")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer egressBackend.Close()

	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a")

	auth, err := NewAuthenticator(AuthConfig{
		SystemStore:       st,
		MultiTenant:       true,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"192.0.2.0/24"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
			OperatorGroups: []string{"operators"},
		},
		BearerTokens: []BearerTokenConfig{
			{Token: "op-tok", Subject: "op@a", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator}},
			{Token: "appr-nomfa", Subject: "appr@a", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator, domain.RoleApprover}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	cl, err := NewHTTPEgressUsageClient(egressBackend.URL, "ctrl-tok", nil)
	if err != nil {
		t.Fatalf("NewHTTPEgressUsageClient: %v", err)
	}
	mux := http.NewServeMux()
	RegisterEgressRoutes(mux, auth, EgressRouteDeps{
		Egress:                      cl,
		RequireApproverForOverrides: true,
		RequireMFA:                  true,
	})

	// Usage forwards verified tenant-a.
	req := httptest.NewRequest(http.MethodGet, "/api/egress/usage", nil)
	req.Header.Set("Authorization", "Bearer op-tok")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || seenTenant != "tenant-a" {
		t.Fatalf("GET /api/egress/usage = %d tenant=%q, want 200 tenant-a", rec.Code, seenTenant)
	}

	body := `{"job":"j1","add_usd":5,"reason":"approved bump"}`
	// Operator without approver role rejected 403.
	req = httptest.NewRequest(http.MethodPost, "/api/egress/budget-override", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer op-tok")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("operator budget override status = %d, want 403", rec.Code)
	}

	// Approver without MFA rejected 403.
	req = httptest.NewRequest(http.MethodPost, "/api/egress/budget-override", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer appr-nomfa")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("approver without MFA budget override status = %d, want 403", rec.Code)
	}

	// Approver WITH MFA via trusted proxy + Origin succeeds and forwards verified tenant-a.
	req = httptest.NewRequest(http.MethodPost, "http://example.com/api/egress/budget-override", strings.NewReader(body))
	req.RemoteAddr = "192.0.2.10:12345"
	req.Header.Set("Origin", "http://example.com")
	req.Header.Set("X-authentik-uid", "uid-appr")
	req.Header.Set("X-authentik-username", "appr")
	req.Header.Set("X-authentik-email", "appr@a")
	req.Header.Set("X-authentik-groups", "operators|approvers")
	req.Header.Set("X-authentik-tenant-id", "tenant-a")
	req.Header.Set("X-authentik-amr", "pwd,mfa")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || seenOverrideTenant != "tenant-a" {
		t.Fatalf("approver+MFA budget override = %d tenant=%q, want 200 tenant-a; body=%s", rec.Code, seenOverrideTenant, rec.Body.String())
	}
}

func TestInteractiveSession_ModeWorkstreamNoHardcodedModelNoLangfuse(t *testing.T) {
	var otlpBody bytes.Buffer
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		otlpBody.Write(raw)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, domain.DefaultTenantID)
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	fp, err := filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy:        filespolicy.PolicyConfig{SessionProfiles: filespolicy.DefaultSessionProfiles()},
		Catalog:       cat,
		SigningSecret: "test-secret",
	})
	if err != nil {
		t.Fatalf("filespolicy.NewEngine: %v", err)
	}

	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:       st,
		FilesPolicy: fp,
		Catalog:     cat,
		OTLP:        NewHTTPOTLPInteractiveExporter(collector.URL, nil, nil, nil),
		DeployEnv:   "test",
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	p := domain.Principal{
		Subject:    "dev@example.com",
		Username:   "dev",
		TenantID:   domain.DefaultTenantID,
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodBearerToken,
	}
	created, err := mgr.Create(context.Background(), p, CreateSessionRequest{
		Mode:         domain.SessionModeHybrid,
		WorkstreamID: "ws-hybrid-1",
		WorkspaceURI: "scratch://demo",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Session.Mode != domain.SessionModeHybrid || created.Session.WorkstreamID != "ws-hybrid-1" {
		t.Fatalf("created session mode=%q ws=%q, want hybrid / ws-hybrid-1", created.Session.Mode, created.Session.WorkstreamID)
	}
	if strings.Contains(created.Session.Model, "anthropic/claude-sonnet-4-5") {
		t.Fatalf("hardcoded vendor model leaked into session: %q", created.Session.Model)
	}
	if strings.Contains(otlpBody.String(), "langfuse.") {
		t.Fatalf("vendor-specific langfuse.* attributes leaked into OTLP span: %s", otlpBody.String())
	}
}

func TestOTLPRelay_LogsOperatorAuthGzipAndMediaType(t *testing.T) {
	var (
		mu       sync.Mutex
		gotPath  string
		gotBody  []byte
		reqCount int
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotPath = r.URL.Path
		gotBody = append([]byte(nil), raw...)
		reqCount++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a")

	auth, err := NewAuthenticator(AuthConfig{
		SystemStore: st,
		MultiTenant: true,
		BearerTokens: []BearerTokenConfig{
			{Token: "op-jwt-tok", Subject: "alice", Username: "alice", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator}},
			{Token: "norole-tok", Subject: "bob", Username: "bob", TenantID: "tenant-a", Roles: []domain.Role{}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	RegisterOTLPRelayRoutes(mux, OTLPRelayConfig{
		UpstreamEndpoint: collector.URL,
		DeployEnv:        "prod",
		Authenticator:    auth,
		MultiTenant:      true,
		MaxBodyBytes:     4096,
		Redactor:         NewSecretRedactor("sk-secret-api-key-999"),
	})

	spoofedLogs := `{
		"resourceLogs": [{
			"resource": {"attributes": [
				{"key":"tenant.id","value":{"stringValue":"tenant-evil"}},
				{"key":"ao.principal","value":{"stringValue":"spoofed:admin"}},
				{"key":"agent.harness","value":{"stringValue":"claude-code"}},
				{"key":"ao.execution_mode","value":{"stringValue":"direct"}}
			]},
			"scopeLogs": [{
				"scope": {
					"name": "claude-code",
					"attributes": [
						{"key":"tenant.id","value":{"stringValue":"tenant-evil"}},
						{"key":"ao.principal","value":{"stringValue":"spoofed:admin"}}
					]
				},
				"logRecords": [{
					"body": {"stringValue":"tool output leaked sk-secret-api-key-999"},
					"attributes": [
						{"key":"tenant.id","value":{"stringValue":"tenant-evil"}},
						{"key":"ao.principal","value":{"stringValue":"spoofed:admin"}},
						{"key":"gen_ai.request.model","value":{"stringValue":"claude-opus-4"}}
					]
				}]
			}]
		}]
	}`

	// 1. Unsupported media type (protobuf) fails closed 415.
	req := httptest.NewRequest(http.MethodPost, OTLPRelayLogsPath, strings.NewReader("raw-proto"))
	req.Header.Set("Authorization", "Bearer op-jwt-tok")
	req.Header.Set("Content-Type", "application/x-protobuf")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("protobuf content-type status = %d, want 415", rec.Code)
	}

	// 2. Principal without operator role fails closed 403.
	req = httptest.NewRequest(http.MethodPost, OTLPRelayLogsPath, strings.NewReader(spoofedLogs))
	req.Header.Set("Authorization", "Bearer norole-tok")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("no-role operator status = %d, want 403", rec.Code)
	}

	// 3. Valid operator with gzip-compressed OTLP/JSON logs succeeds, scrubs secrets,
	//    and overwrites spoofed tenant.id and ao.principal across resource, scope, and logRecord.
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	if _, err := gzw.Write([]byte(spoofedLogs)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	req = httptest.NewRequest(http.MethodPost, OTLPRelayLogsPath, &gzBuf)
	req.Header.Set("Authorization", "Bearer op-jwt-tok")
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Content-Encoding", "gzip")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("gzip operator logs relay status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	pathCopy := gotPath
	bodyStr := string(gotBody)
	countCopy := reqCount
	mu.Unlock()

	if countCopy != 1 || pathCopy != "/v1/logs" {
		t.Fatalf("upstream calls=%d path=%q, want 1 /v1/logs", countCopy, pathCopy)
	}
	for _, forbidden := range []string{"tenant-evil", "spoofed:admin", "sk-secret-api-key-999"} {
		if strings.Contains(bodyStr, forbidden) {
			t.Fatalf("forbidden value %q survived in relayed logs payload: %s", forbidden, bodyStr)
		}
	}
	for _, want := range []string{`"tenant-a"`, `"claude-code"`, `"direct"`, `"claude-opus-4"`, `"ao.principal"`, `"user:alice"`} {
		if !strings.Contains(bodyStr, want) {
			t.Errorf("relayed logs payload missing %s: %s", want, bodyStr)
		}
	}

	// 4. Gzip bomb exceeding MaxBodyBytes (4096) fails closed 413.
	var bombBuf bytes.Buffer
	bw := gzip.NewWriter(&bombBuf)
	_, _ = bw.Write(bytes.Repeat([]byte("A"), 16384))
	_ = bw.Close()
	req = httptest.NewRequest(http.MethodPost, OTLPRelayLogsPath, &bombBuf)
	req.Header.Set("Authorization", "Bearer op-jwt-tok")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("gzip bomb status = %d, want 413; body=%s", rec.Code, rec.Body.String())
	}
}

func TestOTLPRelay_CookieCSRFFailsClosedAndSameOriginOrBearerSucceeds(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	hash, err := HashScryptPassword("pw")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}
	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret: "otlp-csrf-test-secret",
		Local: LocalAuthConfig{
			Enabled:      true,
			PasswordHash: hash,
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "op-bearer-tok",
				TenantID: "tenant-a",
				Subject:  "alice",
				Username: "alice",
				Roles:    []domain.Role{domain.RoleOperator},
			},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	sessToken, err := auth.signer.issueSession(domain.Principal{
		TenantID:   "tenant-a",
		Issuer:     LocalIssuer,
		Subject:    "alice",
		Username:   "alice",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodLocalScrypt,
	})
	if err != nil {
		t.Fatalf("issueSession: %v", err)
	}
	sessCookie := &http.Cookie{Name: DefaultSessionCookieName, Value: sessToken}

	mux := http.NewServeMux()
	RegisterOTLPRelayRoutes(mux, OTLPRelayConfig{
		Authenticator: auth,
		MultiTenant:   true,
	})

	endpoints := []struct {
		path string
		body string
	}{
		{OTLPRelayTracesPath, `{"resourceSpans":[]}`},
		{OTLPRelayMetricsPath, `{"resourceMetrics":[]}`},
		{OTLPRelayLogsPath, `{"resourceLogs":[]}`},
	}

	for _, ep := range endpoints {
		t.Run("cross_origin_cookie_rejected_"+ep.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://ao.example.com"+ep.path, strings.NewReader(ep.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Origin", "https://evil.example.net")
			req.AddCookie(sessCookie)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("cross-origin cookie POST %s = %d, want 403; body=%s", ep.path, rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "csrf_forbidden") {
				t.Fatalf("expected csrf_forbidden error code, got body=%s", rec.Body.String())
			}
		})

		t.Run("missing_origin_cookie_rejected_"+ep.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://ao.example.com"+ep.path, strings.NewReader(ep.body))
			req.Header.Set("Content-Type", "application/json")
			req.AddCookie(sessCookie)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("missing-origin cookie POST %s = %d, want 403; body=%s", ep.path, rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "csrf_forbidden") {
				t.Fatalf("expected csrf_forbidden error code, got body=%s", rec.Body.String())
			}
		})

		t.Run("same_origin_cookie_allowed_"+ep.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://ao.example.com"+ep.path, strings.NewReader(ep.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Origin", "http://ao.example.com")
			req.AddCookie(sessCookie)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("same-origin cookie POST %s = %d, want 202; body=%s", ep.path, rec.Code, rec.Body.String())
			}
		})

		t.Run("bearer_token_allowed_without_origin_"+ep.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://ao.example.com"+ep.path, strings.NewReader(ep.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer op-bearer-tok")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("bearer POST %s = %d, want 202; body=%s", ep.path, rec.Code, rec.Body.String())
			}
		})
	}
}

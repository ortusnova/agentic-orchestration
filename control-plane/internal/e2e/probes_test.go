package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestProbeAuthDexPKCESPAAndRBAC_OfflineServer(t *testing.T) {
	var (
		mu      sync.Mutex
		stories = map[string]map[string]any{}
		audits  = map[string][]map[string]any{}
	)

	var controlSrv, dexSrv *httptest.Server

	dexSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/dex/auth":
			redirectURI := r.URL.Query().Get("redirect_uri")
			state := r.URL.Query().Get("state")
			w.Header().Set("Content-Type", "text/html")
			_, _ = fmt.Fprintf(w, `<html><body><form method="post" action="/dex/auth/local"><input type="hidden" name="redirect_uri" value="%s"><input type="hidden" name="state" value="%s"><input name="login"><input name="password"></form></body></html>`, redirectURI, state)
		case r.URL.Path == "/dex/auth/local" && r.Method == http.MethodPost:
			_ = r.ParseForm()
			email := r.FormValue("login")
			redirectURI := r.FormValue("redirect_uri")
			state := r.FormValue("state")
			http.Redirect(w, r, fmt.Sprintf("%s?code=code-%s&state=%s", redirectURI, email, state), http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer dexSrv.Close()

	controlSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/auth/mode":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"oidc_enabled": true,
				"oidc":         map[string]any{"issuer": dexSrv.URL + "/dex", "client_id": "ao-workbench", "device_client_id": "ao-cli"},
			})
		case r.URL.Path == "/":
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, `<!doctype html><html><head><script src="/_app/app.js"></script></head><body>AO</body></html>`)
		case r.URL.Path == "/_app/app.js":
			w.Header().Set("Content-Type", "application/javascript")
			_, _ = io.WriteString(w, `console.log("ao");`)
		case r.URL.Path == "/api/auth/login":
			http.Redirect(w, r, dexSrv.URL+"/dex/auth?state=st1&redirect_uri="+controlSrv.URL+"/api/auth/callback", http.StatusFound)
		case r.URL.Path == "/api/auth/callback":
			code := r.URL.Query().Get("code")
			role := "operator"
			if strings.Contains(code, "approver") {
				role = "approver"
			}
			http.SetCookie(w, &http.Cookie{
				Name:     "workbench_session",
				Value:    "sess-" + role,
				Path:     "/",
				HttpOnly: true,
			})
			http.Redirect(w, r, "/", http.StatusFound)
		case r.URL.Path == "/api/me":
			c, err := r.Cookie("workbench_session")
			if err != nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			isApprover := c.Value == "sess-approver"
			_ = json.NewEncoder(w).Encode(map[string]any{
				"signed_in":   true,
				"can_operate": true,
				"can_approve": isApprover,
			})
		case r.URL.Path == "/api/ao/goals" && r.Method == http.MethodPost:
			origin := r.Header.Get("Origin")
			if origin != controlSrv.URL {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusCreated)
		case r.URL.Path == "/api/v1/stories" && r.Method == http.MethodPost:
			if r.Header.Get("Origin") != controlSrv.URL {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			mu.Lock()
			stories["story-1"] = map[string]any{"id": "story-1", "status": "draft"}
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "story-1", "status": "draft"}})
		case r.URL.Path == "/api/v1/stories/story-1/approve" && r.Method == http.MethodPost:
			c, _ := r.Cookie("workbench_session")
			if c == nil || c.Value != "sess-approver" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			mu.Lock()
			stories["story-1"]["status"] = "approved"
			audits["story-1"] = append(audits["story-1"], map[string]any{"id": 7, "decision": "approve"})
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"story_id": "story-1", "status": "approved", "audit_id": 7})
		case r.URL.Path == "/api/v1/stories/story-1/cancel" && r.Method == http.MethodPost:
			_ = json.NewEncoder(w).Encode(map[string]any{"story_id": "story-1", "status": "cancelled"})
		case r.URL.Path == "/api/v1/stories/story-1" && r.Method == http.MethodGet:
			mu.Lock()
			st := stories["story-1"]
			au := audits["story-1"]
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"story": st, "audit": au})
		default:
			http.NotFound(w, r)
		}
	}))
	defer controlSrv.Close()

	runner, err := NewRunner(Config{
		ControlURL: controlSrv.URL,
		OIDCIssuer: dexSrv.URL + "/dex",
		AuthMode:   "oidc",
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	res, err := probeAuthDexPKCESPAAndRBAC(context.Background(), runner, FlowSpec{ID: "flow.auth.dex_pkce_spa_and_rbac"})
	if err != nil {
		t.Fatalf("probeAuthDexPKCESPAAndRBAC: %v", err)
	}
	if !strings.Contains(res.Detail, "audit=7") {
		t.Fatalf("unexpected detail: %q", res.Detail)
	}
}

func TestProbeInteractiveRejectsEchoStubAndVerifiesUsageDelta(t *testing.T) {
	var (
		mu          sync.Mutex
		usageReqs   int64 = 1
		fakeLLMReqs       = []map[string]any{{"path": "/v1/chat/completions"}}
		replyText         = "Created /workspace/e2e_turn.txt successfully."
	)

	fakeLLMSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": fakeLLMReqs})
	}))
	defer fakeLLMSrv.Close()

	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/acp":
			if r.Header.Get("Origin") == "https://untrusted.example" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		case r.URL.Path == "/api/egress/usage":
			mu.Lock()
			reqs := usageReqs
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"totals": map[string]any{"requests": reqs, "total_tokens": reqs * 50}})
		case r.URL.Path == "/api/v1/sessions" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-e2e-1"}})
		case strings.HasPrefix(r.URL.Path, "/api/v1/sessions/sess-e2e-1/checkpoint"):
			_ = json.NewEncoder(w).Encode(map[string]any{"checkpoint_ref": "chk-1"})
		case strings.HasPrefix(r.URL.Path, "/api/v1/sessions/sess-e2e-1/stop"):
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "stopped"})
		case r.URL.Path == "/api/v1/sessions/sess-e2e-1" && r.Method == http.MethodDelete:
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer controlSrv.Close()

	// Test using RunAO hook simulating `ao acp-proxy` and `ao usage`.
	makeRunner := func(reply string, bumpMetering bool) *Runner {
		r, err := NewRunner(Config{
			ControlURL: controlSrv.URL,
			FakeLLMURL: fakeLLMSrv.URL,
			AuthMode:   "bearer",
			RunAO: func(_ context.Context, args []string, _ io.Reader, stdout, _ io.Writer, _ map[string]string) int {
				switch args[0] {
				case "usage":
					mu.Lock()
					reqs := usageReqs
					mu.Unlock()
					_ = json.NewEncoder(stdout).Encode(map[string]any{"totals": map[string]any{"requests": reqs, "total_tokens": reqs * 50}})
					return 0
				case "session":
					_ = json.NewEncoder(stdout).Encode(map[string]any{"session": map[string]any{"id": "sess-e2e-1"}})
					return 0
				case "acp-proxy":
					if bumpMetering {
						mu.Lock()
						usageReqs++
						fakeLLMReqs = append(fakeLLMReqs, map[string]any{"path": "/v1/chat/completions"})
						mu.Unlock()
					}
					_, _ = fmt.Fprintln(stdout, `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}`)
					_, _ = fmt.Fprintln(stdout, `{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-e2e-1"}}`)
					_, _ = fmt.Fprintf(stdout, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-e2e-1","update":{"content":{"text":%q}}}}`+"\n", reply)
					_, _ = fmt.Fprintln(stdout, `{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}`)
					return 0
				default:
					return 0
				}
			},
		})
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		r.operatorToken = "tok-op"
		r.capSet = map[string]struct{}{"k8s-sandbox": {}, "fake-fixtures": {}}
		return r
	}

	// 1. Live reply + metering delta passes.
	res, err := probeInteractiveACPSessionAndProxy(context.Background(), makeRunner(replyText, true), FlowSpec{})
	if err != nil {
		t.Fatalf("expected live interactive probe to pass, got %v", err)
	}
	if !strings.Contains(res.Detail, "usage_delta_reqs=1") {
		t.Fatalf("unexpected detail: %q", res.Detail)
	}

	// 2. Echo-stub reply MUST fail closed!
	if _, err := probeInteractiveACPSessionAndProxy(context.Background(), makeRunner("[k8s-sandbox:standard] echo reply", true), FlowSpec{}); err == nil || !strings.Contains(err.Error(), "echo-stub") {
		t.Fatalf("expected echo-stub rejection, got %v", err)
	}

	// 3. Zero fake-llm / usage delta MUST fail closed!
	if _, err := probeInteractiveACPSessionAndProxy(context.Background(), makeRunner(replyText, false), FlowSpec{}); err == nil || !strings.Contains(err.Error(), "zero requests") {
		t.Fatalf("expected zero fake-llm receipt failure, got %v", err)
	}
}

func TestProbeEventIntakeAndOrgContextOffline(t *testing.T) {
	var (
		mu        sync.Mutex
		seenFP    = map[string]bool{}
		llmReqs   = []map[string]any{}
		ctrlToken = "ctrl-secret"
	)

	fakeLLMSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": llmReqs})
	}))
	defer fakeLLMSrv.Close()

	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/events/intake" {
			if r.Header.Get("Authorization") != "Bearer "+ctrlToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			fp := asString(body["fingerprint"])
			mu.Lock()
			dup := seenFP[fp]
			seenFP[fp] = true
			mu.Unlock()
			if dup {
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "suppressed", "deduplicated": true})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "emitted", "event_id": "ev-1", "hatchet_event_id": "hev-1"})
			return
		}
		http.NotFound(w, r)
	}))
	defer controlSrv.Close()

	orgCtxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ctrlToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		params, _ := req["params"].(map[string]any)
		if asString(params["name"]) == "search_org_context" {
			mu.Lock()
			llmReqs = append(llmReqs, map[string]any{"path": "/v1/embeddings"})
			mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req["id"],
			"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": "demo/sample-app"}}, "isError": false},
		})
	}))
	defer orgCtxSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:    controlSrv.URL,
		FakeLLMURL:    fakeLLMSrv.URL,
		OrgContextURL: orgCtxSrv.URL,
		AuthMode:      "bearer",
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.controlToken = ctrlToken
	r.capSet = map[string]struct{}{"fake-fixtures": {}, "org-context": {}}

	if _, err := probeStewardEventIntakeAndOpsTriage(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardEventIntakeAndOpsTriage: %v", err)
	}
	if _, err := probeContextOrgContextEmbeddings(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeContextOrgContextEmbeddings: %v", err)
	}
}

func TestSessionProfileConfigPropagatesToSessionProbes(t *testing.T) {
	var gotProfile string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/sessions" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotProfile = asString(body["profile"])
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-custom-1"}})
		case r.URL.Path == "/api/v1/sessions/sess-custom-1/grant":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"granted": true})
		case r.URL.Path == "/api/v1/sessions/sess-custom-1/checkpoint":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"checkpoint_ref": "chk-1"})
		case r.URL.Path == "/api/v1/sessions/sess-custom-1" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/api/v1/remote-tasks" && r.Method == http.MethodGet:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"tasks": []any{}})
		case r.URL.Path == "/api/v1/remote-tasks" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"task_id": "rtask-1"})
		case r.URL.Path == "/api/v1/remote-tasks/rtask-1/cancel":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "cancelled"})
		case r.URL.Path == "/api/v1/remote-tasks/rtask-1":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{"id": "rtask-1", "status": "cancelled"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	r, err := NewRunner(Config{
		ControlURL:     srv.URL,
		AuthMode:       "bearer",
		SessionProfile: "interactive-ro",
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.controlToken = "op-tok"
	r.capSet = map[string]struct{}{"k8s-sandbox": {}}

	if _, err := probeRuntimeRemoteTaskCancelAndSessionGrant(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeRuntimeRemoteTaskCancelAndSessionGrant: %v", err)
	}
	if gotProfile != "interactive-ro" {
		t.Fatalf("POST /api/v1/sessions profile = %q, want %q", gotProfile, "interactive-ro")
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestDoRawRetriesTransientTransportErrorsOnIdempotentReadsOnly(t *testing.T) {
	// 1. GET retries transient transport EOF and succeeds on attempt 2.
	getCalls := 0
	rGet := &Runner{
		client: &http.Client{
			Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				getCalls++
				if getCalls == 1 {
					return nil, io.ErrUnexpectedEOF
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
				}, nil
			}),
		},
	}
	code, _, body, err := rGet.doRaw(context.Background(), http.MethodGet, "http://127.0.0.1/healthz", nil, nil)
	if err != nil {
		t.Fatalf("GET expected retry recovery, got err: %v", err)
	}
	if code != http.StatusOK || string(body) != `{"ok":true}` || getCalls != 2 {
		t.Fatalf("GET got code=%d body=%q calls=%d, want 200/{ok:true}/2", code, string(body), getCalls)
	}

	// 2. POST is non-idempotent and must NEVER retry even on transient EOF.
	postCalls := 0
	rPost := &Runner{
		client: &http.Client{
			Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				postCalls++
				return nil, io.ErrUnexpectedEOF
			}),
		},
	}
	if _, _, _, err := rPost.doRaw(context.Background(), http.MethodPost, "http://127.0.0.1/api/v1/goals", nil, []byte(`{}`)); err == nil {
		t.Fatal("POST expected transport error without retry")
	}
	if postCalls != 1 {
		t.Fatalf("POST attempts = %d, want 1", postCalls)
	}

	// 3. HTTP status codes (e.g. 502) are NEVER masked/retried by doRaw.
	statusCalls := 0
	rStatus := &Runner{
		client: &http.Client{
			Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				statusCalls++
				return &http.Response{
					StatusCode: http.StatusBadGateway,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader(`{"error":"upstream_unavailable"}`)),
				}, nil
			}),
		},
	}
	code, _, _, err = rStatus.doRaw(context.Background(), http.MethodGet, "http://127.0.0.1/api/v1/models", nil, nil)
	if err != nil {
		t.Fatalf("unexpected err for HTTP 502: %v", err)
	}
	if code != http.StatusBadGateway || statusCalls != 1 {
		t.Fatalf("HTTP 502 got code=%d calls=%d, want 502/1", code, statusCalls)
	}
}

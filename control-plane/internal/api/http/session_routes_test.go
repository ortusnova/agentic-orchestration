package apihttp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func newTestSessionAuthenticator(t *testing.T) *Authenticator {
	t.Helper()
	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"192.0.2.0/24", "127.0.0.1/32"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
			PlannerGroups:  []string{"eng"},
			OperatorGroups: []string{"eng", "operators"},
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "op-bearer-alice",
				Subject:  "alice-uid",
				Username: "alice",
				TenantID: testTenantID,
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner},
			},
			{
				Token:    "op-bearer-admin",
				Subject:  "admin-uid",
				Username: "carol",
				TenantID: testTenantID,
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	return auth
}

func setProxyHeaders(req *http.Request, user, groups, origin string) {
	req.Header.Set("X-authentik-username", user)
	req.Header.Set("X-authentik-uid", user+"-uid")
	req.Header.Set("X-authentik-groups", groups)
	req.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
}

func TestInteractiveSessionHTTPRoutesEndToEnd(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 11, 0, 0, 0, time.UTC))
	mgr, _, eng := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)

	mux := http.NewServeMux()
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager:     mgr,
		FilesPolicy: eng,
		CallbackTokens: StaticCallbackTokenVerifier{
			TenantID: testTenantID,
			SessionTokens: map[string]string{
				"isess-http-1": "cb-secret-session-1",
			},
		},
		HeartbeatInterval: 20 * time.Millisecond,
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Unauthenticated POST /api/v1/sessions fails closed 401.
	resp, err := srv.Client().Post(srv.URL+"/api/v1/sessions", "application/json", strings.NewReader(`{"profile":"standard","workspace_uri":"scratch://anon"}`))
	if err != nil {
		t.Fatalf("unauth POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated POST, got %d", resp.StatusCode)
	}

	// 2. Cross-origin proxy mutation rejected with 403 csrf_forbidden.
	badOriginReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions", strings.NewReader(`{"profile":"eng-files","workspace_uri":"files://shared-docs/specs"}`))
	badOriginReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(badOriginReq, "alice", "eng", "https://evil.example")
	resp, err = srv.Client().Do(badOriginReq)
	if err != nil {
		t.Fatalf("bad origin POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin proxy POST, got %d", resp.StatusCode)
	}

	// 3. Valid same-origin POST /api/v1/sessions creates session + fg1.* grant.
	createReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions", strings.NewReader(`{
		"session_id": "isess-http-1",
		"profile": "eng-files",
		"bindings": [{"uri": "files://shared-docs/specs", "mode": "rw"}]
	}`))
	createReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(createReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(createReq)
	if err != nil {
		t.Fatalf("create POST: %v", err)
	}
	var created CreateSessionResponse
	_ = json.NewDecoder(resp.Body).Decode(&created)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || created.Session.ID != "isess-http-1" || !strings.HasPrefix(created.CapabilityToken, "fg1.") {
		t.Fatalf("unexpected create response: status=%d body=%+v", resp.StatusCode, created)
	}

	// 4. GET /api/v1/sessions & GET /api/v1/sessions/{id}.
	listReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/sessions", nil)
	setProxyHeaders(listReq, "alice", "eng", "")
	resp, err = srv.Client().Do(listReq)
	if err != nil {
		t.Fatalf("list GET: %v", err)
	}
	var listBody struct {
		Sessions []SessionDTO `json:"sessions"`
		Total    int          `json:"total"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listBody)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || listBody.Total != 1 {
		t.Fatalf("unexpected list response: status=%d body=%+v", resp.StatusCode, listBody)
	}

	getReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/sessions/isess-http-1", nil)
	setProxyHeaders(getReq, "alice", "eng", "")
	resp, err = srv.Client().Do(getReq)
	if err != nil {
		t.Fatalf("get GET: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 GET session, got %d", resp.StatusCode)
	}

	// 5. Mounted filespolicy routes resolve principal groups authoritatively.
	valReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/validate-bindings", strings.NewReader(`{
		"profile": "eng-files",
		"bindings": [{"uri": "files://shared-docs/specs", "mode": "rw"}]
	}`))
	valReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(valReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(valReq)
	if err != nil {
		t.Fatalf("validate-bindings POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 validate-bindings for eng user, got %d", resp.StatusCode)
	}

	// Operator without eng group is denied by filespolicy even if authenticated.
	deniedValReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/validate-bindings", strings.NewReader(`{
		"profile": "eng-files",
		"bindings": [{"uri": "files://shared-docs/specs", "mode": "ro"}]
	}`))
	deniedValReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(deniedValReq, "dave", "operators", srv.URL)
	resp, err = srv.Client().Do(deniedValReq)
	if err != nil {
		t.Fatalf("denied validate-bindings POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 validate-bindings for non-eng user, got %d", resp.StatusCode)
	}

	mintReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/capability-grants", strings.NewReader(`{
		"profile": "eng-files",
		"session_id": "isess-http-1",
		"bindings": [{"uri": "files://shared-docs/specs", "mode": "ro"}]
	}`))
	mintReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(mintReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(mintReq)
	if err != nil {
		t.Fatalf("capability-grants POST: %v", err)
	}
	var minted map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&minted)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || !strings.HasPrefix(asString(minted["grant_token"]), "fg1.") {
		t.Fatalf("unexpected capability-grants response: status=%d body=%+v", resp.StatusCode, minted)
	}

	// 6. acp-broker sessionclient /broker and /escalate callbacks with session bearer token.
	forgedBrokerReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/broker", strings.NewReader(`{"http_url":"http://127.0.0.1:8080/sessions/isess-http-1"}`))
	forgedBrokerReq.Header.Set("Authorization", "Bearer wrong-token")
	forgedBrokerReq.Header.Set("Content-Type", "application/json")
	resp, err = srv.Client().Do(forgedBrokerReq)
	if err != nil {
		t.Fatalf("forged broker POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for forged broker callback token, got %d", resp.StatusCode)
	}

	brokerReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/broker", strings.NewReader(`{
		"session_id": "isess-http-1",
		"http_url": "http://127.0.0.1:9090/sessions/isess-http-1",
		"viewer_token": "tok-live-1",
		"worker_id": "worker-x"
	}`))
	brokerReq.Header.Set("Authorization", "Bearer cb-secret-session-1")
	brokerReq.Header.Set("Content-Type", "application/json")
	resp, err = srv.Client().Do(brokerReq)
	if err != nil {
		t.Fatalf("broker POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 broker callback, got %d", resp.StatusCode)
	}

	escReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/escalate", strings.NewReader(`{
		"session_id": "isess-http-1",
		"kind": "permission",
		"message": "need approval",
		"source": "acp-broker"
	}`))
	escReq.Header.Set("Authorization", "Bearer cb-secret-session-1")
	escReq.Header.Set("Content-Type", "application/json")
	resp, err = srv.Client().Do(escReq)
	if err != nil {
		t.Fatalf("escalate POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 escalate callback, got %d", resp.StatusCode)
	}

	// 7. Checkpoint, Grant (approver), Commands, Stop, Delete.
	ckptReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/checkpoint", bytes.NewReader([]byte(`{"hibernate":false}`)))
	ckptReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(ckptReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(ckptReq)
	if err != nil {
		t.Fatalf("checkpoint POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 checkpoint, got %d", resp.StatusCode)
	}

	grantReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/grant", strings.NewReader(`{"grant_kind":"scope","target":"deploy:staging","ttl_seconds":300}`))
	grantReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(grantReq, "carol", "eng,approvers", srv.URL)
	resp, err = srv.Client().Do(grantReq)
	if err != nil {
		t.Fatalf("grant POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 grant for approver, got %d", resp.StatusCode)
	}

	cmdReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/commands", strings.NewReader(`{"op":"state"}`))
	cmdReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(cmdReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(cmdReq)
	if err != nil {
		t.Fatalf("commands POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 commands state, got %d", resp.StatusCode)
	}

	stopReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/sessions/isess-http-1/stop", strings.NewReader(`{"reason":"finished"}`))
	stopReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(stopReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(stopReq)
	if err != nil {
		t.Fatalf("stop POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 stop, got %d", resp.StatusCode)
	}

	delReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/api/v1/sessions/isess-http-1", nil)
	setProxyHeaders(delReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(delReq)
	if err != nil {
		t.Fatalf("delete DELETE: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 delete, got %d", resp.StatusCode)
	}
}

func TestInteractiveSessionSSEReplayLiveAndHeartbeat(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 11, 0, 0, 0, time.UTC))
	mgr, _, eng := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)

	alice := testOperatorAlice()
	created, err := mgr.Create(context.Background(), alice, CreateSessionRequest{
		SessionID:    "isess-sse-1",
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mux := http.NewServeMux()
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager:           mgr,
		FilesPolicy:       eng,
		HeartbeatInterval: 15 * time.Millisecond,
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/v1/sessions/"+created.Session.ID+"/events", nil)
	setProxyHeaders(req, "alice", "eng", "")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("SSE GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected SSE headers: status=%d ct=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	go func() {
		time.Sleep(40 * time.Millisecond)
		_, _ = mgr.RecordCommand(context.Background(), alice, created.Session.ID, BrokerCommandRequest{Op: "steer", Text: "live update"})
		time.Sleep(25 * time.Millisecond)
		_, _ = mgr.Stop(context.Background(), alice, created.Session.ID, "done")
	}()

	var lines []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	joined := strings.Join(lines, "\n")
	for _, want := range []string{": connected", "event: state", ": heartbeat", "event: steer", "event: ended"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected SSE stream to contain %q, got:\n%s", want, joined)
		}
	}
}

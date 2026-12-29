package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type testSessionClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestSessionClock(t time.Time) *testSessionClock {
	return &testSessionClock{now: t}
}

func (c *testSessionClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testSessionClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestFilesPolicyEngine(t *testing.T, clk func() time.Time) *filespolicy.Engine {
	t.Helper()
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	profiles := filespolicy.DefaultSessionProfiles()
	// Add a files-enabled profile with group-scoped external scopes and space rules.
	allowFiles := true
	profiles["eng-files"] = filespolicy.SessionProfile{
		Name:                  "eng-files",
		WorkClass:             workclass.PresetAutonomousFeature,
		AllowedModes:          []string{filespolicy.ModeReadOnly, filespolicy.ModeReadWrite},
		AllowFilesBindings:    &allowFiles,
		AllowedSchemes:        []string{filespolicy.FilesScheme, filespolicy.GitScheme, filespolicy.ScratchScheme},
		AllowedSpaces:         []string{"shared-docs", "$self"},
		RequiredGroups:        []string{"eng"},
		AllowNested:           true,
		DefaultNested:         false,
		AllowedExternalScopes: []string{"github:pr:create", "deploy:staging"},
		GroupExternalScopes: map[string][]string{
			"eng":      {"github:pr:create"},
			"platform": {"github:pr:create", "deploy:staging"},
		},
		IdleTimeoutSeconds: 600,
		TokenTTLSeconds:    900,
	}
	eng, err := filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy: filespolicy.PolicyConfig{
			SessionProfiles: profiles,
			Spaces: map[string]filespolicy.SpaceACLRule{
				"shared-docs": {
					Space:         "shared-docs",
					AllowedGroups: []string{"eng"},
					GroupAccess:   filespolicy.ModeReadWrite,
				},
				"alice": {
					Space:          "alice",
					OwnerPrincipal: "user:alice",
				},
			},
			MaxTokenTTLSeconds: 3600,
		},
		Catalog:       cat,
		SigningSecret: "test-files-policy-hmac-secret-0123456789",
		Clock:         clk,
	})
	if err != nil {
		t.Fatalf("filespolicy.NewEngine: %v", err)
	}
	return eng
}

func testOperatorAlice() domain.Principal {
	return authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     ProxyIssuer,
		Subject:    "alice-uid",
		Username:   "alice",
		Name:       "Alice Operator",
		Email:      "alice@example.test",
		TenantID:   testTenantID,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
		Groups:     []string{"eng"},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
}

func testApproverAdmin() domain.Principal {
	return authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     ProxyIssuer,
		Subject:    "admin-uid",
		Username:   "carol",
		Name:       "Carol Approver",
		Email:      "carol@example.test",
		TenantID:   testTenantID,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		Groups:     []string{"eng", "platform"},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
}

func testOperatorBob() domain.Principal {
	return authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     ProxyIssuer,
		Subject:    "bob-uid",
		Username:   "bob",
		Name:       "Bob Operator",
		TenantID:   testTenantID,
		Roles:      []domain.Role{domain.RoleOperator},
		Groups:     []string{"eng"},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
}

func openTestInteractiveManager(t *testing.T, clk *testSessionClock, hatchet HatchetLeaseClient) (*InteractiveSessionManager, *store.Store, *filespolicy.Engine) {
	t.Helper()
	st, err := store.Open(context.Background(), store.Config{Now: clk.Now})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)
	eng := newTestFilesPolicyEngine(t, clk.Now)
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:       st,
		FilesPolicy: eng,
		Catalog:     cat,
		Hatchet:     hatchet,
		DeployEnv:   "dev",
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr, st, eng
}

func TestInteractiveSessionLifecycleAndACLs(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC))
	hatchet := NewLocalHatchetLeaseClient()
	mgr, st, eng := openTestInteractiveManager(t, clk, hatchet)

	ctx := context.Background()
	alice := testOperatorAlice()
	bob := testOperatorBob()
	admin := testApproverAdmin()

	// Create session with files:// binding + HMAC capability grant.
	created, err := mgr.Create(ctx, alice, CreateSessionRequest{
		Profile: "eng-files",
		Bindings: []filespolicy.BindingRequest{
			{URI: "files://shared-docs/specs", Mode: "rw", MountPath: "/workspace"},
		},
		Packs:         []string{"go-1.26"},
		WarmBaselines: []string{"ci-master=hash1"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	sid := created.Session.ID
	if !strings.HasPrefix(created.CapabilityToken, "fg1.") {
		t.Fatalf("expected fg1.* HMAC capability token, got %q", created.CapabilityToken)
	}
	claims, err := eng.VerifyCapabilityGrant(created.CapabilityToken)
	if err != nil {
		t.Fatalf("VerifyCapabilityGrant: %v", err)
	}
	if claims.Principal != "user:alice" || claims.SessionID != sid {
		t.Fatalf("unexpected verified capability claims: %+v", claims)
	}

	// Bob cannot view Alice's session; Carol (approver) can.
	if _, err := mgr.Get(ctx, bob, sid); err == nil {
		t.Fatal("expected bob to be forbidden from reading alice's session")
	}
	if _, err := mgr.Get(ctx, admin, sid); err != nil {
		t.Fatalf("expected approver to read alice's session, got %v", err)
	}

	// List scoping: Bob sees 0, Alice sees 1, Approver with includeAll sees 1.
	bobList, err := mgr.List(ctx, bob, SessionListOptions{IncludeAll: true})
	if err != nil || len(bobList) != 0 {
		t.Fatalf("expected non-approver bob includeAll to stay scoped to bob, got %d (%v)", len(bobList), err)
	}
	adminList, err := mgr.List(ctx, admin, SessionListOptions{IncludeAll: true})
	if err != nil || len(adminList) != 1 {
		t.Fatalf("expected approver includeAll to list 1 session, got %d (%v)", len(adminList), err)
	}

	// Checkpoint + hibernate -> transparent auto-resume on prompt!
	hibResp, err := mgr.Hibernate(ctx, alice, sid)
	if err != nil {
		t.Fatalf("Hibernate: %v", err)
	}
	if !hibResp.Hibernated || hibResp.Session.Status != string(domain.SessionStatusHibernated) || hibResp.CheckpointRef == "" {
		t.Fatalf("unexpected hibernate response: %+v", hibResp)
	}

	var updates []map[string]any
	promptRes, err := mgr.ExecutePrompt(ctx, alice, sid, PromptRequest{
		PromptText: "hello sandbox",
		ToolRequests: []map[string]any{
			{"call_id": "c1", "tool": "read_file", "path": "/workspace/main.go"},
		},
	}, func(u map[string]any) {
		updates = append(updates, u)
	})
	if err != nil {
		t.Fatalf("ExecutePrompt: %v", err)
	}
	if promptRes["resumed"] != true || promptRes["stopReason"] != "end_turn" {
		t.Fatalf("expected resumed=true and stopReason=end_turn, got %#v", promptRes)
	}
	if len(updates) < 2 {
		t.Fatalf("expected tool_call_update + agent_message_chunk, got %d", len(updates))
	}

	// Protected path denial fail-closed; approver can grant explicit path override.
	deniedRes, err := mgr.ExecutePrompt(ctx, alice, sid, PromptRequest{
		PromptText: "edit codeowners",
		ToolRequests: []map[string]any{
			{"call_id": "c2", "tool": "write_file", "path": "/workspace/.github/CODEOWNERS"},
		},
	}, nil)
	if err != nil {
		t.Fatalf("ExecutePrompt denied: %v", err)
	}
	if deniedRes["stopReason"] != "refusal" {
		t.Fatalf("expected refusal for protected path, got %#v", deniedRes)
	}

	// Non-approver Alice cannot self-grant protected path override.
	if _, err := mgr.Grant(ctx, alice, sid, GrantSessionRequest{
		GrantKind: "path",
		Target:    ".github/CODEOWNERS",
	}); err == nil {
		t.Fatal("expected non-approver path grant to fail closed")
	}
	// Approver Carol can grant path override AND issue a refreshed files:// capability grant.
	grantResp, err := mgr.Grant(ctx, admin, sid, GrantSessionRequest{
		GrantKind:            "path",
		Target:               ".github/CODEOWNERS",
		TTLSeconds:           300,
		Reason:               "approved arch review",
		IssueCapabilityGrant: true,
		Bindings:             []filespolicy.BindingRequest{{URI: "files://shared-docs/specs", Mode: "ro"}},
	})
	if err != nil {
		t.Fatalf("approver Grant: %v", err)
	}
	if grantResp.CapabilityGrant == nil || !strings.HasPrefix(grantResp.CapabilityGrant.GrantToken, "fg1.") {
		t.Fatalf("expected issued fg1.* capability grant, got %+v", grantResp.CapabilityGrant)
	}

	// Broker callback updates worker_id, broker_url, and never stores raw viewer_token.
	cbResp, err := mgr.HandleBrokerCallback(authtest.ContextWithTenantID(ctx, testTenantID), sid, BrokerCallbackRequest{
		WorkerID:    "worker-node-9",
		SandboxID:   "sb-live-9",
		HTTPURL:     "http://127.0.0.1:9999/sessions/" + sid,
		ViewerToken: "raw-viewer-secret-do-not-store",
		State:       "running",
	})
	if err != nil {
		t.Fatalf("HandleBrokerCallback: %v", err)
	}
	if cbResp.Session.WorkerID != "worker-node-9" || cbResp.Session.BrokerURL != "http://127.0.0.1:9999/sessions/"+sid {
		t.Fatalf("unexpected broker callback session: %+v", cbResp.Session)
	}
	metaJSON, _ := json.Marshal(cbResp.Session.Metadata)
	if strings.Contains(string(metaJSON), "raw-viewer-secret-do-not-store") {
		t.Fatalf("raw viewer_token leaked into session metadata: %s", string(metaJSON))
	}

	// Escalation records both session event and runtime AttentionItem in store.
	escResp, err := mgr.Escalate(authtest.ContextWithTenantID(ctx, testTenantID), sid, SessionEscalationRequest{
		Kind:    "permission",
		Message: "agent wants to run prod migration",
		Source:  "acp-broker",
	})
	if err != nil {
		t.Fatalf("Escalate: %v", err)
	}
	if !escResp.Escalated || escResp.AttentionItemID == "" {
		t.Fatalf("expected persisted attention item ID, got %+v", escResp)
	}
	var attItem domain.AttentionItem
	err = st.Read(ctx, testTenantID, func(repos store.Repos) error {
		var getErr error
		attItem, getErr = repos.Execution.GetAttentionItem(ctx, escResp.AttentionItemID)
		return getErr
	})
	if err != nil {
		t.Fatalf("GetAttentionItem: %v", err)
	}
	if attItem.Severity != domain.SeverityHigh || attItem.Category != domain.AttentionCategoryRuntime {
		t.Fatalf("unexpected attention item: %+v", attItem)
	}

	// Stop & Delete.
	stopResp, err := mgr.Stop(ctx, alice, sid, "done for day")
	if err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if stopResp.Session.Status != string(domain.SessionStatusStopped) {
		t.Fatalf("expected stopped status, got %q", stopResp.Session.Status)
	}
	delResp, err := mgr.Delete(ctx, alice, sid)
	if err != nil || !delResp.Deleted {
		t.Fatalf("Delete: %+v (%v)", delResp, err)
	}
}

func TestOTLPInteractiveExporterTagsSessionMode(t *testing.T) {
	var received map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp := NewHTTPOTLPInteractiveExporter(srv.URL, map[string]string{"X-Test": "1"}, srv.Client(), nil)
	defer func() { _ = exp.Close() }()

	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	if err := exp.EmitSpan(context.Background(), OTLPSpan{
		Name:      "interactive.turn",
		SessionID: "isess-otlp",
		Principal: "user:alice",
		Profile:   "standard",
		Backend:   "gvisor",
		Model:     "anthropic/claude-sonnet-4-5",
		StartTime: now,
		EndTime:   now.Add(time.Second),
	}); err != nil {
		t.Fatalf("EmitSpan: %v", err)
	}
	raw, _ := json.Marshal(received)
	if !strings.Contains(string(raw), `"session.mode"`) || !strings.Contains(string(raw), `"isess-otlp"`) {
		t.Fatalf("expected OTLP payload with session.mode and session_id, got %s", string(raw))
	}
}

func TestRecordCommandAndSubscribeEvents(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC))
	mgr, _, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	ctx := context.Background()
	alice := testOperatorAlice()

	created, err := mgr.Create(ctx, alice, CreateSessionRequest{
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	sid := created.Session.ID

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch, err := mgr.SubscribeEvents(subCtx, alice, sid, 0, true)
	if err != nil {
		t.Fatalf("SubscribeEvents: %v", err)
	}

	// First event is the replayed "state" event.
	ev1 := <-ch
	if ev1.EventType != "state" {
		t.Fatalf("expected state event, got %+v", ev1)
	}

	// Send steer command and verify live pubsub delivery.
	if _, err := mgr.RecordCommand(ctx, alice, sid, BrokerCommandRequest{Op: "steer", Text: "focus on tests"}); err != nil {
		t.Fatalf("RecordCommand steer: %v", err)
	}
	ev2 := <-ch
	if ev2.EventType != "steer" {
		t.Fatalf("expected steer event, got %+v", ev2)
	}

	// Stop session emits "ended" and closes subscription cleanly.
	if _, err := mgr.Stop(ctx, alice, sid, "complete"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	ev3 := <-ch
	if ev3.EventType != "ended" {
		t.Fatalf("expected ended event, got %+v", ev3)
	}
	// Channel must close after ended.
	if _, open := <-ch; open {
		t.Fatal("expected event channel to close after ended event")
	}

	// Verify invalid command fails closed with 400.
	_, err = mgr.RecordCommand(ctx, alice, sid, BrokerCommandRequest{Op: "bogus"})
	var se *InteractiveSessionError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 InteractiveSessionError, got %v", err)
	}
}

type callbackDuringStartLeaseClient struct {
	HatchetLeaseClient
	onStart func(ctx context.Context, spec LeaseSpec) error
}

func (c *callbackDuringStartLeaseClient) StartLease(ctx context.Context, spec LeaseSpec) (LeaseHandle, error) {
	if c.onStart != nil {
		if err := c.onStart(ctx, spec); err != nil {
			return LeaseHandle{}, err
		}
	}
	return LeaseHandle{
		Backend:      "gvisor",
		HatchetRunID: "run-fast-cb",
		WarmPool:     true,
	}, nil
}

func TestCreatePersistsSessionBeforeStartLeaseForFastWorkerCallback(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
	var mgr *InteractiveSessionManager
	leaseClient := &callbackDuringStartLeaseClient{
		HatchetLeaseClient: NewLocalHatchetLeaseClient(),
		onStart: func(ctx context.Context, spec LeaseSpec) error {
			// Simulate a fast gVisor worker posting POST /api/v1/sessions/{id}/broker
			// before Create() finishes returning from StartLease().
			_, err := mgr.HandleBrokerCallback(authtest.ContextWithTenantID(ctx, testTenantID), spec.SessionID, BrokerCallbackRequest{
				State:     "running",
				WorkerID:  "agent-sandbox-worker",
				SandboxID: "wd-int-fast-1",
				BrokerURL: "http://10.244.1.9:7777/sessions/" + spec.SessionID,
			})
			return err
		},
	}
	mgr, _, _ = openTestInteractiveManager(t, clk, leaseClient)

	created, err := mgr.Create(context.Background(), testOperatorAlice(), CreateSessionRequest{
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create with fast worker callback failed: %v", err)
	}
	if created.Session.SandboxID != "wd-int-fast-1" {
		t.Fatalf("SandboxID = %q, want wd-int-fast-1 (fast callback must not be clobbered)", created.Session.SandboxID)
	}
	if created.Session.WorkerID != "agent-sandbox-worker" {
		t.Fatalf("WorkerID = %q, want agent-sandbox-worker", created.Session.WorkerID)
	}
	if !strings.HasPrefix(created.Session.BrokerURL, "http://10.244.1.9:7777/") {
		t.Fatalf("BrokerURL = %q, want preserved callback URL", created.Session.BrokerURL)
	}
	if created.Session.HatchetRunID != "run-fast-cb" {
		t.Fatalf("HatchetRunID = %q, want run-fast-cb", created.Session.HatchetRunID)
	}
}

func TestDisableEchoFallbackAndAuthenticatedBrokerSSEForwarding(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC))
	st, err := store.Open(context.Background(), store.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	fpEngine := newTestFilesPolicyEngine(t, clk.Now)

	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:               st,
		FilesPolicy:         fpEngine,
		Hatchet:             NewLocalHatchetLeaseClient(),
		DisableEchoFallback: true,
		Clock:               clk.Now,
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}

	ctx := context.Background()
	alice := testOperatorAlice()
	created, err := mgr.Create(ctx, alice, CreateSessionRequest{
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	sid := created.Session.ID

	// 1. With DisableEchoFallback=true and no BrokerURL/PromptRunner, ExecutePrompt MUST fail closed (503).
	if _, err := mgr.ExecutePrompt(ctx, alice, sid, PromptRequest{PromptText: "hello"}, nil); err == nil {
		t.Fatal("expected fail-closed 503 when DisableEchoFallback=true and no live backend is available")
	} else if se, ok := errors.AsType[*InteractiveSessionError](err); !ok || se.Status != http.StatusServiceUnavailable {
		t.Fatalf("err = %v, want 503 InteractiveSessionError", err)
	}

	// 2. Register a real SSE-streaming acp-broker with an ephemeral viewer token and verify authenticated prompt turn.
	evReady := make(chan struct{})
	promptSent := make(chan struct{})
	var gotEventsAuth, gotCmdAuth string
	brokerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/events":
			gotEventsAuth = r.Header.Get("Authorization")
			if gotEventsAuth != "Bearer ephemeral-viewer-tok" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte(": connected\n\n"))
			if fl != nil {
				fl.Flush()
			}
			close(evReady)
			<-promptSent
			_, _ = w.Write([]byte(`data: {"type":"update","update":{"sessionId":"` + sid + `","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Live broker reply"},"usage":{"input_tokens":9,"output_tokens":4}}}}` + "\n\n"))
			_, _ = w.Write([]byte(`data: {"type":"result","op":"prompt","result":{"stopReason":"end_turn","usage":{"inputTokens":9,"outputTokens":4,"totalTokens":13}}}` + "\n\n"))
			if fl != nil {
				fl.Flush()
			}
		case "/commands":
			gotCmdAuth = r.Header.Get("Authorization")
			if gotCmdAuth != "Bearer ephemeral-viewer-tok" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			<-evReady
			close(promptSent)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"type":"state","floor":"agent"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer brokerSrv.Close()
	mgr.brokerClient = brokerSrv.Client()

	if _, err := mgr.HandleBrokerCallback(authtest.ContextWithTenantID(ctx, testTenantID), sid, BrokerCallbackRequest{
		State:       "running",
		BrokerURL:   brokerSrv.URL,
		ViewerToken: "ephemeral-viewer-tok",
	}); err != nil {
		t.Fatalf("HandleBrokerCallback: %v", err)
	}

	var streamed []string
	res, err := mgr.ExecutePrompt(ctx, alice, sid, PromptRequest{PromptText: "run live"}, func(upd map[string]any) {
		if content, ok := upd["content"].(map[string]any); ok {
			if txt, _ := content["text"].(string); txt != "" {
				streamed = append(streamed, txt)
			}
		}
	})
	if err != nil {
		t.Fatalf("ExecutePrompt via authenticated SSE broker: %v", err)
	}
	if gotEventsAuth != "Bearer ephemeral-viewer-tok" || gotCmdAuth != "Bearer ephemeral-viewer-tok" {
		t.Fatalf("broker auth headers = (events=%q, commands=%q)", gotEventsAuth, gotCmdAuth)
	}
	if res["output"] != "Live broker reply" || len(streamed) != 1 || streamed[0] != "Live broker reply" {
		t.Fatalf("unexpected broker prompt result=%+v streamed=%v", res, streamed)
	}
	// Verify raw viewer token was never persisted into Postgres session metadata.
	gotSess, err := mgr.GetDomainSession(ctx, alice, sid)
	if err != nil {
		t.Fatalf("GetDomainSession: %v", err)
	}
	rawMeta, _ := json.Marshal(gotSess.Metadata)
	if strings.Contains(string(rawMeta), "ephemeral-viewer-tok") {
		t.Fatalf("viewer token leaked into persisted session metadata: %s", string(rawMeta))
	}
}

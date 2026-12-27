package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestHasDistinctActors(t *testing.T) {
	tests := []struct {
		name string
		a, b *ActorAuth
		want bool
	}{
		{name: "both nil", a: nil, b: nil, want: false},
		{name: "first nil", a: nil, b: &ActorAuth{BearerToken: "t1"}, want: false},
		{name: "second nil", a: &ActorAuth{Cookie: "c1"}, b: nil, want: false},
		{name: "both empty", a: &ActorAuth{}, b: &ActorAuth{}, want: false},
		{name: "distinct cookies", a: &ActorAuth{Cookie: "c1"}, b: &ActorAuth{Cookie: "c2"}, want: true},
		{name: "same cookie", a: &ActorAuth{Cookie: "c1"}, b: &ActorAuth{Cookie: "c1"}, want: false},
		{name: "distinct bearer tokens", a: &ActorAuth{BearerToken: "t1"}, b: &ActorAuth{BearerToken: "t2"}, want: true},
		{name: "same bearer token", a: &ActorAuth{BearerToken: "t1"}, b: &ActorAuth{BearerToken: "t1"}, want: false},
		{name: "one cookie empty same bearer", a: &ActorAuth{Cookie: "c1", BearerToken: "t1"}, b: &ActorAuth{BearerToken: "t1"}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasDistinctActors(tc.a, tc.b); got != tc.want {
				t.Fatalf("HasDistinctActors(%+v, %+v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestFlowHITLEscalationRequiresK8sSandbox(t *testing.T) {
	root := repoRootFromE2ETest(t)
	reg, err := LoadRegistry(filepath.Join(root, "e2e", "flows.yaml"), nil)
	if err != nil {
		t.Fatalf("LoadRegistry: %v", err)
	}
	var found bool
	for _, f := range reg.Flows {
		if f.ID == "flow.hitl.escalation_sse_and_budget_override" {
			found = true
			if !slices.Contains(f.Requires, "k8s-sandbox") {
				t.Fatalf("flow.hitl.escalation_sse_and_budget_override requires = %v, want k8s-sandbox", f.Requires)
			}
		}
	}
	if !found {
		t.Fatalf("flow.hitl.escalation_sse_and_budget_override not found in e2e/flows.yaml")
	}
}

func TestProbeGovernanceBearerSharedVsDistinctActors(t *testing.T) {
	const (
		opTok  = "op-tok"
		appTok = "app-tok"
	)
	var (
		mu              sync.Mutex
		sawUpstream     bool
		sawOperatorGate bool
		proposal        map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/api/v1/boundary-proposals" && r.Method == http.MethodGet:
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mu.Lock()
			p := proposal
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"proposals": []any{p}})
		case r.URL.Path == "/api/v1/remote-tasks" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			wc := asString(body["workclass"])
			if wc == "arch-boundary" || wc == "arch-proposal" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if wc == "upstream-contribution" {
				mu.Lock()
				sawUpstream = true
				mu.Unlock()
				if auth == "Bearer "+opTok {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusCreated)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		case r.URL.Path == "/api/v1/inbox" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			proposal = map[string]any{
				"attention_item_id":    asString(body["id"]),
				"title":                asString(body["title"]),
				"forge_merge_required": true,
				"proposal_pr_only":     true,
			}
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case strings.HasPrefix(r.URL.Path, "/api/ao/gates/") && strings.HasSuffix(r.URL.Path, "/decision"):
			if auth == "Bearer "+opTok {
				mu.Lock()
				sawOperatorGate = true
				mu.Unlock()
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 42})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Shared control-token: skips upstream-contribution & operator gate 403, keeps 401 & signed_approval 403.
	rShared, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", FakeGitURL: srv.URL, AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rShared.controlToken = appTok
	resShared, err := probeWorkclassGovernedBoundaryAndUpstream(context.Background(), rShared, FlowSpec{})
	if err != nil {
		t.Fatalf("shared-token probeWorkclassGovernedBoundaryAndUpstream: %v", err)
	}
	if sawUpstream || sawOperatorGate {
		t.Fatalf("expected shared-token mode to skip operator-403 checks, sawUpstream=%v sawOperatorGate=%v", sawUpstream, sawOperatorGate)
	}
	if !strings.Contains(resShared.Detail, "distinct-actor 403 skipped") {
		t.Fatalf("expected skip note in detail, got %q", resShared.Detail)
	}

	// Distinct bearer actors: enforces upstream-contribution 403 and operator gate 403.
	rDistinct, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", FakeGitURL: srv.URL, AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rDistinct.operatorToken = opTok
	rDistinct.approverToken = appTok
	resDistinct, err := probeWorkclassGovernedBoundaryAndUpstream(context.Background(), rDistinct, FlowSpec{})
	if err != nil {
		t.Fatalf("distinct-token probeWorkclassGovernedBoundaryAndUpstream: %v", err)
	}
	if !sawUpstream || !sawOperatorGate {
		t.Fatalf("expected distinct-token mode to enforce operator-403 checks, sawUpstream=%v sawOperatorGate=%v", sawUpstream, sawOperatorGate)
	}
	if strings.Contains(resDistinct.Detail, "skipped: shared actor") {
		t.Fatalf("unexpected shared-actor skip note in distinct mode: %q", resDistinct.Detail)
	}
}

func TestProbeAOLifecycleBearerSharedVsDistinctActors(t *testing.T) {
	const (
		opTok  = "op-tok"
		appTok = "app-tok"
	)
	var (
		mu          sync.Mutex
		goalStatus  = "active"
		goalPrio    = 30
		sawOpReject bool
		storySeq    int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/api/ao/goals" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "goal-1"})
		case r.URL.Path == "/api/ao/goals/goal-1/pause":
			mu.Lock()
			goalStatus = "paused"
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.URL.Path == "/api/ao/goals/goal-1/resume":
			mu.Lock()
			goalStatus = "active"
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.URL.Path == "/api/ao/goals/goal-1/reprioritize":
			mu.Lock()
			goalPrio = 15
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.URL.Path == "/api/ao/goals/goal-1" && r.Method == http.MethodGet:
			mu.Lock()
			st, pr := goalStatus, goalPrio
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "goal-1", "status": st, "priority": pr}})
		case r.URL.Path == "/api/v1/stories" && r.Method == http.MethodPost:
			mu.Lock()
			storySeq++
			id := "story-" + string(rune('0'+storySeq))
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": id}})
		case strings.HasPrefix(r.URL.Path, "/api/v1/stories/") && strings.HasSuffix(r.URL.Path, "/reject"):
			if auth == "Bearer "+opTok {
				mu.Lock()
				sawOpReject = true
				mu.Unlock()
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "rejected"})
		case strings.HasPrefix(r.URL.Path, "/api/v1/stories/") && strings.HasSuffix(r.URL.Path, "/cancel"):
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "cancelled"})
		case r.URL.Path == "/api/v1/workstreams":
			_ = json.NewEncoder(w).Encode(map[string]any{"workstreams": []any{}})
		case r.URL.Path == "/api/ao/workstreams/missing-ws/commands":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	rShared, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rShared.controlToken = appTok
	resShared, err := probeAOGoalStoryLifecycleAndCommands(context.Background(), rShared, FlowSpec{})
	if err != nil {
		t.Fatalf("shared-token probeAOGoalStoryLifecycleAndCommands: %v", err)
	}
	if sawOpReject {
		t.Fatalf("expected shared-token mode to skip operator story reject 403 check")
	}
	if !strings.Contains(resShared.Detail, "distinct-actor 403 skipped") {
		t.Fatalf("expected skip note in detail, got %q", resShared.Detail)
	}

	rDistinct, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rDistinct.operatorToken = opTok
	rDistinct.approverToken = appTok
	resDistinct, err := probeAOGoalStoryLifecycleAndCommands(context.Background(), rDistinct, FlowSpec{})
	if err != nil {
		t.Fatalf("distinct-token probeAOGoalStoryLifecycleAndCommands: %v", err)
	}
	if !sawOpReject {
		t.Fatalf("expected distinct-token mode to enforce operator story reject 403 check")
	}
	if !strings.Contains(resDistinct.Detail, "403/200") {
		t.Fatalf("expected 403/200 in detail, got %q", resDistinct.Detail)
	}
}

func TestProbeRuntimeGrantsBearerSharedVsDistinctActors(t *testing.T) {
	const (
		opTok  = "op-tok"
		appTok = "app-tok"
	)
	var (
		mu         sync.Mutex
		sawOpGrant bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/api/v1/remote-tasks" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"task_id": "task-1"})
		case r.URL.Path == "/api/v1/remote-tasks/task-1/cancel":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "cancelled"})
		case r.URL.Path == "/api/v1/remote-tasks":
			_ = json.NewEncoder(w).Encode(map[string]any{"tasks": []any{}})
		case r.URL.Path == "/api/v1/remote-tasks/task-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"task_id": "task-1", "status": "cancelled"})
		case r.URL.Path == "/api/v1/sessions" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-1"}})
		case r.URL.Path == "/api/v1/sessions/sess-1/grant":
			if auth == "Bearer "+opTok {
				mu.Lock()
				sawOpGrant = true
				mu.Unlock()
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.URL.Path == "/api/v1/sessions/sess-1/checkpoint":
			_ = json.NewEncoder(w).Encode(map[string]any{"checkpoint_ref": "chk-1"})
		case r.URL.Path == "/api/v1/sessions/sess-1" && r.Method == http.MethodDelete:
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	rShared, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rShared.controlToken = appTok
	resShared, err := probeRuntimeRemoteTaskCancelAndSessionGrant(context.Background(), rShared, FlowSpec{})
	if err != nil {
		t.Fatalf("shared-token probeRuntimeRemoteTaskCancelAndSessionGrant: %v", err)
	}
	if sawOpGrant {
		t.Fatalf("expected shared-token mode to skip operator grant 403 check")
	}
	if !strings.Contains(resShared.Detail, "distinct-actor 403 skipped") {
		t.Fatalf("expected skip note in detail, got %q", resShared.Detail)
	}

	rDistinct, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rDistinct.operatorToken = opTok
	rDistinct.approverToken = appTok
	resDistinct, err := probeRuntimeRemoteTaskCancelAndSessionGrant(context.Background(), rDistinct, FlowSpec{})
	if err != nil {
		t.Fatalf("distinct-token probeRuntimeRemoteTaskCancelAndSessionGrant: %v", err)
	}
	if !sawOpGrant {
		t.Fatalf("expected distinct-token mode to enforce operator grant 403 check")
	}
	if strings.Contains(resDistinct.Detail, "skipped") {
		t.Fatalf("unexpected skip note in distinct mode: %q", resDistinct.Detail)
	}
}

func TestProbeProviderCustodyAndCIRehearsalFakeFixturesGate(t *testing.T) {
	const ctrlTok = "ctrl-tok"
	var (
		mu         sync.Mutex
		sawConnect bool
		sawRevoke  bool
		sawTrigger bool
		connected  bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/api/v1/models":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"models": []any{map[string]any{"id": "m1"}}})
		case "/api/v1/auth/providers":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mu.Lock()
			conn := connected
			mu.Unlock()
			var list []any
			if conn {
				list = append(list, map[string]any{"provider": "openai", "status": "connected"})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"providers": list})
		case "/api/v1/auth/connect":
			mu.Lock()
			sawConnect = true
			connected = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/v1/auth/revoke":
			mu.Lock()
			sawRevoke = true
			connected = false
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/v1/ci/rehearse":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if asString(body["repository"]) == "untrusted/not-configured" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			sawTrigger = true
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true})
		case "/repos/org/repo/pulls":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 7, "head": map[string]any{"sha": "abc123"}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Without fake-fixtures: 401/400 fail-closed + read-only /models & /auth/providers, zero mutations/triggers.
	rLive, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", FakeGitURL: srv.URL, AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rLive.controlToken = ctrlTok
	rLive.capSet = map[string]struct{}{}

	custRes, err := probeAuthProviderCustodyAndModels(context.Background(), rLive, FlowSpec{})
	if err != nil {
		t.Fatalf("live probeAuthProviderCustodyAndModels: %v", err)
	}
	if sawConnect || sawRevoke {
		t.Fatalf("expected non-fake-fixtures custody probe to skip connect/revoke, sawConnect=%v sawRevoke=%v", sawConnect, sawRevoke)
	}
	if !strings.Contains(custRes.Detail, "skipped without fake-fixtures") {
		t.Fatalf("unexpected custody detail: %q", custRes.Detail)
	}

	ciRes, err := probeCIRehearsalTriggerAndFailClosed(context.Background(), rLive, FlowSpec{})
	if err != nil {
		t.Fatalf("live probeCIRehearsalTriggerAndFailClosed: %v", err)
	}
	if sawTrigger {
		t.Fatalf("expected non-fake-fixtures ci-rehearsal probe to skip force trigger")
	}
	if !strings.Contains(ciRes.Detail, "skipped without fake-fixtures") {
		t.Fatalf("unexpected ci-rehearsal detail: %q", ciRes.Detail)
	}

	// With fake-fixtures: full connect/revoke and force trigger run as before.
	rFix, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", FakeGitURL: srv.URL, AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rFix.controlToken = ctrlTok
	rFix.capSet = map[string]struct{}{"fake-fixtures": {}}

	if _, err := probeAuthProviderCustodyAndModels(context.Background(), rFix, FlowSpec{}); err != nil {
		t.Fatalf("fake-fixtures probeAuthProviderCustodyAndModels: %v", err)
	}
	if !sawConnect || !sawRevoke {
		t.Fatalf("expected fake-fixtures custody probe to run connect/revoke, sawConnect=%v sawRevoke=%v", sawConnect, sawRevoke)
	}
	if _, err := probeCIRehearsalTriggerAndFailClosed(context.Background(), rFix, FlowSpec{}); err != nil {
		t.Fatalf("fake-fixtures probeCIRehearsalTriggerAndFailClosed: %v", err)
	}
	if !sawTrigger {
		t.Fatalf("expected fake-fixtures ci-rehearsal probe to execute trigger")
	}
}

func TestFlowCIRehearsalRequiresCapability(t *testing.T) {
	root := repoRootFromE2ETest(t)
	reg, err := LoadRegistry(filepath.Join(root, "e2e", "flows.yaml"), nil)
	if err != nil {
		t.Fatalf("LoadRegistry: %v", err)
	}
	for _, prof := range []string{"default", "local"} {
		spec, ok := reg.Profiles[prof]
		if !ok {
			t.Fatalf("profile %q missing from e2e/flows.yaml", prof)
		}
		if !slices.Contains(spec.Capabilities, "ci-rehearsal") {
			t.Fatalf("profile %q capabilities = %v, want ci-rehearsal", prof, spec.Capabilities)
		}
	}
	var found bool
	for _, f := range reg.Flows {
		if f.ID == "flow.ci.rehearsal_trigger_and_fail_closed" {
			found = true
			if !slices.Contains(f.Requires, "ci-rehearsal") {
				t.Fatalf("flow.ci.rehearsal_trigger_and_fail_closed requires = %v, want ci-rehearsal", f.Requires)
			}
		}
	}
	if !found {
		t.Fatalf("flow.ci.rehearsal_trigger_and_fail_closed not found in e2e/flows.yaml")
	}
}

func TestProbeContextOrgContextOperatorTokenAndDummyLLMPlumbing(t *testing.T) {
	const (
		opTok   = "op-tok"
		ctrlTok = "ctrl-tok"
	)
	var egressStatus int
	var egressCode string
	var gotEgressTenant string

	orgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/me" {
			_ = json.NewEncoder(w).Encode(map[string]any{"tenant_id": "default"})
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+opTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req["id"],
			"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": "ok"}}, "isError": false},
		})
	}))
	defer orgSrv.Close()

	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/llm/embeddings" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+ctrlTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		gotEgressTenant = r.Header.Get("X-Tenant-ID")
		w.WriteHeader(egressStatus)
		if egressCode != "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": egressCode, "message": "upstream"}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
	}))
	defer egressSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:       orgSrv.URL,
		EgressURL:        egressSrv.URL,
		OrgContextURL:    orgSrv.URL,
		AuthMode:         "bearer",
		AllowDummyLLMKey: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.operatorToken = opTok
	r.controlToken = ctrlTok
	r.capSet = map[string]struct{}{"org-context": {}}

	// 502 upstream_unavailable passes in dummy-key plumbing mode.
	egressStatus = http.StatusBadGateway
	egressCode = "upstream_unavailable"
	res, err := probeContextOrgContextEmbeddings(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("dummy-key 502 upstream_unavailable failed: %v", err)
	}
	if !strings.Contains(res.Detail, "dummy-key mode") {
		t.Fatalf("expected dummy-key note in detail, got %q", res.Detail)
	}
	if gotEgressTenant != "default" {
		t.Fatalf("egress /v1/llm/embeddings X-Tenant-ID = %q, want default", gotEgressTenant)
	}
	if got, _ := res.Artifacts["egress_embeddings_plumbing_only"].(bool); !got {
		t.Fatalf("expected egress_embeddings_plumbing_only=true, got %v", res.Artifacts)
	}

	// Non-upstream_unavailable 502 still fails closed.
	egressStatus = http.StatusBadGateway
	egressCode = "other_error"
	if _, err := probeContextOrgContextEmbeddings(context.Background(), r, FlowSpec{}); err == nil {
		t.Fatalf("expected non-upstream_unavailable 502 to fail")
	}

	// 403 on egress still fails closed.
	egressStatus = http.StatusForbidden
	egressCode = ""
	if _, err := probeContextOrgContextEmbeddings(context.Background(), r, FlowSpec{}); err == nil {
		t.Fatalf("expected 403 on egress embeddings to fail")
	}
}

func TestProbeContextOrgContextOIDCUsesControlToken(t *testing.T) {
	const ctrlTok = "ctrl-tok"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer "+ctrlTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      body["id"],
			"result":  map[string]any{"content": []any{}, "isError": false},
		})
	}))
	defer srv.Close()

	r, err := NewRunner(Config{ControlURL: srv.URL, OrgContextURL: srv.URL, AuthMode: "oidc"})
	if err != nil {
		t.Fatal(err)
	}
	r.controlToken = ctrlTok
	r.operatorToken = "wrong-op-tok"
	r.capSet = map[string]struct{}{"org-context": {}}
	if _, err := probeContextOrgContextEmbeddings(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("expected oidc mode to authenticate to org-context with control token: %v", err)
	}
}

func TestProbePlanningSpecPRsOfflineForge(t *testing.T) {
	const opTok = "op-tok"
	specStatus := http.StatusBadGateway
	specCode := "forge_error"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+opTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/projects":
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []any{}})
		case "/api/v1/plan/status", "/api/v1/deliveries", "/api/v1/backlog/next", "/api/v1/planning-store/snapshot":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/v1/spec-prs":
			w.WriteHeader(specStatus)
			if specStatus == http.StatusOK {
				_ = json.NewEncoder(w).Encode(map[string]any{"prs": []any{}})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": specCode, "message": "forge 401"}})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Default strict mode rejects 502 forge_error.
	rStrict, err := NewRunner(Config{ControlURL: srv.URL, AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rStrict.operatorToken = opTok
	if _, err := probePlanningProjectsGraphSyncAndSpecPRs(context.Background(), rStrict, FlowSpec{}); err == nil {
		t.Fatalf("expected strict mode to reject 502 forge_error")
	}

	// Offline forge mode accepts typed 502 forge_error.
	rOffline, err := NewRunner(Config{ControlURL: srv.URL, AuthMode: "bearer", AllowOfflineForge: true})
	if err != nil {
		t.Fatal(err)
	}
	rOffline.operatorToken = opTok
	res, err := probePlanningProjectsGraphSyncAndSpecPRs(context.Background(), rOffline, FlowSpec{})
	if err != nil {
		t.Fatalf("offline-forge mode failed on typed 502 forge_error: %v", err)
	}
	if !strings.Contains(res.Detail, "offline-forge") {
		t.Fatalf("expected offline-forge note in detail, got %q", res.Detail)
	}

	// Even in offline-forge mode, 502 with a different error code fails.
	specCode = "internal_error"
	if _, err := probePlanningProjectsGraphSyncAndSpecPRs(context.Background(), rOffline, FlowSpec{}); err == nil {
		t.Fatalf("expected offline-forge mode to reject non-forge_error 502")
	}
}

func TestProbeStewardsPropagateDeployEnv(t *testing.T) {
	var mu sync.Mutex
	seenEnv := map[string]string{}

	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/workflow-runs/trigger") {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			wf := asString(body["workflowName"])
			input, _ := body["input"].(map[string]any)
			mu.Lock()
			seenEnv[wf] = asString(input["deploy_env"])
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"workflowRunId": "run-" + wf})
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/v1/stable/workflow-runs/") {
			_ = json.NewEncoder(w).Encode(map[string]any{"run": map[string]any{"status": "COMPLETED"}})
			return
		}
		http.NotFound(w, r)
	}))
	defer hatchetSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:    hatchetSrv.URL,
		HatchetURL:    hatchetSrv.URL,
		HatchetTenant: "tenant-1",
		DeployEnv:     "prod",
		TargetRepo:    "org/repo",
		AuthMode:      "bearer",
	})
	if err != nil {
		t.Fatal(err)
	}
	r.hatchetToken = "h-tok"

	if _, err := probeStewardPlannerSpecReleaseRuns(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardPlannerSpecReleaseRuns: %v", err)
	}
	if _, err := probeStewardOpsRepairRun(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardOpsRepairRun: %v", err)
	}

	for _, wf := range []string{"planner-steward", "spec-steward", "release-steward", "ops-repair"} {
		if got := seenEnv[wf]; got != "prod" {
			t.Fatalf("workflow %s deploy_env = %q, want %q", wf, got, "prod")
		}
	}
}

func TestWaitHatchetWorkflowRunIncludesTaskErrorMessage(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"run": map[string]any{"status": "FAILED", "errorMessage": "worker bounced"},
			"tasks": []map[string]any{
				{"actionId": "ops-repair:prepare_workspace", "errorMessage": "pressure gate closed (critical)"},
			},
		})
	}))
	defer srv.Close()

	r, err := NewRunner(Config{
		ControlURL:    srv.URL,
		HatchetURL:    srv.URL,
		HatchetTenant: "tenant-1",
		AuthMode:      "bearer",
	})
	if err != nil {
		t.Fatal(err)
	}
	r.hatchetToken = "h-tok"
	werr := r.waitHatchetWorkflowRun(context.Background(), "run-123")
	if werr == nil {
		t.Fatal("expected FAILED run error")
	}
	if !strings.Contains(werr.Error(), "ops-repair:prepare_workspace: pressure gate closed") {
		t.Fatalf("error missing task errorMessage: %v", werr)
	}
}

func TestProbeMCPStdioDispatchCapabilityGate(t *testing.T) {
	const opTok = "op-tok"
	var mu sync.Mutex
	var sawDispatch bool
	var sawCancel bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/mcp/ro/factory-state", "/mcp/ro/cluster-ro":
			if r.Header.Get("Authorization") == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"result":  map[string]any{"content": []any{}, "isError": false},
			})
		case "/mcp/remote":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch asString(req["method"]) {
			case "initialize":
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{}})
			case "tools/list":
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{"tools": []any{map[string]any{"name": "dispatch_task"}}}})
			case "tools/call":
				params, _ := req["params"].(map[string]any)
				switch asString(params["name"]) {
				case "dispatch_task":
					mu.Lock()
					sawDispatch = true
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{"structuredContent": map[string]any{"task_id": "t-1"}}})
				case "task_status":
					_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{"structuredContent": map[string]any{"status": "queued"}}})
				case "cancel_task":
					mu.Lock()
					sawCancel = true
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{}})
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Without k8s-sandbox: initialize + tools/list + /mcp/ro/* 401 + factory-state + cluster-ro run, dispatch_task skipped.
	rNoSandbox, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rNoSandbox.operatorToken = opTok
	rNoSandbox.controlToken = opTok
	rNoSandbox.capSet = map[string]struct{}{}
	resNo, err := probeMCPStdioDispatchAndReadonlySecurity(context.Background(), rNoSandbox, FlowSpec{})
	if err != nil {
		t.Fatalf("without k8s-sandbox: %v", err)
	}
	if sawDispatch || sawCancel {
		t.Fatalf("expected dispatch_task/cancel_task skipped without k8s-sandbox, sawDispatch=%v sawCancel=%v", sawDispatch, sawCancel)
	}
	if !strings.Contains(resNo.Detail, "skipped without k8s-sandbox") {
		t.Fatalf("expected skip note in detail, got %q", resNo.Detail)
	}

	// With k8s-sandbox: full dispatch_task -> task_status -> cancel_task runs.
	rSandbox, err := NewRunner(Config{ControlURL: srv.URL, TargetRepo: "org/repo", AuthMode: "bearer"})
	if err != nil {
		t.Fatal(err)
	}
	rSandbox.operatorToken = opTok
	rSandbox.controlToken = opTok
	rSandbox.capSet = map[string]struct{}{"k8s-sandbox": {}}
	if _, err := probeMCPStdioDispatchAndReadonlySecurity(context.Background(), rSandbox, FlowSpec{}); err != nil {
		t.Fatalf("with k8s-sandbox: %v", err)
	}
	if !sawDispatch || !sawCancel {
		t.Fatalf("expected dispatch_task/cancel_task with k8s-sandbox, sawDispatch=%v sawCancel=%v", sawDispatch, sawCancel)
	}
}

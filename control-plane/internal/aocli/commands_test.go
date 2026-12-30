package aocli

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func runCLI(t *testing.T, argv []string, envMap map[string]string, opts *Options) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	o := Options{
		Env: func(k string) string {
			if envMap == nil {
				return ""
			}
			return envMap[k]
		},
		Stdout: &stdout,
		Stderr: &stderr,
		Now:    func() time.Time { return time.Unix(1_750_000_000, 0) },
		Sleep:  func(_ context.Context, _ time.Duration) error { return nil },
	}
	if opts != nil {
		if opts.Stdin != nil {
			o.Stdin = opts.Stdin
		}
		o.ExplicitStdin = opts.ExplicitStdin
		if opts.HTTPClient != nil {
			o.HTTPClient = opts.HTTPClient
		}
		if opts.AuthorizeCallback != nil {
			o.AuthorizeCallback = opts.AuthorizeCallback
		}
		if opts.DrainTimeout != 0 {
			o.DrainTimeout = opts.DrainTimeout
		}
	}
	code := Run(context.Background(), argv, o)
	return code, stdout.String(), stderr.String()
}

func TestGoalSubcommands(t *testing.T) {
	var mu sync.Mutex
	var recorded []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok-goals" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"detail": "missing auth"})
			return
		}
		mu.Lock()
		recorded = append(recorded, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/ao/goals":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"goals": []any{
					map[string]any{"id": "g-1", "priority": 10, "status": "active", "project": "demo", "title": "Ship Go CLI"},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"goal": map[string]any{
					"id":       "g-2",
					"priority": body["priority"],
					"title":    body["title"],
					"tags":     body["tags"],
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals/g-2/pause":
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "g-2", "title": "Ship Go CLI", "status": "paused"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals/g-2/resume":
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "g-2", "title": "Ship Go CLI", "status": "active"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals/g-2/reprioritize":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "g-2", "priority": body["priority"]}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := map[string]string{"AO_URL": srv.URL, "AO_TOKEN": "tok-goals"}

	code, out, errOut := runCLI(t, []string{"goal", "list", "--status", "active", "--project", "demo"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Ship Go CLI") {
		t.Fatalf("goal list failed: code=%d out=%q err=%q", code, out, errOut)
	}

	code, out, errOut = runCLI(t, []string{"goal", "add", "Harden CI", "--priority", "5", "--tag", "ops", "--tag", "go", "--json"}, env, nil)
	if code != ExitOK || !strings.Contains(out, `"id": "g-2"`) {
		t.Fatalf("goal add failed: code=%d out=%q err=%q", code, out, errOut)
	}

	code, out, errOut = runCLI(t, []string{"goal", "pause", "g-2", "--reason", "maintenance"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Paused goal g-2") {
		t.Fatalf("goal pause failed: code=%d out=%q err=%q", code, out, errOut)
	}

	code, out, errOut = runCLI(t, []string{"goal", "resume", "g-2"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Resumed goal g-2") {
		t.Fatalf("goal resume failed: code=%d out=%q err=%q", code, out, errOut)
	}

	code, out, errOut = runCLI(t, []string{"goal", "reprioritize", "g-2", "-p", "1", "--reason", "urgent"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "priority 1") {
		t.Fatalf("goal reprioritize failed: code=%d out=%q err=%q", code, out, errOut)
	}

	if len(recorded) != 5 {
		t.Fatalf("expected 5 goal API calls, got %v", recorded)
	}
}

func TestInboxSpecPRsAndUsage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/inbox":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{"id": "low-1", "severity": "low", "kind": "operator_task", "status": "pending", "title": "Later", "created_at": 100.0},
					map[string]any{"id": "crit-1", "severity": "critical", "kind": "hitl_gate", "gate_id": "gate-9", "workstream_id": "ws-9", "status": "pending", "title": "Approve prod", "created_at": 200.0},
				},
			})
		case "/api/v1/spec-prs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"repository": "org/specs",
				"pulls": []any{
					map[string]any{"number": 42, "title": "Add Go CLI", "changes": []any{"lean-go-ao-control-monolith"}, "url": "https://example.com/pr/42"},
				},
			})
		case "/api/egress/usage", "/api/projects/demo/egress/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"configured": true,
				"billing_modes": map[string]any{
					"api":          map[string]any{"billing_mode": "api", "total_tokens": 18100, "requests": 4, "cost_usd": 0.42},
					"subscription": map[string]any{"billing_mode": "subscription", "total_tokens": 50000, "requests": 9, "cost_usd": nil},
				},
				"subscription_quotas": []any{
					map[string]any{
						"provider":                         "claude-sub",
						"account":                          "default",
						"model":                            "sonnet",
						"window_tokens_used":               50000,
						"estimated_window_capacity_tokens": 250000,
						"calibration_samples":              4,
					},
				},
				"jobs": map[string]any{
					"job-sub": map[string]any{"id": "job-sub", "billing_mode": "subscription", "provider": "claude-sub", "model": "sonnet", "total_tokens": 50000, "cost_usd": nil},
					"job-api": map[string]any{"id": "job-api", "billing_mode": "api", "total_tokens": 18100, "cost_usd": 0.42, "limit_usd": 5.0},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := map[string]string{"AO_URL": srv.URL}

	// Inbox ranks critical before low.
	code, out, errOut := runCLI(t, []string{"inbox"}, env, nil)
	if code != ExitOK {
		t.Fatalf("inbox failed: %d %q", code, errOut)
	}
	if strings.Index(out, "crit-1") > strings.Index(out, "low-1") {
		t.Fatalf("expected crit-1 ranked before low-1:\n%s", out)
	}
	if !strings.Contains(out, "ao approve gate-9 | ao attach ws-9") {
		t.Fatalf("expected action hint in inbox table:\n%s", out)
	}

	// Spec PRs
	code, out, errOut = runCLI(t, []string{"spec-prs", "--limit", "10"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "#42") || !strings.Contains(out, "org/specs") {
		t.Fatalf("spec-prs failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Usage human & JSON (preserves nullable cost_usd for subscription)
	code, out, errOut = runCLI(t, []string{"usage", "--project", "demo"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "$0.42") || !strings.Contains(out, "~20% est. quota") {
		t.Fatalf("usage table failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = runCLI(t, []string{"quotas", "--json"}, env, nil)
	if code != ExitOK {
		t.Fatalf("quotas --json failed: code=%d err=%q", code, errOut)
	}
	var usageDoc map[string]any
	if err := json.Unmarshal([]byte(out), &usageDoc); err != nil {
		t.Fatalf("decode usage json: %v", err)
	}
	subMode := usageDoc["billing_modes"].(map[string]any)["subscription"].(map[string]any)
	if subMode["cost_usd"] != nil {
		t.Fatalf("expected nullable cost_usd for subscription mode, got %v", subMode["cost_usd"])
	}
}

func TestApproveAndRejectGatesAndRBACStories(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ao/gates/gate-ok/decision":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"gate_id":  "gate-ok",
				"audit_id": 7,
				"actor":    map[string]any{"name": "alice"},
			})
		case "/api/ao/gates/story-99/decision":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"detail": "gate not found"})
		case "/api/v1/stories/story-99/approve":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"story_id":  "story-99",
				"status":    "approved",
				"principal": "alice",
			})
		case "/api/v1/stories/story-100/reject":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"story_id":  "story-100",
				"status":    "rejected",
				"reason":    body["reason"],
				"principal": "alice",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := map[string]string{"AO_URL": srv.URL}

	// HITL gate approve
	code, out, errOut := runCLI(t, []string{"approve", "gate-ok", "--reason", "looks good"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Gate gate-ok approved by alice (audit #7).") {
		t.Fatalf("approve gate failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Auto-fallback from 404 gate -> RBAC story approve
	code, out, errOut = runCLI(t, []string{"approve", "story-99", "--reason", "ship it"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Story story-99 approved by alice.") {
		t.Fatalf("approve story fallback failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Explicit --story reject
	code, out, errOut = runCLI(t, []string{"reject", "--story", "story-100", "--reason", "needs tests", "--json"}, env, nil)
	if code != ExitOK || !strings.Contains(out, `"status": "rejected"`) {
		t.Fatalf("reject --story failed: code=%d out=%q err=%q", code, out, errOut)
	}
}

type notifyWriter struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	trigger string
	once    sync.Once
	ch      chan struct{}
}

func (n *notifyWriter) Write(p []byte) (int, error) {
	n.mu.Lock()
	written, err := n.buf.Write(p)
	matched := strings.Contains(n.buf.String(), n.trigger)
	n.mu.Unlock()
	if matched {
		n.once.Do(func() { close(n.ch) })
	}
	return written, err
}

func (n *notifyWriter) String() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.buf.String()
}

func TestAttachWorkstreamAndSessionSSEAndCommands(t *testing.T) {
	var mu sync.Mutex
	var commands []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ao/workstreams/ws-1/commands", "/api/v1/sessions/sess-1/commands":
			var cmd map[string]any
			_ = json.NewDecoder(r.Body).Decode(&cmd)
			mu.Lock()
			commands = append(commands, cmd)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/ao/workstreams/ws-1/events", "/api/v1/sessions/sess-1/events":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "id: 1\nevent: run\ndata: {\"session_id\":\"s-1\",\"stage\":\"working\"}\n\n")
			_, _ = io.WriteString(w, "id: 2\nevent: ended\ndata: {\"workstream_id\":\"ws-1\"}\n\n")
		case "/api/ao/workstreams/ws-live/events":
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = io.WriteString(w, "id: 1\nevent: run\ndata: {\"session_id\":\"s-live\",\"stage\":\"streaming\"}\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := map[string]string{"AO_URL": srv.URL}

	// Interactive attach with explicit stdin steer command + SSE stream to ended.
	code, out, errOut := runCLI(t, []string{"attach", "ws-1"}, env, &Options{
		Stdin:         strings.NewReader("focus on tests\n"),
		ExplicitStdin: true,
	})
	if code != ExitOK || !strings.Contains(out, "[run] session=s-1 stage=working") {
		t.Fatalf("attach failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Interactive /detach cancels a live SSE stream cleanly after output is observed.
	nw := &notifyWriter{trigger: "[run] session=s-live stage=streaming", ch: make(chan struct{})}
	pr, pw := io.Pipe()
	go func() {
		<-nw.ch
		_, _ = io.WriteString(pw, "/detach\n")
		_ = pw.Close()
	}()
	var detachErr bytes.Buffer
	code = Run(context.Background(), []string{"attach", "ws-live"}, Options{
		Env:           func(k string) string { return env[k] },
		Stdin:         pr,
		ExplicitStdin: true,
		Stdout:        nw,
		Stderr:        &detachErr,
	})
	if code != ExitOK || !strings.Contains(nw.String(), "[run] session=s-live stage=streaming") {
		t.Fatalf("attach /detach failed: code=%d out=%q err=%q", code, nw.String(), detachErr.String())
	}

	// Session attach via --session flag + --steer --no-follow.
	code, out, errOut = runCLI(t, []string{"attach", "--session", "sess-1", "--steer", "hello", "--no-follow"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Sent steer to sess-1") {
		t.Fatalf("attach --session failed: code=%d out=%q err=%q", code, out, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(commands) < 2 {
		t.Fatalf("expected at least 2 recorded commands, got %d", len(commands))
	}
}

func TestSessionAndAuthSubcommands(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session": map[string]any{
					"id":            "sess-42",
					"profile":       body["profile"],
					"backend":       "gvisor",
					"status":        "running",
					"workspace_uri": body["workspace_uri"],
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessions": []any{
					map[string]any{"id": "sess-42", "status": "running", "profile": "standard", "backend": "gvisor", "model": "sonnet", "workspace_uri": "scratch://tmp"},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-42":
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-42", "status": "running", "profile": "standard"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-42/checkpoint":
			_ = json.NewEncoder(w).Encode(map[string]any{"hibernated": true, "checkpoint_ref": "ckpt-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-42/stop":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "stopped"})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/sessions/sess-42":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-42/grant":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_ = json.NewEncoder(w).Encode(map[string]any{"grant": map[string]any{"id": "gr-1", "grant_kind": body["grant_kind"], "target": body["target"]}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-42/commands":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-42/events":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: ended\ndata: {\"identifier\":\"sess-42\"}\n\n")
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/models":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []any{
					map[string]any{"id": "claude-sonnet", "provider": "anthropic", "scope": "org", "billing_mode": "subscription"},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/connect":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["credential"] != "cred-from-file" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"connection": map[string]any{"provider": body["provider"], "status": "connected"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/revoke":
			_ = json.NewEncoder(w).Encode(map[string]any{"revoked": true})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/auth/providers":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"providers": []any{
					map[string]any{"provider": "anthropic", "status": "connected", "account": "personal", "opt_in_autonomous": true},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := map[string]string{"AO_URL": srv.URL}

	// All 9 session subcommands
	cases := []struct {
		argv []string
		want string
	}{
		{[]string{"session", "create", "--profile", "dev", "--workspace", "git://org/repo", "--binding", "files://docs:ro:/docs", "--no-nested", "--idle-timeout", "600", "--scope", "repo:read"}, "Created session sess-42"},
		{[]string{"session", "list", "--all"}, "sess-42"},
		{[]string{"session", "get", "sess-42"}, "Session sess-42: status=running"},
		{[]string{"session", "checkpoint", "sess-42", "--hibernate"}, "hibernated (checkpoint=ckpt-1)"},
		{[]string{"session", "stop", "sess-42", "--reason", "done"}, "Stopped session sess-42"},
		{[]string{"session", "delete", "sess-42"}, "Deleted session sess-42"},
		{[]string{"session", "grant", "sess-42", "--kind", "path", "--target", "deploy/", "--ttl", "300"}, `Granted path "deploy/" on sess-42`},
		{[]string{"session", "attach", "sess-42", "--prompt", "hi", "--no-follow"}, "Prompt completed on sess-42"},
		{[]string{"session", "attach", "sess-42", "--no-follow"}, "[ended] sess-42"},
		{[]string{"session", "models", "--profile", "dev"}, "claude-sonnet"},
	}
	for _, tc := range cases {
		code, out, errOut := runCLI(t, tc.argv, env, nil)
		if code != ExitOK || !strings.Contains(out, tc.want) {
			t.Fatalf("argv=%v failed: code=%d out=%q err=%q (want %q)", tc.argv, code, out, errOut, tc.want)
		}
	}

	// Auth subcommands (connect with --credential-file, status, revoke)
	credFile := filepath.Join(t.TempDir(), "cred.txt")
	if err := os.WriteFile(credFile, []byte("cred-from-file\n"), 0o600); err != nil {
		t.Fatalf("write cred file: %v", err)
	}
	code, out, errOut := runCLI(t, []string{"auth", "connect", "anthropic", "--credential-file", credFile, "--account", "personal", "--opt-in-autonomous"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Connected provider anthropic") {
		t.Fatalf("auth connect failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = runCLI(t, []string{"auth", "status"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "anthropic") || !strings.Contains(out, "yes") {
		t.Fatalf("auth status failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = runCLI(t, []string{"auth", "revoke", "anthropic"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Revoked provider anthropic") {
		t.Fatalf("auth revoke failed: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestLoginViaControlPlaneDiscoveryAndCLIMCPServe(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	fixedNow := time.Unix(1_750_000_000, 0)
	var srvURL string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/mode":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"oidc_issuer":    srvURL,
				"oidc_client_id": "ao-cli",
			})
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                        srvURL,
				"token_endpoint":                srvURL + "/token",
				"device_authorization_endpoint": srvURL + "/device",
				"jwks_uri":                      srvURL + "/jwks",
			})
		case "/jwks":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{rsaPublicJWK(&priv.PublicKey, "k1")}})
		case "/device":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"device_code":      "dc-1",
				"user_code":        "WXYZ-1234",
				"verification_uri": srvURL + "/verify",
				"expires_in":       300,
				"interval":         1,
			})
		case "/token":
			tok := signTestRS256JWT(t, priv, "k1", map[string]any{
				"iss":                srvURL,
				"aud":                "ao-cli",
				"sub":                "u-1",
				"preferred_username": "dev-op",
				"iat":                fixedNow.Unix(),
				"exp":                fixedNow.Add(1 * time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{"id_token": tok, "token_type": "Bearer", "expires_in": 3600})
		case "/mcp/remote":
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req["id"],
				"result":  map[string]any{"ok": true},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	credsFile := filepath.Join(t.TempDir(), "credentials.json")
	env := map[string]string{
		"AO_CREDENTIALS_FILE": credsFile,
		"HOME":                t.TempDir(),
		"XDG_CONFIG_HOME":     t.TempDir(),
	}

	// 1. ao login discovers issuer from --url /api/auth/mode and saves 0600 credentials.
	code, out, errOut := runCLI(t, []string{"login", "--url", srv.URL, "--json"}, env, nil)
	if code != ExitOK || !strings.Contains(out, `"username": "dev-op"`) {
		t.Fatalf("ao login failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 2. ao login --status reports signed in without printing tokens.
	code, out, errOut = runCLI(t, []string{"login", "--status"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "Signed in as dev-op") {
		t.Fatalf("ao login --status failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 3. ao mcp-serve uses the stored credentials automatically!
	code, out, errOut = runCLI(t, []string{"mcp-serve", "--transport", "stdio", "--url", srv.URL}, env, &Options{
		Stdin: strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}` + "\n"),
	})
	if code != ExitOK || !strings.Contains(out, `"ok":true`) {
		t.Fatalf("ao mcp-serve failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 4. Help output exits 0 cleanly.
	code, out, _ = runCLI(t, []string{"help"}, env, nil)
	if code != ExitOK || !strings.Contains(out, "mcp-serve") {
		t.Fatalf("ao help failed: code=%d out=%q", code, out)
	}

	// 5. ao login --token saves static token safely with 0600 permissions.
	tokCreds := filepath.Join(t.TempDir(), "tok-creds.json")
	code, out, errOut = runCLI(t, []string{"login", "--token", "static-op-tok", "--credentials-file", tokCreds, "--json"}, nil, nil)
	if code != ExitOK || !strings.Contains(out, `"flow": "token"`) || strings.Contains(out, "static-op-tok") {
		t.Fatalf("ao login --token failed: code=%d out=%q err=%q", code, out, errOut)
	}
	info, err := os.Stat(tokCreds)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 perms on token credentials, err=%v mode=%v", err, info)
	}
}

func TestCLIACPProxyEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer proxy-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + computeWSAccept(secKey) + "\r\n\r\n")
		_ = rw.Flush()
		op, data, err := readClientWSFrame(rw.Reader)
		if err != nil || op != wsOpText {
			return
		}
		var req map[string]any
		_ = json.Unmarshal(data, &req)
		reply, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{"pong": true}})
		_ = writeServerWSFrame(conn, true, wsOpText, reply)
	}))
	defer srv.Close()

	code, out, errOut := runCLI(t, []string{"acp-proxy", "--url", srv.URL, "--token", "proxy-tok"}, nil, &Options{
		Stdin:        strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"ping"}` + "\n"),
		DrainTimeout: 2 * time.Second,
	})
	if code != ExitOK || !strings.Contains(out, `"pong":true`) {
		t.Fatalf("ao acp-proxy failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Unauthorized WS handshake maps to ExitAuth (3).
	code, _, _ = runCLI(t, []string{"acp-proxy", "--url", srv.URL, "--token", "wrong"}, nil, &Options{
		Stdin: strings.NewReader(""),
	})
	if code != ExitAuth {
		t.Fatalf("expected ExitAuth (3) on 401 WS handshake, got %d", code)
	}
}

func TestLoginNestedAuthModeDiscoveryAndDexDeviceFlow(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	fixedNow := time.Unix(1_750_000_000, 0)

	// Unit check of discoverOIDCFromAuthMode preference rules.
	d := discoverOIDCFromAuthMode(map[string]any{
		"mode": "oidc",
		"oidc": map[string]any{
			"issuer":           "http://dex.localhost:5556/dex/",
			"client_id":        "ao-workbench",
			"device_client_id": "ao-cli",
			"scopes":           []any{"openid", "profile", "email", "groups"},
			"device_scopes":    []any{"openid", "profile", "email", "urn:zitadel:iam:org:project:roles"},
			"roles_claim":      "urn:zitadel:iam:org:project:roles",
			"org_id_claim":     "urn:zitadel:iam:user:resourceowner:id",
		},
	}, "device")
	if d.issuer != "http://dex.localhost:5556/dex" || d.clientID != "ao-cli" || d.scopes != "openid profile email urn:zitadel:iam:org:project:roles" || d.rolesClaim != "urn:zitadel:iam:org:project:roles" || d.orgIDClaim != "urn:zitadel:iam:user:resourceowner:id" {
		t.Fatalf("device discovery = %+v", d)
	}
	d = discoverOIDCFromAuthMode(map[string]any{
		"oidc": map[string]any{
			"issuer":    "http://dex.localhost:5556/dex",
			"client_id": "ao-workbench",
		},
	}, "device")
	if d.issuer != "http://dex.localhost:5556/dex" || d.clientID != "ao-workbench" {
		t.Fatalf("device fallback discovery = %+v", d)
	}
	d = discoverOIDCFromAuthMode(map[string]any{
		"oidc": map[string]any{
			"issuer":           "http://dex.localhost:5556/dex",
			"client_id":        "ao-workbench",
			"device_client_id": "ao-cli",
			"scopes":           []any{"openid", "profile", "email"},
			"device_scopes":    []any{"openid", "offline_access"},
		},
	}, "pkce")
	if d.issuer != "http://dex.localhost:5556/dex" || d.clientID != "ao-workbench" || d.scopes != "openid profile email" {
		t.Fatalf("pkce discovery = %+v", d)
	}

	// End-to-end ao login against nested /api/auth/mode + Dex v2.45+ RFC 8628 Device Flow
	// (public client with no client_secret, Dex-style name/email/groups claims).
	var dexURL string
	var gotDeviceClientID, gotTokenClientID, gotTokenSecret string
	dexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/dex/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                        dexURL + "/dex",
				"token_endpoint":                dexURL + "/dex/token",
				"device_authorization_endpoint": dexURL + "/dex/device/code",
				"jwks_uri":                      dexURL + "/dex/keys",
			})
		case "/dex/keys":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{rsaPublicJWK(&priv.PublicKey, "dex-k1")}})
		case "/dex/device/code":
			_ = r.ParseForm()
			gotDeviceClientID = r.Form.Get("client_id")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"device_code":               "dex-dev-code",
				"user_code":                 "DEX1-2345",
				"verification_uri":          dexURL + "/dex/device",
				"verification_uri_complete": dexURL + "/dex/device?user_code=DEX1-2345",
				"expires_in":                600,
				"interval":                  1,
			})
		case "/dex/token":
			_ = r.ParseForm()
			gotTokenClientID = r.Form.Get("client_id")
			gotTokenSecret = r.Form.Get("client_secret")
			tok := signTestRS256JWT(t, priv, "dex-k1", map[string]any{
				"iss":    dexURL + "/dex",
				"aud":    gotTokenClientID,
				"sub":    "Cg1hcHByb3Zlci0xEgVsb2NhbA",
				"name":   "Approver User",
				"email":  "approver@example.local",
				"groups": []string{"ao-operators", "ao-planners", "ao-approvers"},
				"iat":    fixedNow.Unix(),
				"exp":    fixedNow.Add(1 * time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "dex-access-tok",
				"id_token":     tok,
				"token_type":   "bearer",
				"expires_in":   3600,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer dexSrv.Close()
	dexURL = dexSrv.URL

	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/auth/mode" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"mode":         "oidc",
				"oidc_enabled": true,
				"oidc": map[string]any{
					"issuer":           dexURL + "/dex",
					"client_id":        "ao-workbench",
					"device_client_id": "ao-cli",
					"device_flow":      true,
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer cpSrv.Close()

	credsFile := filepath.Join(t.TempDir(), "dex-creds.json")
	code, out, errOut := runCLI(t, []string{"login", "--url", cpSrv.URL, "--credentials-file", credsFile, "--json"}, nil, &Options{
		Now: func() time.Time { return fixedNow },
	})
	if code != ExitOK {
		t.Fatalf("ao login nested discovery failed: code=%d out=%q err=%q", code, out, errOut)
	}
	if gotDeviceClientID != "ao-cli" || gotTokenClientID != "ao-cli" || gotTokenSecret != "" {
		t.Fatalf("device flow params = (dev=%q, tok=%q, secret=%q), want (ao-cli, ao-cli, empty)", gotDeviceClientID, gotTokenClientID, gotTokenSecret)
	}
	creds, ok := LoadCredentials(credsFile)
	if !ok {
		t.Fatal("LoadCredentials returned ok=false")
	}
	if creds.ClientID != "ao-cli" || creds.Username != "Approver User" || creds.Email != "approver@example.local" {
		t.Fatalf("saved creds = %+v, want client_id=ao-cli username='Approver User'", creds)
	}

	// Confidential client with --client-secret passes client_secret cleanly.
	code, out, errOut = runCLI(t, []string{"login", "--url", cpSrv.URL, "--client-secret", "dex-secret", "--credentials-file", credsFile, "--json"}, nil, &Options{
		Now: func() time.Time { return fixedNow },
	})
	if code != ExitOK || gotTokenSecret != "dex-secret" {
		t.Fatalf("confidential ao login failed: code=%d secret=%q out=%q err=%q", code, gotTokenSecret, out, errOut)
	}
}

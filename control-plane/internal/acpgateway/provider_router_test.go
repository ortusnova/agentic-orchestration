package acpgateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// fakeOpenBaoServer implements OpenBao KV v2 GET/POST (with CAS) and LIST for
// per-user users/<uid>/<provider> credential hydration and write-back tests.
type fakeOpenBaoServer struct {
	srv   *httptest.Server
	token string

	mu       sync.Mutex
	secrets  map[string]*fakeOpenBaoEntry // key: "uid/provider"
	reads    int
	writes   int
	casFails int
}

type fakeOpenBaoEntry struct {
	version int
	data    map[string]any
}

func newFakeOpenBaoServer(t *testing.T, token string) *fakeOpenBaoServer {
	t.Helper()
	fb := &fakeOpenBaoServer{
		token:   token,
		secrets: make(map[string]*fakeOpenBaoEntry),
	}
	fb.srv = httptest.NewServer(http.HandlerFunc(fb.serveHTTP))
	t.Cleanup(fb.srv.Close)
	return fb
}

func (f *fakeOpenBaoServer) PutForTenant(tenantID, uid, provider string, data map[string]any) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := tenantID + "/users/" + uid + "/" + provider
	ver := 1
	if cur, ok := f.secrets[key]; ok {
		ver = cur.version + 1
	}
	cp := make(map[string]any, len(data))
	maps.Copy(cp, data)
	f.secrets[key] = &fakeOpenBaoEntry{version: ver, data: cp}
	return ver
}

func (f *fakeOpenBaoServer) GetForTenant(tenantID, uid, provider string) (*fakeOpenBaoEntry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.secrets[tenantID+"/users/"+uid+"/"+provider]
	if !ok {
		return nil, false
	}
	cp := make(map[string]any, len(e.data))
	maps.Copy(cp, e.data)
	return &fakeOpenBaoEntry{version: e.version, data: cp}, true
}

func (f *fakeOpenBaoServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Vault-Token") != f.token {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	// List: GET /v1/secret/metadata/tenants/<tenant>/users/<uid>?list=true
	// Delete metadata (revoke): DELETE /v1/secret/metadata/tenants/<tenant>/users/<uid>/<provider>
	if rawRest, ok := strings.CutPrefix(r.URL.Path, "/v1/secret/metadata/tenants/"); ok {
		rest := strings.Trim(rawRest, "/")
		if r.Method == http.MethodDelete {
			f.mu.Lock()
			_, existed := f.secrets[rest]
			delete(f.secrets, rest)
			f.mu.Unlock()
			if !existed {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Query().Get("list") == "true" {
			prefix := rest + "/"
			f.mu.Lock()
			var keys []string
			for k := range f.secrets {
				if prov, ok := strings.CutPrefix(k, prefix); ok {
					keys = append(keys, prov)
				}
			}
			f.mu.Unlock()
			if len(keys) == 0 {
				http.NotFound(w, r)
				return
			}
			slices.Sort(keys)
			writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{"keys": keys}})
			return
		}
		http.NotFound(w, r)
		return
	}

	const dataPrefix = "/v1/secret/data/tenants/"
	if !strings.HasPrefix(r.URL.Path, dataPrefix) {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, dataPrefix)

	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		f.reads++
		e, ok := f.secrets[key]
		if !ok {
			f.mu.Unlock()
			http.NotFound(w, r)
			return
		}
		cp := make(map[string]any, len(e.data))
		maps.Copy(cp, e.data)
		ver := e.version
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{
			"data": map[string]any{
				"data":     cp,
				"metadata": map[string]any{"version": ver},
			},
		})
	case http.MethodPost:
		var req struct {
			Options *struct {
				CAS *int `json:"cas"`
			} `json:"options"`
			Data map[string]any `json:"data"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		curVer := 0
		if cur, ok := f.secrets[key]; ok {
			curVer = cur.version
		}
		if req.Options != nil && req.Options.CAS != nil && *req.Options.CAS != curVer {
			f.casFails++
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"errors": []string{fmt.Sprintf("check-and-set parameter did not match the current version (%d != %d)", *req.Options.CAS, curVer)},
			})
			return
		}
		newVer := curVer + 1
		f.secrets[key] = &fakeOpenBaoEntry{version: newVer, data: req.Data}
		f.writes++
		writeJSON(w, http.StatusOK, map[string]any{
			"data": map[string]any{"version": newVer},
		})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// fakePoolDriver implements ACPAgentDriver for deterministic multiplexed
// acp-sub pool, multi-user isolation, and cross-adapter fallback tests.
type fakePoolDriver struct {
	name string

	mu        sync.Mutex
	spawns    int
	started   []DriverStartOptions
	instances []*fakePoolSession
	onPrompt  func(inst *fakePoolSession, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error)
}

type fakePoolSession struct {
	driver         *fakePoolDriver
	opts           DriverStartOptions
	pid            int
	mu             sync.Mutex
	sessSeq        int
	sessions       map[string]acpclient.NewSessionOptions
	closedSessions []string
	prompts        []acpclient.PromptRequest
	stopped        bool
}

func (d *fakePoolDriver) Name() string                      { return d.name }
func (d *fakePoolDriver) ValidateAgent(_ AgentConfig) error { return nil }

func (d *fakePoolDriver) Start(_ context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	d.mu.Lock()
	d.spawns++
	pid := 40000 + d.spawns
	d.started = append(d.started, opts)
	inst := &fakePoolSession{
		driver:   d,
		opts:     opts,
		pid:      pid,
		sessions: make(map[string]acpclient.NewSessionOptions),
	}
	d.instances = append(d.instances, inst)
	d.mu.Unlock()
	return inst, nil
}

func (s *fakePoolSession) Initialize(_ context.Context) (acpclient.InitializeResult, error) {
	return acpclient.InitializeResult{
		ProtocolVersion: 1,
		AgentInfo:       acpclient.AgentInfo{Name: s.driver.name, Version: "1"},
		AgentCapabilities: acpclient.AgentCapabilities{
			MCPCapabilities: acpclient.MCPCapabilities{HTTP: true},
		},
	}, nil
}

func (s *fakePoolSession) NewSession(_ context.Context, opts acpclient.NewSessionOptions) (acpclient.SessionInfo, error) {
	s.mu.Lock()
	s.sessSeq++
	sid := fmt.Sprintf("pool-%d-sess-%d", s.pid, s.sessSeq)
	s.sessions[sid] = opts
	s.mu.Unlock()
	return acpclient.SessionInfo{SessionID: sid}, nil
}

func (s *fakePoolSession) SetModel(_ context.Context, _, _ string) error { return nil }
func (s *fakePoolSession) SetConfigOption(_ context.Context, _, id, val string) ([]acpclient.ConfigOption, error) {
	return []acpclient.ConfigOption{{ID: id, CurrentValue: val}}, nil
}

func (s *fakePoolSession) StartPrompt(_ context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	s.mu.Lock()
	s.prompts = append(s.prompts, req)
	s.mu.Unlock()
	ch := make(chan acpclient.PromptOutcome, 1)
	go func() {
		if s.driver.onPrompt != nil {
			res, err := s.driver.onPrompt(s, req, onUpdate)
			ch <- acpclient.PromptOutcome{Result: res, Err: err}
			return
		}
		raw, _ := json.Marshal(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "ok:" + s.opts.HomeDirOverride},
			"usage":         map[string]any{"input_tokens": 100, "output_tokens": 50},
		})
		if onUpdate != nil {
			onUpdate(acpclient.SessionUpdate{SessionID: req.SessionID, Kind: "agent_message_chunk", Raw: raw})
		}
		ch <- acpclient.PromptOutcome{Result: acpclient.PromptResult{StopReason: "end_turn"}}
	}()
	return ch, nil
}

func (s *fakePoolSession) Prompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	ch, err := s.StartPrompt(ctx, req, onUpdate)
	if err != nil {
		return acpclient.PromptResult{}, err
	}
	out := <-ch
	return out.Result, out.Err
}

func (s *fakePoolSession) Cancel(_ string) error { return nil }
func (s *fakePoolSession) CloseSession(_ context.Context, sid string) error {
	s.mu.Lock()
	s.closedSessions = append(s.closedSessions, sid)
	s.mu.Unlock()
	return nil
}
func (s *fakePoolSession) PID() int               { return s.pid }
func (s *fakePoolSession) DeniedRequests() int64  { return 0 }
func (s *fakePoolSession) AllowedRequests() int64 { return 0 }
func (s *fakePoolSession) Close() error           { return s.Stop() }
func (s *fakePoolSession) Stop() error {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	return nil
}

func TestOpenBaoHydrationAndVersionedCASWriteBack(t *testing.T) {
	// Reject plain http:// when AllowHTTP is false.
	if err := (OpenBaoConfig{Addr: "http://bao.internal:8200", TokenFile: "/tmp/tok"}).Validate(); err == nil {
		t.Fatal("expected plain http OpenBao addr without allow_http to fail closed")
	}

	bao := newFakeOpenBaoServer(t, "s.bao-test-token")
	bao.PutForTenant("tenant-test", "alice", "agy", map[string]any{
		"files": map[string]any{
			".gemini/oauth_creds.json": `{"access_token":"tok-v1","refresh_token":"ref-v1"}`,
		},
		"env": map[string]any{
			"AGY_ACCOUNT_HINT": "alice-sub",
		},
		"allow_delegation": false,
	})

	credBase := filepath.Join(t.TempDir(), "emptydir-creds")
	store, err := NewOpenBaoCredentialStore(OpenBaoConfig{
		Addr:             bao.srv.URL,
		Token:            secret.New("s.bao-test-token"),
		AllowHTTP:        true,
		HydrationBaseDir: credBase,
	}, nil)
	if err != nil {
		t.Fatalf("NewOpenBaoCredentialStore: %v", err)
	}

	// Path traversal UIDs/providers fail closed.
	if _, err := store.HydrateForTenant(context.Background(), "tenant-test", "../bob", "agy"); err == nil {
		t.Fatal("expected path traversal uid to fail closed")
	}

	cred, err := store.HydrateForTenant(context.Background(), "tenant-test", "alice", "agy")
	if err != nil {
		t.Fatalf("Hydrate(alice, agy): %v", err)
	}
	if cred.Version() != 1 {
		t.Fatalf("initial version = %d, want 1", cred.Version())
	}
	if cred.Env["AGY_ACCOUNT_HINT"] != "alice-sub" {
		t.Fatalf("hydrated env = %+v", cred.Env)
	}
	credFile := filepath.Join(cred.Dir, ".gemini", "oauth_creds.json")
	info, err := os.Stat(credFile)
	if err != nil {
		t.Fatalf("stat hydrated file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("hydrated file mode = %o, want 0600", info.Mode().Perm())
	}

	// No change -> SyncWriteBack is a no-op.
	if wrote, err := store.SyncWriteBack(context.Background(), cred); err != nil || wrote {
		t.Fatalf("SyncWriteBack(unchanged) = (%v, %v), want (false, nil)", wrote, err)
	}

	// Simulate in-process OAuth refresh updating oauth_creds.json on disk.
	if err := os.WriteFile(credFile, []byte(`{"access_token":"tok-v2","refresh_token":"ref-v2"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	wrote, err := store.SyncWriteBack(context.Background(), cred)
	if err != nil || !wrote {
		t.Fatalf("SyncWriteBack(refreshed) = (%v, %v), want (true, nil)", wrote, err)
	}
	if cred.Version() != 2 {
		t.Fatalf("version after CAS writeback = %d, want 2", cred.Version())
	}
	entry, ok := bao.GetForTenant("tenant-test", "alice", "agy")
	if !ok || entry.version != 2 || entry.data["access_token"] != "tok-v2" || entry.data["refresh_token"] != "ref-v2" {
		t.Fatalf("OpenBao entry after writeback = %+v", entry)
	}

	// Simulate concurrent sibling replica updating OpenBao to version 3 -> local
	// write-back must fail closed with ErrOpenBaoCASConflict instead of clobbering.
	bao.PutForTenant("tenant-test", "alice", "agy", map[string]any{
		"files": map[string]any{
			".gemini/oauth_creds.json": `{"access_token":"tok-v3-sibling","refresh_token":"ref-v3"}`,
		},
	})
	if err := os.WriteFile(credFile, []byte(`{"access_token":"tok-stale","refresh_token":"ref-stale"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SyncWriteBack(context.Background(), cred); !errors.Is(err, ErrOpenBaoCASConflict) {
		t.Fatalf("SyncWriteBack(stale cas) err = %v, want ErrOpenBaoCASConflict", err)
	}

	// Cleanup wipes pod-local emptyDir completely.
	dir := cred.Dir
	if err := cred.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("expected hydrated emptyDir %s to be deleted after Cleanup", dir)
	}
}

func TestACPSubMultiplexedPoolIsolationIdleReapAndRecycling(t *testing.T) {
	bao := newFakeOpenBaoServer(t, "s.bao-pool-tok")
	bao.PutForTenant("tenant-test", "alice", "agy", map[string]any{
		"files": map[string]any{"oauth_creds.json": `{"access_token":"alice-v1"}`},
	})
	bao.PutForTenant("tenant-test", "bob", "agy", map[string]any{
		"files": map[string]any{"oauth_creds.json": `{"access_token":"bob-v1"}`},
	})

	store, err := NewOpenBaoCredentialStore(OpenBaoConfig{
		Addr:             bao.srv.URL,
		Token:            secret.New("s.bao-pool-tok"),
		AllowHTTP:        true,
		HydrationBaseDir: filepath.Join(t.TempDir(), "creds"),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var nowMu sync.Mutex
	now := time.Date(2026, 12, 12, 22, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	pool := NewACPSubPool(context.Background(), t.TempDir(), func() *OpenBaoCredentialStore { return store }, nowFn, nil)
	defer pool.Close()

	drv := &fakePoolDriver{name: DriverNameAgy}
	agentCfg := AgentConfig{
		Name:        "agy",
		Provider:    "agy",
		Driver:      DriverNameAgy,
		Adapter:     AdapterTypeACPSub,
		Scope:       ScopePersonal,
		Multiplexed: true,
		IdleTimeout: 5 * time.Minute,
		MaxUptime:   30 * time.Minute,
		MaxSessions: 2,
	}

	// 1. Two concurrent sessions for (alice, agy) multiplex onto ONE subprocess.
	l1, err := pool.AcquireForTenant(context.Background(), "tenant-test", "alice", agentCfg, drv, "")
	if err != nil {
		t.Fatalf("Acquire alice #1: %v", err)
	}
	l2, err := pool.AcquireForTenant(context.Background(), "tenant-test", "alice", agentCfg, drv, "")
	if err != nil {
		t.Fatalf("Acquire alice #2: %v", err)
	}
	if l1.Agent().PID() != l2.Agent().PID() {
		t.Fatalf("expected 1 multiplexed subprocess for (alice, agy), got PIDs %d and %d", l1.Agent().PID(), l2.Agent().PID())
	}

	// Verify per-session MultiPermissionRouter isolation across multiplexed sessions.
	var scopeA, scopeB PermissionScope
	scopeA.Set("sess-a", []acpclient.MCPServer{{Name: SandboxMCPName}, {Name: "mcp-a"}})
	scopeB.Set("sess-b", []acpclient.MCPServer{{Name: SandboxMCPName}, {Name: "mcp-b"}})
	l1.RegisterPermissionScope("sess-a", &scopeA)
	l2.RegisterPermissionScope("sess-b", &scopeB)

	permFn := drv.started[0].PermissionHandler
	mkReq := func(sid, srv, tool string) acpclient.PermissionRequest {
		raw, _ := json.Marshal(map[string]any{"ServerName": srv, "ToolName": tool, "Arguments": map[string]any{}})
		return acpclient.PermissionRequest{
			SessionID: sid,
			ToolCall:  acpclient.PermissionToolCall{Name: "call_mcp_tool", Kind: "execute", RawInput: raw},
			Options:   []acpclient.PermissionOption{{OptionID: "allow", Kind: "allow_once"}},
		}
	}
	if permFn(mkReq("sess-a", "mcp-a", "ping")) != acpclient.PermissionAllowOnce {
		t.Fatal("sess-a should be allowed to call its own mcp-a")
	}
	if permFn(mkReq("sess-a", "mcp-b", "ping")) != acpclient.PermissionDeny {
		t.Fatal("sess-a must be DENIED fail-closed from calling sess-b's mcp-b")
	}

	// 2. Concurrent session for (bob, agy) spawns an ISOLATED subprocess & emptyDir.
	lb, err := pool.AcquireForTenant(context.Background(), "tenant-test", "bob", agentCfg, drv, "")
	if err != nil {
		t.Fatalf("Acquire bob: %v", err)
	}
	if lb.Agent().PID() == l1.Agent().PID() {
		t.Fatal("bob MUST NOT share alice's acp-sub subprocess")
	}
	if lb.Credential().Dir == l1.Credential().Dir {
		t.Fatal("bob MUST NOT share alice's hydrated emptyDir")
	}

	// Simulate OAuth token refresh in alice's hydrated emptyDir before release.
	if err := os.WriteFile(filepath.Join(l1.Credential().Dir, "oauth_creds.json"), []byte(`{"access_token":"alice-v2"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Because MaxSessions=2 was reached on l2, releasing both l1 and l2 recycles
	// alice's first process and writes back refreshed OAuth credentials.
	l1.Release(context.Background(), false)
	l2.Release(context.Background(), false)

	entry, ok := bao.GetForTenant("tenant-test", "alice", "agy")
	if !ok || entry.version != 2 || entry.data["access_token"] != "alice-v2" {
		t.Fatalf("expected OpenBao writeback on release, got %+v", entry)
	}

	// 3. A 3rd session for alice spawns a fresh recycled process.
	l3, err := pool.AcquireForTenant(context.Background(), "tenant-test", "alice", agentCfg, drv, "")
	if err != nil {
		t.Fatalf("Acquire alice #3: %v", err)
	}
	if l3.Agent().PID() == l1.Agent().PID() {
		t.Fatalf("expected recycled subprocess after MaxSessions=2, got same PID %d", l3.Agent().PID())
	}
	l3.Release(context.Background(), false)
	lb.Release(context.Background(), false)

	// 4. Advance clock past IdleTimeout -> SweepIdle reaps both idle processes
	// and deletes their emptyDirs.
	aliceDir3 := l3.Credential().Dir
	bobDir := lb.Credential().Dir
	advance(6 * time.Minute)
	pool.SweepIdle(nowFn())

	stats := pool.Stats()
	if stats.ActiveProcesses != 0 {
		t.Fatalf("ActiveProcesses after idle reap = %d, want 0", stats.ActiveProcesses)
	}
	if stats.IdleReaped < 2 {
		t.Fatalf("IdleReaped = %d, want >= 2", stats.IdleReaped)
	}
	if stats.RecycledSessions < 1 {
		t.Fatalf("RecycledSessions = %d, want >= 1", stats.RecycledSessions)
	}
	if _, err := os.Stat(aliceDir3); !os.IsNotExist(err) {
		t.Fatalf("expected alice emptyDir %s removed after idle reap", aliceDir3)
	}
	if _, err := os.Stat(bobDir); !os.IsNotExist(err) {
		t.Fatalf("expected bob emptyDir %s removed after idle reap", bobDir)
	}
}

func TestUnifiedCatalogMultiUserIsolationAndDelegatedAutonomousOTLP(t *testing.T) {
	const controlToken = "ctrl-multiuser-test"

	bao := newFakeOpenBaoServer(t, "s.bao-multiuser")
	bao.PutForTenant("tenant-test", "alice", "agy", map[string]any{
		"files":            map[string]any{"oauth_creds.json": `{"access_token":"alice-agy"}`},
		"allow_delegation": false,
	})
	bao.PutForTenant("tenant-test", "alice", "claude-sub", map[string]any{
		"files":            map[string]any{"oauth.json": `{"access_token":"alice-claude"}`},
		"allow_delegation": false,
	})
	bao.PutForTenant("tenant-test", "bob", "agy", map[string]any{
		"files":                map[string]any{"oauth_creds.json": `{"access_token":"bob-agy"}`},
		"allow_delegation":     true,
		"delegated_principals": []any{"service:ao-dispatcher"},
	})
	bao.PutForTenant("tenant-test", "bob", "codex-sub", map[string]any{
		"files":            map[string]any{"oauth.json": `{"access_token":"bob-codex"}`},
		"allow_delegation": false,
	})

	// Fake OTLP collector capturing OpenObserve traces & metrics.
	var otlpMu sync.Mutex
	var otlpPayloads []string
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		otlpMu.Lock()
		otlpPayloads = append(otlpPayloads, string(b))
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	// Fake cp-egress serving org pi-http providers.
	fakeEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"stop_reason": "end_turn",
			"content":     []map[string]any{{"type": "text", "text": "org-anthropic-ok"}},
			"usage":       map[string]any{"input_tokens": 42, "output_tokens": 18},
		})
	}))
	defer fakeEgress.Close()

	// Fake sandboxmcp (gVisor HTTP).
	sandboxSrv := newMockSandboxMCPServer(t, "sbx-tok-multi")
	defer sandboxSrv.Close()

	drivers := DefaultDrivers()
	agyDrv := &fakePoolDriver{name: DriverNameAgy}
	claudeDrv := &fakePoolDriver{name: DriverNameClaudeAgentACP}
	codexDrv := &fakePoolDriver{name: DriverNameCodex}
	drivers.Register(agyDrv)
	drivers.Register(claudeDrv)
	drivers.Register(codexDrv)

	rawPolicy := fmt.Sprintf(`{
		"default_policy": "default",
		"agents": {
			"agy": {
				"provider": "agy",
				"driver": "agy",
				"scope": "personal",
				"models": ["gemini-2.5-pro", "claude-sonnet-4"],
				"fallback_provider": "anthropic"
			},
			"claude-sub": {
				"provider": "claude-sub",
				"driver": "claude-agent-acp",
				"scope": "personal",
				"models": ["claude-sonnet-4"]
			},
			"codex-sub": {
				"provider": "codex-sub",
				"driver": "codex",
				"scope": "personal",
				"models": ["gpt-5-codex"]
			},
			"anthropic": {
				"provider": "anthropic",
				"driver": "pi-http",
				"scope": "org",
				"protocol": "anthropic-messages",
				"allowed_groups": ["eng"],
				"egress_url": %q,
				"models": ["claude-sonnet-4", "claude-opus-4"]
			},
			"openai": {
				"provider": "openai",
				"driver": "pi-http",
				"scope": "org",
				"protocol": "openai-chat",
				"allowed_groups": ["ml-team"],
				"egress_url": %q,
				"models": ["gpt-5"]
			}
		},
		"policies": {
			"default": {"agent": "agy", "model": "gemini-2.5-pro"}
		}
	}`, fakeEgress.URL, fakeEgress.URL)

	pol, err := ParsePolicy([]byte(rawPolicy), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
		OTLPEndpoint:            otlpSrv.URL,
		DeployEnv:               "dev",
		OpenBao: OpenBaoConfig{
			Addr:             bao.srv.URL,
			Token:            secret.New("s.bao-multiuser"),
			AllowHTTP:        true,
			HydrationBaseDir: filepath.Join(t.TempDir(), "creds"),
		},
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	// 1. Unified catalog for user:alice (groups=eng): sees her own agy + claude-sub +
	//    group-entitled org anthropic; NEVER sees bob's codex-sub or unentitled openai.
	fetchCatalog := func(headers map[string]string) (int, CatalogResponse) {
		req, _ := http.NewRequest(http.MethodGet, gwSrv.URL+PathProviders, nil)
		req.Header.Set("Authorization", "Bearer "+controlToken)
		req.Header.Set(HeaderTenantID, "tenant-test")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET /v1/providers: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		var cat CatalogResponse
		if resp.StatusCode == http.StatusOK {
			_ = json.NewDecoder(resp.Body).Decode(&cat)
		}
		return resp.StatusCode, cat
	}

	status, aliceCat := fetchCatalog(map[string]string{
		HeaderPrincipal:       "user:alice",
		HeaderPrincipalGroups: "eng",
	})
	if status != http.StatusOK {
		t.Fatalf("alice catalog status = %d, want 200", status)
	}
	if _, ok := aliceCat.Providers["agy"]; !ok {
		t.Fatalf("alice catalog missing personal agy: %+v", aliceCat.Providers)
	}
	if _, ok := aliceCat.Providers["claude-sub"]; !ok {
		t.Fatalf("alice catalog missing personal claude-sub: %+v", aliceCat.Providers)
	}
	if _, ok := aliceCat.Providers["anthropic"]; !ok {
		t.Fatalf("alice catalog missing group-entitled org anthropic: %+v", aliceCat.Providers)
	}
	if _, ok := aliceCat.Providers["codex-sub"]; ok {
		t.Fatalf("alice catalog MUST NOT expose bob's codex-sub: %+v", aliceCat.Providers)
	}
	if _, ok := aliceCat.Providers["openai"]; ok {
		t.Fatalf("alice catalog MUST NOT expose unentitled ml-team openai: %+v", aliceCat.Providers)
	}

	// 2. Cross-user impersonation attempts by user:alice fail closed with 403.
	for _, hdrs := range []map[string]string{
		{HeaderPrincipal: "user:alice", HeaderDelegatedBy: "user:bob"},
		{HeaderPrincipal: "user:alice", HeaderCredentialOwner: "user:bob"},
	} {
		st, _ := fetchCatalog(hdrs)
		if st != http.StatusForbidden {
			t.Fatalf("cross-user catalog %+v status = %d, want 403", hdrs, st)
		}
	}

	// 3. Autonomous service:ao-dispatcher with delegated_by: user:bob sees bob's opted-in
	//    agy only (NOT bob's non-opted-in codex-sub, NOT alice's claude-sub).
	status, delCat := fetchCatalog(map[string]string{
		HeaderPrincipal:   "service:ao-dispatcher",
		HeaderDelegatedBy: "user:bob",
	})
	if status != http.StatusOK {
		t.Fatalf("delegated catalog status = %d, want 200", status)
	}
	if _, ok := delCat.Providers["agy"]; !ok {
		t.Fatalf("delegated service:ao-dispatcher missing bob's opted-in agy: %+v", delCat.Providers)
	}
	if _, ok := delCat.Providers["codex-sub"]; ok {
		t.Fatalf("delegated service:ao-dispatcher MUST NOT see bob's non-opted-in codex-sub")
	}

	// 4. Session authorization checks:
	//    - alice accessing bob's credentials -> 403
	//    - alice accessing unentitled org provider openai -> 403
	//    - autonomous service:ao-dispatcher accessing non-opted-in codex-sub -> 403
	//    - autonomous service:other accessing bob's agy (not in delegated_principals) -> 403
	//    - autonomous without delegated_by accessing personal agy -> 403
	registerHTTP := func(dispatch, job string, attempt uint64) {
		if err := gw.sandboxes.RegisterHTTP(SandboxKey{TenantID: "tenant-test", DispatchID: dispatch, JobID: job, Attempt: attempt}, sandboxSrv.URL, "sbx-tok-multi", time.Hour); err != nil {
			t.Fatalf("RegisterHTTP: %v", err)
		}
	}
	dialWithHeaders := func(dispatch, job string, attempt uint64, extra map[string]string) (*SessionConn, error) {
		h := http.Header{
			"Authorization":  {"Bearer " + controlToken},
			HeaderTenantID:   {"tenant-test"},
			HeaderDispatchID: {dispatch},
			HeaderJobID:      {job},
			HeaderAttempt:    {fmt.Sprintf("%d", attempt)},
		}
		for k, v := range extra {
			h.Set(k, v)
		}
		return DialSession(context.Background(), gwSrv.URL+PathACPSession, h, nil)
	}

	deniedCases := []struct {
		name string
		hdrs map[string]string
	}{
		{"alice_impersonate_bob_delegated", map[string]string{HeaderPrincipal: "user:alice", HeaderDelegatedBy: "user:bob", HeaderProvider: "agy"}},
		{"alice_impersonate_bob_owner", map[string]string{HeaderPrincipal: "user:alice", HeaderCredentialOwner: "user:bob", HeaderProvider: "agy"}},
		{"alice_unentitled_org_group", map[string]string{HeaderPrincipal: "user:alice", HeaderPrincipalGroups: "eng", HeaderProvider: "openai"}},
		{"dispatcher_non_opted_in_codex", map[string]string{HeaderPrincipal: "service:ao-dispatcher", HeaderDelegatedBy: "user:bob", HeaderProvider: "codex-sub"}},
		{"unauthorized_service_delegation", map[string]string{HeaderPrincipal: "service:rogue", HeaderDelegatedBy: "user:bob", HeaderProvider: "agy"}},
		{"autonomous_missing_delegated_by", map[string]string{HeaderPrincipal: "service:ao-dispatcher", HeaderProvider: "agy"}},
	}
	for i, tc := range deniedCases {
		t.Run(tc.name, func(t *testing.T) {
			d := fmt.Sprintf("disp-deny-%d", i+1)
			registerHTTP(d, "JOB-DENY", uint64(i+1))
			conn, err := dialWithHeaders(d, "JOB-DENY", uint64(i+1), tc.hdrs)
			if err == nil {
				_ = conn.Close()
				t.Fatalf("%s: expected 403 refusal, got active session", tc.name)
			}
			var refused *SessionRefusedError
			if !errors.As(err, &refused) || refused.Status != http.StatusForbidden {
				t.Fatalf("%s: err = %v, want 403 SessionRefusedError", tc.name, err)
			}
		})
	}

	// 5. Authorized sessions:
	//    (a) user:alice runs on her own agy subscription
	//    (b) user:alice runs on group-entitled org anthropic (pi-http)
	//    (c) autonomous service:ao-dispatcher runs with delegated_by: user:bob on bob's opted-in agy
	runSimpleSession := func(dispatch, job string, attempt uint64, extra map[string]string) string {
		registerHTTP(dispatch, job, attempt)
		conn, err := dialWithHeaders(dispatch, job, attempt, extra)
		if err != nil {
			t.Fatalf("DialSession(%s): %v", dispatch, err)
		}
		defer func() { _ = conn.Close() }()

		writeLine := func(v any) {
			b, _ := json.Marshal(v)
			_, _ = conn.Conn.Write(append(b, '\n'))
		}
		readUntilID := func(id string) string {
			var updates strings.Builder
			for {
				line, rerr := conn.Reader.ReadString('\n')
				if rerr != nil {
					t.Fatalf("read response %s: %v", id, rerr)
				}
				updates.WriteString(line)
				var env struct {
					ID json.RawMessage `json:"id"`
				}
				if json.Unmarshal([]byte(line), &env) == nil && strings.TrimSpace(string(env.ID)) == id {
					return updates.String()
				}
			}
		}
		writeLine(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
		readUntilID("1")
		writeLine(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": GuestWorkspace}})
		newResp := readUntilID("2")
		var newParsed struct {
			Result struct {
				SessionID string `json:"sessionId"`
			} `json:"result"`
		}
		_ = json.Unmarshal([]byte(newResp), &newParsed)
		writeLine(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": newParsed.Result.SessionID, "text": "hello"}})
		out := readUntilID("3")
		writeLine(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": newParsed.Result.SessionID}})
		readUntilID("4")
		return out
	}

	aliceOut := runSimpleSession("disp-alice-agy", "JOB-A1", 1, map[string]string{
		HeaderPrincipal:       "user:alice",
		HeaderPrincipalGroups: "eng",
		HeaderProvider:        "agy",
	})
	if !strings.Contains(aliceOut, "/alice/") {
		t.Fatalf("expected alice session to use alice's hydrated emptyDir, got %s", aliceOut)
	}

	aliceOrgOut := runSimpleSession("disp-alice-ant", "JOB-A2", 1, map[string]string{
		HeaderPrincipal:       "user:alice",
		HeaderPrincipalGroups: "eng",
		HeaderProvider:        "anthropic",
		HeaderModelRequest:    "claude-sonnet-4",
	})
	if !strings.Contains(aliceOrgOut, "org-anthropic-ok") {
		t.Fatalf("expected alice org anthropic session to complete via pi-http, got %s", aliceOrgOut)
	}

	delegatedOut := runSimpleSession("disp-del-bob", "JOB-DEL1", 1, map[string]string{
		HeaderPrincipal:   "service:ao-dispatcher",
		HeaderDelegatedBy: "user:bob",
		HeaderProvider:    "agy",
	})
	if !strings.Contains(delegatedOut, "/bob/") {
		t.Fatalf("expected delegated run to use bob's hydrated emptyDir, got %s", delegatedOut)
	}

	// Flush OTLP exporter and verify OpenObserve attribution carries principal & delegated_by.
	gw.Close()
	otlpMu.Lock()
	joinedOTLP := strings.Join(otlpPayloads, "\n")
	otlpMu.Unlock()
	for _, want := range []string{
		`"principal"`, `"user:alice"`,
		`"service:ao-dispatcher"`, `"delegated_by"`, `"user:bob"`,
		`"session.mode"`, `"interactive"`, `"autonomous"`,
		`"acp.provider"`, `"acp.adapter"`, `"pi-http"`, `"acp-sub"`,
	} {
		if !strings.Contains(joinedOTLP, want) {
			t.Errorf("OTLP telemetry missing %s", want)
		}
	}
}

func TestMultiplexedPiHTTPWithFakeCPEgressAndSandboxMCP(t *testing.T) {
	const (
		controlToken = "ctrl-pi-http"
		sandboxTok   = "secret-sandbox-token-never-leaked"
	)

	// Fake sandboxmcp exposing strictly the 5 canonical sandbox tools.
	var sandboxCalls atomic.Int64
	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+sandboxTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "initialize":
			writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"protocolVersion": "2024-11-05"}})
		case "tools/list":
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "read_file", "description": "Read sandbox file", "inputSchema": map[string]any{"type": "object"}},
						{"name": "run_command", "description": "Run sandbox cmd", "inputSchema": map[string]any{"type": "object"}},
					},
				},
			})
		case "tools/call":
			sandboxCalls.Add(1)
			path, _ := req.Params.Arguments["path"].(string)
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": "sandbox-file-content:" + path}},
				},
			})
		}
	}))
	defer sandboxSrv.Close()

	// Session-scoped external MCP server.
	extMCPSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Ext-Secret") != "ext-secret-123" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "initialize":
			writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
		case "tools/list":
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"tools": []map[string]any{{"name": "status", "description": "Control-plane status"}}},
			})
		case "tools/call":
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": "ext-mcp-ok"}}},
			})
		}
	}))
	defer extMCPSrv.Close()

	// Fake cp-egress: verifies ZERO host tools exist, strictly sandboxmcp +
	// session-scoped MCPs are exposed, sandbox_token is never leaked, and drives
	// a tool call + attempted host bash call (which must be denied fail-closed).
	var egressMu sync.Mutex
	var egressCalls int
	var hostToolDeniedObserved bool
	var leakedSecret bool
	fakeEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), sandboxTok) || strings.Contains(string(raw), "ext-secret-123") {
			egressMu.Lock()
			leakedSecret = true
			egressMu.Unlock()
		}
		var body struct {
			Model    string          `json:"model"`
			Messages []piChatMessage `json:"messages"`
			Tools    []struct {
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		}
		_ = json.Unmarshal(raw, &body)

		// Verify host tools (bash/read/write/edit) are NOT advertised.
		for _, tool := range body.Tools {
			switch tool.Function.Name {
			case "bash", "read", "write", "edit", "grep", "find", "ls":
				t.Errorf("host tool %q was advertised to LLM!", tool.Function.Name)
			}
		}

		egressMu.Lock()
		egressCalls++
		egressMu.Unlock()

		// Check if tool results are already in conversation history.
		var sawSandboxResult bool
		for _, m := range body.Messages {
			if m.Role == "tool" {
				txt, _ := m.Content.(string)
				if strings.Contains(txt, "sandbox-file-content:README.md") {
					sawSandboxResult = true
				}
				if strings.Contains(txt, "host tools are disabled") {
					egressMu.Lock()
					hostToolDeniedObserved = true
					egressMu.Unlock()
				}
			}
		}

		if !sawSandboxResult {
			// Step 1: request a valid sandboxmcp tool call AND an illegal host "bash" tool call.
			writeJSON(w, http.StatusOK, map[string]any{
				"choices": []map[string]any{{
					"finish_reason": "tool_calls",
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{
							{
								"id":   "tc-1",
								"type": "function",
								"function": map[string]any{
									"name":      "sandbox__read_file",
									"arguments": `{"path":"README.md"}`,
								},
							},
							{
								"id":   "tc-host-bash",
								"type": "function",
								"function": map[string]any{
									"name":      "bash",
									"arguments": `{"cmd":"cat /etc/passwd"}`,
								},
							},
						},
					},
				}},
				"usage": map[string]any{"prompt_tokens": 120, "completion_tokens": 30},
			})
			return
		}

		// Step 2: finish turn with result grounded in sandboxmcp output.
		writeJSON(w, http.StatusOK, map[string]any{
			"choices": []map[string]any{{
				"finish_reason": "stop",
				"message": map[string]any{
					"role":    "assistant",
					"content": "verified:sandbox-file-content:README.md",
				},
			}},
			"usage": map[string]any{"prompt_tokens": 200, "completion_tokens": 45},
		})
	}))
	defer fakeEgress.Close()

	rawPolicy := fmt.Sprintf(`{
		"default_policy": "http-default",
		"agents": {
			"openai-pi": {
				"provider": "openai",
				"driver": "pi-http",
				"scope": "org",
				"protocol": "openai-chat",
				"egress_url": %q,
				"models": ["gpt-5"],
				"max_concurrent_sessions": 8
			}
		},
		"policies": {
			"http-default": {"agent": "openai-pi", "model": "gpt-5"}
		}
	}`, fakeEgress.URL)

	pol, err := ParsePolicy([]byte(rawPolicy), DefaultDrivers())
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, DefaultDrivers()),
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	gw.sandboxes.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	// Run 3 concurrent multiplexed pi-http sessions simultaneously under -race.
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := range 3 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			disp := fmt.Sprintf("pi-disp-%d", idx+1)
			job := fmt.Sprintf("JOB-PI-%d", idx+1)
			if err := gw.sandboxes.RegisterHTTP(SandboxKey{TenantID: "tenant-test", DispatchID: disp, JobID: job, Attempt: 1}, sandboxSrv.URL, sandboxTok, time.Hour); err != nil {
				errs <- err
				return
			}
			conn, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
				"Authorization":    {"Bearer " + controlToken},
				HeaderTenantID:     {"tenant-test"},
				HeaderDispatchID:   {disp},
				HeaderJobID:        {job},
				HeaderAttempt:      {"1"},
				HeaderProvider:     {"openai"},
				HeaderModelRequest: {"gpt-5"},
				HeaderPrincipal:    {"user:alice"},
			}, nil)
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = conn.Close() }()

			writeLine := func(v any) {
				b, _ := json.Marshal(v)
				_, _ = conn.Conn.Write(append(b, '\n'))
			}
			readUntilID := func(id string) string {
				var sb strings.Builder
				for {
					line, rerr := conn.Reader.ReadString('\n')
					if rerr != nil {
						errs <- rerr
						return ""
					}
					sb.WriteString(line)
					var env struct {
						ID json.RawMessage `json:"id"`
					}
					if json.Unmarshal([]byte(line), &env) == nil && strings.TrimSpace(string(env.ID)) == id {
						return sb.String()
					}
				}
			}

			writeLine(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
			readUntilID("1")
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"id":      2,
				"method":  "session/new",
				"params": map[string]any{
					"cwd": GuestWorkspace,
					"mcpServers": []map[string]any{{
						"type":    "http",
						"name":    "control-tools",
						"url":     extMCPSrv.URL,
						"headers": []map[string]string{{"name": "X-Ext-Secret", "value": "ext-secret-123"}},
					}},
				},
			})
			newResp := readUntilID("2")
			var np struct {
				Result struct {
					SessionID string `json:"sessionId"`
				} `json:"result"`
			}
			_ = json.Unmarshal([]byte(newResp), &np)
			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"id":      3,
				"method":  "session/prompt",
				"params":  map[string]any{"sessionId": np.Result.SessionID, "text": "inspect README.md"},
			})
			promptOut := readUntilID("3")
			if !strings.Contains(promptOut, "verified:sandbox-file-content:README.md") {
				errs <- fmt.Errorf("session %d missing sandboxmcp answer: %s", idx, promptOut)
				return
			}
			writeLine(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": np.Result.SessionID}})
			readUntilID("4")
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent pi-http session error: %v", err)
	}

	if sandboxCalls.Load() != 3 {
		t.Fatalf("sandboxmcp calls = %d, want 3", sandboxCalls.Load())
	}
	egressMu.Lock()
	defer egressMu.Unlock()
	if egressCalls < 6 {
		t.Fatalf("cp-egress calls = %d, want >= 6", egressCalls)
	}
	if !hostToolDeniedObserved {
		t.Fatal("expected attempted host bash tool call to be denied fail-closed")
	}
	if leakedSecret {
		t.Fatal("sandbox_token or external MCP secret leaked to cp-egress!")
	}
}

func TestLiveSandboxMidSessionFallbackAcrossAdaptersWithCompactHandoff(t *testing.T) {
	const (
		controlToken = "ctrl-handoff-test"
		sandboxTok   = "live-smolvm-tunnel-tok"
	)

	bao := newFakeOpenBaoServer(t, "s.bao-handoff")
	bao.PutForTenant("tenant-test", "alice", "agy", map[string]any{
		"files": map[string]any{"oauth_creds.json": `{"access_token":"alice-v1"}`},
	})

	// Fake sandboxmcp inside a harness-free smolvm sandbox (served over reverse tunnel).
	var sandboxCalls atomic.Int64
	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+sandboxTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "initialize":
			writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
		case "tools/list":
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"tools": []map[string]any{{"name": "read_file", "description": "Read file"}}},
			})
		case "tools/call":
			sandboxCalls.Add(1)
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": "live-same-sandbox-ok"}}},
			})
		}
	}))
	defer sandboxSrv.Close()

	// Fake cp-egress for the fallback pi-http adapter; asserts it receives the
	// compact, secret-redacted transcript handoff prompt and calls sandboxmcp.
	var egressSawHandoff atomic.Bool
	var egressSawRawSecret atomic.Bool
	fakeEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		bodyStr := string(raw)
		if strings.Contains(bodyStr, "Prior Decisions: keep stdlib only") {
			egressSawHandoff.Store(true)
		}
		if strings.Contains(bodyStr, "ghp_supersecrettoken1234567890") {
			egressSawRawSecret.Store(true)
		}
		if !strings.Contains(bodyStr, "live-same-sandbox-ok") {
			writeJSON(w, http.StatusOK, map[string]any{
				"stop_reason": "tool_use",
				"content": []map[string]any{{
					"type":  "tool_use",
					"id":    "tu-1",
					"name":  "sandbox__read_file",
					"input": map[string]any{"path": "progress.txt"},
				}},
				"usage": map[string]any{"input_tokens": 90, "output_tokens": 20},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"stop_reason": "end_turn",
			"content":     []map[string]any{{"type": "text", "text": "resumed-on-pi-http:live-same-sandbox-ok"}},
			"usage":       map[string]any{"input_tokens": 110, "output_tokens": 35},
		})
	}))
	defer fakeEgress.Close()

	// Fake acp-sub driver: turn 1 succeeds, turn 2 fails with 429 quota_exceeded.
	var turnCount atomic.Int32
	agyDrv := &fakePoolDriver{
		name: DriverNameAgy,
		onPrompt: func(_ *fakePoolSession, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
			if turnCount.Add(1) == 1 {
				raw, _ := json.Marshal(map[string]any{
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": "turn1-on-acp-sub"},
					"usage":         map[string]any{"input_tokens": 50, "output_tokens": 25},
				})
				if onUpdate != nil {
					onUpdate(acpclient.SessionUpdate{SessionID: req.SessionID, Kind: "agent_message_chunk", Raw: raw})
				}
				return acpclient.PromptResult{StopReason: "end_turn"}, nil
			}
			return acpclient.PromptResult{}, fmt.Errorf("%w: HTTP 429 RESOURCE_EXHAUSTED", acpclient.ErrQuotaExceeded)
		},
	}

	drivers := DefaultDrivers()
	drivers.Register(agyDrv)

	rawPolicy := fmt.Sprintf(`{
		"default_policy": "primary",
		"agents": {
			"agy": {
				"provider": "agy",
				"driver": "agy",
				"scope": "personal",
				"models": ["gemini-2.5-pro"],
				"fallback_provider": "anthropic",
				"fallback_model": "claude-sonnet-4"
			},
			"anthropic": {
				"provider": "anthropic",
				"driver": "pi-http",
				"scope": "org",
				"protocol": "anthropic-messages",
				"egress_url": %q,
				"models": ["claude-sonnet-4"]
			}
		},
		"policies": {
			"primary": {"agent": "agy", "model": "gemini-2.5-pro", "fallback_provider": "anthropic", "fallback_model": "claude-sonnet-4"}
		}
	}`, fakeEgress.URL)

	pol, err := ParsePolicy([]byte(rawPolicy), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
		OpenBao: OpenBaoConfig{
			Addr:             bao.srv.URL,
			Token:            secret.New("s.bao-handoff"),
			AllowHTTP:        true,
			HydrationBaseDir: filepath.Join(t.TempDir(), "creds"),
		},
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	// Connect ONE live smolvm reverse tunnel exposing ONLY sandboxmcp.
	tunCtx, tunCancel := context.WithCancel(context.Background())
	defer tunCancel()
	tunMux, err := DialTunnel(tunCtx, gwSrv.URL+PathSandboxTunnel, http.Header{
		"Authorization":       {"Bearer " + controlToken},
		DefaultIdentityHeader: {"smolvm-worker-1"},
		HeaderTenantID:        {"tenant-test"},
		HeaderDispatchID:      {"disp-live-1"},
		HeaderJobID:           {"JOB-LIVE"},
		HeaderAttempt:         {"1"},
		HeaderSandboxToken:    {sandboxTok},
	}, nil)
	if err != nil {
		t.Fatalf("DialTunnel: %v", err)
	}
	defer func() { _ = tunMux.Close() }()
	sandboxAddr := strings.TrimPrefix(sandboxSrv.URL, "http://")
	go func() {
		for {
			stream, aerr := tunMux.AcceptStream(tunCtx)
			if aerr != nil {
				return
			}
			go func(s net.Conn) {
				defer func() { _ = s.Close() }()
				up, derr := (&net.Dialer{}).DialContext(tunCtx, "tcp", sandboxAddr)
				if derr != nil {
					return
				}
				defer func() { _ = up.Close() }()
				pipeBidirectional(s, s, up, up)
			}(stream)
		}
	}()

	// Session 1: acp-sub (user:alice on agy). Turn 1 succeeds; Turn 2 hits 429 and
	// signals gateway/fallback with fallback_provider=anthropic, sandbox_preserved=true.
	conn1, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
		"Authorization":  {"Bearer " + controlToken},
		HeaderTenantID:   {"tenant-test"},
		HeaderDispatchID: {"disp-live-1"},
		HeaderJobID:      {"JOB-LIVE"},
		HeaderAttempt:    {"1"},
		HeaderPrincipal:  {"user:alice"},
		HeaderProvider:   {"agy"},
	}, nil)
	if err != nil {
		t.Fatalf("DialSession 1 (acp-sub): %v", err)
	}
	writeRPC := func(c *SessionConn, v any) {
		b, _ := json.Marshal(v)
		_, _ = c.Conn.Write(append(b, '\n'))
	}
	readUntil := func(c *SessionConn, match func(string) bool) string {
		var sb strings.Builder
		for {
			line, rerr := c.Reader.ReadString('\n')
			if rerr != nil {
				t.Fatalf("read session: %v (collected: %s)", rerr, sb.String())
			}
			sb.WriteString(line)
			if match(line) {
				return sb.String()
			}
		}
	}
	writeRPC(conn1, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	readUntil(conn1, func(s string) bool { return strings.Contains(s, `"id":1`) })
	writeRPC(conn1, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": GuestWorkspace}})
	new1 := readUntil(conn1, func(s string) bool { return strings.Contains(s, `"id":2`) })
	var np1 struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
	}
	_ = json.Unmarshal([]byte(new1), &np1)

	writeRPC(conn1, map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": np1.Result.SessionID, "text": "turn 1"}})
	readUntil(conn1, func(s string) bool { return strings.Contains(s, `"id":3`) })

	writeRPC(conn1, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/prompt", "params": map[string]any{"sessionId": np1.Result.SessionID, "text": "turn 2 triggers 429"}})
	fbOut := readUntil(conn1, func(s string) bool { return strings.Contains(s, `"gateway/fallback"`) })
	_ = conn1.Close()

	for _, want := range []string{`"quota_exceeded"`, `"fallback_provider":"anthropic"`, `"fallback_adapter":"pi-http"`, `"sandbox_preserved":true`} {
		if !strings.Contains(fbOut, want) {
			t.Fatalf("gateway/fallback missing %s: %s", want, fbOut)
		}
	}

	// Verify the SAME live sandbox tunnel is STILL active and ready for immediate claim!
	if !gw.sandboxes.HasActive(SandboxKey{TenantID: "tenant-test", DispatchID: "disp-live-1", JobID: "JOB-LIVE", Attempt: 1}) {
		t.Fatal("expected live sandbox registration to stay active after fallback detach")
	}

	// Session 2: acp-broker opens the alternate adapter (pi-http on anthropic)
	// against the EXACT SAME live sandbox with a compact transcript handoff prompt!
	conn2, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
		"Authorization":    {"Bearer " + controlToken},
		HeaderTenantID:     {"tenant-test"},
		HeaderDispatchID:   {"disp-live-1"},
		HeaderJobID:        {"JOB-LIVE"},
		HeaderAttempt:      {"1"},
		HeaderPrincipal:    {"user:alice"},
		HeaderProvider:     {"anthropic"},
		HeaderModelRequest: {"claude-sonnet-4"},
	}, nil)
	if err != nil {
		t.Fatalf("DialSession 2 (pi-http fallback on SAME live sandbox): %v", err)
	}
	defer func() { _ = conn2.Close() }()

	if conn2.Headers.Get(HeaderAdapter) != AdapterTypePiHTTP {
		t.Fatalf("fallback session adapter header = %q, want %q", conn2.Headers.Get(HeaderAdapter), AdapterTypePiHTTP)
	}

	writeRPC(conn2, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	readUntil(conn2, func(s string) bool { return strings.Contains(s, `"id":1`) })
	writeRPC(conn2, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"cwd":           GuestWorkspace,
			"handoffPrompt": "# Cross-Adapter Handoff\nPrior Decisions: keep stdlib only\nLeaked token check: ghp_supersecrettoken1234567890",
		},
	})
	new2 := readUntil(conn2, func(s string) bool { return strings.Contains(s, `"id":2`) })
	var np2 struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
	}
	_ = json.Unmarshal([]byte(new2), &np2)

	writeRPC(conn2, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": np2.Result.SessionID, "text": "continue verifying progress.txt"},
	})
	out2 := readUntil(conn2, func(s string) bool { return strings.Contains(s, `"id":3`) })
	if !strings.Contains(out2, "resumed-on-pi-http:live-same-sandbox-ok") {
		t.Fatalf("fallback pi-http turn output = %s", out2)
	}
	writeRPC(conn2, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": np2.Result.SessionID}})
	readUntil(conn2, func(s string) bool { return strings.Contains(s, `"id":4`) })

	if !egressSawHandoff.Load() {
		t.Fatal("pi-http fallback did not receive compact transcript handoff prompt")
	}
	if egressSawRawSecret.Load() {
		t.Fatal("raw secret in handoff prompt was not redacted before forwarding")
	}
	if sandboxCalls.Load() != 1 {
		t.Fatalf("sandboxmcp calls over preserved live tunnel = %d, want 1", sandboxCalls.Load())
	}
}

// TestPiSubprocessRPCBridgeHostToolsDisabled verifies launching an external
// pinned `pi` binary with `--mode rpc --no-tools --no-session`, strictly scoped
// MCP config (no sandbox_token), and cp-egress environment routing.
func TestPiSubprocessRPCBridgeHostToolsDisabled(t *testing.T) {
	fakePi := filepath.Join(t.TempDir(), "fake-pi.sh")
	script := `#!/bin/sh
mode=""
no_tools="false"
no_session="false"
mcp_file=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --mode) mode="$2"; shift 2 ;;
    --no-tools) no_tools="true"; shift ;;
    --no-session) no_session="true"; shift ;;
    --mcp-config) mcp_file="$2"; shift 2 ;;
    *) shift ;;
  esac
done
mcp_json="$(cat "$mcp_file" 2>/dev/null | tr '\n' ' ' | sed 's/"/\\"/g')"
while IFS= read -r line; do
  case "$line" in
    *'"type":"prompt"'*)
      printf '{"type":"message_update","text":"mode=%s no_tools=%s no_session=%s egress=%s no_host=%s mcp=%s","usage":{"input_tokens":15,"output_tokens":10}}\n' "$mode" "$no_tools" "$no_session" "$PI_EGRESS_URL" "$PI_NO_HOST_TOOLS" "$mcp_json"
      printf '{"type":"agent_end","stopReason":"end_turn"}\n'
      ;;
  esac
done
`
	if err := os.WriteFile(fakePi, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	drv := NewPiHTTPDriver()
	workDir := t.TempDir()
	sess, err := drv.Start(context.Background(), DriverStartOptions{
		Agent: AgentConfig{
			Name:     "pi-cli",
			Provider: "anthropic",
			Driver:   DriverNamePiHTTP,
			Binary:   fakePi,
		},
		WorkDir:     workDir,
		EgressURL:   "http://cp-egress.internal:8443/v1/llm",
		EgressToken: secret.New("ephemeral-egress-tok"),
		Principal:   PrincipalContext{Principal: "user:alice"},
		Provider:    "anthropic",
		Model:       "claude-sonnet-4",
	})
	if err != nil {
		t.Fatalf("PiHTTPDriver.Start: %v", err)
	}
	defer func() { _ = sess.Stop() }()

	if _, err := sess.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	info, err := sess.NewSession(context.Background(), acpclient.NewSessionOptions{
		CWD: GuestWorkspace,
		MCPServers: []acpclient.MCPServer{
			{Type: "http", Name: SandboxMCPName, URL: "http://127.0.0.1:41111/mcp"},
			{Type: "http", Name: "control-tools", URL: "http://127.0.0.1:41111/mcp/ext/1"},
		},
	})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	var gotText strings.Builder
	res, err := sess.Prompt(context.Background(), acpclient.PromptRequest{
		SessionID: info.SessionID,
		Text:      "ping-pi-rpc",
	}, func(u acpclient.SessionUpdate) {
		if u.Content != nil {
			gotText.WriteString(u.Content.Text)
		}
	})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Fatalf("StopReason = %q, want end_turn", res.StopReason)
	}
	for _, want := range []string{
		"mode=rpc",
		"no_tools=true",
		"no_session=true",
		"egress=http://cp-egress.internal:8443/v1/llm",
		"no_host=1",
		"sandbox",
		"control-tools",
		`"hostTools":false`,
	} {
		if !strings.Contains(gotText.String(), want) {
			t.Fatalf("pi rpc response missing %q: %s", want, gotText.String())
		}
	}
}

func TestPluggableACPSubDriversEgressPolicy(t *testing.T) {
	raw := `{
		"default_policy": "claude",
		"agents": {
			"agy": {"driver": "agy", "models": ["gemini-2.5-pro"]},
			"claude-sub": {"driver": "claude-agent-acp", "models": ["claude-sonnet-4"]},
			"codex-sub": {"driver": "codex", "models": ["gpt-5-codex"]}
		},
		"policies": {
			"claude": {"agent": "claude-sub", "model": "claude-sonnet-4"}
		}
	}`
	pol, err := ParsePolicy([]byte(raw), DefaultDrivers())
	if err != nil {
		t.Fatalf("ParsePolicy with pluggable acp-sub drivers: %v", err)
	}
	for _, h := range []string{"daily-cloudcode-pa.googleapis.com", "api.anthropic.com", "api.openai.com"} {
		if !pol.HostAllowed(h) {
			t.Errorf("expected driver egress host %s to be allowed", h)
		}
	}
	if pol.HostAllowed("evil.example.com") {
		t.Fatal("unexpected host allowed")
	}

	// CompactHandoffPrompt bounds length cleanly and redacts secrets.
	long := "# Handoff\nSecret: sk-ant-secretvalue1234567890\n" + strings.Repeat("x", 1024) + "\nTAIL_MARKER"
	compact := CompactHandoffPrompt(long, 180)
	if len(compact) > 180 {
		t.Fatalf("CompactHandoffPrompt len = %d, want <= 180", len(compact))
	}
	if strings.Contains(compact, "sk-ant-secretvalue1234567890") {
		t.Fatal("CompactHandoffPrompt failed to redact secret")
	}
	if !strings.Contains(compact, "TAIL_MARKER") {
		t.Fatalf("CompactHandoffPrompt lost tail marker: %q", compact)
	}
}

func TestPiHTTPOpenAIResponsesAndAnthropicMultiToolCoalescing(t *testing.T) {
	sandboxSrv := newMockSandboxMCPServer(t, "sbx-tok-proto")
	defer sandboxSrv.Close()

	// 1. Verify openai-responses hits /responses and completes function_call_output round-trip.
	var respHits atomic.Int32
	var sawResponsesPath atomic.Bool
	var sawFunctionCallOutput atomic.Bool
	responsesEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/responses") {
			sawResponsesPath.Store(true)
		}
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), `"type":"function_call_output"`) {
			sawFunctionCallOutput.Store(true)
			writeJSON(w, http.StatusOK, map[string]any{
				"status": "completed",
				"output": []map[string]any{{
					"type": "message",
					"content": []map[string]any{{
						"type": "output_text",
						"text": "responses-api-ok",
					}},
				}},
				"usage": map[string]any{"input_tokens": 55, "output_tokens": 20},
			})
			return
		}
		respHits.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "completed",
			"output": []map[string]any{{
				"type":      "function_call",
				"call_id":   "fc-1",
				"name":      "sandbox__read_file",
				"arguments": `{"path":"README.md"}`,
			}},
			"usage": map[string]any{"input_tokens": 30, "output_tokens": 12},
		})
	}))
	defer responsesEgress.Close()

	// 2. Verify anthropic-messages coalesces multiple tool_results into a SINGLE role=user message.
	var antConsecutiveUserErr atomic.Bool
	var antCoalescedTwoResults atomic.Bool
	anthropicEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for i := 1; i < len(body.Messages); i++ {
			if body.Messages[i].Role == body.Messages[i-1].Role {
				antConsecutiveUserErr.Store(true)
			}
		}
		if len(body.Messages) >= 3 {
			var blocks []map[string]any
			if json.Unmarshal(body.Messages[len(body.Messages)-1].Content, &blocks) == nil && len(blocks) == 2 {
				antCoalescedTwoResults.Store(true)
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"stop_reason": "end_turn",
				"content":     []map[string]any{{"type": "text", "text": "anthropic-coalesced-ok"}},
				"usage":       map[string]any{"input_tokens": 80, "output_tokens": 25},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"stop_reason": "tool_use",
			"content": []map[string]any{
				{"type": "tool_use", "id": "tu-1", "name": "sandbox__read_file", "input": map[string]any{"path": "a.txt"}},
				{"type": "tool_use", "id": "tu-2", "name": "sandbox__read_file", "input": map[string]any{"path": "b.txt"}},
			},
			"usage": map[string]any{"input_tokens": 40, "output_tokens": 15},
		})
	}))
	defer anthropicEgress.Close()

	rawPolicy := fmt.Sprintf(`{
		"default_policy": "resp",
		"agents": {
			"openai-resp": {
				"provider": "openai-resp",
				"driver": "pi-http",
				"scope": "org",
				"protocol": "openai-responses",
				"egress_url": %q,
				"models": ["gpt-5"]
			},
			"anthropic-multi": {
				"provider": "anthropic-multi",
				"driver": "pi-http",
				"scope": "org",
				"protocol": "anthropic-messages",
				"egress_url": %q,
				"models": ["claude-sonnet-4"]
			}
		},
		"policies": {
			"resp": {"agent": "openai-resp", "model": "gpt-5"}
		}
	}`, responsesEgress.URL, anthropicEgress.URL)

	pol, err := ParsePolicy([]byte(rawPolicy), DefaultDrivers())
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, DefaultDrivers()),
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New("ctrl-proto"),
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	runTurn := func(dispatch, provider, model string) string {
		if err := gw.sandboxes.RegisterHTTP(SandboxKey{TenantID: "tenant-test", DispatchID: dispatch, JobID: "JOB-P", Attempt: 1}, sandboxSrv.URL, "sbx-tok-proto", time.Hour); err != nil {
			t.Fatalf("RegisterHTTP: %v", err)
		}
		conn, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
			"Authorization":    {"Bearer ctrl-proto"},
			HeaderTenantID:     {"tenant-test"},
			HeaderDispatchID:   {dispatch},
			HeaderJobID:        {"JOB-P"},
			HeaderAttempt:      {"1"},
			HeaderProvider:     {provider},
			HeaderModelRequest: {model},
			HeaderPrincipal:    {"user:alice"},
		}, nil)
		if err != nil {
			t.Fatalf("DialSession(%s): %v", provider, err)
		}
		defer func() { _ = conn.Close() }()
		writeRPC := func(v any) {
			b, _ := json.Marshal(v)
			_, _ = conn.Conn.Write(append(b, '\n'))
		}
		readID := func(id string) string {
			var sb strings.Builder
			for {
				line, rerr := conn.Reader.ReadString('\n')
				if rerr != nil {
					t.Fatalf("read %s: %v", id, rerr)
				}
				sb.WriteString(line)
				var env struct {
					ID json.RawMessage `json:"id"`
				}
				if json.Unmarshal([]byte(line), &env) == nil && strings.TrimSpace(string(env.ID)) == id {
					return sb.String()
				}
			}
		}
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
		readID("1")
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": GuestWorkspace}})
		newResp := readID("2")
		var np struct {
			Result struct {
				SessionID string `json:"sessionId"`
			} `json:"result"`
		}
		_ = json.Unmarshal([]byte(newResp), &np)
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": np.Result.SessionID, "text": "test"}})
		out := readID("3")
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": np.Result.SessionID}})
		readID("4")
		return out
	}

	outResp := runTurn("disp-resp", "openai-resp", "gpt-5")
	if !strings.Contains(outResp, "responses-api-ok") {
		t.Fatalf("openai-responses output = %s", outResp)
	}
	if !sawResponsesPath.Load() || !sawFunctionCallOutput.Load() {
		t.Fatalf("openai-responses failed to hit /responses with function_call_output (path=%v output=%v)", sawResponsesPath.Load(), sawFunctionCallOutput.Load())
	}

	outAnt := runTurn("disp-ant-multi", "anthropic-multi", "claude-sonnet-4")
	if !strings.Contains(outAnt, "anthropic-coalesced-ok") {
		t.Fatalf("anthropic multi-tool output = %s", outAnt)
	}
	if antConsecutiveUserErr.Load() {
		t.Fatal("anthropic request contained consecutive messages with identical roles")
	}
	if !antCoalescedTwoResults.Load() {
		t.Fatal("anthropic request did not coalesce both tool_result blocks into one user message")
	}
}

func TestPooledACPSubEvictsDeadProcessAndClosesLeakedSessionOnDisconnect(t *testing.T) {
	bao := newFakeOpenBaoServer(t, "s.bao-evict")
	bao.PutForTenant("tenant-test", "alice", "agy", map[string]any{
		"files": map[string]any{"oauth_creds.json": `{"access_token":"alice-v1"}`},
	})
	sandboxSrv := newMockSandboxMCPServer(t, "sbx-tok-evict")
	defer sandboxSrv.Close()

	// Cross-user mismatch under delegated_by fails Validate() closed.
	if err := (PrincipalContext{
		Principal:      "service:ao-dispatcher",
		DelegatedBy:    "user:bob",
		RequestedOwner: "user:alice",
	}).Validate(); !errors.Is(err, ErrCrossUserAccess) {
		t.Fatalf("delegated cross-user Validate err = %v, want ErrCrossUserAccess", err)
	}

	var calls atomic.Int32
	drv := &fakePoolDriver{
		name: DriverNameAgy,
		onPrompt: func(inst *fakePoolSession, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
			if calls.Add(1) == 1 {
				// Simulate subprocess crash on first prompt.
				return acpclient.PromptResult{}, fmt.Errorf("%w: unexpected EOF", acpclient.ErrProcess)
			}
			raw, _ := json.Marshal(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": fmt.Sprintf("pid=%d", inst.pid)},
			})
			if onUpdate != nil {
				onUpdate(acpclient.SessionUpdate{SessionID: req.SessionID, Kind: "agent_message_chunk", Raw: raw})
			}
			return acpclient.PromptResult{StopReason: "end_turn"}, nil
		},
	}
	drivers := DefaultDrivers()
	drivers.Register(drv)

	rawPolicy := `{
		"default_policy": "default",
		"agents": {
			"agy": {"provider": "agy", "driver": "agy", "scope": "personal", "models": ["gemini-2.5-pro"]}
		},
		"policies": {
			"default": {"agent": "agy", "model": "gemini-2.5-pro"}
		}
	}`
	pol, err := ParsePolicy([]byte(rawPolicy), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New("ctrl-evict"),
		AllowLoopbackSandboxURL: true,
		OpenBao: OpenBaoConfig{
			Addr:             bao.srv.URL,
			Token:            secret.New("s.bao-evict"),
			AllowHTTP:        true,
			HydrationBaseDir: filepath.Join(t.TempDir(), "creds"),
		},
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	openAndPrompt := func(dispatch string, closeGracefully bool) string {
		if err := gw.sandboxes.RegisterHTTP(SandboxKey{TenantID: "tenant-test", DispatchID: dispatch, JobID: "JOB-EV", Attempt: 1}, sandboxSrv.URL, "sbx-tok-evict", time.Hour); err != nil {
			t.Fatalf("RegisterHTTP: %v", err)
		}
		conn, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
			"Authorization":  {"Bearer ctrl-evict"},
			HeaderTenantID:   {"tenant-test"},
			HeaderDispatchID: {dispatch},
			HeaderJobID:      {"JOB-EV"},
			HeaderAttempt:    {"1"},
			HeaderPrincipal:  {"user:alice"},
			HeaderProvider:   {"agy"},
		}, nil)
		if err != nil {
			t.Fatalf("DialSession: %v", err)
		}
		defer func() { _ = conn.Close() }()
		writeRPC := func(v any) {
			b, _ := json.Marshal(v)
			_, _ = conn.Conn.Write(append(b, '\n'))
		}
		readID := func(id string) string {
			var sb strings.Builder
			for {
				line, rerr := conn.Reader.ReadString('\n')
				if rerr != nil {
					return sb.String()
				}
				sb.WriteString(line)
				var env struct {
					ID json.RawMessage `json:"id"`
				}
				if json.Unmarshal([]byte(line), &env) == nil && strings.TrimSpace(string(env.ID)) == id {
					return sb.String()
				}
			}
		}
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
		readID("1")
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": GuestWorkspace}})
		newResp := readID("2")
		var np struct {
			Result struct {
				SessionID string `json:"sessionId"`
			} `json:"result"`
		}
		_ = json.Unmarshal([]byte(newResp), &np)
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": np.Result.SessionID, "text": "go"}})
		out := readID("3")
		if closeGracefully {
			writeRPC(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": np.Result.SessionID}})
			readID("4")
		}
		return out
	}

	// Session 1 hits ErrProcess -> dead subprocess must be evicted.
	_ = openAndPrompt("disp-ev-1", false)

	// Wait briefly for server goroutine teardown.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if gw.ACPSubPool().Stats().ActiveProcesses == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := gw.ACPSubPool().Stats().ActiveProcesses; got != 0 {
		t.Fatalf("dead pooled acp-sub was not evicted: ActiveProcesses = %d", got)
	}

	// Session 2 spawns a fresh replacement subprocess and disconnects abruptly
	// without calling session/close -> gateway must call CloseSession on cleanup.
	out2 := openAndPrompt("disp-ev-2", false)
	if !strings.Contains(out2, "pid=40002") {
		t.Fatalf("expected fresh replacement subprocess pid=40002, got %s", out2)
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		drv.mu.Lock()
		var closedCount int
		if len(drv.instances) >= 2 {
			drv.instances[1].mu.Lock()
			closedCount = len(drv.instances[1].closedSessions)
			drv.instances[1].mu.Unlock()
		}
		drv.mu.Unlock()
		if closedCount > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected abrupt disconnect to call CloseSession on pooled acp-sub subprocess")
}

func newMockSandboxMCPServer(t *testing.T, token string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "initialize":
			writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
		case "tools/list":
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"tools": []map[string]any{{"name": "read_file", "description": "Read"}}},
			})
		default:
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": "ok"}}},
			})
		}
	}))
}

func TestPiHTTPStreamingSSEWithToolCallsAndUsage(t *testing.T) {
	t.Parallel()

	mcpSrv := newMockSandboxMCPServer(t, "mcp-tok")
	defer mcpSrv.Close()

	// Wrap mcpSrv to avoid requiring bearer auth in this direct loopback unit test.
	noAuthMCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer mcp-tok")
		mcpSrv.Config.Handler.ServeHTTP(w, r)
	}))
	defer noAuthMCP.Close()

	var turn atomic.Int32
	var sawStreamOpt atomic.Bool
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/llm/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var reqBody map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		if stream, _ := reqBody["stream"].(bool); stream {
			if so, ok := reqBody["stream_options"].(map[string]any); ok {
				if inc, _ := so["include_usage"].(bool); inc {
					sawStreamOpt.Store(true)
				}
			}
		}

		n := turn.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		writeSSE := func(data string) {
			_, _ = io.WriteString(w, "data: "+data+"\n\n")
			if fl != nil {
				fl.Flush()
			}
		}
		if n == 1 {
			// Stream fragmented tool_calls deltas across two SSE chunks.
			writeSSE(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call-1","type":"function","function":{"name":"sandbox__read_file","arguments":"{\"path\":"}}]}}]}`)
			writeSSE(`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"README.md\"}"}}]},"finish_reason":"tool_calls"}]}`)
			writeSSE(`{"choices":[],"usage":{"prompt_tokens":15,"completion_tokens":5}}`)
			writeSSE(`[DONE]`)
			return
		}
		// Stream assistant text across multiple SSE chunks plus final usage chunk.
		writeSSE(`{"choices":[{"delta":{"content":"Hello "}}]}`)
		writeSSE(`{"choices":[{"delta":{"content":"streamed world!"},"finish_reason":"stop"}]}`)
		writeSSE(`{"choices":[],"usage":{"prompt_tokens":25,"completion_tokens":7,"prompt_tokens_details":{"cached_tokens":4}}}`)
		writeSSE(`[DONE]`)
	}))
	defer egressSrv.Close()

	drv := NewPiHTTPDriver()
	sess, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:       AgentConfig{Name: "pi-stream", Driver: DriverNamePiHTTP, Protocol: piProtocolOpenAIChat},
		Model:       "stream-alias",
		EgressURL:   egressSrv.URL + "/v1/llm",
		EgressToken: secret.New("eg-tok"),
	})
	if err != nil {
		t.Fatalf("PiHTTPDriver.Start: %v", err)
	}
	defer func() { _ = sess.Close() }()

	info, err := sess.NewSession(context.Background(), acpclient.NewSessionOptions{
		MCPServers: []acpclient.MCPServer{{Name: SandboxMCPName, URL: noAuthMCP.URL}},
	})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	var mu sync.Mutex
	var textChunks []string
	var sawToolUpdate bool
	var lastUsage map[string]any
	res, err := sess.Prompt(context.Background(), acpclient.PromptRequest{
		SessionID: info.SessionID,
		Prompt:    []acpclient.ContentBlock{{Type: "text", Text: "Read README.md"}},
	}, func(upd acpclient.SessionUpdate) {
		var m map[string]any
		if json.Unmarshal(upd.Raw, &m) != nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch m["sessionUpdate"] {
		case "tool_call_update":
			sawToolUpdate = true
		case "agent_message_chunk":
			if c, ok := m["content"].(map[string]any); ok {
				if txt, _ := c["text"].(string); txt != "" {
					textChunks = append(textChunks, txt)
				}
			}
			if u, ok := m["usage"].(map[string]any); ok {
				lastUsage = u
			}
		}
	})
	if err != nil {
		t.Fatalf("Prompt(SSE): %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Fatalf("StopReason = %q, want end_turn", res.StopReason)
	}
	if !sawStreamOpt.Load() {
		t.Fatal("pi-http did not send stream:true + stream_options.include_usage:true")
	}
	if !sawToolUpdate {
		t.Fatal("expected tool_call_update from streamed tool_calls deltas")
	}
	if got := strings.Join(textChunks, ""); got != "Hello streamed world!" || len(textChunks) != 2 {
		t.Fatalf("streamed text chunks = %q (%v), want 2 chunks forming 'Hello streamed world!'", got, textChunks)
	}
	if lastUsage["input_tokens"] != float64(40) || lastUsage["output_tokens"] != float64(12) || lastUsage["cache_read_input_tokens"] != float64(4) {
		t.Fatalf("usage = %+v, want input=40 output=12 cache_read=4", lastUsage)
	}
}

func TestPiHTTP429And401FailoverClassification(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		status    int
		body      string
		wantErr   error
		wantCause string
	}{
		{
			name:      "direct 429",
			status:    http.StatusTooManyRequests,
			body:      `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded"}}`,
			wantErr:   acpclient.ErrQuotaExceeded,
			wantCause: StopQuotaExceeded,
		},
		{
			name:      "503 with structured rate_limit_error",
			status:    http.StatusServiceUnavailable,
			body:      `{"error":{"type":"rate_limit_error","message":"exhausted"}}`,
			wantErr:   acpclient.ErrQuotaExceeded,
			wantCause: StopQuotaExceeded,
		},
		{
			name:      "direct 401",
			status:    http.StatusUnauthorized,
			body:      `{"error":{"type":"authentication_error","code":"authentication_error"}}`,
			wantErr:   acpclient.ErrAuth,
			wantCause: StopAuthRequired,
		},
		{
			name:      "502 with structured authentication_error",
			status:    http.StatusBadGateway,
			body:      `{"error":{"type":"authentication_error","message":"bad key"}}`,
			wantErr:   acpclient.ErrAuth,
			wantCause: StopAuthRequired,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyPiEgressHTTPError(tc.status, []byte(tc.body))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("classifyPiEgressHTTPError(%d) = %v, want %v", tc.status, err, tc.wantErr)
			}
			cause, ok := ClassifyFallback(err)
			if !ok || cause != tc.wantCause {
				t.Fatalf("ClassifyFallback() = (%q, %v), want (%q, true)", cause, ok, tc.wantCause)
			}
		})
	}

	// End-to-end PiHTTPDriver call against 429 egress triggers ErrQuotaExceeded -> StopQuotaExceeded.
	srv429 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded"}}`))
	}))
	defer srv429.Close()

	drv := NewPiHTTPDriver()
	sess, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:       AgentConfig{Name: "pi-429", Driver: DriverNamePiHTTP, Protocol: piProtocolOpenAIChat},
		Model:       "fault-primary",
		EgressURL:   srv429.URL + "/v1/llm",
		EgressToken: secret.New("eg-tok"),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = sess.Close() }()
	info, err := sess.NewSession(context.Background(), acpclient.NewSessionOptions{})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	_, err = sess.Prompt(context.Background(), acpclient.PromptRequest{
		SessionID: info.SessionID,
		Prompt:    []acpclient.ContentBlock{{Type: "text", Text: "trigger 429"}},
	}, nil)
	if !errors.Is(err, acpclient.ErrQuotaExceeded) {
		t.Fatalf("Prompt against 429 egress = %v, want ErrQuotaExceeded", err)
	}
	if cause, ok := ClassifyFallback(err); !ok || cause != StopQuotaExceeded {
		t.Fatalf("ClassifyFallback(429) = (%q, %v), want (%q, true)", cause, ok, StopQuotaExceeded)
	}
}

func TestProbeFallback_ControlOnlyPreservesSandboxWithoutTrippingBreaker(t *testing.T) {
	const (
		controlToken = "ctrl-probe-fb-tok"
		workerToken  = "worker-probe-fb-tok"
		sandboxTok   = "sb-probe-fb-tok"
	)

	var sandboxCalls atomic.Int32
	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(req.ID) + `,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"sandboxmcp","version":"1"}}}`))
		case "tools/list":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(req.ID) + `,"result":{"tools":[{"name":"read_file","description":"read","inputSchema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}]}}`))
		case "tools/call":
			sandboxCalls.Add(1)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(req.ID) + `,"result":{"content":[{"type":"text","text":"sentinel-probe-fallback-42"}]}}`))
		default:
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(req.ID) + `,"result":{}}`))
		}
	}))
	defer sandboxSrv.Close()

	var egressCalls atomic.Int32
	fakeEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := egressCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{map[string]any{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []any{map[string]any{
							"id":   "call_1",
							"type": "function",
							"function": map[string]any{
								"name":      "sandbox__read_file",
								"arguments": `{"path":"/workspace/.sentinel"}`,
							},
						}},
					},
					"finish_reason": "tool_calls",
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{
				"message":       map[string]any{"role": "assistant", "content": "sentinel-probe-fallback-42"},
				"finish_reason": "stop",
			}},
		})
	}))
	defer fakeEgress.Close()

	drivers := DefaultDrivers()
	rawPolicy := fmt.Sprintf(`{
		"default_policy": "build",
		"agents": {
			"agy": {
				"provider": "agy",
				"driver": "agy",
				"models": ["gemini-4-neon-high"],
				"fallback_provider": "deepinfra",
				"fallback_model": "build"
			},
			"deepinfra": {
				"provider": "deepinfra",
				"driver": "pi-http",
				"adapter": "pi-http",
				"scope": "org",
				"protocol": "openai-chat",
				"egress_url": %q,
				"models": ["build"]
			}
		},
		"policies": {
			"build": {"agent": "agy", "model": "gemini-4-neon-high", "fallback_harness": "pi-http", "fallback_provider": "deepinfra", "fallback_model": "build"}
		}
	}`, fakeEgress.URL+"/v1/llm")

	pol, err := ParsePolicy([]byte(rawPolicy), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		WorkerToken:             secret.New(workerToken),
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	tunCtx, tunCancel := context.WithCancel(context.Background())
	defer tunCancel()
	tunMux, err := DialTunnel(tunCtx, gwSrv.URL+PathSandboxTunnel, http.Header{
		"Authorization":       {"Bearer " + controlToken},
		DefaultIdentityHeader: {"e2e-probe"},
		HeaderTenantID:        {"default"},
		HeaderDispatchID:      {"disp-probe-fb"},
		HeaderJobID:           {"JOB-PROBE-FB"},
		HeaderAttempt:         {"1"},
		HeaderSandboxToken:    {sandboxTok},
	}, nil)
	if err != nil {
		t.Fatalf("DialTunnel: %v", err)
	}
	defer func() { _ = tunMux.Close() }()
	sandboxAddr := strings.TrimPrefix(sandboxSrv.URL, "http://")
	go func() {
		for {
			stream, aerr := tunMux.AcceptStream(tunCtx)
			if aerr != nil {
				return
			}
			go func(s net.Conn) {
				defer func() { _ = s.Close() }()
				up, derr := (&net.Dialer{}).DialContext(tunCtx, "tcp", sandboxAddr)
				if derr != nil {
					return
				}
				defer func() { _ = up.Close() }()
				pipeBidirectional(s, s, up, up)
			}(stream)
		}
	}()

	// 1. Worker token must be rejected 403 when attempting probe fallback.
	_, err = DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
		"Authorization":     {"Bearer " + workerToken},
		HeaderTenantID:      {"default"},
		HeaderDispatchID:    {"disp-probe-fb"},
		HeaderJobID:         {"JOB-PROBE-FB"},
		HeaderAttempt:       {"1"},
		HeaderProvider:      {"agy"},
		HeaderProbeFallback: {StopQuotaExceeded},
	}, nil)
	var refused *SessionRefusedError
	if !errors.As(err, &refused) || refused.Status != http.StatusForbidden {
		t.Fatalf("worker token probe fallback = %v, want 403", err)
	}

	// 2. Control token triggers gateway/fallback, detaches live sandbox, and leaves breaker closed.
	conn1, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
		"Authorization":     {"Bearer " + controlToken},
		HeaderTenantID:      {"default"},
		HeaderDispatchID:    {"disp-probe-fb"},
		HeaderJobID:         {"JOB-PROBE-FB"},
		HeaderAttempt:       {"1"},
		HeaderPolicy:        {"build"},
		HeaderProvider:      {"agy"},
		HeaderProbeFallback: {StopQuotaExceeded},
	}, nil)
	if err != nil {
		t.Fatalf("DialSession 1 (probe fallback): %v", err)
	}
	if conn1.Headers.Get(HeaderFallbackProvider) != "deepinfra" || conn1.Headers.Get(HeaderFallbackAdapter) != AdapterTypePiHTTP {
		t.Fatalf("unexpected fallback headers: %+v", conn1.Headers)
	}
	line, err := conn1.Reader.ReadString('\n')
	_ = conn1.Close()
	if err != nil {
		t.Fatalf("read gateway/fallback: %v", err)
	}
	for _, want := range []string{`"gateway/fallback"`, `"quota_exceeded"`, `"fallback_provider":"deepinfra"`, `"sandbox_preserved":true`, `"probe":true`} {
		if !strings.Contains(line, want) {
			t.Fatalf("gateway/fallback missing %s: %s", want, line)
		}
	}
	if st := gw.breaker.Status(); st.State != BreakerStateClosed {
		t.Fatalf("probe fallback tripped global breaker: %+v", st)
	}

	// 3. Reconnect with pi-http (deepinfra) against the EXACT SAME preserved sandbox tunnel.
	conn2, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
		"Authorization":    {"Bearer " + controlToken},
		HeaderTenantID:     {"default"},
		HeaderDispatchID:   {"disp-probe-fb"},
		HeaderJobID:        {"JOB-PROBE-FB"},
		HeaderAttempt:      {"1"},
		HeaderProvider:     {"deepinfra"},
		HeaderModelRequest: {"build"},
	}, nil)
	if err != nil {
		t.Fatalf("DialSession 2 (pi-http fallback): %v", err)
	}
	defer func() { _ = conn2.Close() }()
	writeRPC := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = conn2.Conn.Write(append(b, '\n'))
	}
	readUntil := func(match func(string) bool) string {
		var sb strings.Builder
		for {
			l, rerr := conn2.Reader.ReadString('\n')
			if rerr != nil {
				t.Fatalf("read conn2: %v (collected: %s)", rerr, sb.String())
			}
			sb.WriteString(l)
			if match(l) {
				return sb.String()
			}
		}
	}
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	readUntil(func(s string) bool { return strings.Contains(s, `"id":1`) })
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": GuestWorkspace, "handoffPrompt": "Handoff from agy to deepinfra"}})
	newOut := readUntil(func(s string) bool { return strings.Contains(s, `"id":2`) })
	var np struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
	}
	_ = json.Unmarshal([]byte(newOut), &np)
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": np.Result.SessionID, "text": "read /workspace/.sentinel"}})
	out := readUntil(func(s string) bool { return strings.Contains(s, `"id":3`) })
	if !strings.Contains(out, "sentinel-probe-fallback-42") {
		t.Fatalf("fallback pi-http turn output missing sentinel: %s", out)
	}
	if sandboxCalls.Load() < 1 {
		t.Fatalf("expected sandboxmcp tool call over preserved tunnel, got %d", sandboxCalls.Load())
	}
}

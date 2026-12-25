package acpgateway

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

func isZombiePID(pid int) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	s := string(b)
	idx := strings.LastIndex(s, ") ")
	if idx < 0 || idx+2 >= len(s) {
		return false
	}
	return s[idx+2] == 'Z'
}

// mockTenantOpenBaoServer implements an in-memory OpenBao KV v2 server that
// records exact KV paths so tests can verify tenants/<tenant>/users/<uid>/<provider>.
type mockTenantOpenBaoServer struct {
	mu      sync.Mutex
	secrets map[string]map[string]any // full kv path after /v1/secret/data/ -> data
	ver     map[string]int
	paths   []string
	srv     *httptest.Server
}

func newMockTenantOpenBaoServer(t *testing.T) *mockTenantOpenBaoServer {
	t.Helper()
	m := &mockTenantOpenBaoServer{
		secrets: map[string]map[string]any{},
		ver:     map[string]int{},
	}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.paths = append(m.paths, r.Method+" "+r.URL.Path)

		if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/secret/data/"); ok {
			switch r.Method {
			case http.MethodGet:
				data, exists := m.secrets[rest]
				if !exists {
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"data": data,
						"metadata": map[string]any{
							"version": m.ver[rest],
						},
					},
				})
				return
			case http.MethodPost:
				var body struct {
					Data map[string]any `json:"data"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					http.Error(w, "bad body", http.StatusBadRequest)
					return
				}
				m.secrets[rest] = body.Data
				m.ver[rest]++
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{"version": m.ver[rest]},
				})
				return
			}
		}
		if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/secret/metadata/"); ok && r.Method == http.MethodDelete {
			delete(m.secrets, rest)
			delete(m.ver, rest)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(m.srv.Close)
	return m
}

func TestOpenBaoMultiTenantPathIsolationAndFailClosed(t *testing.T) {
	bao := newMockTenantOpenBaoServer(t)
	store, err := NewOpenBaoCredentialStore(OpenBaoConfig{
		Addr:             bao.srv.URL,
		Token:            "bao-tok",
		AllowHTTP:        true,
		MultiTenant:      true,
		HydrationBaseDir: filepath.Join(t.TempDir(), "hydrated"),
	}, nil)
	if err != nil {
		t.Fatalf("NewOpenBaoCredentialStore: %v", err)
	}

	ctx := context.Background()

	// Empty tenant MUST fail closed in MultiTenant mode on every operation.
	if _, err := store.StoreProviderCredential(ctx, ProviderCredentialRecord{
		UID: "alice", Provider: "claude-sub", Credential: "secret-a",
	}); !errors.Is(err, ErrMissingTenantID) {
		t.Fatalf("StoreProviderCredential without tenant = %v, want ErrMissingTenantID", err)
	}
	if _, err := store.Hydrate(ctx, "alice", "claude-sub"); !errors.Is(err, ErrMissingTenantID) {
		t.Fatalf("Hydrate without tenant = %v, want ErrMissingTenantID", err)
	}
	if _, err := store.InspectMetadata(ctx, "alice", "claude-sub"); !errors.Is(err, ErrMissingTenantID) {
		t.Fatalf("InspectMetadata without tenant = %v, want ErrMissingTenantID", err)
	}
	if err := store.RevokeProviderCredential(ctx, "alice", "claude-sub"); !errors.Is(err, ErrMissingTenantID) {
		t.Fatalf("RevokeProviderCredential without tenant = %v, want ErrMissingTenantID", err)
	}

	// Store same UID ("alice") and provider ("claude-sub") under two distinct tenants.
	recA, err := store.StoreProviderCredential(ctx, ProviderCredentialRecord{
		TenantID:        "tenant-a",
		UID:             "alice",
		Provider:        "claude-sub",
		Files:           map[string]string{"token.txt": "tok-from-tenant-a"},
		OptInAutonomous: true,
	})
	if err != nil || recA.TenantID != "tenant-a" {
		t.Fatalf("store tenant-a = (%+v, %v)", recA, err)
	}
	recB, err := store.StoreProviderCredential(ctx, ProviderCredentialRecord{
		TenantID:        "tenant-b",
		UID:             "alice",
		Provider:        "claude-sub",
		Files:           map[string]string{"token.txt": "tok-from-tenant-b"},
		OptInAutonomous: false,
	})
	if err != nil || recB.TenantID != "tenant-b" {
		t.Fatalf("store tenant-b = (%+v, %v)", recB, err)
	}

	// Verify exact OpenBao KV v2 paths: tenants/<tenant>/users/<uid>/<provider>.
	bao.mu.Lock()
	_, hasA := bao.secrets["tenants/tenant-a/users/alice/claude-sub"]
	_, hasB := bao.secrets["tenants/tenant-b/users/alice/claude-sub"]
	_, hasLegacy := bao.secrets["users/alice/claude-sub"]
	bao.mu.Unlock()
	if !hasA || !hasB || hasLegacy {
		t.Fatalf("OpenBao keys mismatch: hasA=%v hasB=%v hasLegacy=%v", hasA, hasB, hasLegacy)
	}

	// Hydrate both tenants and verify distinct directories and secret contents.
	hydA, err := store.HydrateForTenant(ctx, "tenant-a", "alice", "claude-sub")
	if err != nil {
		t.Fatalf("HydrateForTenant(tenant-a): %v", err)
	}
	defer func() { _ = hydA.Cleanup() }()
	hydB, err := store.HydrateForTenant(ctx, "tenant-b", "alice", "claude-sub")
	if err != nil {
		t.Fatalf("HydrateForTenant(tenant-b): %v", err)
	}
	defer func() { _ = hydB.Cleanup() }()

	if hydA.Dir == hydB.Dir || !strings.Contains(hydA.Dir, filepath.Join("tenants", "tenant-a", "alice")) ||
		!strings.Contains(hydB.Dir, filepath.Join("tenants", "tenant-b", "alice")) {
		t.Fatalf("hydrated dirs not tenant-isolated: A=%q B=%q", hydA.Dir, hydB.Dir)
	}
	rawA, _ := os.ReadFile(filepath.Join(hydA.Dir, "token.txt"))
	rawB, _ := os.ReadFile(filepath.Join(hydB.Dir, "token.txt"))
	if string(rawA) != "tok-from-tenant-a" || string(rawB) != "tok-from-tenant-b" {
		t.Fatalf("hydrated secret mismatch: A=%q B=%q", rawA, rawB)
	}

	// Revoke tenant-a must leave tenant-b intact.
	if err := store.RevokeProviderCredentialForTenant(ctx, "tenant-a", "alice", "claude-sub"); err != nil {
		t.Fatalf("revoke tenant-a: %v", err)
	}
	if _, err := store.InspectMetadataForTenant(ctx, "tenant-a", "alice", "claude-sub"); !errors.Is(err, ErrOpenBaoNotFound) {
		t.Fatalf("tenant-a metadata after revoke = %v, want ErrOpenBaoNotFound", err)
	}
	if metaB, err := store.InspectMetadataForTenant(ctx, "tenant-b", "alice", "claude-sub"); err != nil || metaB.TenantID != "tenant-b" {
		t.Fatalf("tenant-b metadata must survive tenant-a revoke: (%+v, %v)", metaB, err)
	}
}

type poolCounterDriver struct {
	mu      sync.Mutex
	started int
}

func (d *poolCounterDriver) Name() string                    { return "pool-counter" }
func (d *poolCounterDriver) ValidateAgent(AgentConfig) error { return nil }
func (d *poolCounterDriver) Start(context.Context, DriverStartOptions) (ACPAgentSession, error) {
	d.mu.Lock()
	d.started++
	id := d.started
	d.mu.Unlock()
	return &poolFakeAgent{pid: 1000 + id}, nil
}

type poolFakeAgent struct{ pid int }

func (a *poolFakeAgent) Initialize(context.Context) (acpclient.InitializeResult, error) {
	return acpclient.InitializeResult{
		ProtocolVersion:   1,
		AgentCapabilities: acpclient.AgentCapabilities{MCPCapabilities: acpclient.MCPCapabilities{HTTP: true}},
	}, nil
}
func (a *poolFakeAgent) NewSession(context.Context, acpclient.NewSessionOptions) (acpclient.SessionInfo, error) {
	return acpclient.SessionInfo{SessionID: "s1"}, nil
}
func (a *poolFakeAgent) SetModel(context.Context, string, string) error { return nil }
func (a *poolFakeAgent) SetConfigOption(context.Context, string, string, string) ([]acpclient.ConfigOption, error) {
	return nil, nil
}
func (a *poolFakeAgent) StartPrompt(context.Context, acpclient.PromptRequest, acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	ch := make(chan acpclient.PromptOutcome, 1)
	ch <- acpclient.PromptOutcome{Result: acpclient.PromptResult{StopReason: "end_turn"}}
	return ch, nil
}
func (a *poolFakeAgent) Prompt(context.Context, acpclient.PromptRequest, acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	return acpclient.PromptResult{StopReason: "end_turn"}, nil
}
func (a *poolFakeAgent) Cancel(string) error                        { return nil }
func (a *poolFakeAgent) CloseSession(context.Context, string) error { return nil }
func (a *poolFakeAgent) PID() int                                   { return a.pid }
func (a *poolFakeAgent) DeniedRequests() int64                      { return 0 }
func (a *poolFakeAgent) AllowedRequests() int64                     { return 0 }
func (a *poolFakeAgent) Close() error                               { return nil }
func (a *poolFakeAgent) Stop() error                                { return nil }

func TestACPSubPoolAndScopedBreakerAndSandboxKeyTenantIsolation(t *testing.T) {
	// 1. ACPSubPool tenant isolation.
	bao := newMockTenantOpenBaoServer(t)
	store, err := NewOpenBaoCredentialStore(OpenBaoConfig{
		Addr:             bao.srv.URL,
		Token:            "bao-tok",
		AllowHTTP:        true,
		MultiTenant:      true,
		HydrationBaseDir: filepath.Join(t.TempDir(), "pool-creds"),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	_, _ = store.StoreProviderCredential(ctx, ProviderCredentialRecord{TenantID: "tenant-a", UID: "alice", Provider: "claude-sub", Credential: "a-tok"})
	_, _ = store.StoreProviderCredential(ctx, ProviderCredentialRecord{TenantID: "tenant-b", UID: "alice", Provider: "claude-sub", Credential: "b-tok"})

	pool := NewACPSubPool(ctx, t.TempDir(), func() *OpenBaoCredentialStore { return store }, nil, nil)
	defer pool.Close()

	drv := &poolCounterDriver{}
	agentCfg := AgentConfig{Name: "claude", Provider: "claude-sub", Driver: "pool-counter", MaxSessions: 10}

	leaseA, err := pool.AcquireForTenant(ctx, "tenant-a", "alice", agentCfg, drv, "")
	if err != nil {
		t.Fatalf("AcquireForTenant(tenant-a): %v", err)
	}
	leaseB, err := pool.AcquireForTenant(ctx, "tenant-b", "alice", agentCfg, drv, "")
	if err != nil {
		t.Fatalf("AcquireForTenant(tenant-b): %v", err)
	}
	if leaseA.Agent().PID() == leaseB.Agent().PID() {
		t.Fatal("distinct tenants with identical UID must NEVER share an acp-sub process")
	}
	leaseA.Release(ctx, false)
	leaseB.Release(ctx, false)

	// Evicting tenant-a removes ONLY tenant-a's process.
	if n := pool.EvictUserProviderForTenant("tenant-a", "alice", "claude-sub"); n != 1 {
		t.Fatalf("EvictUserProviderForTenant(tenant-a) = %d, want 1", n)
	}
	if st := pool.Stats(); st.ActiveProcesses != 1 {
		t.Fatalf("remaining ActiveProcesses = %d, want 1 (tenant-b)", st.ActiveProcesses)
	}

	// 2. ScopedBreakerRegistry tenant isolation.
	reg := NewScopedBreakerRegistry(nil)
	reg.TripForTenant("tenant-a", "claude-sub", "", StopQuotaExceeded, "429", time.Minute)
	if openA, _ := reg.CheckForTenant("tenant-a", "claude-sub", "", true); !openA {
		t.Fatal("tenant-a breaker should be open")
	}
	if openB, _ := reg.CheckForTenant("tenant-b", "claude-sub", "", true); openB {
		t.Fatal("tenant-b breaker MUST remain closed when tenant-a trips")
	}
	reg.TripForTenant("tenant-b", "claude-sub", "", StopAuthRequired, "401", time.Minute)
	if n := reg.ResetTenant("tenant-a"); n != 1 {
		t.Fatalf("ResetTenant(tenant-a) = %d, want 1", n)
	}
	if openA, _ := reg.CheckForTenant("tenant-a", "claude-sub", "", false); openA {
		t.Fatal("tenant-a breaker should be closed after ResetTenant")
	}
	if openB, _ := reg.CheckForTenant("tenant-b", "claude-sub", "", false); !openB {
		t.Fatal("tenant-b breaker MUST remain open after ResetTenant(tenant-a)")
	}

	// 3. SandboxKey tenant isolation (same DispatchID/JobID/Attempt across two tenants).
	sbx := NewSandboxRegistry(SandboxRegistryConfig{AllowLoopbackURL: true})
	defer sbx.Close()
	keyA := SandboxKey{TenantID: "tenant-a", DispatchID: "disp-same", JobID: "JOB-1", Attempt: 1}
	keyB := SandboxKey{TenantID: "tenant-b", DispatchID: "disp-same", JobID: "JOB-1", Attempt: 1}
	if err := sbx.RegisterHTTPForTenant(keyA, "http://127.0.0.1:41001/mcp", "tok-a", "tenant-a", time.Hour); err != nil {
		t.Fatalf("RegisterHTTPForTenant(tenant-a): %v", err)
	}
	if err := sbx.RegisterHTTPForTenant(keyB, "http://127.0.0.1:41002/mcp", "tok-b", "tenant-b", time.Hour); err != nil {
		t.Fatalf("RegisterHTTPForTenant(tenant-b): %v (must not conflict across tenants)", err)
	}
	lA, err := sbx.Claim(keyA)
	if err != nil || lA.TenantID() != "tenant-a" {
		t.Fatalf("Claim(keyA) = (%v, %v)", lA, err)
	}
	lB, err := sbx.Claim(keyB)
	if err != nil || lB.TenantID() != "tenant-b" {
		t.Fatalf("Claim(keyB) = (%v, %v)", lB, err)
	}
	lA.Release()
	lB.Release()
}

func TestGatewayStatusFailClosedByDefaultAndTenantUsageIsolation(t *testing.T) {
	introspect := startMockTokenIntrospect(t, "ctrl-secret", nil)
	pol := &Policy{
		Version:       1,
		DefaultPolicy: "default",
		Agents: map[string]AgentConfig{
			"pi": {
				Provider:    "openai",
				Adapter:     AdapterTypePiHTTP,
				Driver:      DriverNamePiHTTP,
				BillingMode: BillingModeAPI,
				Models:      []string{"gpt-4o"},
			},
		},
		Policies: map[string]PolicyTarget{
			"default": {Agent: "pi", Model: "gpt-4o"},
		},
	}

	// Default Config (RequireStatusAuth=false, AllowUnauthenticatedStatus=false) MUST fail closed!
	gw, err := New(Config{
		PolicyStore:            NewPolicyStore(pol, DefaultDrivers()),
		ControlPlaneURL:        introspect.URL,
		ControlToken:           "ctrl-secret",
		ControlPlaneHTTPClient: introspect.Client(),
		MultiTenant:            true,
	}, nil)
	if err != nil {
		t.Fatalf("New gateway: %v", err)
	}
	t.Cleanup(gw.Close)
	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)

	// Unauthenticated GET /v1/acp/status fails closed 401 by default.
	resp, err := http.Get(srv.URL + PathACPStatus)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /v1/acp/status = %d, want 401 fail-closed", resp.StatusCode)
	}

	// Authenticated GET /v1/acp/status without tenant_id fails closed 400 in MultiTenant mode.
	reqNoTenant, _ := http.NewRequest(http.MethodGet, srv.URL+PathACPStatus, nil)
	reqNoTenant.Header.Set("Authorization", "Bearer ctrl-secret")
	respNoTenant, err := http.DefaultClient.Do(reqNoTenant)
	if err != nil {
		t.Fatal(err)
	}
	_ = respNoTenant.Body.Close()
	if respNoTenant.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET /v1/acp/status without tenant_id in MultiTenant = %d, want 400", respNoTenant.StatusCode)
	}

	// Record usage for tenant-a and tenant-b on the same job ID and verify status isolation.
	resPol, _ := pol.Resolve(SessionContext{Policy: "default"})
	gw.recordUsageForTenant("tenant-a", "ws-1", "JOB-SHARED", resPol, "gpt-4o", billing.UsageTokens{InputTokens: 100, OutputTokens: 50})
	gw.recordUsageForTenant("tenant-b", "ws-1", "JOB-SHARED", resPol, "gpt-4o", billing.UsageTokens{InputTokens: 700, OutputTokens: 300})

	reqA, _ := http.NewRequest(http.MethodGet, srv.URL+PathACPStatus+"?tenant_id=tenant-a", nil)
	reqA.Header.Set("Authorization", "Bearer ctrl-secret")
	respA, err := http.DefaultClient.Do(reqA)
	if err != nil {
		t.Fatal(err)
	}
	var stA StatusResponse
	if err := json.NewDecoder(respA.Body).Decode(&stA); err != nil {
		t.Fatal(err)
	}
	_ = respA.Body.Close()
	if respA.StatusCode != http.StatusOK || stA.TenantID != "tenant-a" || stA.Usage.Jobs["JOB-SHARED"].TotalTokens != 150 {
		t.Fatalf("tenant-a status = %d %+v", respA.StatusCode, stA.Usage.Jobs)
	}

	// Tenant-scoped breaker reset fails closed without tenant_id in MultiTenant mode.
	brNoTenant, _ := http.NewRequest(http.MethodPost, srv.URL+PathACPBreakerReset, nil)
	brNoTenant.Header.Set("Authorization", "Bearer ctrl-secret")
	brResp, err := http.DefaultClient.Do(brNoTenant)
	if err != nil {
		t.Fatal(err)
	}
	_ = brResp.Body.Close()
	if brResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("POST /v1/acp/breaker/reset without tenant_id = %d, want 400", brResp.StatusCode)
	}
}

func TestTunnelMuxFrameSizeBufferAndDeadlineLimits(t *testing.T) {
	c1, c2 := net.Pipe()
	serverMux := NewTunnelMux(c1, nil, false, nil)
	clientMux := NewTunnelMux(c2, nil, true, nil)
	defer func() {
		_ = serverMux.Close()
		_ = clientMux.Close()
	}()

	// 1. Read deadline expires cleanly without closing stream.
	acceptCh := make(chan net.Conn, 1)
	go func() {
		st, err := serverMux.AcceptStream(context.Background())
		if err == nil {
			acceptCh <- st
		}
	}()
	clientStream, err := clientMux.OpenStream(context.Background())
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	serverStream := <-acceptCh
	defer func() {
		_ = clientStream.Close()
		_ = serverStream.Close()
	}()

	_ = serverStream.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	buf := make([]byte, 16)
	if _, err := serverStream.Read(buf); err == nil {
		t.Fatal("expected read deadline timeout error")
	}
	_ = serverStream.SetReadDeadline(time.Time{})

	// Normal write/read still works after deadline reset.
	if _, err := clientStream.Write([]byte("hello")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	n, err := serverStream.Read(buf)
	if err != nil || string(buf[:n]) != "hello" {
		t.Fatalf("Read after deadline clear = (%q, %v), want hello", string(buf[:n]), err)
	}

	// 2. Oversized frame (> MaxTunnelFrameBytes) closes the mux fail-closed.
	p1, p2 := net.Pipe()
	mux2 := NewTunnelMux(p1, nil, false, nil)
	defer func() {
		_ = mux2.Close()
		_ = p2.Close()
	}()
	var hdr [tunnelHeaderBytes]byte
	hdr[0] = frameData
	binary.BigEndian.PutUint32(hdr[1:5], 1)
	binary.BigEndian.PutUint32(hdr[5:9], MaxTunnelFrameBytes+1)
	_, _ = p2.Write(hdr[:])
	select {
	case <-mux2.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("mux did not terminate on oversized frame")
	}
}

func TestACPGatewayOTLPGenAIAttributesAndTraceParent(t *testing.T) {
	const (
		traceID  = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentID = "00f067aa0ba902b7"
	)
	req := httptest.NewRequest(http.MethodGet, PathACPSession, nil)
	req.Header.Set("Traceparent", "00-"+traceID+"-"+parentID+"-01")
	tid, sid, pid, outTP := childTraceContext(req)
	if tid != traceID || pid != parentID || !isValidHexID(sid, 16) || outTP != "00-"+traceID+"-"+sid+"-01" {
		t.Fatalf("childTraceContext mismatch: tid=%q sid=%q pid=%q out=%q", tid, sid, pid, outTP)
	}

	exp := &otlpExporter{deployEnv: "prod"}
	payload := exp.buildTracesPayload(OTLPEvent{
		Start:        time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC),
		End:          time.Date(2026, 7, 1, 12, 0, 2, 0, time.UTC),
		TenantID:     "tenant-obs",
		WorkstreamID: "ws-obs",
		JobID:        "job-obs",
		Attempt:      2,
		TraceID:      tid,
		SpanID:       sid,
		ParentSpanID: pid,
		Provider:     "anthropic-api",
		Adapter:      AdapterTypePiHTTP,
		Agent:        "claude",
		Model:        "claude-sonnet-4",
		BillingMode:  BillingModeAPI,
		InputTokens:  120,
		OutputTokens: 80,
	})
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	for _, want := range []string{
		`"traceId":"` + traceID + `"`,
		`"spanId":"` + sid + `"`,
		`"parentSpanId":"` + parentID + `"`,
		`"key":"gen_ai.request.model"`,
		`"stringValue":"claude-sonnet-4"`,
		`"key":"gen_ai.system"`,
		`"stringValue":"anthropic"`,
		`"key":"tenant.id"`,
		`"stringValue":"tenant-obs"`,
		`"key":"workstream.id"`,
		`"stringValue":"ws-obs"`,
		`"key":"job.id"`,
		`"stringValue":"job-obs"`,
		`"key":"deploy.env"`,
		`"stringValue":"prod"`,
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("OTLP trace payload missing %s:\n%s", want, s)
		}
	}

	// Vendor-agnostic proxy error copy check.
	pol, err := ParsePolicy([]byte(`{
		"agents": {"agy": {"driver": "agy"}},
		"policies": {"default": {"agent": "agy", "model": "gemini-2.5-pro"}}
	}`), DefaultDrivers())
	if err != nil {
		t.Fatal(err)
	}
	prx, err := StartConnectProxy(context.Background(), NewPolicyStore(pol, DefaultDrivers()), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prx.Close() }()
	rr := httptest.NewRecorder()
	cReq := httptest.NewRequest(http.MethodConnect, "https://blocked.example:443", nil)
	cReq.URL.Host = "blocked.example:443"
	cReq.Host = "blocked.example:443"
	prx.ServeHTTP(rr, cReq)
	if rr.Code != http.StatusForbidden || strings.Contains(rr.Body.String(), "Antigravity") || !strings.Contains(rr.Body.String(), "configured provider allowlist") {
		t.Fatalf("proxy refusal = %d %q, want 403 vendor-agnostic message", rr.Code, rr.Body.String())
	}
}

func TestMultiTenantSandboxTunnelCloseCleansRegistryAndToken(t *testing.T) {
	pol := &Policy{
		DefaultPolicy: "default",
		Agents: map[string]AgentConfig{
			"pi": {
				Provider:    "openai",
				Adapter:     AdapterTypePiHTTP,
				Driver:      DriverNamePiHTTP,
				BillingMode: BillingModeAPI,
				Models:      []string{"fast"},
			},
		},
		Policies: map[string]PolicyTarget{
			"default": {Agent: "pi", Model: "fast"},
		},
	}
	gw, err := New(Config{
		ControlToken:    "ctrl-secret",
		PolicyStore:     NewPolicyStore(pol, DefaultDrivers()),
		MultiTenant:     true,
		ControlPlaneURL: "http://127.0.0.1:1",
		IdentityHeader:  "X-Pomerium-Claim-Email",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.Close)

	srv := httptest.NewServer(gw)
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	dialTunnel := func(token string) (net.Conn, int) {
		conn, err := net.Dial("tcp", u.Host)
		if err != nil {
			t.Fatalf("dial tunnel: %v", err)
		}
		reqStr := "GET " + PathSandboxTunnel + "?dispatch_id=d-1&job_id=j-1&attempt=1 HTTP/1.1\r\n" +
			"Host: " + u.Host + "\r\n" +
			"Connection: Upgrade\r\n" +
			"Upgrade: " + TunnelProtocol + "\r\n" +
			"Authorization: Bearer ctrl-secret\r\n" +
			"X-Pomerium-Claim-Email: worker-1\r\n" +
			"X-Tenant-ID: tenant-alpha\r\n" +
			HeaderSandboxToken + ": " + token + "\r\n\r\n"
		if _, err := io.WriteString(conn, reqStr); err != nil {
			_ = conn.Close()
			t.Fatalf("write upgrade request: %v", err)
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
		if err != nil {
			_ = conn.Close()
			t.Fatalf("read upgrade response: %v", err)
		}
		if resp.StatusCode != http.StatusSwitchingProtocols {
			_ = resp.Body.Close()
			_ = conn.Close()
			return nil, resp.StatusCode
		}
		return conn, resp.StatusCode
	}

	conn1, status := dialTunnel("sbx-secret-one")
	if status != http.StatusSwitchingProtocols {
		t.Fatalf("first tunnel status = %d, want 101", status)
	}

	key := SandboxKey{TenantID: "tenant-alpha", DispatchID: "d-1", JobID: "j-1", Attempt: 1}
	if !gw.sandboxes.HasActive(key) {
		_ = conn1.Close()
		t.Fatal("expected active tenant-scoped sandbox tunnel")
	}

	// Capture pointer to underlying sandboxEntry so we can verify sandboxToken is zeroed on close.
	gw.sandboxes.mu.RLock()
	entry := gw.sandboxes.entries[key]
	gw.sandboxes.mu.RUnlock()
	if entry == nil {
		_ = conn1.Close()
		t.Fatal("expected entry under tenant-qualified key in SandboxRegistry")
	}

	// Close the client side of the reverse tunnel; DeleteIfMux must immediately
	// remove the tenant-scoped entry and zero sandboxToken.
	_ = conn1.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !gw.sandboxes.HasActive(key) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if gw.sandboxes.HasActive(key) {
		t.Fatal("tenant-scoped tunnel leaked in SandboxRegistry after close")
	}
	gw.sandboxes.mu.RLock()
	tokCopy := append([]byte(nil), entry.sandboxToken...)
	gw.sandboxes.mu.RUnlock()
	if len(tokCopy) != 0 {
		t.Fatalf("sandboxToken not wiped after tunnel close: %q", string(tokCopy))
	}

	// Immediate reconnect with the same key must succeed (no 409 Conflict from leaked entry).
	conn2, status2 := dialTunnel("sbx-secret-two")
	if status2 != http.StatusSwitchingProtocols {
		t.Fatalf("reconnect tunnel status = %d, want 101 (leaked entry causes 409)", status2)
	}
	_ = conn2.Close()
}

func TestMultiTenantSandboxDeleteFailClosedAndHeaderConsistency(t *testing.T) {
	pol := &Policy{
		DefaultPolicy: "default",
		Agents: map[string]AgentConfig{
			"pi": {
				Provider:    "openai",
				Adapter:     AdapterTypePiHTTP,
				Driver:      DriverNamePiHTTP,
				BillingMode: BillingModeAPI,
				Models:      []string{"fast"},
			},
		},
		Policies: map[string]PolicyTarget{
			"default": {Agent: "pi", Model: "fast"},
		},
	}
	gw, err := New(Config{
		ControlToken:    "ctrl-secret",
		PolicyStore:     NewPolicyStore(pol, DefaultDrivers()),
		MultiTenant:     true,
		ControlPlaneURL: "http://127.0.0.1:1",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.Close)

	// Verify parsePrincipalContextFromRequest honors standard X-Tenant-ID as well as X-Ortus-Tenant-ID.
	pReq := httptest.NewRequest(http.MethodGet, "/v1/session", nil)
	pReq.Header.Set("X-Tenant-ID", "tenant-std")
	if pc := parsePrincipalContextFromRequest(pReq); pc.TenantID != "tenant-std" {
		t.Fatalf("parsePrincipalContextFromRequest X-Tenant-ID = %q, want tenant-std", pc.TenantID)
	}

	// Register HTTP sandbox via standard X-Tenant-ID header.
	regBody := `{"dispatch_id":"d-del","job_id":"j-del","attempt":1,"endpoint_url":"http://pod.sandbox.svc.cluster.local:8080","sandbox_token":"sbx-del-tok"}`
	postReq := httptest.NewRequest(http.MethodPost, PathSandboxRegister, strings.NewReader(regBody))
	postReq.Header.Set("Authorization", "Bearer ctrl-secret")
	postReq.Header.Set("X-Tenant-ID", "tenant-alpha")
	postRR := httptest.NewRecorder()
	gw.ServeHTTP(postRR, postReq)
	if postRR.Code != http.StatusCreated {
		t.Fatalf("POST /v1/sandbox/register with X-Tenant-ID = %d %s, want 201", postRR.Code, postRR.Body.String())
	}

	// DELETE without tenant header MUST fail closed with 403 in MultiTenant mode.
	delNoTenant := httptest.NewRequest(http.MethodDelete, PathSandboxRegister+"?dispatch_id=d-del&job_id=j-del&attempt=1", nil)
	delNoTenant.Header.Set("Authorization", "Bearer ctrl-secret")
	rrNoTenant := httptest.NewRecorder()
	gw.ServeHTTP(rrNoTenant, delNoTenant)
	if rrNoTenant.Code != http.StatusForbidden {
		t.Fatalf("DELETE without tenant in MultiTenant = %d %s, want 403", rrNoTenant.Code, rrNoTenant.Body.String())
	}

	// DELETE with wrong tenant MUST fail with 403.
	delWrong := httptest.NewRequest(http.MethodDelete, PathSandboxRegister+"?dispatch_id=d-del&job_id=j-del&attempt=1", nil)
	delWrong.Header.Set("Authorization", "Bearer ctrl-secret")
	delWrong.Header.Set("X-Tenant-ID", "tenant-beta")
	rrWrong := httptest.NewRecorder()
	gw.ServeHTTP(rrWrong, delWrong)
	if rrWrong.Code != http.StatusForbidden {
		t.Fatalf("DELETE cross-tenant = %d %s, want 403", rrWrong.Code, rrWrong.Body.String())
	}

	// DELETE with matching X-Tenant-ID MUST succeed with 200.
	delOK := httptest.NewRequest(http.MethodDelete, PathSandboxRegister+"?dispatch_id=d-del&job_id=j-del&attempt=1", nil)
	delOK.Header.Set("Authorization", "Bearer ctrl-secret")
	delOK.Header.Set("X-Tenant-ID", "tenant-alpha")
	rrOK := httptest.NewRecorder()
	gw.ServeHTTP(rrOK, delOK)
	if rrOK.Code != http.StatusOK {
		t.Fatalf("DELETE matching tenant = %d %s, want 200", rrOK.Code, rrOK.Body.String())
	}
}

func TestAuthorizeSessionAccessMapsMissingTenantIDTo403(t *testing.T) {
	mockBao := newMockTenantOpenBaoServer(t)

	pol := &Policy{
		DefaultPolicy: "default",
		Agents: map[string]AgentConfig{
			"claude-personal": {
				Provider:           "anthropic",
				Driver:             DriverNameAgy,
				Scope:              ScopePersonal,
				CredentialProvider: "claude",
				Models:             []string{"claude-sonnet-4"},
			},
		},
		Policies: map[string]PolicyTarget{
			"default": {Agent: "claude-personal", Model: "claude-sonnet-4"},
		},
	}
	gw, err := New(Config{
		ControlToken:    "ctrl-secret",
		PolicyStore:     NewPolicyStore(pol, DefaultDrivers()),
		MultiTenant:     true,
		ControlPlaneURL: "http://127.0.0.1:1",
		OpenBao: OpenBaoConfig{
			Addr:        mockBao.srv.URL,
			Token:       "bao-tok",
			MultiTenant: true,
			AllowHTTP:   true,
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.Close)

	_, status, authErr := gw.authorizeSessionAccess(
		context.Background(),
		PrincipalContext{
			Principal:   "service:autonomous",
			DelegatedBy: "user:alice",
			SessionMode: SessionModeAutonomous,
			TenantID:    "", // Missing in MultiTenant mode
		},
		pol.Agents["claude-personal"],
	)
	if status != http.StatusForbidden || !errors.Is(authErr, ErrMissingTenantID) {
		t.Fatalf("authorizeSessionAccess missing tenant = (%d, %v), want (403, ErrMissingTenantID)", status, authErr)
	}
}

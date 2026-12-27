package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/interactive"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestMultiTenantWorkerTokenMintedFlowsEndToEnd(t *testing.T) {
	t.Parallel()

	const rawWorkerToken = "mt-worker-fabric-token-0123456789abcdef"

	type mintedGrant struct {
		TenantID     string
		Flow         string
		Job          string
		SessionID    string
		Principal    string
		WorkstreamID string
	}

	var (
		mu              sync.Mutex
		minted          = map[string]mintedGrant{}
		mintSeq         int
		bundleObjects   = map[string][]byte{}
		callbackPaths   []string
		callbackTenants []string
		egressTenants   []string
		acpRegisterReq  map[string]any
		acpRegisterHdr  string
		acpDeleteQuery  string
		acpDeleteHdr    string
		acpSessionHdr   string
		acpTunnelHdr    string
	)

	// Fail-closed multi-tenant server simulating ao-control + ao-egress + ao-acp:
	// rawWorkerToken is ONLY accepted on POST /api/v1/tokens/mint and on ao-acp
	// worker-fabric routes WITH an explicit X-Tenant-ID/tenant_id. Every other
	// route strictly rejects rawWorkerToken and requires a freshly minted,
	// tenant-bound token.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tokens/mint":
			if auth != rawWorkerToken {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"mint requires worker token"}`))
				return
			}
			var req cp.TokenMintRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if strings.TrimSpace(req.TenantID) == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"tenant_id required in multi-tenant mode"}`))
				return
			}
			if req.Flow == "session" && (strings.TrimSpace(req.SessionID) == "" || strings.TrimSpace(req.Principal) == "") {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"session flow requires session_id and principal"}`))
				return
			}
			mu.Lock()
			mintSeq++
			tok := fmt.Sprintf("minted-%s-%s-%d", req.Flow, req.TenantID, mintSeq)
			minted[tok] = mintedGrant{
				TenantID:     req.TenantID,
				Flow:         req.Flow,
				Job:          req.Job,
				SessionID:    req.SessionID,
				Principal:    req.Principal,
				WorkstreamID: req.WorkstreamID,
			}
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": tok})
			return

		case strings.HasPrefix(r.URL.Path, "/api/v1/bundles/") || strings.HasPrefix(r.URL.Path, "/api/v1/checkpoints/"):
			if auth == rawWorkerToken {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"static worker token forbidden in multi-tenant mode"}`))
				return
			}
			mu.Lock()
			grant, ok := minted[auth]
			mu.Unlock()
			if !ok || grant.TenantID == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if hdrTid := r.Header.Get(cp.HeaderTenantID); hdrTid != "" && hdrTid != grant.TenantID {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			storageKey := grant.TenantID + ":" + r.URL.Path
			switch r.Method {
			case http.MethodPut:
				data, _ := io.ReadAll(r.Body)
				mu.Lock()
				bundleObjects[storageKey] = data
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"key":    r.URL.Path,
					"size":   len(data),
					"sha256": r.Header.Get(cp.HeaderContentSHA256),
				})
			case http.MethodGet:
				mu.Lock()
				data, found := bundleObjects[storageKey]
				mu.Unlock()
				if !found {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
			return

		case strings.HasPrefix(r.URL.Path, "/api/v1/sessions/"):
			if auth == rawWorkerToken {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"raw worker token rejected on session callback"}`))
				return
			}
			mu.Lock()
			grant, ok := minted[auth]
			mu.Unlock()
			if !ok || grant.Flow != "session" || grant.TenantID == "" || grant.SessionID == "" || grant.Principal == "" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"valid minted session token required"}`))
				return
			}
			if !strings.Contains(r.URL.Path, "/"+grant.SessionID+"/") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			mu.Lock()
			callbackPaths = append(callbackPaths, r.URL.Path)
			callbackTenants = append(callbackTenants, grant.TenantID)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return

		case r.Method == http.MethodPost && r.URL.Path == "/v1/llm/chat/completions":
			if auth == rawWorkerToken {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"raw worker token rejected by ao-egress"}`))
				return
			}
			if r.Header.Get(protocol.DefaultIdentityHeader) == "" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"missing worker identity header"}`))
				return
			}
			mu.Lock()
			grant, ok := minted[auth]
			mu.Unlock()
			if !ok || grant.Flow != "egress" || grant.TenantID == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mu.Lock()
			egressTenants = append(egressTenants, grant.TenantID)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":    "rev-mt-1",
				"model": "review",
				"choices": []map[string]any{{
					"message": map[string]any{
						"content": `{"passed":true,"summary":"clean multi-tenant review","findings":[]}`,
					},
				}},
			})
			return

		case r.URL.Path == "/v1/sandbox/register":
			if auth != rawWorkerToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			tidHdr := strings.TrimSpace(r.Header.Get(cp.HeaderTenantID))
			if tidHdr == "" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"missing X-Tenant-ID"}`))
				return
			}
			switch r.Method {
			case http.MethodPost:
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if body["tenant_id"] != tidHdr {
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(`{"error":"tenant_id body mismatch"}`))
					return
				}
				mu.Lock()
				acpRegisterReq = body
				acpRegisterHdr = tidHdr
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"status":"registered"}`))
			case http.MethodDelete:
				if r.URL.Query().Get("tenant_id") != tidHdr {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				mu.Lock()
				acpDeleteQuery = r.URL.Query().Get("tenant_id")
				acpDeleteHdr = tidHdr
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"deleted":true}`))
			}
			return

		case r.URL.Path == "/v1/sandbox/tunnel":
			if auth != rawWorkerToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			tidHdr := strings.TrimSpace(r.Header.Get(cp.HeaderTenantID))
			mu.Lock()
			acpTunnelHdr = tidHdr
			mu.Unlock()
			if tidHdr == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			// Return 503 after recording header so DialSandboxTunnel terminates promptly.
			w.WriteHeader(http.StatusServiceUnavailable)
			return

		case r.URL.Path == "/v1/acp/session":
			if auth != rawWorkerToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			tidHdr := strings.TrimSpace(r.Header.Get(cp.HeaderTenantID))
			mu.Lock()
			acpSessionHdr = tidHdr
			mu.Unlock()
			if tidHdr == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			// Return 503 so ACPGatewayExecutor triggers fallback promptly after proving header propagation.
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	dir := t.TempDir()
	workerTokPath := filepath.Join(dir, "worker-token")
	if err := os.WriteFile(workerTokPath, []byte(rawWorkerToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hatchetTokPath := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTokPath, []byte("hatchet-jwt\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		WorkerID:  "worker-mt-test",
		StateDir:  stateDir,
		DiskPath:  stateDir,
		Backend:   config.BackendSmolvm,
		DeployEnv: "dev",
		Smolvm:    config.Smolvm{Packs: map[string]string{"agent.smolmachine": "/packs/agent.smolmachine"}},
		ControlPlane: config.ControlPlane{
			URL:            srv.URL,
			IdentityHeader: protocol.DefaultIdentityHeader,
		},
		Hatchet: &config.Hatchet{
			URL:              "http://127.0.0.1:8080",
			TenantID:         "tenant-default",
			TokenFile:        hatchetTokPath,
			ControlTokenFile: workerTokPath,
			BundlesURL:       srv.URL,
			EgressURL:        srv.URL,
			ReviewGatewayURL: srv.URL,
			ACPGateway: &config.HatchetACPGateway{
				URL:           srv.URL,
				SandboxURL:    srv.URL,
				TokenFile:     workerTokPath,
				SandboxMode:   protocol.SandboxTunnelModeHTTP,
				ListenAddr:    "127.0.0.1:0",
				AdvertiseHost: "127.0.0.1",
			},
		},
	}

	rt, err := NewDefaultHatchetRuntime(cfg, nil, quietLog())
	if err != nil {
		t.Fatalf("NewDefaultHatchetRuntime: %v", err)
	}

	ctx := context.Background()

	// 1. Bundles upload + fetch using minted tenant-scoped token (NEVER raw worker-token).
	gw := rt.Engineering.Workspaces.(*engineering.GitWorkspaces)
	cpBundles := gw.Bundles.(*engineering.ControlPlaneBundles)
	tmpBundle := filepath.Join(dir, "snap.bundle")
	if err := os.WriteFile(tmpBundle, []byte("bundle-bytes-tenant-a"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctxA := cp.WithTenantID(ctx, "tenant-a")
	ref, err := cpBundles.UploadSnapshot(ctxA, engineering.WorkstreamKey{WorkstreamID: "ws-1", Branch: "ao/ws-1"}, "snap1", tmpBundle)
	if err != nil {
		t.Fatalf("UploadSnapshot(tenant-a): %v", err)
	}
	var fetched bytes.Buffer
	if err := cpBundles.FetchBundle(ctxA, engineering.WorkstreamKey{WorkstreamID: "ws-1"}, ref, &fetched); err != nil {
		t.Fatalf("FetchBundle(tenant-a): %v", err)
	}
	if fetched.String() != "bundle-bytes-tenant-a" {
		t.Fatalf("fetched bundle = %q, want bundle-bytes-tenant-a", fetched.String())
	}

	// Verify GitWorkspaces.SeedBundle propagates ws.TenantID into ctx for bundle fetching.
	_, _, seedErr := gw.SeedBundle(ctx, deliverable.WorkstreamContext{
		TenantID:     "tenant-a",
		WorkstreamID: "ws-seed",
		RunID:        "run-1",
	}, engineering.StorySpec{
		StoryID:    "S-1",
		Repository: "demo/app",
		Branch:     "ao/s1",
	})
	// SeedBundle should reach 404 (not 401/403!), proving minted tenant-a token was accepted by bundles endpoint.
	if seedErr == nil || !strings.Contains(seedErr.Error(), "not found") {
		t.Fatalf("SeedBundle expected bundle 404 (after authenticated tenant-a mint), got: %v", seedErr)
	}

	// 2. Checkpoints Put + Get using minted tenant-scoped token (NEVER raw worker-token).
	ckptRef, err := rt.Checkpoints.Put(ctxA, "sess-ckpt-1", []byte("checkpoint-ok"))
	if err != nil {
		t.Fatalf("Checkpoints.Put(tenant-a): %v", err)
	}
	gotCkpt, err := rt.Checkpoints.Get(ctxA, ckptRef)
	if err != nil || string(gotCkpt) != "checkpoint-ok" {
		t.Fatalf("Checkpoints.Get(tenant-a) = (%q, %v), want checkpoint-ok", string(gotCkpt), err)
	}

	// 3. GatewayAdversarialReviewer uses minted tenant-scoped egress token (NEVER raw worker-token).
	revRes, err := rt.Engineering.Reviewer.Review(ctx, engineering.AdversarialReviewRequest{
		TenantID:     "tenant-a",
		WorkstreamID: "ws-rev-1",
		RunID:        "run-rev-1",
		Attempt:      1,
		WorkClassID:  "autonomous-feature",
		StoryID:      "S-REV-1",
		ModelAlias:   "review",
	})
	if err != nil || !revRes.EffectivePassed() {
		t.Fatalf("Reviewer.Review(tenant-a) = (%+v, %v), want passed", revRes, err)
	}

	// 4. Interactive LeaseManager wired by defaultInteractiveLeaseManager runs real
	// start -> checkpoint -> stop lifecycle against strict multi-tenant session callback auth.
	fakeBackend := &fakemachine.Backend{Dir: filepath.Join(dir, "fake-machines"), BackendName: "gvisor"}
	lm, err := defaultInteractiveLeaseManager(cfg, fakeBackend, rt.Checkpoints, srv.Client(), quietLog())
	if err != nil {
		t.Fatalf("defaultInteractiveLeaseManager: %v", err)
	}
	leaseDone := make(chan interactive.LeaseResult, 1)
	leaseErrCh := make(chan error, 1)
	go func() {
		res, lerr := lm.RunLease(ctx, interactive.LeaseRequest{
			SessionID:    "isess-mt-1",
			TenantID:     "tenant-a",
			WorkstreamID: "ws-int-1",
			Principal:    "alice@example.com",
			Profile:      "standard",
			DeployEnv:    "dev",
			WorkspaceURI: "scratch://mt-test",
		})
		leaseDone <- res
		leaseErrCh <- lerr
	}()
	// Wait for lease to become active, then trigger checkpoint + stop through the REAL LeaseManager.
	var active bool
	for range 200 {
		if _, ok := lm.Active("isess-mt-1"); ok {
			active = true
			break
		}
		select {
		case lerr := <-leaseErrCh:
			t.Fatalf("interactive LeaseManager.RunLease exited early: %v", lerr)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if !active {
		t.Fatal("interactive lease isess-mt-1 did not become active")
	}
	if _, _, err := lm.Checkpoint(ctx, "isess-mt-1", false); err != nil {
		t.Fatalf("LeaseManager.Checkpoint(isess-mt-1): %v", err)
	}
	if _, err := lm.Stop(ctx, "isess-mt-1", "done"); err != nil {
		t.Fatalf("LeaseManager.Stop(isess-mt-1): %v", err)
	}
	if lerr := <-leaseErrCh; lerr != nil {
		t.Fatalf("LeaseManager.RunLease returned error: %v", lerr)
	}
	<-leaseDone

	// Also exercise failure escalation through the exact wired callbacks from defaultInteractiveLeaseManager.
	lm.Callbacks().OnLeaseEnded(ctx, interactive.LeaseResult{
		SessionID:    "isess-mt-1",
		TenantID:     "tenant-a",
		WorkstreamID: "ws-int-1",
		Principal:    "alice@example.com",
		State:        interactive.LeaseStateFailed,
		Reason:       "simulated-failure",
		BrokerURL:    "http://127.0.0.1:7700",
	})

	// 5. ACPGatewayExecutor HTTP register + session + deregister propagates ws.TenantID.
	acpExec := rt.Engineering.Sessions.(*engineering.ACPGatewayExecutor)
	acpExec.MachineFactory = func(mctx context.Context, _ deliverable.WorkstreamContext, spec engineering.StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
		m, merr := fakeBackend.Create(mctx, machine.Spec{Name: "acp-" + spec.StoryID})
		if merr != nil {
			return nil, nil, merr
		}
		return m, func() { _ = m.Delete(context.WithoutCancel(mctx)) }, nil
	}
	acpExec.Fallback = fakeFallbackSession{}
	_, err = acpExec.RunSession(ctx, deliverable.WorkstreamContext{
		TenantID:     "tenant-a",
		WorkstreamID: "ws-acp-1",
		RunID:        "run-acp-1",
		Attempt:      1,
	}, engineering.StorySpec{
		StoryID:    "S-ACP-1",
		Repository: "demo/app",
		Branch:     "ao/s-acp-1",
	}, deliverable.Workspace{RootDir: t.TempDir()})
	if err != nil {
		t.Fatalf("ACPGatewayExecutor(HTTP).RunSession: %v", err)
	}

	// 6. ACPGatewayExecutor Tunnel mode also propagates ws.TenantID header.
	tunnelExec := &engineering.ACPGatewayExecutor{
		GatewayURL:     srv.URL,
		SandboxURL:     srv.URL,
		TokenFile:      workerTokPath,
		HTTPClient:     srv.Client(),
		IdentityHeader: protocol.DefaultIdentityHeader,
		WorkerID:       cfg.WorkerID,
		SandboxMode:    protocol.SandboxTunnelModeTunnel,
		MachineFactory: func(mctx context.Context, _ deliverable.WorkstreamContext, spec engineering.StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
			m, merr := fakeBackend.Create(mctx, machine.Spec{Name: "tun-" + spec.StoryID})
			if merr != nil {
				return nil, nil, merr
			}
			return m, func() { _ = m.Delete(context.WithoutCancel(mctx)) }, nil
		},
	}
	_, _ = tunnelExec.RunSession(ctx, deliverable.WorkstreamContext{
		TenantID:     "tenant-b",
		WorkstreamID: "ws-tunnel-1",
		RunID:        "run-tunnel-1",
		Attempt:      1,
	}, engineering.StorySpec{
		StoryID:    "S-TUN-1",
		Repository: "demo/app",
		Branch:     "ao/s-tun-1",
	}, deliverable.Workspace{RootDir: t.TempDir()})

	mu.Lock()
	defer mu.Unlock()
	if len(egressTenants) != 1 || egressTenants[0] != "tenant-a" {
		t.Fatalf("egressTenants = %v, want [tenant-a]", egressTenants)
	}
	// Expect at least: start broker, checkpoint broker, stop broker, failed broker, escalate (5 calls).
	if len(callbackPaths) < 5 {
		t.Fatalf("callbackPaths = %v, want >= 5 calls (start, checkpoint, stop, failed end, escalate)", callbackPaths)
	}
	for i, tid := range callbackTenants {
		if tid != "tenant-a" {
			t.Fatalf("callbackTenants[%d] = %q, want tenant-a", i, tid)
		}
	}
	if acpRegisterHdr != "tenant-a" || acpRegisterReq["tenant_id"] != "tenant-a" {
		t.Fatalf("ACP register tenant propagation: hdr=%q body=%v", acpRegisterHdr, acpRegisterReq)
	}
	if acpDeleteHdr != "tenant-a" || acpDeleteQuery != "tenant-a" {
		t.Fatalf("ACP deregister tenant propagation: hdr=%q query=%q", acpDeleteHdr, acpDeleteQuery)
	}
	if acpSessionHdr != "tenant-a" {
		t.Fatalf("ACP session header tenant = %q, want tenant-a", acpSessionHdr)
	}
	if acpTunnelHdr != "tenant-b" {
		t.Fatalf("ACP tunnel header tenant = %q, want tenant-b", acpTunnelHdr)
	}
}

type fakeFallbackSession struct{}

func (fakeFallbackSession) RunSession(_ context.Context, _ deliverable.WorkstreamContext, spec engineering.StorySpec, _ deliverable.Workspace) (engineering.ExecutionOutput, error) {
	return engineering.ExecutionOutput{
		SessionID: "fb-1",
		Branch:    spec.Branch,
		HeadSHA:   "0123456789abcdef0123456789abcdef01234567",
	}, nil
}

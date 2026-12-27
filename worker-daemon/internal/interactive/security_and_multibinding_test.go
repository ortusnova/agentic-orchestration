package interactive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

func TestACPBrokerStarterMintsScopedAttemptTokenAndNeverLeaksWorkerControlToken(t *testing.T) {
	t.Parallel()

	const (
		workerControlToken = "worker-long-lived-control-secret-do-not-leak"
		mintedAttemptToken = "ao-att-scoped-session-99"
	)

	var (
		mu      sync.Mutex
		gotAuth string
		gotTID  string
		gotReq  cp.TokenMintRequest
	)
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != cp.TokenMintPath {
			http.NotFound(w, r)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var req cp.TokenMintRequest
		_ = json.Unmarshal(raw, &req)
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotTID = r.Header.Get(cp.HeaderTenantID)
		gotReq = req
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      mintedAttemptToken,
			"expires_at": time.Now().UTC().Add(15 * time.Minute),
		})
	}))
	defer cpSrv.Close()

	ctrlTokFile := filepath.Join(t.TempDir(), "control.token")
	if err := os.WriteFile(ctrlTokFile, []byte(workerControlToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	minter := &cp.TokenMinter{
		BaseURL:        cpSrv.URL,
		HTTP:           cpSrv.Client(),
		TokenFile:      ctrlTokFile,
		IdentityHeader: "X-Worker-ID",
		WorkerID:       "worker-1",
	}

	backend := &recordingBackend{name: "smolvm"}
	leaser, err := NewBackendSandboxLeaser(BackendLeaserConfig{
		Backend:     backend,
		WorkerID:    "worker-1",
		DefaultPack: "/packs/agent.smolmachine",
	})
	if err != nil {
		t.Fatalf("NewBackendSandboxLeaser: %v", err)
	}

	ctx := context.Background()
	sb, err := leaser.Acquire(ctx, SandboxSpec{
		SessionID:    "sess-sec-1",
		TenantID:     "tenant-alpha",
		Principal:    "user:alice",
		Profile:      "standard",
		WorkspaceDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer func() { _ = leaser.Release(ctx, sb) }()

	// 1. Raw TokenFile without SessionTokenFunc MUST fail closed.
	rawStarter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup:   leaser.Machine,
		ControlPlaneURL: cpSrv.URL,
		TokenFile:       ctrlTokFile,
	})
	if _, err := rawStarter.Start(ctx, BrokerSpec{
		SessionID:   "sess-sec-1",
		TenantID:    "tenant-alpha",
		Sandbox:     sb,
		SessionMode: SessionModeInteractive,
	}); err == nil {
		t.Fatal("expected ACPBrokerStarter to reject raw worker TokenFile fail-closed")
	}

	// 2. SessionTokenFunc returning an error MUST fail closed.
	errStarter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup:   leaser.Machine,
		ControlPlaneURL: cpSrv.URL,
		SessionTokenFunc: func(context.Context, BrokerSpec) (string, error) {
			return "", errors.New("mint denied")
		},
	})
	if _, err := errStarter.Start(ctx, BrokerSpec{
		SessionID:   "sess-sec-1",
		TenantID:    "tenant-alpha",
		Sandbox:     sb,
		SessionMode: SessionModeInteractive,
	}); err == nil {
		t.Fatal("expected ACPBrokerStarter to fail closed when SessionTokenFunc errors")
	}

	// 3. Scoped Attempt Token minting succeeds and NEVER leaks workerControlToken.
	scopedStarter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup:   leaser.Machine,
		ControlPlaneURL: cpSrv.URL,
		SessionTokenFunc: func(ctx context.Context, spec BrokerSpec) (string, error) {
			resp, merr := minter.Mint(ctx, cp.TokenMintRequest{
				TenantID:     spec.TenantID,
				Job:          "interactive-" + spec.SessionID,
				Attempt:      1,
				Flow:         "session",
				WorkstreamID: spec.WorkstreamID,
				WorkClass:    spec.Workclass,
				Principal:    spec.Principal,
				SessionID:    spec.SessionID,
				SessionMode:  spec.SessionMode,
				AllowedMCP:   []string{"romcp"},
				TTLSeconds:   900,
			})
			if merr != nil {
				return "", merr
			}
			return resp.Token.Expose(), nil
		},
	})
	handle, err := scopedStarter.Start(ctx, BrokerSpec{
		SessionID:    "sess-sec-1",
		TenantID:     "tenant-alpha",
		WorkstreamID: "ws-42",
		Workclass:    workclass.PresetAutonomousFeature,
		Principal:    "user:alice",
		Sandbox:      sb,
		SessionMode:  SessionModeInteractive,
	})
	if err != nil {
		t.Fatalf("Start with SessionTokenFunc: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = handle.Stop(stopCtx)
	}()

	select {
	case <-backend.last.execCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for acp-broker exec")
	}

	backend.last.mu.Lock()
	ex := backend.last.execs[0]
	backend.last.mu.Unlock()

	if !slices.Contains(ex.Env, "AO_SESSION_TOKEN="+mintedAttemptToken) {
		t.Fatalf("sandbox env missing scoped attempt token; env=%v", ex.Env)
	}
	for _, kv := range ex.Env {
		if strings.Contains(kv, workerControlToken) {
			t.Fatalf("raw worker control token leaked into sandbox env: %q", kv)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if gotAuth != "Bearer "+workerControlToken {
		t.Fatalf("mint request auth = %q, want worker control bearer", gotAuth)
	}
	if gotTID != "tenant-alpha" || gotReq.TenantID != "tenant-alpha" {
		t.Fatalf("mint request tenant = hdr:%q body:%q, want tenant-alpha", gotTID, gotReq.TenantID)
	}
	if gotReq.SessionID != "sess-sec-1" || gotReq.WorkstreamID != "ws-42" || gotReq.Flow != "session" {
		t.Fatalf("unexpected mint request claims: %+v", gotReq)
	}
}

func TestACPBrokerStarterAndWorkClassCatalogFailClosed(t *testing.T) {
	t.Parallel()

	backend := &recordingBackend{name: "smolvm"}
	leaser, err := NewBackendSandboxLeaser(BackendLeaserConfig{
		Backend:     backend,
		WorkerID:    "worker-fc",
		DefaultPack: "/packs/agent.smolmachine",
	})
	if err != nil {
		t.Fatalf("NewBackendSandboxLeaser: %v", err)
	}
	sb, err := leaser.Acquire(context.Background(), SandboxSpec{
		SessionID:    "sess-fc",
		Principal:    "user:alice",
		Profile:      "standard",
		WorkspaceDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// ControlPlaneURL set with NO session token source MUST fail closed.
	noTokStarter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup:   leaser.Machine,
		ControlPlaneURL: "https://control.example",
	})
	if _, err := noTokStarter.Start(context.Background(), BrokerSpec{
		SessionID: "sess-fc",
		Sandbox:   sb,
	}); err == nil {
		t.Fatal("expected ControlPlaneURL without session token source to fail closed")
	}

	// ValidateWorkspacesAgainstPolicy MUST fail closed when workclass is set and catalog is nil.
	err = ValidateWorkspacesAgainstPolicy(LeaseRequest{
		SessionID:    "sess-nil-cat",
		Principal:    "user:alice",
		Profile:      "standard",
		Workclass:    workclass.PresetAutonomousFeature,
		WorkspaceURI: "scratch://notes",
	}, []workspace.Binding{{
		URI:       "scratch://notes",
		Mode:      workspace.ModeReadWrite,
		MountPath: "/workspace",
	}}, nil, nil)
	if !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expected ErrPolicyDenied when wcID != '' and catalog == nil, got %v", err)
	}
}

func TestLeaseManagerWorkClassAndSessionProfileValidationFailsClosed(t *testing.T) {
	t.Parallel()

	wsReg := workspace.NewRegistry(
		workspace.NewScratchProvider(workspace.ScratchProviderConfig{}),
	)
	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "worker-pol",
		WorkspaceRoot: t.TempDir(),
		Workspaces:    wsReg,
		Leaser:        &fakeSandboxLeaser{},
	})

	cases := []struct {
		name string
		req  LeaseRequest
	}{
		{
			name: "missing profile",
			req: LeaseRequest{
				SessionID:    "s1",
				Principal:    "user:alice",
				WorkspaceURI: "scratch://notes",
			},
		},
		{
			name: "unknown profile",
			req: LeaseRequest{
				SessionID:    "s2",
				Principal:    "user:alice",
				Profile:      "unregistered-profile",
				WorkspaceURI: "scratch://notes",
			},
		},
		{
			name: "nested disallowed by standard profile",
			req: LeaseRequest{
				SessionID:    "s3",
				Principal:    "user:alice",
				Profile:      "standard",
				Nested:       true,
				WorkspaceURI: "scratch://notes",
			},
		},
		{
			name: "rw disallowed by readonly profile",
			req: LeaseRequest{
				SessionID:     "s4",
				Principal:     "user:alice",
				Profile:       "readonly",
				WorkspaceURI:  "scratch://notes",
				WorkspaceMode: workspace.ModeReadWrite,
			},
		},
		{
			name: "rw disallowed by ops-triage workclass",
			req: LeaseRequest{
				SessionID:     "s5",
				Principal:     "user:alice",
				Profile:       "standard",
				Workclass:     workclass.PresetOpsTriage,
				WorkspaceURI:  "scratch://notes",
				WorkspaceMode: workspace.ModeReadWrite,
			},
		},
		{
			name: "prod-mutation unconditionally denied",
			req: LeaseRequest{
				SessionID:    "s6",
				Principal:    "user:alice",
				Profile:      "standard",
				Workclass:    workclass.WorkClassProdMutation,
				WorkspaceURI: "scratch://notes",
			},
		},
		{
			name: "unknown workclass fails closed",
			req: LeaseRequest{
				SessionID:    "s7",
				Principal:    "user:alice",
				Profile:      "standard",
				Workclass:    "nonexistent-workclass",
				WorkspaceURI: "scratch://notes",
			},
		},
		{
			name: "duplicate mount path fails closed",
			req: LeaseRequest{
				SessionID: "s8",
				Principal: "user:alice",
				Profile:   "standard",
				Bindings: []workspace.Binding{
					{URI: "scratch://a", Mode: workspace.ModeReadWrite, MountPath: "/workspace"},
					{URI: "scratch://b", Mode: workspace.ModeReadOnly, MountPath: "/workspace"},
				},
			},
		},
		{
			name: "max_workspace_mb exceeds profile limit",
			req: LeaseRequest{
				SessionID: "s9",
				Principal: "user:alice",
				Profile:   "standard",
				Bindings: []workspace.Binding{
					{URI: "scratch://big", Mode: workspace.ModeReadWrite, MountPath: "/workspace", MaxWorkspaceMB: 99999},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res, err := mgr.RunLease(context.Background(), tc.req)
			if err == nil {
				t.Fatalf("expected error for %s, got nil (result=%+v)", tc.name, res)
			}
			if !errors.Is(err, ErrPolicyDenied) {
				t.Fatalf("expected ErrPolicyDenied for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestLeaseManagerMountsAllBindingsAndPropagatesTenantID(t *testing.T) {
	t.Parallel()

	wsReg := workspace.NewRegistry(
		workspace.NewScratchProvider(workspace.ScratchProviderConfig{}),
	)
	backend := &recordingBackend{name: "k8s-sandbox"}
	leaser, err := NewBackendSandboxLeaser(BackendLeaserConfig{
		Backend:     backend,
		WorkerID:    "worker-multi",
		DefaultPack: "ghcr.io/example/sandbox:1",
	})
	if err != nil {
		t.Fatalf("NewBackendSandboxLeaser: %v", err)
	}
	broker := &fakeBrokerStarter{}
	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "worker-multi",
		WorkspaceRoot: t.TempDir(),
		Workspaces:    wsReg,
		Leaser:        leaser,
		Broker:        broker,
	})

	req := LeaseRequest{
		SessionID:          "sess-multi-3",
		TenantID:           "tenant-omega",
		WorkstreamID:       "ws-multi",
		Principal:          "user:bob",
		Profile:            "standard",
		Workclass:          workclass.PresetAutonomousFeature,
		DeployEnv:          "prod",
		Nested:             false,
		IdleTimeoutSeconds: 60,
		Bindings: []workspace.Binding{
			{URI: "scratch://primary", Mode: workspace.ModeReadWrite, MountPath: "/workspace"},
			{URI: "scratch://docs", Mode: workspace.ModeReadOnly, MountPath: "/docs"},
			{URI: "scratch://data", Mode: workspace.ModeReadWrite, MountPath: "/data"},
		},
	}

	doneCh := make(chan LeaseResult, 1)
	errCh := make(chan error, 1)
	go func() {
		r, rerr := mgr.RunLease(context.Background(), req)
		doneCh <- r
		errCh <- rerr
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := mgr.Active("sess-multi-3"); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	backend.mu.Lock()
	if len(backend.created) != 1 {
		backend.mu.Unlock()
		t.Fatalf("expected 1 machine created, got %d", len(backend.created))
	}
	mspec := backend.created[0]
	backend.mu.Unlock()

	if mspec.Labels["ao.tenant_id"] != "tenant-omega" {
		t.Fatalf("machine label ao.tenant_id = %q, want tenant-omega", mspec.Labels["ao.tenant_id"])
	}
	if mspec.Share != "" {
		t.Fatalf("expected machine.Spec.Share to stay empty (workspace bindings belong in Mounts, not /run/worker), got %q", mspec.Share)
	}
	if len(mspec.Mounts) != 3 {
		t.Fatalf("expected all 3 bindings mounted on machine.Spec.Mounts, got %d: %+v", len(mspec.Mounts), mspec.Mounts)
	}
	if mspec.Mounts[0].Guest != "/workspace" || mspec.Mounts[0].ReadOnly {
		t.Errorf("mount[0] = %+v, want guest=/workspace ro=false", mspec.Mounts[0])
	}
	if mspec.Mounts[1].Guest != "/docs" || !mspec.Mounts[1].ReadOnly {
		t.Errorf("mount[1] = %+v, want guest=/docs ro=true", mspec.Mounts[1])
	}
	if mspec.Mounts[2].Guest != "/data" || mspec.Mounts[2].ReadOnly {
		t.Errorf("mount[2] = %+v, want guest=/data ro=false", mspec.Mounts[2])
	}
	if mspec.Mounts[0].Host == mspec.Mounts[1].Host || mspec.Mounts[0].Host == mspec.Mounts[2].Host || mspec.Mounts[1].Host == mspec.Mounts[2].Host {
		t.Fatalf("all 3 bindings must have distinct host dirs: %+v", mspec.Mounts)
	}

	// Verify smolvm CreateArgs maps every binding to its exact guest path with :ro enforced
	// and never mounts any workspace binding onto /run/worker.
	smolArgs, err := machine.CreateArgs(mspec)
	if err != nil {
		t.Fatalf("machine.CreateArgs: %v", err)
	}
	wantMounts := []string{
		mspec.Mounts[0].Host + ":/workspace",
		mspec.Mounts[1].Host + ":/docs:ro",
		mspec.Mounts[2].Host + ":/data",
	}
	for _, want := range wantMounts {
		if !slices.Contains(smolArgs, want) {
			t.Errorf("smolvm CreateArgs missing %q; args=%v", want, smolArgs)
		}
	}
	for _, arg := range smolArgs {
		if strings.HasSuffix(arg, ":"+machine.GuestShare) {
			t.Errorf("smolvm CreateArgs unexpectedly mounted workspace on %s: %q", machine.GuestShare, arg)
		}
	}

	broker.mu.Lock()
	if len(broker.started) != 1 || broker.started[0].TenantID != "tenant-omega" || broker.started[0].WorkstreamID != "ws-multi" {
		broker.mu.Unlock()
		t.Fatalf("unexpected broker spec: %+v", broker.started)
	}
	broker.mu.Unlock()

	if _, err := mgr.Stop(context.Background(), "sess-multi-3", "done"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("RunLease error: %v", err)
	}
	res := <-doneCh
	if res.TenantID != "tenant-omega" {
		t.Fatalf("LeaseResult.TenantID = %q, want tenant-omega", res.TenantID)
	}
}

type tenantRecordingCallbacks struct {
	mu         sync.Mutex
	startedTID string
	ckptTID    string
	ckptRef    string
	endedTID   string
}

func (c *tenantRecordingCallbacks) OnLeaseStarted(ctx context.Context, st LeaseStatus) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tid := cp.TenantIDFromContext(ctx); tid != "" {
		c.startedTID = tid
	} else {
		c.startedTID = st.TenantID
	}
}
func (c *tenantRecordingCallbacks) OnLeaseActivity(context.Context, string, time.Time) {}
func (c *tenantRecordingCallbacks) OnLeaseCheckpointed(ctx context.Context, _ string, ref string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ckptTID = cp.TenantIDFromContext(ctx)
	c.ckptRef = ref
}
func (c *tenantRecordingCallbacks) OnLeaseHibernated(context.Context, LeaseStatus) {}
func (c *tenantRecordingCallbacks) OnLeaseEnded(ctx context.Context, res LeaseResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tid := cp.TenantIDFromContext(ctx); tid != "" {
		c.endedTID = tid
	} else {
		c.endedTID = res.TenantID
	}
}

type tenantCheckingCheckpointStore struct {
	mu      sync.Mutex
	putTIDs []string
	inner   *workspace.DirCheckpointStore
}

func (s *tenantCheckingCheckpointStore) Put(ctx context.Context, key string, data []byte) (string, error) {
	s.mu.Lock()
	s.putTIDs = append(s.putTIDs, cp.TenantIDFromContext(ctx))
	s.mu.Unlock()
	return s.inner.Put(ctx, key, data)
}
func (s *tenantCheckingCheckpointStore) Get(ctx context.Context, ref string) ([]byte, error) {
	return s.inner.Get(ctx, ref)
}

func TestHatchetInteractiveStepPropagatesTenantIDEndToEnd(t *testing.T) {
	t.Parallel()

	ckptStore := &tenantCheckingCheckpointStore{inner: &workspace.DirCheckpointStore{Dir: t.TempDir()}}
	wsReg := workspace.NewRegistry(
		workspace.NewScratchProvider(workspace.ScratchProviderConfig{Checkpoints: ckptStore}),
	)
	backend := &recordingBackend{name: "smolvm"}
	leaser, err := NewBackendSandboxLeaser(BackendLeaserConfig{
		Backend:     backend,
		WorkerID:    "worker-tenant",
		DefaultPack: "/packs/agent.smolmachine",
	})
	if err != nil {
		t.Fatalf("NewBackendSandboxLeaser: %v", err)
	}
	cbs := &tenantRecordingCallbacks{}
	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "worker-tenant",
		WorkspaceRoot: t.TempDir(),
		Workspaces:    wsReg,
		Leaser:        leaser,
		Broker:        &fakeBrokerStarter{},
		Callbacks:     cbs,
	})

	step, err := Step(mgr)
	if err != nil {
		t.Fatalf("Step: %v", err)
	}

	// Build a Hatchet StepInput where tenant_id arrives ONLY in Requirements
	// (decoded from StepEnvelope / additional_metadata) and verify fallback propagation.
	stepIn := hatchet.StepInput{
		WorkflowRunID: "run-tenant-1",
		WorkerID:      "worker-tenant",
		Requirements: hatchet.StepRequirements{
			DeployEnv: "prod",
			TenantID:  "tenant-e2e-42",
		},
		Payload: map[string]any{
			"input": map[string]any{
				"session_id":           "sess-tenant-e2e",
				"workstream_id":        "ws-tenant-e2e",
				"principal":            "user:carol",
				"profile":              "standard",
				"workclass":            workclass.PresetAutonomousFeature,
				"workspace_uri":        "scratch://work",
				"workspace_mode":       "rw",
				"idle_timeout_seconds": 60,
			},
		},
	}

	doneCh := make(chan any, 1)
	errCh := make(chan error, 1)
	go func() {
		res, rerr := step.Run(context.Background(), stepIn)
		doneCh <- res
		errCh <- rerr
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := mgr.Active("sess-tenant-e2e"); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Trigger explicit checkpoint and verify TenantID reached CheckpointStore + callback!
	ref, _, err := mgr.Checkpoint(context.Background(), "sess-tenant-e2e", false)
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if ref == "" {
		t.Fatal("expected non-empty checkpoint ref")
	}

	if _, err := mgr.Stop(context.Background(), "sess-tenant-e2e", "done"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("step.Run: %v", err)
	}
	res := (<-doneCh).(LeaseResult)
	if res.TenantID != "tenant-e2e-42" {
		t.Fatalf("LeaseResult.TenantID = %q, want tenant-e2e-42", res.TenantID)
	}

	ckptStore.mu.Lock()
	putTIDs := slices.Clone(ckptStore.putTIDs)
	ckptStore.mu.Unlock()
	if len(putTIDs) == 0 || putTIDs[0] != "tenant-e2e-42" {
		t.Fatalf("CheckpointStore Put received tenant IDs %v, want [tenant-e2e-42]", putTIDs)
	}

	cbs.mu.Lock()
	defer cbs.mu.Unlock()
	if cbs.startedTID != "tenant-e2e-42" {
		t.Errorf("OnLeaseStarted tenant = %q, want tenant-e2e-42", cbs.startedTID)
	}
	if cbs.ckptTID != "tenant-e2e-42" {
		t.Errorf("OnLeaseCheckpointed ctx tenant = %q, want tenant-e2e-42", cbs.ckptTID)
	}
	if cbs.endedTID != "tenant-e2e-42" {
		t.Errorf("OnLeaseEnded tenant = %q, want tenant-e2e-42", cbs.endedTID)
	}
}

var _ machine.Backend = (*recordingBackend)(nil)

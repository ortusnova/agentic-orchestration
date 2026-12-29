package interactive

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

type tenantCapturingCheckpointStore struct {
	inner        workspace.CheckpointStore
	getTenantIDs []string
	putTenantIDs []string
}

func (s *tenantCapturingCheckpointStore) Put(ctx context.Context, key string, data []byte) (string, error) {
	s.putTenantIDs = append(s.putTenantIDs, cp.TenantIDFromContext(ctx))
	return s.inner.Put(ctx, key, data)
}

func (s *tenantCapturingCheckpointStore) Get(ctx context.Context, ref string) ([]byte, error) {
	s.getTenantIDs = append(s.getTenantIDs, cp.TenantIDFromContext(ctx))
	return s.inner.Get(ctx, ref)
}

type syncingTestLeaser struct {
	syncCalls int
	onSync    func(hostDir, guestPath string) error
}

func (l *syncingTestLeaser) Acquire(_ context.Context, spec SandboxSpec) (SandboxHandle, error) {
	return SandboxHandle{ID: "sb-" + spec.SessionID, Backend: "k8s-sandbox", Warm: true}, nil
}

func (l *syncingTestLeaser) Release(_ context.Context, _ SandboxHandle) error { return nil }

func (l *syncingTestLeaser) SyncFromGuest(_ context.Context, _ SandboxHandle, hostDir, guestPath string) error {
	l.syncCalls++
	if l.onSync != nil {
		return l.onSync(hostDir, guestPath)
	}
	return nil
}

func TestRunLeasePropagatesTenantToMaterializeAndSyncsFromGuestOnCheckpoint(t *testing.T) {
	t.Parallel()

	ckptDir := t.TempDir()
	baseStore := &workspace.DirCheckpointStore{Dir: ckptDir}
	capStore := &tenantCapturingCheckpointStore{inner: baseStore}
	scratch := workspace.NewScratchProvider(workspace.ScratchProviderConfig{Checkpoints: capStore})

	// Seed an initial workspace snapshot with an executable script.
	seedDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(seedDir, "run.sh"), []byte("#!/bin/sh\necho hi\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	seedWS := &workspace.MaterializedWorkspace{
		Binding:      workspace.Binding{URI: "scratch://repo", Mode: workspace.ModeReadWrite, SessionID: "seed-1"},
		LocalDir:     seedDir,
		ProviderMeta: map[string]string{"scratch_name": "repo"},
	}
	seedRes, err := scratch.Checkpoint(context.Background(), seedWS)
	if err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}
	capStore.putTenantIDs = nil

	leaser := &syncingTestLeaser{
		onSync: func(hostDir, guestPath string) error {
			if guestPath != "/workspace" {
				t.Errorf("SyncFromGuest guestPath = %q, want /workspace", guestPath)
			}
			// Verify executable bit was restored from seed snapshot.
			info, statErr := os.Stat(filepath.Join(hostDir, "run.sh"))
			if statErr != nil {
				return statErr
			}
			if info.Mode().Perm()&0o100 == 0 {
				t.Errorf("restored run.sh perm = %o, want executable", info.Mode().Perm())
			}
			// Simulate sandbox editing a new file inside /workspace.
			return os.WriteFile(filepath.Join(hostDir, "edited.txt"), []byte("sandbox-edit\n"), 0o600)
		},
	}

	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "w-test",
		WorkspaceRoot: t.TempDir(),
		Workspaces:    workspace.NewRegistry(scratch),
		Leaser:        leaser,
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	doneCh := make(chan error, 1)
	go func() {
		_, runErr := mgr.RunLease(ctx, LeaseRequest{
			SessionID:           "sess-tenant-sync",
			TenantID:            "ortus-nova",
			Principal:           "user:alice",
			Profile:             "standard",
			DeployEnv:           "dev",
			WorkspaceURI:        "scratch://repo",
			ResumeCheckpointRef: seedRes.CheckpointRef,
			IdleTimeoutSeconds:  60,
		})
		doneCh <- runErr
	}()

	// Wait for lease to become active.
	for {
		if _, ok := mgr.Active("sess-tenant-sync"); ok {
			break
		}
		select {
		case err := <-doneCh:
			t.Fatalf("RunLease exited early: %v", err)
		default:
		}
	}

	if len(capStore.getTenantIDs) != 1 || capStore.getTenantIDs[0] != "ortus-nova" {
		t.Fatalf("Materialize checkpoint Get tenant IDs = %v, want [ortus-nova]", capStore.getTenantIDs)
	}

	ckptRef, _, err := mgr.Checkpoint(context.Background(), "sess-tenant-sync", false)
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if leaser.syncCalls != 1 {
		t.Fatalf("SyncFromGuest calls = %d, want 1", leaser.syncCalls)
	}
	if len(capStore.putTenantIDs) != 1 || capStore.putTenantIDs[0] != "ortus-nova" {
		t.Fatalf("Checkpoint Put tenant IDs = %v, want [ortus-nova]", capStore.putTenantIDs)
	}

	// Verify the new checkpoint contains edited.txt!
	verifyDir := t.TempDir()
	_, err = scratch.Materialize(context.Background(), workspace.Binding{
		URI:           "scratch://repo",
		Mode:          workspace.ModeReadWrite,
		CheckpointRef: ckptRef,
	}, verifyDir)
	if err != nil {
		t.Fatalf("Materialize restored checkpoint: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(verifyDir, "edited.txt"))
	if err != nil || string(got) != "sandbox-edit\n" {
		t.Fatalf("restored edited.txt = %q (err=%v), want %q", string(got), err, "sandbox-edit\n")
	}

	if _, err := mgr.Stop(context.Background(), "sess-tenant-sync", "done"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-doneCh; err != nil {
		t.Fatalf("RunLease exit err: %v", err)
	}
}

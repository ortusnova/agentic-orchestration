package daemon

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOrphanGCLoopTicksSanitizesEnvAndShutsDownCleanly(t *testing.T) {
	t.Setenv("METAL_SOPS_IDENTITY", "/secret/metal/key")
	t.Setenv("ENV", "metal")

	var runs atomic.Int32
	var sawMetal atomic.Bool
	var sawEnvVM atomic.Bool
	blockInFlight := make(chan struct{})
	startedInFlight := make(chan struct{})

	loop, err := NewOrphanGCLoop(OrphanGCOptions{
		Command:  []string{"/opt/scripts/reap-orphans.sh", "--idle-ttl-minutes", "60"},
		Interval: 15 * time.Millisecond,
		Timeout:  2 * time.Second,
		Exec: func(ctx context.Context, argv, env []string) (string, string, int, error) {
			n := runs.Add(1)
			for _, kv := range env {
				if strings.HasPrefix(kv, "METAL_SOPS_IDENTITY=") {
					sawMetal.Store(true)
				}
				if kv == "ENV=vm" {
					sawEnvVM.Store(true)
				}
			}
			if n == 2 {
				close(startedInFlight)
				select {
				case <-ctx.Done():
					return "", "", -1, ctx.Err()
				case <-blockInFlight:
				}
			}
			return "reaped 0", "", 0, nil
		},
	})
	if err != nil {
		t.Fatalf("NewOrphanGCLoop: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.Run(ctx)
	}()

	select {
	case <-startedInFlight:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for orphan GC ticker to fire twice")
	}

	// Cancel while the 2nd invocation is in flight; Run must cancel the child
	// context and exit promptly without leaking a goroutine.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(blockInFlight)
		t.Fatal("OrphanGCLoop.Run did not exit cleanly after context cancellation")
	}

	if runs.Load() < 2 {
		t.Fatalf("runs = %d, want >= 2", runs.Load())
	}
	if sawMetal.Load() {
		t.Fatal("METAL_SOPS_IDENTITY must be stripped from orphan GC env")
	}
	if !sawEnvVM.Load() {
		t.Fatal("ENV=vm must be enforced for orphan GC command")
	}
}

func TestNewOrphanGCLoopValidation(t *testing.T) {
	loop, err := NewOrphanGCLoop(OrphanGCOptions{})
	if err != nil || loop != nil {
		t.Fatalf("empty command should disable GC cleanly: loop=%v err=%v", loop, err)
	}
	if _, err := NewOrphanGCLoop(OrphanGCOptions{Command: []string{"relative/reap.sh"}}); err == nil {
		t.Fatal("expected relative orphan_gc_command[0] to be rejected")
	}
}

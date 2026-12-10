//go:build unix

package acpclient_test

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/acpclient"
)

func ignoreSigterm() {
	signal.Ignore(syscall.SIGTERM)
}

func readPIDFile(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(raw))); perr == nil && pid > 0 {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pid file %s", path)
	return 0
}

// waitProcessGone waits until pid no longer exists (ESRCH), or—when
// allowZombie is true for a reparented grandchild whose new parent is
// outside this test process—until /proc/<pid>/stat shows it is a zombie.
func waitProcessGone(t *testing.T, pid int, allowZombie bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) || (allowZombie && isZombie(pid)) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process %d still alive after teardown", pid)
}

func isZombie(pid int) bool {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	_, rest, ok := strings.Cut(string(stat), ") ")
	return ok && strings.HasPrefix(rest, "Z")
}

func TestCancellationAndProcessGroupTeardown(t *testing.T) {
	t.Parallel()

	t.Run("context_cancellation_kills_process_group", func(t *testing.T) {
		t.Parallel()

		pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		client, err := acpclient.Start(ctx, acpclient.Options{
			Binary:    testExecutable(t),
			StopGrace: 80 * time.Millisecond,
			Env: fakeEnv("hang_prompt",
				"ACPCLIENT_SPAWN_GRANDCHILD=1",
				"ACPCLIENT_GRANDCHILD_PID_FILE="+pidFile,
			),
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = client.Close() }()

		grandchildPID := readPIDFile(t, pidFile)
		if _, err := client.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: t.TempDir()})
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, perr := client.Prompt(ctx, acpclient.PromptRequest{
				SessionID: sess.SessionID,
				Text:      "wait forever",
			}, nil)
			errCh <- perr
		}()

		time.Sleep(50 * time.Millisecond)
		cancel()

		perr := <-errCh
		if !errors.Is(perr, acpclient.ErrProcess) || !errors.Is(perr, context.Canceled) {
			t.Fatalf("Prompt after cancel = %v, want ErrProcess wrapping context.Canceled", perr)
		}

		select {
		case <-client.Done():
		case <-time.After(3 * time.Second):
			t.Fatal("client.Done() did not close after context cancellation")
		}
		waitProcessGone(t, client.PID(), false)
		waitProcessGone(t, grandchildPID, true)
	})

	t.Run("close_sigkills_stubborn_sigterm_ignoring_group", func(t *testing.T) {
		t.Parallel()

		pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		client, err := acpclient.Start(ctx, acpclient.Options{
			Binary:    testExecutable(t),
			StopGrace: 80 * time.Millisecond,
			Env: fakeEnv("hang_prompt",
				"ACPCLIENT_SPAWN_GRANDCHILD=1",
				"ACPCLIENT_IGNORE_SIGTERM=1",
				"ACPCLIENT_GRANDCHILD_PID_FILE="+pidFile,
			),
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}

		grandchildPID := readPIDFile(t, pidFile)
		if _, err := client.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}

		start := time.Now()
		if err := client.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("Close took %v, expected prompt SIGKILL teardown", elapsed)
		}
		<-client.Done()
		waitProcessGone(t, client.PID(), false)
		waitProcessGone(t, grandchildPID, true)
	})
}

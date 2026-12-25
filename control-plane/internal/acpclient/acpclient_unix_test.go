//go:build unix

package acpclient

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestClientProcessGroupTeardown(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	opts := fakeAgyOptions(t, "ok", "FAKE_CHILD_PID_FILE="+pidFile)

	ctx := context.Background()
	cli, err := Start(ctx, opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := cli.Initialize(ctx); err != nil {
		_ = cli.Stop()
		t.Fatalf("Initialize: %v", err)
	}

	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		b, rerr := os.ReadFile(pidFile)
		if rerr == nil && len(strings.TrimSpace(string(b))) > 0 {
			childPID, _ = strconv.Atoi(strings.TrimSpace(string(b)))
			if childPID > 0 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID <= 0 {
		_ = cli.Stop()
		t.Fatal("fake agy did not spawn grandchild process")
	}

	if err := cli.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Verify the grandchild process in the same process group is gone (or a
	// terminated zombie waiting for PID 1 reap in a container PID namespace).
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(childPID, 0)
		if errors.Is(err, syscall.ESRCH) || isZombieProcess(childPID) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d survived process group teardown", childPID)
}

func isZombieProcess(pid int) bool {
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

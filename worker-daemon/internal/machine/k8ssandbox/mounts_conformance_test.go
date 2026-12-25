package k8ssandbox

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

func TestK8sSandboxMultiBindingMountsAndReadOnlyEnforcement(t *testing.T) {
	t.Parallel()

	f := newFakeK8sServer(t, "k8s-tok")
	// Map every absolute guest mount path used in the test into f.podRoot so
	// real sh/tar/chmod commands execute inside an isolated temp filesystem.
	f.execHook = func(ctx context.Context, _, _ string, argv []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
		mapped := make([]string, len(argv))
		for i, a := range argv {
			switch {
			case a == machine.GuestWorkspace || strings.HasPrefix(a, machine.GuestWorkspace+"/"):
				a = filepath.Join(f.podRoot, strings.TrimPrefix(a, "/"))
			case a == "/docs" || strings.HasPrefix(a, "/docs/"):
				a = filepath.Join(f.podRoot, strings.TrimPrefix(a, "/"))
			case a == "/data/refs" || strings.HasPrefix(a, "/data/refs/"):
				a = filepath.Join(f.podRoot, strings.TrimPrefix(a, "/"))
			case a == machine.GuestShare || strings.HasPrefix(a, machine.GuestShare+"/"):
				a = filepath.Join(f.podRoot, strings.TrimPrefix(a, "/"))
			}
			mapped[i] = a
		}
		cmd := exec.CommandContext(ctx, mapped[0], mapped[1:]...)
		cmd.Dir = filepath.Join(f.podRoot, "workspace")
		cmd.Stdin = stdin
		cmd.Stdout = stdout
		cmd.Stderr = stderr
		err := cmd.Run()
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok && ctx.Err() == nil {
			return exitErr.ExitCode(), nil
		}
		if err != nil {
			return -1, err
		}
		return 0, nil
	}

	b, err := New(Options{
		ClientConfig: f.clientConfig("agent-sandboxes"),
		Namespace:    "agent-sandboxes",
		Image:        "ghcr.io/example/sandbox:1",
		WorkerID:     "worker-k8s-mounts",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	wsDir := t.TempDir()
	docsDir := t.TempDir()
	refsDir := t.TempDir()

	if err := os.MkdirAll(filepath.Join(wsDir, "src"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "src", "main.go"), []byte("package main\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(docsDir, "guides"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(docsDir, "guides", "arch.md"), []byte("# Architecture\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(refsDir, "spec.txt"), []byte("pinned-ref\n"), 0o640); err != nil {
		t.Fatal(err)
	}

	m, err := b.Create(context.Background(), machine.Spec{
		Name: "multi-mount-sb",
		Pack: "ghcr.io/example/sandbox:1",
		Mounts: []machine.Mount{
			{Host: wsDir, Guest: machine.GuestWorkspace, ReadOnly: false},
			{Host: docsDir, Guest: "/docs", ReadOnly: true},
			{Host: refsDir, Guest: "/data/refs", ReadOnly: true},
		},
	})
	if err != nil {
		t.Fatalf("Create with multi-binding mounts: %v", err)
	}
	t.Cleanup(func() {
		// Restore write bits on read-only podRoot dirs before t.TempDir cleanup.
		_ = filepath.WalkDir(f.podRoot, func(p string, d os.DirEntry, _ error) error {
			if d != nil && d.IsDir() {
				_ = os.Chmod(p, 0o750)
			}
			return nil
		})
		_ = m.Delete(context.Background())
	})

	// 1. Verify Sandbox spec declares EmptyDir volumes & VolumeMounts for
	//    non-/workspace guest paths without duplicating /workspace.
	f.mu.Lock()
	sb := f.sandboxes["agent-sandboxes/multi-mount-sb"]
	f.mu.Unlock()
	if sb == nil {
		t.Fatal("sandbox not found in fake K8s server")
	}
	mountsByPath := map[string]string{}
	for _, vm := range sb.Spec.PodTemplate.Spec.Containers[0].VolumeMounts {
		mountsByPath[vm.MountPath] = vm.Name
	}
	for _, wantPath := range []string{machine.GuestWorkspace, "/docs", "/data/refs"} {
		if _, ok := mountsByPath[wantPath]; !ok {
			t.Errorf("Sandbox container missing VolumeMount for %q; got %v", wantPath, mountsByPath)
		}
	}
	if len(mountsByPath) != 4 { // /workspace, /run/worker, /docs, /data/refs
		t.Errorf("expected 4 unique VolumeMounts, got %d: %v", len(mountsByPath), mountsByPath)
	}

	// 2. Verify every mount's nested files landed at their exact guest paths.
	checkFile := func(rel, want string) {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(f.podRoot, rel))
		if err != nil {
			t.Fatalf("read synced %s: %v", rel, err)
		}
		if string(b) != want {
			t.Errorf("%s = %q, want %q", rel, string(b), want)
		}
	}
	checkFile("workspace/src/main.go", "package main\n")
	checkFile("docs/guides/arch.md", "# Architecture\n")
	checkFile("data/refs/spec.txt", "pinned-ref\n")

	// 3. Verify ReadOnly mounts had write bits removed (chmod -R a-w) while rw
	//    /workspace remains writable.
	wsInfo, err := os.Stat(filepath.Join(f.podRoot, "workspace/src/main.go"))
	if err != nil {
		t.Fatal(err)
	}
	if wsInfo.Mode().Perm()&0o200 == 0 {
		t.Errorf("rw /workspace file lost owner write bit: mode=%o", wsInfo.Mode().Perm())
	}
	for _, roRel := range []string{"docs", "docs/guides/arch.md", "data/refs", "data/refs/spec.txt"} {
		info, err := os.Stat(filepath.Join(f.podRoot, roRel))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0o222 != 0 {
			t.Errorf("ro mount path %s still writable: mode=%o", roRel, info.Mode().Perm())
		}
	}
}

func TestK8sSandboxValidateMountsRejectsInvalidAndReservedPaths(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cases := []struct {
		name   string
		mounts []machine.Mount
	}{
		{name: "empty guest", mounts: []machine.Mount{{Host: dir, Guest: ""}}},
		{name: "relative guest", mounts: []machine.Mount{{Host: dir, Guest: "workspace"}}},
		{name: "traversal guest", mounts: []machine.Mount{{Host: dir, Guest: "/workspace/../etc"}}},
		{name: "root guest", mounts: []machine.Mount{{Host: dir, Guest: "/"}}},
		{name: "reserved share guest", mounts: []machine.Mount{{Host: dir, Guest: machine.GuestShare}}},
		{name: "duplicate guest", mounts: []machine.Mount{{Host: dir, Guest: "/docs"}, {Host: dir, Guest: "/docs/"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := validateMounts(tc.mounts); err == nil {
				t.Fatalf("expected validateMounts error for %s", tc.name)
			}
		})
	}
}

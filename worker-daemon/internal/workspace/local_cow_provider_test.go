package workspace

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLocalCoWProviderConfinementAndHostReadOnly(t *testing.T) {
	t.Parallel()

	allowedRoot := t.TempDir()
	projectDir := filepath.Join(allowedRoot, "giant-repo")
	if err := os.MkdirAll(projectDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(projectDir, "README.md")
	if err := os.WriteFile(sentinel, []byte("host-untouched\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	outsideDir := t.TempDir()

	// Empty AllowedRoots MUST fail closed.
	disabled := NewLocalCoWProvider(LocalCoWProviderConfig{})
	if err := disabled.Validate(Binding{URI: "local://" + projectDir, Mode: ModeReadWrite}); err == nil {
		t.Fatal("expected LocalCoWProvider with empty AllowedRoots to fail closed")
	}

	prov := NewLocalCoWProvider(LocalCoWProviderConfig{AllowedRoots: []string{allowedRoot}})

	// Paths outside AllowedRoots or with traversal MUST fail closed.
	for _, bad := range []string{
		"local://" + outsideDir,
		"local://" + allowedRoot + "/../etc",
		"local://relative/path",
		"local://" + projectDir + "?foo=bar",
	} {
		if err := prov.Validate(Binding{URI: bad, Mode: ModeReadWrite}); err == nil {
			t.Errorf("expected Validate(%q) to fail closed", bad)
		}
	}

	// Valid path under AllowedRoots materializes O(1) with CopyOnWrite=true.
	ws, err := prov.Materialize(t.Context(), Binding{
		URI:  "local://" + projectDir,
		Mode: ModeReadWrite,
	}, t.TempDir())
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	if !ws.CopyOnWrite || ws.ReadOnly {
		t.Fatalf("got CopyOnWrite=%v ReadOnly=%v, want true/false", ws.CopyOnWrite, ws.ReadOnly)
	}
	if ws.SandboxEnv["AO_WORKSPACE_TIER"] != "local-cow" {
		t.Fatalf("AO_WORKSPACE_TIER = %q, want local-cow", ws.SandboxEnv["AO_WORKSPACE_TIER"])
	}

	// Cleanup MUST NEVER delete or alter the host directory!
	if err := prov.Cleanup(t.Context(), ws); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	got, err := os.ReadFile(sentinel)
	if err != nil || string(got) != "host-untouched\n" {
		t.Fatalf("host sentinel after Cleanup = %q (err=%v), want host-untouched", string(got), err)
	}
}

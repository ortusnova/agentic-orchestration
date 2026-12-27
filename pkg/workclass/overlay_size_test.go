package workclass

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOverlay_RejectsOversizedFileBeforeBuffering(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// Create a 1 GiB sparse file; pre-read Stat() + LimitReader rejects it
	// instantaneously without allocating gigabytes of RAM.
	hugePath := filepath.Join(dir, "huge-overlay.json")
	f, err := os.Create(hugePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(1 << 30); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadOverlay(hugePath); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("LoadOverlay(1GiB sparse) err = %v, want size-limit error", err)
	}

	// Also verify a file 1 byte above maxOverlayConfigBytes fails closed.
	justOverPath := filepath.Join(dir, "just-over.json")
	if err := os.WriteFile(justOverPath, make([]byte, maxOverlayConfigBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOverlay(justOverPath); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("LoadOverlay(max+1) err = %v, want size-limit error", err)
	}
}

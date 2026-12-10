package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
)

func TestWorkClassConfigFlagUnsetLeavesBehaviorUnchanged(t *testing.T) {
	listen, cfg, err := parseFlags(nil)
	if err != nil {
		t.Fatalf("parseFlags(nil) error = %v", err)
	}
	if listen != ":7691" {
		t.Fatalf("listen = %q, want :7691", listen)
	}
	if cfg.WorkClasses != nil {
		t.Fatalf("cfg.WorkClasses = %+v, want nil when -workclass-config is unset", cfg.WorkClasses)
	}
}

func TestWorkClassConfigFlagValidOverlay(t *testing.T) {
	dir := t.TempDir()
	overlayPath := filepath.Join(dir, "workclass-overlay.json")
	content := `{
		"version": "v1",
		"node": "cp-test-node",
		"planning_store": { "repo": "example-org/specs" },
		"workclasses": {
			"ops-triage": {
				"budget": { "concurrency": 5 }
			}
		}
	}`
	if err := os.WriteFile(overlayPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	_, cfg, err := parseFlags([]string{"-workclass-config", overlayPath})
	if err != nil {
		t.Fatalf("parseFlags with valid -workclass-config failed: %v", err)
	}
	if cfg.WorkClasses == nil {
		t.Fatal("cfg.WorkClasses = nil, want loaded catalog")
	}
	if cfg.WorkClasses.Node() != "cp-test-node" {
		t.Fatalf("Node() = %q, want cp-test-node", cfg.WorkClasses.Node())
	}
	wc, ok := cfg.WorkClasses.Get(workclass.PresetOpsTriage)
	if !ok || wc.Budget.Concurrency != 5 {
		t.Fatalf("ops-triage = %+v, want concurrency=5", wc)
	}
}

func TestWorkClassConfigFlagInvalidOverlayFailsClosed(t *testing.T) {
	dir := t.TempDir()
	badPath := filepath.Join(dir, "bad-overlay.json")
	content := `{"workclasses":{"autonomous-feature":{"gates":{"ship":"unknown_gate"}}}}`
	if err := os.WriteFile(badPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	_, _, err := parseFlags([]string{"-workclass-config", badPath})
	if err == nil {
		t.Fatal("parseFlags with invalid -workclass-config succeeded, want error")
	}
	if !strings.Contains(err.Error(), "unknown ship gate") {
		t.Fatalf("error = %q, want substring 'unknown ship gate'", err.Error())
	}

	_, _, err = parseFlags([]string{"-workclass-config", filepath.Join(dir, "missing.json")})
	if err == nil {
		t.Fatal("parseFlags with missing -workclass-config succeeded, want error")
	}
}

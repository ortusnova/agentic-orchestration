package aocli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/e2e"
)

func TestAOE2ECommand_ExternalResultsAndRatchet(t *testing.T) {
	tmp := t.TempDir()
	flowsPath := filepath.Join(tmp, "flows.yaml")
	flowsYAML := `
schema_version: 1
profiles:
  default:
    capabilities: [custom]
  local:
    capabilities: [custom]
ratchet:
  default: 80.0
  local: 100.0
flows:
  - id: flow.ext.one
    title: External behavioral flow
    priority: P0
    tier: behavioral_e2e
    probe: probe.external.one
    requires: [custom]
    covers:
      roles: [control]
`
	if err := os.WriteFile(flowsPath, []byte(flowsYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	extPassPath := filepath.Join(tmp, "ext-pass.json")
	if err := os.WriteFile(extPassPath, []byte(`{"results":[{"probe":"probe.external.one","status":"PASS","duration_ms":25}]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Passing external result meets ratchet.local (100%) and exits 0 with valid JSON report.
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{
		"e2e",
		"--env", "local",
		"--flows", flowsPath,
		"--external-results", extPassPath,
		"--allow-external-probes",
		"--enforce-ratchet",
		"--json",
	}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if code != ExitOK {
		t.Fatalf("expected ExitOK, got %d (stderr=%s stdout=%s)", code, stderr.String(), stdout.String())
	}
	var rep e2e.CoverageReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("decode JSON report: %v\nraw: %s", err, stdout.String())
	}
	if rep.CoveragePct != 100.0 || !rep.RatchetPassed {
		t.Fatalf("unexpected report: %+v", rep)
	}

	// 2. Without external results (only --allow-external-probes), coverage is 0% < 100% -> exits non-zero under --enforce-ratchet.
	stdout.Reset()
	stderr.Reset()
	code = Run(context.Background(), []string{
		"e2e",
		"--env", "local",
		"--flows", flowsPath,
		"--allow-external-probes",
		"--enforce-ratchet",
	}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if code != ExitError {
		t.Fatalf("expected ExitError when ratchet fails, got %d (stdout=%s)", code, stdout.String())
	}
	if !strings.Contains(stdout.String(), "Ratchet Verdict: FAIL") {
		t.Fatalf("expected Ratchet Verdict: FAIL in table output:\n%s", stdout.String())
	}

	// 3. Help flag exits 0 cleanly.
	stdout.Reset()
	stderr.Reset()
	if helpCode := Run(context.Background(), []string{"e2e", "--help"}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
	}); helpCode != ExitOK {
		t.Fatalf("expected ExitOK for ao e2e --help, got %d", helpCode)
	}
}

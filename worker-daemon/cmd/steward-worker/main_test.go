package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestStewardWorkerCLIVersionAndCheck(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"version"}, &stdout, &stderr); code != 0 {
		t.Fatalf("version exit = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "steward-worker") {
		t.Fatalf("unexpected version output: %q", stdout.String())
	}

	dir := t.TempDir()
	rsPath := filepath.Join(dir, "release-steward.json")
	if err := os.WriteFile(rsPath, []byte(`{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"ortusnova/homelab-estate"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	wcPath := filepath.Join(dir, "workclasses.json")
	if err := os.WriteFile(wcPath, []byte(`{"version":"v1","protected_paths":["deploy/locked/**"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	wfPath := filepath.Join(dir, "steward-workflows.yaml")
	wfYAML := `version: v1
deploy_env: prod
worker_id: steward-worker-cli-test
dry_run: true
workflows:
  ops-triage:
    enabled: true
  ops-repair:
    enabled: true
  release-steward:
    enabled: true
  spec-steward:
    enabled: true
  planner-steward:
    enabled: true
`
	if err := os.WriteFile(wfPath, []byte(wfYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	stdout.Reset()
	stderr.Reset()
	code := run([]string{"check", "-workflows", wfPath, "-release-steward", rsPath, "-workclasses", wcPath, "-dry-run"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("check exit = %d, stderr=%s", code, stderr.String())
	}

	var parsed struct {
		Status         string   `json:"status"`
		DeployEnv      string   `json:"deploy_env"`
		DryRun         bool     `json:"dry_run"`
		Workflows      []string `json:"workflows"`
		Actions        []string `json:"actions"`
		ProtectedPaths []string `json:"protected_paths"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("decode check output: %v\nraw: %s", err, stdout.String())
	}
	if parsed.Status != "ok" || parsed.DeployEnv != "prod" || !parsed.DryRun {
		t.Fatalf("unexpected check summary: %+v", parsed)
	}
	for _, wf := range []string{"ops-triage", "ops-repair", "release-steward", "spec-steward", "planner-steward"} {
		if !slices.Contains(parsed.Workflows, wf) {
			t.Fatalf("missing workflow %q in %v", wf, parsed.Workflows)
		}
	}
	if !slices.Contains(parsed.ProtectedPaths, "deploy/locked/**") {
		t.Fatalf("missing protected path from workclasses.json: %v", parsed.ProtectedPaths)
	}

	// Missing workflows file fails cleanly with non-zero exit code.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"check", "-workflows", filepath.Join(dir, "does-not-exist.yaml")}, &stdout, &stderr); code == 0 {
		t.Fatal("expected non-zero exit for missing workflows file")
	}
}

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

func setupCLIStore(t *testing.T, valid bool) string {
	t.Helper()
	root := t.TempDir()
	dst := filepath.Join(root, "openspec", "schemas", "planning")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan.schema.json", "breakdown.schema.json", "plan-graph.schema.json"} {
		src := filepath.Join("..", "..", "testdata", "schemas", "planning", name)
		raw, err := os.ReadFile(src)
		if err != nil {
			t.Fatalf("read %s: %v", src, err)
		}
		if err := os.WriteFile(filepath.Join(dst, name), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	planYAML := "schema_version: 1\nchanges:\n  - name: demo\n    depends_on: []\n"
	if !valid {
		planYAML = "schema_version: 1\nchanges:\n  - name: missing\n    depends_on: []\n"
	}
	if err := os.WriteFile(filepath.Join(root, "openspec", "plan.yaml"), []byte(planYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if valid {
		chgDir := filepath.Join(root, "openspec", "changes", "demo")
		if err := os.MkdirAll(filepath.Join(chgDir, "specs", "core"), 0o755); err != nil {
			t.Fatal(err)
		}
		specMD := "## ADDED Requirements\n\n### Requirement: Demo Req\nMust work.\n"
		if err := os.WriteFile(filepath.Join(chgDir, "specs", "core", "spec.md"), []byte(specMD), 0o644); err != nil {
			t.Fatal(err)
		}
		bdYAML := `schema_version: 1
deliverables:
  - id: s1
    title: Demo story
    kind: story
    depends_on: []
    covers: ["core#Demo Req"]
    acceptance_criteria: ["Passes CLI validation"]
`
		if err := os.WriteFile(filepath.Join(chgDir, "breakdown.yaml"), []byte(bdYAML), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestOpenspecPlanCLI(t *testing.T) {
	validStore := setupCLIStore(t, true)
	invalidStore := setupCLIStore(t, false)

	t.Run("validate_text_and_json", func(t *testing.T) {
		var out, errOut bytes.Buffer
		if code := run([]string{"validate", "--store", validStore}, &out, &errOut); code != 0 {
			t.Fatalf("validate exit=%d stderr=%s", code, errOut.String())
		}
		if !strings.Contains(out.String(), "valid (2 nodes") {
			t.Fatalf("unexpected validate output: %s", out.String())
		}

		out.Reset()
		errOut.Reset()
		if code := run([]string{"validate", "--store", validStore, "--json"}, &out, &errOut); code != 0 {
			t.Fatalf("validate --json exit=%d stderr=%s", code, errOut.String())
		}
		var payload validateJSONOutput
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
			t.Fatalf("decode json: %v (%s)", err, out.String())
		}
		if !payload.OK || len(payload.Errors) != 0 || !strings.HasPrefix(payload.SourceDigest, "sha256:") {
			t.Fatalf("unexpected json payload: %+v", payload)
		}
	})

	t.Run("validate_invalid_store_fails_closed", func(t *testing.T) {
		var out, errOut bytes.Buffer
		if code := run([]string{"validate", "--store", invalidStore, "--json"}, &out, &errOut); code != 1 {
			t.Fatalf("expected exit 1 for invalid store, got %d", code)
		}
		var payload validateJSONOutput
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if payload.OK || len(payload.Errors) == 0 || payload.Errors[0].Code != "unknown_change" {
			t.Fatalf("expected unknown_change error, got %+v", payload)
		}
	})

	t.Run("graph_stdout_and_file", func(t *testing.T) {
		var out, errOut bytes.Buffer
		if code := run([]string{"graph", "--store", validStore}, &out, &errOut); code != 0 {
			t.Fatalf("graph exit=%d stderr=%s", code, errOut.String())
		}
		var g openspec.Graph
		if err := json.Unmarshal(out.Bytes(), &g); err != nil {
			t.Fatalf("decode graph: %v", err)
		}
		if len(g.Nodes) != 2 || len(g.Parents) != 1 {
			t.Fatalf("unexpected graph: %+v", g)
		}

		outFile := filepath.Join(t.TempDir(), "graph.json")
		out.Reset()
		errOut.Reset()
		if code := run([]string{"graph", "--store", validStore, "-o", outFile}, &out, &errOut); code != 0 {
			t.Fatalf("graph -o exit=%d stderr=%s", code, errOut.String())
		}
		raw, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"demo/s1"`) {
			t.Fatalf("written graph missing story node: %s", raw)
		}
	})

	t.Run("usage_errors", func(t *testing.T) {
		var out, errOut bytes.Buffer
		if code := run(nil, &out, &errOut); code != 2 {
			t.Fatalf("expected exit 2 with no args, got %d", code)
		}
		if code := run([]string{"bogus"}, &out, &errOut); code != 2 {
			t.Fatalf("expected exit 2 for unknown cmd, got %d", code)
		}
	})
}

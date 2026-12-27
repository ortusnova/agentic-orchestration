package openspec

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestSchemasCheck_ConcurrentRaceStress(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	copyRealSchemas(t, root)
	schemas, err := LoadSchemas(root)
	if err != nil {
		t.Fatalf("LoadSchemas: %v", err)
	}

	// Document intentionally violates type and pattern constraints so
	// jsonschema's LocalizedString formatting runs concurrently across goroutines.
	badDoc := map[string]any{
		"schema_version": 1,
		"changes": []any{
			map[string]any{
				"name":       "INVALID UPPERCASE NAME WITH SPACES!",
				"depends_on": "not-an-array",
			},
		},
	}

	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 25 {
				errs := schemas.Check("plan", badDoc, PlanFile, "")
				if len(errs) == 0 {
					t.Errorf("expected schema validation errors, got none")
				}
			}
		})
	}
	wg.Wait()
}

func TestSupportedVersions_ImmutableCopy(t *testing.T) {
	t.Parallel()

	m := SupportedVersions()
	m["plan"] = 999
	m["injected"] = 42

	if got := SupportedVersion("plan"); got != 1 {
		t.Fatalf("SupportedVersion(plan) = %d after mutating copy, want 1", got)
	}
	fresh := SupportedVersions()
	if fresh["plan"] != 1 {
		t.Fatalf("SupportedVersions()[plan] = %d, want 1", fresh["plan"])
	}
	if _, ok := fresh["injected"]; ok {
		t.Fatal("mutating returned SupportedVersions map affected subsequent calls")
	}
}

func TestStoreConfinement_SymlinkEscapeRejectedFailClosed(t *testing.T) {
	t.Parallel()

	outside := t.TempDir()
	writeFixture(t, outside, "secret-plan.yaml", "schema_version: 1\nchanges: []\n")
	writeFixture(t, outside, "secret-breakdown.yaml", "schema_version: 1\ndeliverables: []\n")
	writeFixture(t, outside, "secret-goals.yaml", "schema_version: 1\ngoals: []\n")
	writeFixture(t, outside, "secret-proposal.md", "## Why\n\nSECRET LEAKED\n")
	writeFixture(t, outside, "secret-schema.json", `{"properties":{"schema_version":{"const":1}}}`)

	t.Run("plan_yaml_symlink_escape", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		if err := os.Symlink(filepath.Join(outside, "secret-plan.yaml"), filepath.Join(root, "openspec", "plan.yaml")); err != nil {
			t.Fatalf("symlink failed: %v", err)
		}
		if _, err := LoadStore(root, nil); err == nil {
			t.Fatal("LoadStore followed symlinked openspec/plan.yaml escaping storeRoot")
		}
	})

	t.Run("breakdown_yaml_symlink_escape", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		writeFixture(t, root, "openspec/plan.yaml", "schema_version: 1\nchanges:\n  - name: alpha\n    depends_on: []\n")
		alphaDir := filepath.Join(root, "openspec", "changes", "alpha")
		if err := os.MkdirAll(alphaDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(outside, "secret-breakdown.yaml"), filepath.Join(alphaDir, "breakdown.yaml")); err != nil {
			t.Fatalf("symlink failed: %v", err)
		}
		if _, err := LoadStore(root, nil); err == nil {
			t.Fatal("LoadStore followed symlinked breakdown.yaml escaping storeRoot")
		}
	})

	t.Run("schema_symlink_escape", func(t *testing.T) {
		root := t.TempDir()
		copyRealSchemas(t, root)
		planSchema := filepath.Join(root, "openspec", "schemas", "planning", "plan.schema.json")
		if err := os.Remove(planSchema); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(outside, "secret-schema.json"), planSchema); err != nil {
			t.Fatalf("symlink failed: %v", err)
		}
		if _, err := LoadSchemas(root); err == nil {
			t.Fatal("LoadSchemas followed symlinked schema escaping storeRoot")
		}
	})

	t.Run("goals_yaml_symlink_escape", func(t *testing.T) {
		root := t.TempDir()
		if err := os.Symlink(filepath.Join(outside, "secret-goals.yaml"), filepath.Join(root, "goals.yaml")); err != nil {
			t.Fatalf("symlink failed: %v", err)
		}
		drift := DetectGoalsDrift(root, nil)
		if !drift.HasDrift || drift.Error == "" {
			t.Fatalf("DetectGoalsDrift should fail closed on escaping symlink, got %+v", drift)
		}
	})

	t.Run("proposal_md_symlink_escape_not_read", func(t *testing.T) {
		root := t.TempDir()
		alphaDir := filepath.Join(root, "openspec", "changes", "alpha")
		if err := os.MkdirAll(alphaDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(outside, "secret-proposal.md"), filepath.Join(alphaDir, "proposal.md")); err != nil {
			t.Fatalf("symlink failed: %v", err)
		}
		body := epicBody(root, "alpha")
		if strings.Contains(body, "SECRET LEAKED") {
			t.Fatalf("epicBody read symlinked proposal.md outside storeRoot: %q", body)
		}
	})
}

func TestStoreConfinement_OversizedFileRejectedFailClosed(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	copyRealSchemas(t, root)

	// Create a sparse file exceeding maxStoreFileBytes (uses zero disk blocks).
	planPath := filepath.Join(root, "openspec", "plan.yaml")
	f, err := os.Create(planPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(maxStoreFileBytes + 1); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = LoadStore(root, nil)
	if !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("LoadStore on oversized plan.yaml err = %v, want ErrFileTooLarge", err)
	}

	// Also verify readRootFileBounded rejects files exceeding a small explicit limit.
	writeFixture(t, root, "openspec/small.yaml", strings.Repeat("a", 128))
	r, err := openStoreRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if _, err := readRootFileBounded(r, "openspec/small.yaml", 64); !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("readRootFileBounded(64) err = %v, want ErrFileTooLarge", err)
	}
}

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// TestSingleConfigurationPlaneContract mechanically enforces PRODUCT.md Invariants #3/#4:
// tenant configuration lives strictly in the database via the Control API, with
// zero parallel static-flag fallbacks (`if !MultiTenant` + static ForgeRepos).
func TestSingleConfigurationPlaneContract(t *testing.T) {
	t.Parallel()

	forbiddenPatterns := []struct {
		file    string
		pattern *regexp.Regexp
		reason  string
	}{
		{
			file:    "seed_bundles.go",
			pattern: regexp.MustCompile(`!.*MultiTenant.*ForgeRepos`),
			reason:  "bundle seeder must not bypass DB catalog via static ForgeRepos",
		},
		{
			file:    "control.go",
			pattern: regexp.MustCompile(`UseTenantCatalog:\s*cfg\.MultiTenant`),
			reason:  "ForgeSyncService must unconditionally enable UseTenantCatalog",
		},
		{
			file:    "control.go",
			pattern: regexp.MustCompile(`Repositories:\s*cfg\.ForgeRepos`),
			reason:  "ForgeSyncService must not wire deprecated static cfg.ForgeRepos",
		},
		{
			file:    filepath.Join("..", "..", "internal", "api", "http", "forge_sync.go"),
			pattern: regexp.MustCompile(`s\.multiTenant\s*&&\s*s\.useTenantCatalog`),
			reason:  "HasDynamicTargets must not gate DB tenant catalog polling on multi-tenant mode",
		},
	}

	for _, check := range forbiddenPatterns {
		raw, err := os.ReadFile(check.file)
		if err != nil {
			t.Fatalf("read %s: %v", check.file, err)
		}
		if check.pattern.Match(raw) {
			t.Errorf("%s matched forbidden split-brain pattern %q: %s", check.file, check.pattern.String(), check.reason)
		}
	}
}

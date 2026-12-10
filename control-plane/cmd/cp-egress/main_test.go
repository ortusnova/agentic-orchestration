package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
)

func TestResolveReadOnlyMCPConfig_OptInBehavior(t *testing.T) {
	t.Setenv("CP_READONLY_MCP_ENABLE", "")
	t.Setenv("CP_OPENOBSERVE_URL", "")
	t.Setenv("CP_K8S_API_URL", "")

	// Disabled by default -> nil config (existing routes unchanged).
	got, err := resolveReadOnlyMCPConfig(false, "", "", romcp.Config{})
	if err != nil {
		t.Fatalf("disabled resolve: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil config when disabled, got %+v", got)
	}

	// Opt-in via env variable.
	t.Setenv("CP_READONLY_MCP_ENABLE", "true")
	t.Setenv("CP_OPENOBSERVE_URL", "http://oo.internal:5080")
	got, err = resolveReadOnlyMCPConfig(false, "", "", romcp.Config{})
	if err != nil {
		t.Fatalf("env opt-in resolve: %v", err)
	}
	if got == nil || got.OpenObserve.BaseURL != "http://oo.internal:5080" {
		t.Fatalf("unexpected env opt-in config: %+v", got)
	}

	// Opt-in via config file with CLI override taking precedence.
	t.Setenv("CP_READONLY_MCP_ENABLE", "")
	cfgFile := filepath.Join(t.TempDir(), "romcp.json")
	if err := os.WriteFile(cfgFile, []byte(`{"openobserve":{"base_url":"http://from-file:5080","org":"file-org"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = resolveReadOnlyMCPConfig(false, cfgFile, "mcp,egress", romcp.Config{
		OpenObserve: romcp.OpenObserveConfig{Org: "cli-org"},
	})
	if err != nil {
		t.Fatalf("file opt-in resolve: %v", err)
	}
	if got == nil || got.OpenObserve.BaseURL != "http://from-file:5080" || got.OpenObserve.Org != "cli-org" {
		t.Fatalf("unexpected merged config: %+v", got)
	}
	if len(got.AllowedFlows) != 2 || got.AllowedFlows[0] != "mcp" || got.AllowedFlows[1] != "egress" {
		t.Fatalf("unexpected allowed flows: %+v", got.AllowedFlows)
	}
}

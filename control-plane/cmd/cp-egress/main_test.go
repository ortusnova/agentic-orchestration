package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
)

func TestWorkClassConfigFlagUnsetLeavesBehaviorUnchanged(t *testing.T) {
	t.Setenv("CP_READONLY_MCP_ENABLE", "")
	t.Setenv("CP_READONLY_MCP_CONFIG", "")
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
	if cfg.ReadOnlyMCP != nil {
		t.Fatalf("cfg.ReadOnlyMCP = %+v, want nil when read-only MCP flags are unset", cfg.ReadOnlyMCP)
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

func TestWorkstreamIntakeAndMCPFlags(t *testing.T) {
	t.Setenv("CP_EVENT_INTAKE_ENABLE", "")
	t.Setenv("CP_WORKSTREAM_MCP_ENABLE", "")
	t.Setenv("CP_HATCHET_URL", "")
	t.Setenv("CP_HATCHET_TENANT", "")
	t.Setenv("CP_HATCHET_TOKEN_FILE", "")

	// Disabled by default -> nil configs.
	_, cfg, err := parseFlags(nil)
	if err != nil {
		t.Fatalf("parseFlags(nil): %v", err)
	}
	if cfg.EventIntake != nil || cfg.WorkstreamMCP != nil {
		t.Fatalf("expected nil EventIntake and WorkstreamMCP by default, got %+v / %+v", cfg.EventIntake, cfg.WorkstreamMCP)
	}

	// Enabled via flags with Hatchet client secret file.
	dir := t.TempDir()
	hatchetTokFile := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTokFile, []byte("hatchet-secret-tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, cfg, err = parseFlags([]string{
		"-event-intake-enable",
		"-event-intake-cooldown", "2m",
		"-workstream-mcp-enable",
		"-hatchet-url", "http://hatchet.internal:8080",
		"-hatchet-tenant", "tenant-prod",
		"-hatchet-token-file", hatchetTokFile,
	})
	if err != nil {
		t.Fatalf("parseFlags enabled: %v", err)
	}
	if cfg.EventIntake == nil || !cfg.EventIntake.UseControlToken || cfg.EventIntake.Emitter == nil {
		t.Fatalf("unexpected EventIntake config: %+v", cfg.EventIntake)
	}
	if cfg.WorkstreamMCP == nil || cfg.WorkstreamMCP.SpawnerConfig.Submitter == nil {
		t.Fatalf("unexpected WorkstreamMCP config: %+v", cfg.WorkstreamMCP)
	}
	if cfg.WorkClasses == nil {
		t.Fatal("expected default WorkClasses presets to be loaded when -workstream-mcp-enable is set")
	}

	// Negative cooldown must fail closed.
	if _, _, err := parseFlags([]string{
		"-event-intake-enable",
		"-event-intake-cooldown", "-5s",
	}); err == nil {
		t.Fatal("expected error for negative -event-intake-cooldown")
	}

	// Gateway internal token flag / env var binds GatewayInternalTokenFile.
	tokFile := filepath.Join(dir, "gateway-internal-token")
	if err := os.WriteFile(tokFile, []byte("internal-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CP_LLM_GATEWAY_INTERNAL_TOKEN_FILE", tokFile)
	_, cfg, err = parseFlags(nil)
	if err != nil {
		t.Fatalf("parseFlags with CP_LLM_GATEWAY_INTERNAL_TOKEN_FILE: %v", err)
	}
	if cfg.GatewayInternalTokenFile != tokFile {
		t.Fatalf("GatewayInternalTokenFile = %q, want %q", cfg.GatewayInternalTokenFile, tokFile)
	}
}

func TestPrincipalSessionBudgetAndSessionTokenFlags(t *testing.T) {
	t.Setenv("CP_ALLOW_SESSION_TOKENS", "")
	t.Setenv("CP_SESSION_INTROSPECT_URL", "")

	_, cfg, err := parseFlags([]string{
		"-llm-hosts", "api.anthropic.com",
		"-llm-principal-max-usd", "25.5",
		"-llm-principal-soft-usd", "20",
		"-llm-principal-max-tokens", "5000000",
		"-llm-session-max-usd", "5.0",
		"-llm-session-soft-usd", "4.0",
		"-llm-session-max-tokens", "1000000",
		"-allow-session-tokens",
		"-session-introspect-url", "http://session-broker:8080/introspect",
	})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if !cfg.AllowSessionTokens {
		t.Fatal("AllowSessionTokens = false, want true")
	}
	if cfg.SessionIntrospectURL != "http://session-broker:8080/introspect" {
		t.Fatalf("SessionIntrospectURL = %q", cfg.SessionIntrospectURL)
	}
	if cfg.LLMMetering == nil {
		t.Fatal("LLMMetering = nil")
	}
	lim := cfg.LLMMetering.Limits
	if lim.PrincipalMaxUSD != 25.5 || lim.PrincipalSoftUSD != 20 || lim.PrincipalMaxTokens != 5000000 ||
		lim.SessionMaxUSD != 5.0 || lim.SessionSoftUSD != 4.0 || lim.SessionMaxTokens != 1000000 {
		t.Fatalf("unexpected principal/session limits: %+v", lim)
	}
}

func TestControlPlaneFlagAndDeprecatedSortieAlias(t *testing.T) {
	t.Setenv("CP_CONTROL_PLANE_URL", "")
	t.Setenv("CONTROL_PLANE_URL", "")

	// -control-plane sets ControlPlane cleanly.
	_, cfg, err := parseFlags([]string{"-control-plane", "http://ao-control:7680", "-forge-hydrate-ttl", "3m"})
	if err != nil {
		t.Fatalf("parseFlags -control-plane: %v", err)
	}
	if cfg.ControlPlane != "http://ao-control:7680" || cfg.ForgeHydrateTTL.String() != "3m0s" {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}

	// Env var CP_CONTROL_PLANE_URL works when flag is omitted.
	t.Setenv("CP_CONTROL_PLANE_URL", "http://ao-control-env:7680")
	_, cfg, err = parseFlags(nil)
	if err != nil {
		t.Fatalf("parseFlags env: %v", err)
	}
	if cfg.ControlPlane != "http://ao-control-env:7680" {
		t.Fatalf("ControlPlane = %q, want http://ao-control-env:7680", cfg.ControlPlane)
	}

	// Deprecated -sortie alias remains accepted.
	t.Setenv("CP_CONTROL_PLANE_URL", "")
	_, cfg, err = parseFlags([]string{"-sortie", "http://legacy-sortie:7680"})
	if err != nil {
		t.Fatalf("parseFlags -sortie: %v", err)
	}
	if cfg.ControlPlane != "http://legacy-sortie:7680" {
		t.Fatalf("ControlPlane via -sortie = %q", cfg.ControlPlane)
	}

	// Conflicting -control-plane and -sortie fails closed.
	if _, _, err := parseFlags([]string{"-control-plane", "http://a:7680", "-sortie", "http://b:7680"}); err == nil {
		t.Fatal("expected conflicting -control-plane and -sortie to fail closed")
	}
}

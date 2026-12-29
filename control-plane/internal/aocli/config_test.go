package aocli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadClientConfig_XDGAndPrecedence(t *testing.T) {
	t.Parallel()

	xdg := t.TempDir()
	cfgDir := filepath.Join(xdg, "ao")
	if err := os.MkdirAll(cfgDir, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	cfgPath := filepath.Join(cfgDir, "config.yml")
	content := `control_plane_url: https://ao.example.com/
tenant: acme
project: core
timeout_seconds: 22
telemetry:
  listen: 127.0.0.1:4399
  execution_mode: delegated
  host_name: dev-laptop
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	envMap := map[string]string{
		"XDG_CONFIG_HOME": xdg,
		"HOME":            t.TempDir(),
	}
	getenv := func(k string) string { return envMap[k] }

	cfg, path, exists, err := LoadClientConfig(getenv, "")
	if err != nil {
		t.Fatalf("LoadClientConfig error: %v", err)
	}
	if !exists || path != cfgPath {
		t.Fatalf("path=%q exists=%v, want %q true", path, exists, cfgPath)
	}
	if cfg.EffectiveControlPlaneURL() != "https://ao.example.com" {
		t.Fatalf("control_plane_url = %q, want https://ao.example.com", cfg.EffectiveControlPlaneURL())
	}
	if cfg.Tenant != "acme" || cfg.Project != "core" || cfg.TimeoutSeconds != 22 {
		t.Fatalf("unexpected config fields: %+v", cfg)
	}
	if cfg.EffectiveTelemetryListen() != "127.0.0.1:4399" {
		t.Fatalf("listen = %q, want 127.0.0.1:4399", cfg.EffectiveTelemetryListen())
	}
	// ProxyURL is derived from telemetry.listen when omitted (one declaration).
	if cfg.EffectiveTelemetryProxyURL() != "http://127.0.0.1:4399" {
		t.Fatalf("proxy_url = %q, want http://127.0.0.1:4399", cfg.EffectiveTelemetryProxyURL())
	}
	if cfg.EffectiveExecutionMode() != "delegated" || cfg.Telemetry.HostName != "dev-laptop" {
		t.Fatalf("unexpected telemetry config: %+v", cfg.Telemetry)
	}

	// Verify strict precedence: flag > env > config.yml.
	g := &globalFlags{}
	if got := resolveBaseURLWithConfig(g, getenv, cfg); got != "https://ao.example.com" {
		t.Fatalf("from config = %q, want https://ao.example.com", got)
	}
	envMap["AO_URL"] = "https://env.example.com"
	if got := resolveBaseURLWithConfig(g, getenv, cfg); got != "https://env.example.com" {
		t.Fatalf("from env = %q, want https://env.example.com", got)
	}
	g.URL = "https://flag.example.com"
	if got := resolveBaseURLWithConfig(g, getenv, cfg); got != "https://flag.example.com" {
		t.Fatalf("from flag = %q, want https://flag.example.com", got)
	}
}

func TestNormalizeExecutionMode(t *testing.T) {
	t.Parallel()

	if got := NormalizeExecutionMode("sandbox"); got != "ao" {
		t.Fatalf("NormalizeExecutionMode(sandbox) = %q, want ao", got)
	}
	if got := NormalizeExecutionMode("ao"); got != "ao" {
		t.Fatalf("NormalizeExecutionMode(ao) = %q, want ao", got)
	}
	if got := NormalizeExecutionMode("direct"); got != "direct" {
		t.Fatalf("NormalizeExecutionMode(direct) = %q, want direct", got)
	}
}

func TestLoadClientConfig_MissingDefaultVsExplicitAndMalformed(t *testing.T) {
	t.Parallel()

	env := map[string]string{"XDG_CONFIG_HOME": t.TempDir()}
	getenv := func(k string) string { return env[k] }

	// Missing default XDG file returns empty config without error.
	cfg, _, exists, err := LoadClientConfig(getenv, "")
	if err != nil || exists {
		t.Fatalf("expected missing default to succeed with exists=false, got exists=%v err=%v", exists, err)
	}
	if cfg.EffectiveTelemetryListen() != defaultTelemetryListenAddr {
		t.Fatalf("default listen = %q, want %q", cfg.EffectiveTelemetryListen(), defaultTelemetryListenAddr)
	}
	if cfg.EffectiveTelemetryProxyURL() != "http://"+defaultTelemetryListenAddr {
		t.Fatalf("default proxy_url = %q", cfg.EffectiveTelemetryProxyURL())
	}

	// Explicit --config pointing to a missing file fails closed.
	if _, _, _, err := LoadClientConfig(getenv, filepath.Join(t.TempDir(), "missing.yml")); err == nil {
		t.Fatal("expected error when explicit --config file does not exist")
	}

	// Malformed YAML fails closed.
	badPath := filepath.Join(t.TempDir(), "bad.yml")
	if err := os.WriteFile(badPath, []byte("control_plane_url: [unterminated\n"), 0o600); err != nil {
		t.Fatalf("write bad yaml: %v", err)
	}
	if _, _, _, err := LoadClientConfig(getenv, badPath); err == nil {
		t.Fatal("expected error for malformed YAML config")
	}
}

func TestConfigCommand_PathShowAndZeroFlagCommands(t *testing.T) {
	t.Parallel()

	var sawTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawTenant = r.Header.Get("X-Tenant-ID")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/auth/mode":
			_, _ = w.Write([]byte(`{"mode":"oidc"}`))
		case "/api/me":
			_, _ = w.Write([]byte(`{"username":"alice","tenant_id":"acme","roles":["operator"]}`))
		case "/api/v1/onboarding/status":
			_, _ = w.Write([]byte(`{"tenant_id":"acme","ready":true,"projects_count":1,"repositories_count":1,"workclasses_count":10}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	xdg := t.TempDir()
	cfgPath := filepath.Join(xdg, "ao", "config.yml")
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	cfgYAML := "control_plane_url: " + srv.URL + "\ntenant: acme\ntelemetry:\n  listen: 127.0.0.1:4321\n"
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	env := map[string]string{
		"XDG_CONFIG_HOME": xdg,
		"HOME":            t.TempDir(),
		"AO_TOKEN":        "tok-test",
	}
	getenv := func(k string) string { return env[k] }

	// 1. ao config path
	var out, errBuf bytes.Buffer
	rc := Run(context.Background(), []string{"config", "path"}, Options{Env: getenv, Stdout: &out, Stderr: &errBuf})
	if rc != ExitOK || strings.TrimSpace(out.String()) != cfgPath {
		t.Fatalf("ao config path rc=%d out=%q err=%q want %q", rc, out.String(), errBuf.String(), cfgPath)
	}

	// 2. ao --json config show
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{"--json", "config", "show"}, Options{Env: getenv, Stdout: &out, Stderr: &errBuf})
	if rc != ExitOK {
		t.Fatalf("ao config show rc=%d err=%q", rc, errBuf.String())
	}
	var shown map[string]any
	if err := json.Unmarshal(out.Bytes(), &shown); err != nil {
		t.Fatalf("decode config show: %v", err)
	}
	if shown["control_plane_url"] != srv.URL || shown["tenant"] != "acme" {
		t.Fatalf("unexpected config show output: %+v", shown)
	}
	tel, _ := shown["telemetry"].(map[string]any)
	if tel["proxy_url"] != "http://127.0.0.1:4321" {
		t.Fatalf("expected derived telemetry.proxy_url http://127.0.0.1:4321, got %+v", tel)
	}

	// 3. ao doctor works with ZERO --url and ZERO AO_URL flags, reading from config.yml!
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{"--json", "doctor", "--no-telemetry-probe", "--no-mcp-probe", "--no-sessions-probe"}, Options{
		Env:        getenv,
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("zero-flag ao doctor rc=%d out=%s err=%s", rc, out.String(), errBuf.String())
	}
	if sawTenant != "acme" {
		t.Fatalf("expected X-Tenant-ID=acme from config.yml, got %q", sawTenant)
	}
}

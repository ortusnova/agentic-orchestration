package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
)

func TestRunRejectsInvalidConfigFailClosed(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "control-token")
	if err := os.WriteFile(tokFile, []byte("test-control-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badCfg := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(badCfg, []byte(`{
		"unknown_field": true,
		"agents": {"agy": {"driver": "agy"}},
		"policies": {"default": {"agent": "agy", "model": "gemini-2.5-pro"}}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	err := runWithSignals(context.Background(), []string{
		"-listen", "127.0.0.1:0",
		"-acp-gateway-config", badCfg,
		"-control-token-file", tokFile,
		"-sortie", "http://127.0.0.1:1",
	}, &stderr, nil, nil)
	if err == nil {
		t.Fatal("expected invalid config with unknown field to fail closed at startup")
	}
	if !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRunSIGHUPReloadUpdatesPolicyLive(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "control-token")
	if err := os.WriteFile(tokFile, []byte("test-control-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(dir, "acp-gateway.json")
	writeCfg := func(model string) {
		raw := `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"` + model + `"}}}`
		if err := os.WriteFile(cfgFile, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeCfg("model-initial")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sighup := make(chan os.Signal, 1)
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	var stderr bytes.Buffer
	go func() {
		errCh <- runWithSignals(ctx, []string{
			"-listen", "127.0.0.1:0",
			"-acp-gateway-config", cfgFile,
			"-control-token-file", tokFile,
			"-sortie", "http://127.0.0.1:1",
		}, &stderr, sighup, func(addr string) { ready <- addr })
	}()

	addr := <-ready
	fetchModel := func() string {
		resp, err := http.Get("http://" + addr + acpgateway.PathACPStatus)
		if err != nil {
			t.Fatalf("GET status: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		var st acpgateway.StatusResponse
		if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
			t.Fatalf("decode status: %v", err)
		}
		return st.Policy.Policies["default"].Model
	}

	if got := fetchModel(); got != "model-initial" {
		t.Fatalf("initial model = %q, want model-initial", got)
	}

	writeCfg("model-sighup-reloaded")
	sighup <- syscall.SIGHUP

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if fetchModel() == "model-sighup-reloaded" {
			cancel()
			if err := <-errCh; err != nil {
				t.Fatalf("runWithSignals returned error: %v", err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("SIGHUP did not reload policy; last model = %q", fetchModel())
}

func TestRunRejectsLoopbackSandboxByDefault(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "control-token")
	if err := os.WriteFile(tokFile, []byte("test-control-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(cfgFile, []byte(`{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m1"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	var stderr bytes.Buffer
	go func() {
		errCh <- runWithSignals(ctx, []string{
			"-listen", "127.0.0.1:0",
			"-acp-gateway-config", cfgFile,
			"-control-token-file", tokFile,
			"-sortie", "http://127.0.0.1:1",
		}, &stderr, nil, func(addr string) { ready <- addr })
	}()
	addr := <-ready

	req, err := http.NewRequest(http.MethodPost, "http://"+addr+acpgateway.PathSandboxRegister, strings.NewReader(`{"dispatch_id":"d-1","job_id":"J-1","attempt":1,"endpoint_url":"http://127.0.0.1:19999/mcp","sandbox_token":"tok"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer test-control-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("POST loopback sandbox without flag status = %d, want 400", resp.StatusCode)
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runWithSignals: %v", err)
	}
}

func TestRunServesUnifiedProviderCatalogWithFlags(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "control-token")
	if err := os.WriteFile(tokFile, []byte("test-control-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(cfgFile, []byte(`{
		"default_policy": "default",
		"agents": {
			"agy": {"provider": "agy", "driver": "agy", "models": ["gemini-2.5-pro"]},
			"anthropic": {"provider": "anthropic", "driver": "pi-http", "scope": "org", "models": ["claude-sonnet-4"]}
		},
		"policies": {
			"default": {"agent": "agy", "model": "gemini-2.5-pro"}
		}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	var stderr bytes.Buffer
	go func() {
		errCh <- runWithSignals(ctx, []string{
			"-listen", "127.0.0.1:0",
			"-acp-gateway-config", cfgFile,
			"-control-token-file", tokFile,
			"-sortie", "http://127.0.0.1:1",
			"-egress-url", "http://127.0.0.1:8443/v1/llm",
			"-cred-dir", filepath.Join(dir, "creds"),
		}, &stderr, nil, func(addr string) { ready <- addr })
	}()
	addr := <-ready

	req, err := http.NewRequest(http.MethodGet, "http://"+addr+acpgateway.PathProviders, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer test-control-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/providers status = %d, want 200", resp.StatusCode)
	}
	var cat acpgateway.CatalogResponse
	if err := json.NewDecoder(resp.Body).Decode(&cat); err != nil {
		t.Fatal(err)
	}
	if len(cat.Providers["agy"]) != 1 || cat.Providers["agy"][0] != "gemini-2.5-pro" {
		t.Fatalf("catalog agy = %v", cat.Providers["agy"])
	}
	if len(cat.Providers["anthropic"]) != 1 || cat.Providers["anthropic"][0] != "claude-sonnet-4" {
		t.Fatalf("catalog anthropic = %v", cat.Providers["anthropic"])
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runWithSignals: %v", err)
	}
}

func TestRunAcceptsControlPlaneFlagAndRejectsConflict(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "control-token")
	if err := os.WriteFile(tokFile, []byte("test-control-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(cfgFile, []byte(`{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m1"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	if err := runWithSignals(context.Background(), []string{
		"-listen", "127.0.0.1:0",
		"-acp-gateway-config", cfgFile,
		"-control-token-file", tokFile,
		"-control-plane", "http://ao-control:7680",
		"-sortie", "http://other:7680",
	}, &stderr, nil, nil); err == nil {
		t.Fatal("expected conflicting -control-plane and -sortie to fail closed")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- runWithSignals(ctx, []string{
			"-listen", "127.0.0.1:0",
			"-acp-gateway-config", cfgFile,
			"-control-token-file", tokFile,
			"-control-plane", "http://127.0.0.1:1",
		}, &stderr, nil, func(addr string) { ready <- addr })
	}()
	<-ready
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("runWithSignals with -control-plane: %v", err)
	}
}

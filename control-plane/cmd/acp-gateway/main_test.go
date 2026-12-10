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

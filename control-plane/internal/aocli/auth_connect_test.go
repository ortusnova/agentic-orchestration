package aocli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuthConnectResolvesFromConfigFileEnvAndPrompt(t *testing.T) {
	// Isolate from host gh CLI credentials / HOME so prompt fallback is deterministic.
	t.Setenv("PATH", t.TempDir())
	t.Setenv("HOME", t.TempDir())

	var gotBodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/connect" {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotBodies = append(gotBodies, body)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"connection": map[string]any{
					"provider": body["provider"],
					"status":   "connected",
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	// 1. Declarative auth_providers.github.credential_file in config.yml.
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "gh.pat")
	if err := os.WriteFile(tokPath, []byte("ghp_from_config_file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.yml")
	cfgYAML := "control_plane_url: " + srv.URL + "\nauth_providers:\n  github:\n    credential_file: " + tokPath + "\n    account: alice\n"
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	rc := Run(t.Context(), []string{"--config", cfgPath, "--token", "tok-1", "auth", "connect", "github"}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if rc != ExitOK {
		t.Fatalf("auth connect via config.yml failed rc=%d stderr=%s", rc, stderr.String())
	}
	if len(gotBodies) != 1 || gotBodies[0]["credential"] != "ghp_from_config_file" || gotBodies[0]["account"] != "alice" {
		t.Fatalf("unexpected connect body from config.yml: %+v", gotBodies)
	}

	// 2. Built-in GITHUB_TOKEN env discovery with bare `ao auth connect github`.
	stdout.Reset()
	stderr.Reset()
	rc = Run(t.Context(), []string{"--url", srv.URL, "--token", "tok-1", "auth", "connect", "github"}, Options{
		Env: func(k string) string {
			if k == "GITHUB_TOKEN" {
				return "ghp_from_env"
			}
			return ""
		},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if rc != ExitOK {
		t.Fatalf("auth connect via GITHUB_TOKEN failed rc=%d stderr=%s", rc, stderr.String())
	}
	if len(gotBodies) != 2 || gotBodies[1]["credential"] != "ghp_from_env" {
		t.Fatalf("unexpected connect body from env: %+v", gotBodies)
	}

	// 3. Interactive prompt fallback when neither config nor env provides a token.
	stdout.Reset()
	stderr.Reset()
	rc = Run(t.Context(), []string{"--url", srv.URL, "--token", "tok-1", "auth", "connect", "github"}, Options{
		Env:           func(string) string { return "" },
		Stdin:         strings.NewReader("ghp_from_prompt\n"),
		ExplicitStdin: true,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	if rc != ExitOK {
		t.Fatalf("auth connect via prompt failed rc=%d stderr=%s", rc, stderr.String())
	}
	if len(gotBodies) != 3 || gotBodies[2]["credential"] != "ghp_from_prompt" {
		t.Fatalf("unexpected connect body count=%d provider=%v from prompt (credential redacted)", len(gotBodies), gotBodies[len(gotBodies)-1]["provider"])
	}
}

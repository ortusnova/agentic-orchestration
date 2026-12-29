package aocli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testSupportedProvidersJSON = `{
  "providers": [
    {
      "id": "deepinfra",
      "name": "DeepInfra",
      "category": "openai-compatible",
      "protocol": "openai-chat",
      "billing_mode": "api",
      "auth_kind": "api_key",
      "default_base_url": "https://api.deepinfra.com/v1/openai",
      "default_model": "deepseek-ai/DeepSeek-V3.2",
      "supported_scopes": ["org", "personal"],
      "description": "Generic OpenAI-compatible metered inference via DeepInfra"
    },
    {
      "id": "custom-openai",
      "name": "Custom OpenAI-Compatible (Local or Remote)",
      "category": "openai-compatible",
      "protocol": "openai-chat",
      "billing_mode": "local",
      "auth_kind": "api_key_optional",
      "requires_base_url": true,
      "supported_scopes": ["org", "personal"],
      "description": "Any local or remote OpenAI-compatible endpoint"
    },
    {
      "id": "antigravity",
      "name": "Antigravity (agy)",
      "category": "subscription",
      "protocol": "acp-sub",
      "billing_mode": "subscription",
      "auth_kind": "oauth_files",
      "default_model": "gemini-2.5-pro",
      "supported_scopes": ["personal", "org"],
      "description": "Antigravity CLI subscription"
    }
  ],
  "total": 3
}`

func TestProviderListAndNonInteractiveSetup(t *testing.T) {
	t.Parallel()

	var connectBodies []map[string]any
	var routeBodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/providers/supported":
			_, _ = io.WriteString(w, testSupportedProvidersJSON)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/connect":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			connectBodies = append(connectBodies, body)
			_, _ = io.WriteString(w, `{"connection":{"provider":"`+stringField(body, "provider", "")+`","status":"connected"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/catalog/provider-routes":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			routeBodies = append(routeBodies, body)
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"provider_route":{"id":"route-1","alias":"`+stringField(body, "alias", "")+`"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. ao provider list
	var out, errBuf bytes.Buffer
	rc := Run(context.Background(), []string{"--url", srv.URL, "--token", "tok", "provider", "list"}, Options{
		Env:        func(string) string { return "" },
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("provider list rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "deepinfra") || !strings.Contains(out.String(), "custom-openai") || !strings.Contains(out.String(), "antigravity") {
		t.Fatalf("provider list output missing expected providers:\n%s", out.String())
	}

	// 2. Non-interactive DeepInfra setup with API key file.
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "deepinfra.key")
	if err := os.WriteFile(keyPath, []byte("di-secret-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{
		"--url", srv.URL, "--token", "tok",
		"provider", "setup",
		"--provider", "deepinfra",
		"--alias", "build",
		"--api-key-file", keyPath,
		"--scope", "org",
	}, Options{
		Env:        func(string) string { return "" },
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("deepinfra setup rc=%d stderr=%s", rc, errBuf.String())
	}
	if len(connectBodies) != 1 || connectBodies[0]["provider"] != "deepinfra" || connectBodies[0]["credential"] != "di-secret-key" {
		t.Fatalf("unexpected deepinfra connect payload: %+v", connectBodies)
	}
	if len(routeBodies) != 1 || routeBodies[0]["alias"] != "build" || routeBodies[0]["provider"] != "deepinfra" {
		t.Fatalf("unexpected deepinfra route payload: %+v", routeBodies)
	}

	// 3. Non-interactive Custom OpenAI (local Ollama, zero API key required).
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{
		"--url", srv.URL, "--token", "tok",
		"provider", "setup",
		"--provider", "custom-openai",
		"--alias", "local",
		"--base-url", "http://127.0.0.1:11434/v1",
		"--model", "qwen3-coder",
	}, Options{
		Env:        func(string) string { return "" },
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("custom-openai setup rc=%d stderr=%s", rc, errBuf.String())
	}
	if len(connectBodies) != 1 {
		t.Fatalf("expected no credential upload for unauthenticated local custom-openai, got %d", len(connectBodies))
	}
	if len(routeBodies) != 2 || routeBodies[1]["provider"] != "custom-openai" || routeBodies[1]["billing_mode"] != "local" {
		t.Fatalf("unexpected custom-openai route payload: %+v", routeBodies[1])
	}

	// 4. Non-interactive Antigravity subscription setup with credential directory + org scope (tenant-shared).
	credDir := filepath.Join(tmp, "agy-creds")
	if err := os.MkdirAll(credDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(credDir, "oauth_creds.json"), []byte(`{"access_token":"tok-agy"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{
		"--url", srv.URL, "--token", "tok",
		"provider", "setup",
		"--provider", "antigravity",
		"--alias", "plan",
		"--cred-dir", credDir,
		"--scope", "org",
	}, Options{
		Env:        func(string) string { return "" },
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("antigravity setup rc=%d stderr=%s", rc, errBuf.String())
	}
	if len(connectBodies) != 2 || connectBodies[1]["provider"] != "antigravity" {
		t.Fatalf("expected antigravity connect payload, got %+v", connectBodies)
	}
	filesMap, _ := connectBodies[1]["files"].(map[string]any)
	if filesMap["oauth_creds.json"] != `{"access_token":"tok-agy"}` {
		t.Fatalf("expected bundled oauth_creds.json, got %+v", filesMap)
	}
}

func TestProviderSetupInteractiveWizard(t *testing.T) {
	t.Parallel()

	var routes []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/providers/supported":
			_, _ = io.WriteString(w, testSupportedProvidersJSON)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/catalog/provider-routes":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			routes = append(routes, body)
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"provider_route":{"id":"route-2"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Select #2 (custom-openai), accept default org scope, provide local URL, skip API key, accept local billing, alias "local", model "qwen3-coder".
	stdin := strings.NewReader("2\n\nhttp://127.0.0.1:11434/v1\n\n\nlocal\nqwen3-coder\n")
	var out, errBuf bytes.Buffer
	rc := Run(context.Background(), []string{"--url", srv.URL, "--token", "tok", "provider", "setup"}, Options{
		Env:        func(string) string { return "" },
		Stdin:      stdin,
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("interactive provider setup rc=%d stderr=%s", rc, errBuf.String())
	}
	if len(routes) != 1 || routes[0]["provider"] != "custom-openai" || routes[0]["model"] != "qwen3-coder" {
		t.Fatalf("unexpected interactive route: %+v", routes)
	}
}

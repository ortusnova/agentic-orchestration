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
      "category": "api",
      "protocol": "openai-chat",
      "billing_mode": "api",
      "auth_kind": "api_key",
      "api_key_env_var": "DEEPINFRA_API_KEY",
      "default_base_url": "https://api.deepinfra.com/v1/openai",
      "default_model": "deepseek-ai/DeepSeek-V4.1-Flash-1214",
      "supported_scopes": ["org", "personal"],
      "description": "Generic OpenAI-compatible metered inference via DeepInfra",
      "ready": false
    },
    {
      "id": "custom-openai",
      "name": "Custom (OpenAI API, Local or Remote)",
      "category": "api",
      "protocol": "openai-chat",
      "billing_mode": "local",
      "auth_kind": "api_key_optional",
      "requires_base_url": true,
      "supported_scopes": ["org", "personal"],
      "description": "Any local or remote OpenAI-compatible endpoint",
      "ready": false
    },
    {
      "id": "antigravity",
      "name": "Antigravity (agy)",
      "category": "subscription",
      "protocol": "acp-sub",
      "billing_mode": "subscription",
      "auth_kind": "oauth_files",
      "default_model": "Neon",
      "supported_scopes": ["personal", "org"],
      "description": "Antigravity CLI subscription",
      "ready": false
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

	// 1. ao provider list: omits internal ID column, shows READY checkmark when DEEPINFRA_API_KEY is set in env.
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
	listOut := out.String()
	headerLine, _, _ := strings.Cut(listOut, "\n")
	for _, forbiddenCol := range []string{"ID", "AUTH", "SCOPES"} {
		for field := range strings.FieldsSeq(headerLine) {
			if field == forbiddenCol {
				t.Fatalf("provider list must not display %s column, got header: %q", forbiddenCol, headerLine)
			}
		}
	}
	if !strings.HasSuffix(strings.TrimSpace(headerLine), "READY") {
		t.Fatalf("provider list must place READY as the last column, got header: %q", headerLine)
	}
	if !strings.Contains(headerLine, "NAME") || !strings.Contains(headerLine, "CATEGORY") || !strings.Contains(headerLine, "DEFAULT MODEL") {
		t.Fatalf("provider list header missing expected columns: %q", headerLine)
	}
	if strings.Contains(listOut, "✓") {
		t.Fatalf("expected no ready checkmarks when unconfigured and env unset:\n%s", listOut)
	}
	if !strings.Contains(listOut, "Custom (OpenAI API, Local or Remote)") || !strings.Contains(listOut, "Neon") || !strings.Contains(listOut, "deepseek-ai/DeepSeek-V4.1-Flash-1214") {
		t.Fatalf("provider list output missing expected name/models:\n%s", listOut)
	}

	// 1b. With DEEPINFRA_API_KEY set in env, DeepInfra row immediately shows ✓ in READY column.
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{"--url", srv.URL, "--token", "tok", "provider", "list"}, Options{
		Env: func(k string) string {
			if k == "DEEPINFRA_API_KEY" {
				return "di-env-secret-key"
			}
			return ""
		},
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("provider list with env rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "DeepInfra") || !strings.Contains(out.String(), "✓") {
		t.Fatalf("expected DeepInfra ready checkmark when DEEPINFRA_API_KEY is set:\n%s", out.String())
	}

	// 2. Non-interactive DeepInfra setup automatically reads DEEPINFRA_API_KEY from env.
	tmp := t.TempDir()
	out.Reset()
	errBuf.Reset()
	rc = Run(context.Background(), []string{
		"--url", srv.URL, "--token", "tok",
		"provider", "setup",
		"--provider", "deepinfra",
		"--alias", "build",
		"--scope", "org",
	}, Options{
		Env: func(k string) string {
			if k == "DEEPINFRA_API_KEY" {
				return "di-env-secret-key"
			}
			return ""
		},
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("deepinfra env setup rc=%d stderr=%s", rc, errBuf.String())
	}
	if len(connectBodies) != 1 || connectBodies[0]["provider"] != "deepinfra" || connectBodies[0]["credential"] != "di-env-secret-key" {
		t.Fatalf("unexpected deepinfra env connect payload: %+v", connectBodies)
	}
	if len(routeBodies) != 1 || routeBodies[0]["alias"] != "build" || routeBodies[0]["provider"] != "deepinfra" || routeBodies[0]["model"] != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
		t.Fatalf("unexpected deepinfra route payload: %+v", routeBodies)
	}
	if strings.Contains(errBuf.String(), "di-env-secret-key") {
		t.Fatalf("stderr leaked DEEPINFRA_API_KEY value: %s", errBuf.String())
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

func TestProviderSetupInteractiveDeepInfraUsesEnvKey(t *testing.T) {
	t.Parallel()

	var connects []map[string]any
	var routes []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/providers/supported":
			_, _ = io.WriteString(w, testSupportedProvidersJSON)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/connect":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			connects = append(connects, body)
			_, _ = io.WriteString(w, `{"connection":{"provider":"deepinfra","status":"connected"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/catalog/provider-routes":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			routes = append(routes, body)
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"provider_route":{"id":"route-3"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Select #1 (DeepInfra), press Enter for default org scope, default base URL, env API key, default alias, default model.
	stdin := strings.NewReader("1\n\n\n\n\n\n")
	var out, errBuf bytes.Buffer
	rc := Run(context.Background(), []string{"--url", srv.URL, "--token", "tok", "provider", "setup"}, Options{
		Env: func(k string) string {
			if k == "DEEPINFRA_API_KEY" {
				return "di-interactive-env-key"
			}
			return ""
		},
		Stdin:      stdin,
		Stdout:     &out,
		Stderr:     &errBuf,
		HTTPClient: srv.Client(),
	})
	if rc != ExitOK {
		t.Fatalf("interactive deepinfra setup rc=%d stderr=%s", rc, errBuf.String())
	}
	if len(connects) != 1 || connects[0]["credential"] != "di-interactive-env-key" {
		t.Fatalf("expected env key used interactively, got %+v", connects)
	}
	if len(routes) != 1 || routes[0]["model"] != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
		t.Fatalf("expected default deepseek 4.1 flash 1214 model, got %+v", routes)
	}
}

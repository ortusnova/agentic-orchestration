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

func TestTenantAndOnboardCommands(t *testing.T) {
	var lastBootstrap map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tenants":
			_, _ = io.WriteString(w, `{"active_tenant":"acme","tenants":[{"id":"acme","slug":"acme","name":"Acme","status":"active"}]}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tenants":
			_, _ = io.WriteString(w, `{"tenant":{"id":"beta","slug":"beta","name":"Beta Corp","status":"active"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tenants/beta/memberships":
			_, _ = io.WriteString(w, `{"membership":{"tenant_id":"beta","issuer":"https://auth.example.com","subject":"u1","roles":["operator","approver"]}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tenants/beta/memberships":
			_, _ = io.WriteString(w, `{"memberships":[{"tenant_id":"beta","issuer":"https://auth.example.com","subject":"u1","roles":["operator","approver"]}]}`)
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/tenants/beta/memberships":
			_, _ = io.WriteString(w, `{"deleted":true,"tenant_id":"beta"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/onboarding/status":
			_, _ = io.WriteString(w, `{"tenant_id":"acme","ready":true,"projects_count":1,"repositories_count":2,"memberships_count":1,"steps":[{"id":"tenant","status":"done","detail":"active"}]}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/onboarding/bootstrap":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &lastBootstrap)
			_, _ = io.WriteString(w, `{"tenant_id":"acme","status":{"ready":true,"projects_count":1,"repositories_count":2,"memberships_count":1}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		full := append([]string{"--url", srv.URL, "--token", "tok"}, args...)
		code := Run(context.Background(), full, Options{
			Env:    func(string) string { return "" },
			Stdout: &out,
			Stderr: &errBuf,
		})
		return code, out.String(), errBuf.String()
	}

	if code, out, errStr := run("tenant", "list"); code != ExitOK || !strings.Contains(out, "acme*") {
		t.Fatalf("tenant list code=%d out=%q err=%q", code, out, errStr)
	}
	if code, out, errStr := run("tenant", "create", "--id", "beta", "--name", "Beta Corp"); code != ExitOK || !strings.Contains(out, "Beta Corp") {
		t.Fatalf("tenant create code=%d out=%q err=%q", code, out, errStr)
	}
	if code, out, errStr := run("tenant", "members", "add", "beta", "--issuer", "https://auth.example.com", "--subject", "u1", "--roles", "operator,approver"); code != ExitOK || !strings.Contains(out, "u1") {
		t.Fatalf("tenant members add code=%d out=%q err=%q", code, out, errStr)
	}
	if code, out, errStr := run("tenant", "members", "list", "beta"); code != ExitOK || !strings.Contains(out, "operator,approver") {
		t.Fatalf("tenant members list code=%d out=%q err=%q", code, out, errStr)
	}
	if code, out, errStr := run("tenant", "members", "remove", "beta", "--issuer", "https://auth.example.com", "--subject", "u1"); code != ExitOK || !strings.Contains(out, "Removed membership") {
		t.Fatalf("tenant members remove code=%d out=%q err=%q", code, out, errStr)
	}
	if code, out, errStr := run("onboard", "status"); code != ExitOK || !strings.Contains(out, "Ready: true") {
		t.Fatalf("onboard status code=%d out=%q err=%q", code, out, errStr)
	}

	// Test YAML manifest loading for `ao onboard bootstrap --file`.
	tmpDir := t.TempDir()
	manifestPath := filepath.Join(tmpDir, "customer.yaml")
	yamlContent := `tenant:
  id: acme
  name: Acme Corp
projects:
  - slug: core
    name: Core
repositories:
  - project_slug: core
    forge_kind: github
    slug: acme/app
`
	if err := os.WriteFile(manifestPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if code, out, errStr := run("onboard", "bootstrap", "--file", manifestPath); code != ExitOK || !strings.Contains(out, "Bootstrapped tenant acme") {
		t.Fatalf("onboard bootstrap code=%d out=%q err=%q", code, out, errStr)
	}
	if tenantObj, ok := lastBootstrap["tenant"].(map[string]any); !ok || tenantObj["id"] != "acme" {
		t.Fatalf("unexpected bootstrap payload: %+v", lastBootstrap)
	}
}

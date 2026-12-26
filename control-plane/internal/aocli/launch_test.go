package aocli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestLaunchCommand_DirectAndDelegatedEnv(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{
		"--url", "https://ao.example.com",
		"launch", "--mode", "delegated", "--print-env", "--", "claude",
	}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if code != ExitOK {
		t.Fatalf("launch --print-env code=%d stderr=%s", code, stderr.String())
	}
	var doc struct {
		Mode    string            `json:"mode"`
		Harness string            `json:"harness"`
		Env     map[string]string `json:"env"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode launch output: %v", err)
	}
	if doc.Mode != "delegated" || doc.Harness != "claude-code" {
		t.Fatalf("unexpected mode/harness: %+v", doc)
	}
	if doc.Env["OTEL_EXPORTER_OTLP_ENDPOINT"] != "http://127.0.0.1:4318" {
		t.Fatalf("OTEL endpoint = %q", doc.Env["OTEL_EXPORTER_OTLP_ENDPOINT"])
	}
	if doc.Env["OTEL_EXPORTER_OTLP_PROTOCOL"] != "http/json" {
		t.Fatalf("OTEL protocol = %q", doc.Env["OTEL_EXPORTER_OTLP_PROTOCOL"])
	}
	if doc.Env["AO_DELEGATED"] != "1" || doc.Env["AO_URL"] != "https://ao.example.com" {
		t.Fatalf("unexpected AO env: %+v", doc.Env)
	}
	if !strings.Contains(doc.Env["OTEL_RESOURCE_ATTRIBUTES"], "agent.harness=claude-code") ||
		!strings.Contains(doc.Env["OTEL_RESOURCE_ATTRIBUTES"], "ao.execution_mode=delegated") {
		t.Fatalf("unexpected OTEL_RESOURCE_ATTRIBUTES: %q", doc.Env["OTEL_RESOURCE_ATTRIBUTES"])
	}
}

func TestLaunchCommand_SandboxNoAttach(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions" {
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"session":{"id":"isess-123","backend":"k8s-sandbox","profile":"standard","workspace_uri":"git://acme/app"}}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{
		"--url", srv.URL,
		"--token", "tok",
		"launch", "--mode", "sandbox", "--workspace", "git://acme/app", "--model", "build", "--no-attach",
	}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if code != ExitOK {
		t.Fatalf("launch sandbox code=%d out=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "isess-123") {
		t.Fatalf("expected session id in output: %s", stdout.String())
	}
	if gotBody["workspace_uri"] != "git://acme/app" || gotBody["model"] != "build" {
		t.Fatalf("unexpected session create request: %+v", gotBody)
	}
}

func TestResolveBaseURL_FallsBackToStoredCredentialsURL(t *testing.T) {
	tmpDir := t.TempDir()
	credsPath := filepath.Join(tmpDir, "credentials.json")
	if err := SaveCredentials(credsPath, Credentials{
		Flow:            "device",
		AccessToken:     "tok",
		ControlPlaneURL: "https://stored.example.com/",
	}); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}
	g := &globalFlags{CredentialsFile: credsPath}
	got := resolveBaseURL(g, func(string) string { return "" })
	if got != "https://stored.example.com" {
		t.Fatalf("resolveBaseURL = %q, want https://stored.example.com", got)
	}
}

func TestGitRemoteToWorkspaceURI(t *testing.T) {
	cases := map[string]string{
		"git@github.com:org/repo.git":          "git://org/repo",
		"https://github.com/org/repo.git":      "git://org/repo",
		"https://git.example.com/org/sub/repo": "git://org/sub/repo",
		"":                                     "",
	}
	for in, want := range cases {
		if got := gitRemoteToWorkspaceURI(in); got != want {
			t.Errorf("gitRemoteToWorkspaceURI(%q) = %q, want %q", in, got, want)
		}
	}
}

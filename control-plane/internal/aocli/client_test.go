package aocli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestCredentialsSaveLoadPermissionsAndExpiry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ao", "credentials.json")

	now := time.Unix(1_700_000_000, 0)
	creds := Credentials{
		Flow:        "device",
		Issuer:      "https://idp.example.com/application/o/ao",
		ClientID:    "ao-cli",
		IDToken:     "id-tok-secret",
		AccessToken: "acc-tok-secret",
		TokenType:   "Bearer",
		Sub:         "user-1",
		Username:    "alice",
		Email:       "alice@example.com",
		Groups:      []string{"operators", "approvers"},
		ExpiresAt:   float64(now.Add(1 * time.Hour).Unix()),
		SavedAt:     float64(now.Unix()),
	}

	if err := SaveCredentials(path, creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat credentials: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("expected 0600 permissions on credentials.json, got %o", got)
	}
	dirInfo, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatalf("stat credentials dir: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o700 {
		t.Fatalf("expected 0700 permissions on credentials dir, got %o", got)
	}

	loaded, ok := LoadCredentials(path)
	if !ok {
		t.Fatalf("expected LoadCredentials to succeed")
	}
	if loaded.IDToken != "id-tok-secret" || loaded.Username != "alice" {
		t.Fatalf("unexpected loaded credentials: %+v", loaded)
	}

	env := func(k string) string {
		if k == "AO_CREDENTIALS_FILE" {
			return path
		}
		return ""
	}
	if tok := LoadStoredToken(env, "", now); tok != "id-tok-secret" {
		t.Fatalf("expected id_token, got %q", tok)
	}
	// Expired token must not be returned.
	if tok := LoadStoredToken(env, "", now.Add(2*time.Hour)); tok != "" {
		t.Fatalf("expected empty token after expiry, got %q", tok)
	}

	// SafeSummary must never leak tokens.
	summary := loaded.SafeSummary(path)
	rawSummary, _ := json.Marshal(summary)
	if strings.Contains(string(rawSummary), "id-tok-secret") || strings.Contains(string(rawSummary), "acc-tok-secret") {
		t.Fatalf("SafeSummary leaked token: %s", string(rawSummary))
	}
	if auth, _ := summary["authenticated"].(bool); !auth {
		t.Fatalf("expected authenticated=true in summary")
	}

	// Formatting, slogging, and direct json.Marshal of Credentials must never leak tokens.
	loaded.RefreshToken = "ref-tok-secret"
	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("creds", slog.Any("creds", loaded))
	marshaled, err := json.Marshal(loaded)
	if err != nil {
		t.Fatalf("json.Marshal(Credentials): %v", err)
	}
	combined := fmt.Sprintf("%s %v %#v %s %s", loaded.String(), loaded, loaded, logBuf.String(), string(marshaled))
	for _, secretVal := range []string{"id-tok-secret", "acc-tok-secret", "ref-tok-secret"} {
		if strings.Contains(combined, secretVal) {
			t.Fatalf("Credentials formatting/logging/marshal leaked %q: %s", secretVal, combined)
		}
	}
	if !strings.Contains(combined, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] placeholder in Credentials summary: %s", combined)
	}
}

func TestDefaultCredentialsPathPrecedence(t *testing.T) {
	got := DefaultCredentialsPath(func(k string) string {
		switch k {
		case "AO_CREDENTIALS_FILE":
			return "/custom/creds.json"
		case "XDG_CONFIG_HOME":
			return "/xdg"
		case "HOME":
			return "/home/testuser"
		}
		return ""
	})
	if got != "/custom/creds.json" {
		t.Fatalf("expected AO_CREDENTIALS_FILE override, got %q", got)
	}

	got = DefaultCredentialsPath(func(k string) string {
		switch k {
		case "XDG_CONFIG_HOME":
			return "/xdg"
		case "HOME":
			return "/home/testuser"
		}
		return ""
	})
	if got != "/xdg/ao/credentials.json" {
		t.Fatalf("expected XDG_CONFIG_HOME path, got %q", got)
	}

	got = DefaultCredentialsPath(func(k string) string {
		if k == "HOME" {
			return "/home/testuser"
		}
		return ""
	})
	if got != "/home/testuser/.config/ao/credentials.json" {
		t.Fatalf("expected ~/.config/ao/credentials.json, got %q", got)
	}
}

func TestParseSSEHandlesCommentsMultilineAndLargePayloads(t *testing.T) {
	largeText := strings.Repeat("x", 96*1024) // > 64 KiB bufio.Scanner limit
	stream := strings.Join([]string{
		": keepalive comment",
		"id: 1",
		"event: run",
		`data: {"session_id":"sess-1","stage":"running"}`,
		"",
		"id: 2",
		"event: chunk",
		`data: {"text":"` + largeText + `"}`,
		"",
		"event: ended",
		`data: {"workstream_id":"ws-1"}`,
		"",
	}, "\n")

	var events []SSEEvent
	err := ParseSSE(strings.NewReader(stream), func(ev SSEEvent) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("ParseSSE: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("expected 3 events, got %d", len(events))
	}
	if events[0].Event != "run" || events[0].ID != "1" {
		t.Fatalf("unexpected event 0: %+v", events[0])
	}
	chunkMap, ok := events[1].Data.(map[string]any)
	if !ok || chunkMap["text"] != largeText {
		t.Fatalf("expected 96KiB chunk payload intact")
	}
	if events[2].Event != "ended" {
		t.Fatalf("unexpected event 2: %+v", events[2])
	}
}

func TestClientAuthRedactionAndSignedHandoff(t *testing.T) {
	const secretTok = "super-secret-bearer-token-12345"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/ao/goals":
			if r.Header.Get("Authorization") != "Bearer "+secretTok {
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]any{"detail": "bad token " + secretTok})
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
				"code":    "unauthorized",
				"message": "rejected token " + secretTok,
			}})
		case "/api/ao/gates/gate-1/decision":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
				"code":     "signed_decisions",
				"message":  "must sign locally",
				"command":  "ao approve gate-1",
				"gate_id":  "gate-1",
				"decision": "approve",
			}})
		case "/api/v1/inbox":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"detail": "not found"})
		case "/api/ao/inbox":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := NewControlPlaneClient(ClientConfig{
		BaseURL: srv.URL,
		Token:   secret.New(secretTok),
	})
	if err != nil {
		t.Fatalf("NewControlPlaneClient: %v", err)
	}

	_, err = client.ListGoals(context.Background(), "", "")
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("expected AuthError, got %T: %v", err, err)
	}
	if strings.Contains(authErr.Error(), secretTok) {
		t.Fatalf("AuthError leaked token: %q", authErr.Error())
	}
	if !strings.Contains(authErr.Error(), "<redacted>") {
		t.Fatalf("expected redacted placeholder, got %q", authErr.Error())
	}

	_, err = client.DecideGate(context.Background(), "gate-1", "approve", "ok", "")
	var handoff *SignedDecisionHandoff
	if !errors.As(err, &handoff) {
		t.Fatalf("expected SignedDecisionHandoff, got %T: %v", err, err)
	}
	if handoff.Command != "ao approve gate-1" {
		t.Fatalf("unexpected handoff command: %q", handoff.Command)
	}

	// Inbox falls back to /api/ao/inbox when /api/v1/inbox returns 404.
	inbox, err := client.ListInbox(context.Background(), "", "runtime", "", "", false)
	if err != nil {
		t.Fatalf("ListInbox fallback failed: %v", err)
	}
	if _, ok := inbox["items"]; !ok {
		t.Fatalf("expected items in fallback inbox response: %+v", inbox)
	}
}

func TestInboxActionHintSignedGitFallback(t *testing.T) {
	withID := FormatInboxTable([]map[string]any{
		{"id": "gate-9", "status": "pending", "decision_mode": "signed_git", "title": "Approve release"},
	})
	if !strings.Contains(withID, "ao approve gate-9") {
		t.Fatalf("expected signed_git fallback with gate id, got:\n%s", withID)
	}

	withoutID := FormatInboxTable([]map[string]any{
		{"status": "pending", "decision_mode": "signed_git", "title": "Approve release"},
	})
	if !strings.Contains(withoutID, "ao approve <id>") {
		t.Fatalf("expected generic signed_git fallback, got:\n%s", withoutID)
	}
}

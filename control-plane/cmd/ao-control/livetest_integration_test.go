package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Sec-WebSocket-Accept requires SHA-1
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
)

const liveWSGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func httpDoFull(t *testing.T, method, targetURL string, headers map[string]string, body io.Reader) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, targetURL, body)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, targetURL, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	cl := &http.Client{Timeout: 5 * time.Second}
	resp, err := cl.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, targetURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, targetURL, err)
	}
	return resp.StatusCode, resp.Header, raw
}

type liveWSClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func dialLiveACPWS(t *testing.T, baseURL string, headers map[string]string) (*liveWSClient, int, error) {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, 0, err
	}
	conn, err := net.DialTimeout("tcp", u.Host, 3*time.Second)
	if err != nil {
		return nil, 0, err
	}
	keyBytes := make([]byte, 16)
	_, _ = rand.Read(keyBytes)
	secKey := base64.StdEncoding.EncodeToString(keyBytes)

	var sb strings.Builder
	sb.WriteString("GET " + apihttp.PathACPWebSocket + " HTTP/1.1\r\n")
	sb.WriteString("Host: " + u.Host + "\r\n")
	sb.WriteString("Upgrade: websocket\r\n")
	sb.WriteString("Connection: Upgrade\r\n")
	sb.WriteString("Sec-WebSocket-Key: " + secKey + "\r\n")
	sb.WriteString("Sec-WebSocket-Version: 13\r\n")
	for k, v := range headers {
		sb.WriteString(k + ": " + v + "\r\n")
	}
	sb.WriteString("\r\n")

	if _, err := io.WriteString(conn, sb.String()); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = conn.Close()
		return nil, resp.StatusCode, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	h := sha1.New() // #nosec G401 -- RFC 6455 Sec-WebSocket-Accept handshake
	_, _ = io.WriteString(h, secKey+liveWSGUID)
	wantAccept := base64.StdEncoding.EncodeToString(h.Sum(nil))
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != wantAccept {
		_ = conn.Close()
		return nil, resp.StatusCode, fmt.Errorf("bad Sec-WebSocket-Accept %q, want %q", got, wantAccept)
	}
	return &liveWSClient{conn: conn, br: br}, resp.StatusCode, nil
}

func (c *liveWSClient) sendJSON(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var hdr [14]byte
	hdr[0] = 0x81 // FIN + text frame
	n := len(payload)
	var offset int
	switch {
	case n < 126:
		hdr[1] = 0x80 | byte(n)
		offset = 2
	case n <= 0xFFFF:
		hdr[1] = 0x80 | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		offset = 4
	default:
		hdr[1] = 0x80 | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		offset = 10
	}
	mask := hdr[offset : offset+4]
	_, _ = rand.Read(mask)
	offset += 4

	masked := make([]byte, n)
	for i := range n {
		masked[i] = payload[i] ^ mask[i&3]
	}
	if _, err := c.conn.Write(hdr[:offset]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.conn.Write(masked); err != nil {
			return err
		}
	}
	return nil
}

func (c *liveWSClient) readTextFrame() ([]byte, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return nil, err
	}
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	payload := make([]byte, int(length))
	if length > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return nil, err
		}
	}
	return payload, nil
}

func (c *liveWSClient) Close() {
	_ = c.conn.Close()
}

// TestAOControlLiveIntegrationSuite replaces the legacy 7-container Podman
// livetest/ rig with a fast, deterministic pure-Go end-to-end integration test
// booting `ao-control --role=all` across all three canonical listeners
// (control, egress, ACP) and exercising every core production contract:
//  1. Full-stack boot, /healthz, /readyz, and built-in `ao-control probe`.
//  2. RBAC story approval workflow and append-only `approval_audit` ledger.
//  3. Forge sync poll + HMAC-verified webhook dedup + cursor-never-advances invariant.
//  4. Remote tasks REST + `/mcp/remote` JSON-RPC with secret redaction.
//  5. Merged `/api/egress/usage` snapshot + fail-closed egress/ACP bearer auth.
//  6. Interactive session lifecycle + RFC 6455 `WS /api/v1/acp` JSON-RPC handshake.
//  7. Embedded `web_ui` SPA fallback (`Cache-Control: no-cache`) + API 404 isolation.
func TestAOControlLiveIntegrationSuite(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	bundlesDir := filepath.Join(dir, "bundles")
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "live-nono-pass-secret")
	caCert, caKey := writeTempCA(t, dir)

	acpCfgPath := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(acpCfgPath, []byte(testValidACPPolicyJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	filesPolicyPath := filepath.Join(dir, "files-policy.json")
	if err := os.WriteFile(filesPolicyPath, []byte(`{
		"max_token_ttl_seconds": 1800,
		"session_profiles": {
			"standard": {
				"workclass": "ops-triage",
				"allowed_modes": ["ro", "rw"],
				"allow_files_bindings": false,
				"max_workspace_mb": 128,
				"max_bindings": 2,
				"token_ttl_seconds": 600
			}
		}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	const (
		controlSecret = "live-ctrl-token-secret-7777"
		operatorToken = "live-operator-bearer-token"
		forgeSecret   = "ghp_live_forge_secret_9999"
		webhookSecret = "live-webhook-hmac-secret"
		hatchetTenant = "tenant-live-1"
		hatchetSecret = "hatchet-live-secret-5555"
	)

	// Fake Hatchet v1 REST server handling interactive lease triggers/cancels and events.
	fakeHatchet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/workflow-runs/trigger"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"run":{"metadata":{"id":"hrun-live-1"},"workerId":"worker-live-1"}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"checkpoint_ref":"ckpt-live-final","bytes_synced":1024}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"metadata":{"id":"evt-live-1"}}`))
		}
	}))
	defer fakeHatchet.Close()

	// Fake GitHub REST API serving an initial merged PR (#10) for forge sync polling.
	fakeForge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/example-org/demo/pulls":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[
				{
					"number": 10,
					"title": "feat: baseline synced delivery",
					"state": "closed",
					"merged_at": "2026-06-01T10:00:00Z",
					"updated_at": "2026-06-01T10:00:00Z",
					"html_url": "https://github.com/example-org/demo/pull/10",
					"merge_commit_sha": "sha10baseline",
					"head": {"ref": "sortie/live-change--baseline-story"},
					"body": "Baseline poll delivery."
				}
			]`))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/example-org/demo/commits/"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"commit":{"message":"feat: baseline synced delivery"}}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	defer fakeForge.Close()

	addrs := startRole(t, []string{
		"-role=all",
		"-control-listen=127.0.0.1:0",
		"-egress-listen=127.0.0.1:0",
		"-acp-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-control-token=" + controlSecret,
		"-operator-token=" + operatorToken,
		"-operator-token-roles=operator,planner",
		"-trust-proxy-headers",
		"-proxy-auth-enable",
		"-proxy-operator-groups=operators",
		"-proxy-planner-groups=planners",
		"-proxy-approver-groups=approvers",
		"-files-policy=" + filesPolicyPath,
		"-bundles-dir=" + bundlesDir,
		"-hatchet-url=" + fakeHatchet.URL,
		"-hatchet-tenant=" + hatchetTenant,
		"-hatchet-token=" + hatchetSecret,
		"-forge-kind=github",
		"-forge-url=" + fakeForge.URL,
		"-forge-token=" + forgeSecret,
		"-forge-webhook-secret=" + webhookSecret,
		"-forge-repos=example-org/demo",
		"-forge-sync-interval=10m",
		"-acp-gateway-config=" + acpCfgPath,
		"-event-intake-enable",
		"-readonly-mcp-enable",
		"-nono=127.0.0.1:17690",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})

	ctrlBase := "http://" + addrs.Control
	egBase := "http://" + addrs.Egress
	acpBase := "http://" + addrs.ACP
	opAuth := map[string]string{"Authorization": "Bearer " + operatorToken}
	ctrlAuth := map[string]string{"Authorization": "Bearer " + controlSecret}

	t.Run("HealthzReadyzAndProbe", func(t *testing.T) {
		for label, target := range map[string]string{
			"control /healthz": ctrlBase + "/healthz",
			"control /readyz":  ctrlBase + "/readyz",
			"egress /healthz":  egBase + egress.HealthzPath,
			"egress /readyz":   egBase + egress.ReadyzPath,
			"acp /healthz":     acpBase + "/healthz",
			"acp /readyz":      acpBase + "/readyz",
		} {
			status, _, raw := httpDoFull(t, http.MethodGet, target, nil, nil)
			if status != http.StatusOK {
				t.Fatalf("%s = %d %s, want 200", label, status, string(raw))
			}
		}

		// Built-in `ao-control probe` works against HTTP and TCP listeners.
		if err := runProbe([]string{"-url", ctrlBase + "/readyz", "-timeout", "2s"}, io.Discard, io.Discard); err != nil {
			t.Fatalf("ao-control probe HTTP /readyz: %v", err)
		}
		if err := runProbe([]string{"tcp://" + addrs.Egress}, io.Discard, io.Discard); err != nil {
			t.Fatalf("ao-control probe TCP egress: %v", err)
		}
	})

	t.Run("RBACStoryApprovalAndAuditLedger", func(t *testing.T) {
		// Unauthenticated fails closed.
		status, _ := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/stories", nil, nil)
		if status != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET /api/v1/stories = %d, want 401", status)
		}

		// Planner creates a story.
		status, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories", opAuth, map[string]any{
			"id":         "story-live-approval-1",
			"project":    "demo",
			"title":      "Verify RBAC approval audit trail",
			"repository": "example-org/demo",
		})
		if status != http.StatusCreated {
			t.Fatalf("POST /api/v1/stories = %d %s, want 201", status, string(raw))
		}

		// Static operator+planner token (without approver role) MUST be denied 403.
		status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories/story-live-approval-1/approve", opAuth, map[string]any{
			"reason": "non-approver attempt",
		})
		if status != http.StatusForbidden {
			t.Fatalf("non-approver bearer approve = %d %s, want 403", status, string(raw))
		}

		// Authentik proxy user with approver group succeeds.
		status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories/story-live-approval-1/approve", map[string]string{
			"X-authentik-username": "dana",
			"X-authentik-uid":      "uid-dana",
			"X-authentik-groups":   "operators|approvers",
			"Origin":               ctrlBase,
		}, map[string]any{
			"reason": "LGTM in live integration suite",
		})
		if status != http.StatusOK {
			t.Fatalf("approver POST approve = %d %s, want 200", status, string(raw))
		}

		// Story status transitioned to approved.
		status, raw = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/stories/story-live-approval-1", opAuth, nil)
		if status != http.StatusOK || !strings.Contains(string(raw), `"approved"`) {
			t.Fatalf("GET /api/v1/stories/story-live-approval-1 = %d %s", status, string(raw))
		}

		// Verify append-only approval_audit row directly in SQLite ledger.
		roStore, err := store.Open(context.Background(), store.Config{SQLitePath: dbPath})
		if err != nil {
			t.Fatalf("open sqlite ledger: %v", err)
		}
		defer func() { _ = roStore.Close() }()

		audits, err := roStore.ListApprovalAudit(context.Background(), store.ApprovalAuditFilter{
			StoryID: "story-live-approval-1",
		})
		if err != nil {
			t.Fatalf("ListApprovalAudit: %v", err)
		}
		if len(audits) != 1 {
			t.Fatalf("approval_audit count = %d, want 1 (%+v)", len(audits), audits)
		}
		if audits[0].Decision != domain.DecisionApprove ||
			audits[0].Reason != "LGTM in live integration suite" ||
			!strings.Contains(audits[0].Principal, "dana") {
			t.Fatalf("unexpected approval_audit row: %+v", audits[0])
		}
	})

	t.Run("ForgeWebhookDedupAndCursorInvariant", func(t *testing.T) {
		// 1. Poll sync advances cursor to PR #10 (2026-06-01T10:00:00Z).
		status, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/forge/sync", opAuth, map[string]any{})
		if status != http.StatusOK {
			t.Fatalf("POST /api/v1/forge/sync = %d %s, want 200", status, string(raw))
		}

		roStore, err := store.Open(context.Background(), store.Config{SQLitePath: dbPath})
		if err != nil {
			t.Fatalf("open sqlite store: %v", err)
		}
		defer func() { _ = roStore.Close() }()

		before, err := roStore.GetForgeSyncState(context.Background(), domain.ForgeKindGitHub, "example-org/demo")
		if err != nil {
			t.Fatalf("GetForgeSyncState before webhook: %v", err)
		}
		if before.CursorUpdatedAt != "2026-06-01T10:00:00Z" || before.LastPRNumber != 10 {
			t.Fatalf("unexpected baseline cursor: updated_at=%q pr=%d", before.CursorUpdatedAt, before.LastPRNumber)
		}

		// 2. Webhook payload for a NEWER PR (#42 at 2026-06-01T15:30:00Z).
		whBody := []byte(`{
			"action": "closed",
			"repository": {"full_name": "example-org/demo"},
			"pull_request": {
				"number": 42,
				"title": "feat: webhook-recorded delivery",
				"merged": true,
				"merged_at": "2026-06-01T15:30:00Z",
				"updated_at": "2026-06-01T15:30:00Z",
				"html_url": "https://github.com/example-org/demo/pull/42",
				"merge_commit_sha": "sha42webhook",
				"head": {"ref": "sortie/live-change--webhook-story"},
				"body": "Delivered via signed webhook."
			}
		}`)

		// Bad HMAC signature MUST fail closed (401).
		status, _, _ = httpDoFull(t, http.MethodPost, ctrlBase+"/api/v1/webhooks/github", map[string]string{
			"Content-Type":        "application/json",
			"X-Hub-Signature-256": "sha256=deadbeef",
			"X-GitHub-Event":      "pull_request",
			"X-GitHub-Delivery":   "live-deliv-42",
		}, bytes.NewReader(whBody))
		if status != http.StatusUnauthorized {
			t.Fatalf("invalid webhook HMAC = %d, want 401", status)
		}

		// Valid HMAC signature -> 202 Accepted and records delivery.
		sig := apihttp.SignGitHubWebhook(webhookSecret, whBody)
		status, _, raw = httpDoFull(t, http.MethodPost, ctrlBase+"/api/v1/webhooks/github", map[string]string{
			"Content-Type":        "application/json",
			"X-Hub-Signature-256": sig,
			"X-GitHub-Event":      "pull_request",
			"X-GitHub-Delivery":   "live-deliv-42",
		}, bytes.NewReader(whBody))
		if status != http.StatusAccepted || !strings.Contains(string(raw), `"recorded"`) {
			t.Fatalf("valid webhook = %d %s, want 202 recorded", status, string(raw))
		}

		// Replay identical delivery ID via /api/v1/webhooks/forge -> 200 duplicate.
		status, _, raw = httpDoFull(t, http.MethodPost, ctrlBase+"/api/v1/webhooks/forge", map[string]string{
			"Content-Type":        "application/json",
			"X-Hub-Signature-256": sig,
			"X-GitHub-Event":      "pull_request",
			"X-GitHub-Delivery":   "live-deliv-42",
		}, bytes.NewReader(whBody))
		if status != http.StatusOK || !strings.Contains(string(raw), `"duplicate"`) {
			t.Fatalf("replayed webhook = %d %s, want 200 duplicate", status, string(raw))
		}

		// Delivery is visible in /api/v1/deliveries.
		status, raw = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/deliveries", opAuth, nil)
		if status != http.StatusOK || !strings.Contains(string(raw), "live-change/webhook-story") {
			t.Fatalf("GET /api/v1/deliveries = %d %s, want live-change/webhook-story", status, string(raw))
		}

		// Cursor invariant: webhook MUST NOT advance cursor_updated_at or last_pr_number!
		after, err := roStore.GetForgeSyncState(context.Background(), domain.ForgeKindGitHub, "example-org/demo")
		if err != nil {
			t.Fatalf("GetForgeSyncState after webhook: %v", err)
		}
		if after.CursorUpdatedAt != before.CursorUpdatedAt || after.LastPRNumber != before.LastPRNumber {
			t.Fatalf("webhook illegally advanced poll cursor: before=(%q,%d) after=(%q,%d)",
				before.CursorUpdatedAt, before.LastPRNumber, after.CursorUpdatedAt, after.LastPRNumber)
		}
	})

	t.Run("RemoteTasksAndMCPRemoteSecretRedaction", func(t *testing.T) {
		// 1. tools/list advertises all 5 canonical remote task tools.
		status, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/mcp/remote", opAuth, map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/list",
		})
		if status != http.StatusOK {
			t.Fatalf("POST /mcp/remote tools/list = %d %s", status, string(raw))
		}
		for _, tool := range []string{"dispatch_task", "task_status", "task_events", "cancel_task", "list_tasks"} {
			if !strings.Contains(string(raw), tool) {
				t.Fatalf("/mcp/remote tools/list missing %q: %s", tool, string(raw))
			}
		}

		// 2. dispatch_task scrubs both provider key patterns and configured control/forge secrets.
		const fakeAPIKey = "sk-ant-api03-liveIntegrationSecretKey99999999"
		status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/mcp/remote", opAuth, map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "dispatch_task",
				"arguments": map[string]any{
					"workclass": "research-spike",
					"title":     "Investigate token " + fakeAPIKey,
					"prompt":    "Never echo " + controlSecret + " or " + forgeSecret,
					"project":   "demo",
				},
			},
		})
		if status != http.StatusOK {
			t.Fatalf("POST /mcp/remote dispatch_task = %d %s", status, string(raw))
		}
		for _, secret := range []string{fakeAPIKey, controlSecret, forgeSecret} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("/mcp/remote dispatch_task leaked secret %q in %s", secret, string(raw))
			}
		}

		// 3. Task appears in REST /api/v1/remote-tasks with secrets redacted.
		status, raw = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/remote-tasks", opAuth, nil)
		if status != http.StatusOK {
			t.Fatalf("GET /api/v1/remote-tasks = %d %s", status, string(raw))
		}
		for _, secret := range []string{fakeAPIKey, controlSecret, forgeSecret} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("GET /api/v1/remote-tasks leaked secret %q in %s", secret, string(raw))
			}
		}
		var listResp struct {
			Tasks []struct {
				TaskID string `json:"task_id"`
			} `json:"tasks"`
		}
		if err := json.Unmarshal(raw, &listResp); err != nil || len(listResp.Tasks) == 0 || listResp.Tasks[0].TaskID == "" {
			t.Fatalf("expected persisted remote task with task_id, got %s (err=%v)", string(raw), err)
		}

		// 4. Cancel task cleanly via /mcp/remote cancel_task.
		status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/mcp/remote", opAuth, map[string]any{
			"jsonrpc": "2.0",
			"id":      3,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "cancel_task",
				"arguments": map[string]any{
					"task_id": listResp.Tasks[0].TaskID,
				},
			},
		})
		if status != http.StatusOK {
			t.Fatalf("POST /mcp/remote cancel_task = %d %s", status, string(raw))
		}
	})

	t.Run("MergedEgressUsageAndBearerIsolation", func(t *testing.T) {
		// Unauthenticated control /api/egress/usage -> 401.
		status, _ := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/egress/usage", nil, nil)
		if status != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET /api/egress/usage = %d, want 401", status)
		}

		// Authenticated /api/egress/usage returns merged egress + ACP snapshot.
		status, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/api/egress/usage", opAuth, nil)
		if status != http.StatusOK {
			t.Fatalf("GET /api/egress/usage = %d %s, want 200", status, string(raw))
		}
		var merged map[string]any
		if err := json.Unmarshal(raw, &merged); err != nil {
			t.Fatalf("decode /api/egress/usage: %v", err)
		}
		if _, ok := merged["jobs"]; !ok {
			t.Fatalf("merged usage missing jobs field: %s", string(raw))
		}
		if acpCfg, ok := merged["acp_gateway_configured"].(bool); !ok || !acpCfg {
			t.Fatalf("merged usage expected acp_gateway_configured=true: %s", string(raw))
		}
		if _, ok := merged["acp_breaker"]; !ok {
			t.Fatalf("merged usage missing acp_breaker field: %s", string(raw))
		}

		// Egress and ACP internal endpoints enforce control bearer token fail-closed.
		for name, target := range map[string]string{
			"egress /v1/usage":   egBase + egress.UsagePath,
			"acp /v1/acp/status": acpBase + "/v1/acp/status",
		} {
			s, _ := httpDoJSON(t, http.MethodGet, target, nil, nil)
			if s != http.StatusUnauthorized {
				t.Fatalf("unauthenticated GET %s = %d, want 401", name, s)
			}
			s, _ = httpDoJSON(t, http.MethodGet, target, ctrlAuth, nil)
			if s != http.StatusOK {
				t.Fatalf("authenticated GET %s = %d, want 200", name, s)
			}
		}
	})

	t.Run("InteractiveSessionAndACPWebSocketHandshake", func(t *testing.T) {
		// 1. Create interactive session via POST /api/v1/sessions.
		status, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/sessions", opAuth, map[string]any{
			"session_id":    "isess-live-1",
			"profile":       "standard",
			"workspace_uri": "scratch://live-test",
		})
		if status != http.StatusCreated {
			t.Fatalf("POST /api/v1/sessions = %d %s, want 201", status, string(raw))
		}

		// 2. Unauthenticated WS /api/v1/acp upgrade fails closed (401).
		if ws, code, err := dialLiveACPWS(t, ctrlBase, nil); err == nil {
			ws.Close()
			t.Fatalf("expected unauthenticated WS /api/v1/acp to fail, got 101")
		} else if code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated WS /api/v1/acp status = %d, want 401 (err=%v)", code, err)
		}

		// 3. Authenticated Bearer WS /api/v1/acp upgrades 101 and answers initialize + session/list.
		ws, code, err := dialLiveACPWS(t, ctrlBase, opAuth)
		if err != nil {
			t.Fatalf("authenticated WS /api/v1/acp dial failed (status=%d): %v", code, err)
		}
		defer ws.Close()

		if err := ws.sendJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "initialize",
			"params":  map[string]any{"protocolVersion": 1},
		}); err != nil {
			t.Fatalf("WS send initialize: %v", err)
		}
		initPayload, err := ws.readTextFrame()
		if err != nil {
			t.Fatalf("WS read initialize response: %v", err)
		}
		if !strings.Contains(string(initPayload), "ao-control-acp") {
			t.Fatalf("WS initialize response = %s, want ao-control-acp", string(initPayload))
		}

		if err := ws.sendJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "session/list",
			"params":  map[string]any{},
		}); err != nil {
			t.Fatalf("WS send session/list: %v", err)
		}
		listPayload, err := ws.readTextFrame()
		if err != nil {
			t.Fatalf("WS read session/list response: %v", err)
		}
		if !strings.Contains(string(listPayload), "isess-live-1") {
			t.Fatalf("WS session/list response = %s, want isess-live-1", string(listPayload))
		}

		// 4. Stop interactive session cleanly.
		status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/sessions/isess-live-1/stop", opAuth, map[string]any{})
		if status != http.StatusOK {
			t.Fatalf("POST /api/v1/sessions/isess-live-1/stop = %d %s, want 200", status, string(raw))
		}
	})

	t.Run("EmbeddedWebUISPAFallbackAndAPI404Isolation", func(t *testing.T) {
		// Root and deep SPA client routes serve embedded index.html with no-cache and nosniff.
		for _, p := range []string{"/", "/projects/demo/stories", "/sessions/isess-live-1"} {
			status, hdr, raw := httpDoFull(t, http.MethodGet, ctrlBase+p, nil, nil)
			if status != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200", p, status)
			}
			if cc := hdr.Get("Cache-Control"); cc != "no-cache" {
				t.Fatalf("GET %s Cache-Control = %q, want no-cache", p, cc)
			}
			if xcto := hdr.Get("X-Content-Type-Options"); xcto != "nosniff" {
				t.Fatalf("GET %s X-Content-Type-Options = %q, want nosniff", p, xcto)
			}
			if !strings.Contains(strings.ToLower(string(raw)), "<html") {
				t.Fatalf("GET %s did not return HTML SPA shell: %s", p, string(raw))
			}
		}

		// Reserved API, MCP, v1 prefixes and missing static assets MUST return 404 (never index.html).
		for _, missing := range []string{
			"/api/does-not-exist",
			"/mcp/does-not-exist",
			"/v1/does-not-exist",
			"/assets/nonexistent-bundle.js",
		} {
			status, _, raw := httpDoFull(t, http.MethodGet, ctrlBase+missing, opAuth, nil)
			if status != http.StatusNotFound {
				t.Fatalf("GET %s = %d %s, want 404", missing, status, string(raw))
			}
			if strings.Contains(strings.ToLower(string(raw)), "<html") {
				t.Fatalf("GET %s leaked SPA index.html on 404: %s", missing, string(raw))
			}
		}
	})
}

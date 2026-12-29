package aocli

import (
	"bufio"
	"bytes"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Section 4.2.2 mandates SHA-1 for Sec-WebSocket-Accept
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestAORunPTYRoundTripAndSessionLifecycle(t *testing.T) {
	t.Parallel()

	var (
		mu             sync.Mutex
		gotCreateBody  map[string]any
		gotPTYCmd      string
		gotPTYArgs     []string
		gotPTYAuth     string
		gotPTYTenant   string
		gotStopCalled  bool
		gotStdin       string
		serverDoneChan = make(chan struct{})
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			gotCreateBody = body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session": map[string]any{
					"id":     "sess-pty-cli-1",
					"status": "running",
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-pty-cli-1/pty":
			mu.Lock()
			gotPTYCmd = r.URL.Query().Get("cmd")
			gotPTYArgs = r.URL.Query()["arg"]
			gotPTYAuth = r.Header.Get("Authorization")
			gotPTYTenant = r.Header.Get("X-Tenant-ID")
			mu.Unlock()

			secKey := r.Header.Get("Sec-WebSocket-Key")
			h := sha1.New() // #nosec G401 -- RFC 6455 test server handshake
			_, _ = io.WriteString(h, secKey+wsGUID)
			accept := base64.StdEncoding.EncodeToString(h.Sum(nil))

			rc := http.NewResponseController(w)
			conn, rw, err := rc.Hijack()
			if err != nil {
				return
			}
			defer func() {
				_ = conn.Close()
				close(serverDoneChan)
			}()
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n")
			_ = rw.Flush()

			// Read one masked binary stdin frame from the CLI.
			payload, err := readOneMaskedWSFrame(rw.Reader)
			if err == nil {
				mu.Lock()
				gotStdin = string(payload)
				mu.Unlock()
			}

			// Send binary stdout frame + exit code 3 text frame + close.
			writeUnmaskedWSFrame(conn, wsOpBinary, []byte("hello from remote sandbox PTY\n"))
			writeUnmaskedWSFrame(conn, wsOpText, []byte(`{"type":"exit","code":3}`))
			writeUnmaskedWSFrame(conn, wsOpClose, []byte{0x03, 0xE8})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-pty-cli-1/stop":
			mu.Lock()
			gotStopCalled = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"stopped": true})

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	rc := Run(t.Context(), []string{
		"--url", srv.URL,
		"--token", "tok-operator-1",
		"--tenant", "ortus-nova",
		"run", "--no-sync", "bash", "-lc", "echo hi",
	}, Options{
		Env:           func(string) string { return "" },
		Stdin:         strings.NewReader("stdin-data\n"),
		ExplicitStdin: true,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})

	<-serverDoneChan

	if rc != 3 {
		t.Fatalf("ao run exit code = %d, want 3 (stderr=%s)", rc, stderr.String())
	}
	if stdout.String() != "hello from remote sandbox PTY\n" {
		t.Fatalf("stdout = %q, want remote PTY output", stdout.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if gotCreateBody["profile"] != "standard" {
		t.Fatalf("create body = %+v", gotCreateBody)
	}
	if gotPTYCmd != "bash" || len(gotPTYArgs) != 2 || gotPTYArgs[0] != "-lc" || gotPTYArgs[1] != "echo hi" {
		t.Fatalf("PTY cmd=%q args=%v, want bash [-lc echo hi]", gotPTYCmd, gotPTYArgs)
	}
	if gotPTYAuth != "Bearer tok-operator-1" || gotPTYTenant != "ortus-nova" {
		t.Fatalf("PTY auth=%q tenant=%q", gotPTYAuth, gotPTYTenant)
	}
	if gotStdin != "stdin-data\n" {
		t.Fatalf("PTY stdin = %q, want stdin-data\\n", gotStdin)
	}
	if !gotStopCalled {
		t.Fatal("expected ao run to stop session cleanly on exit")
	}
}

func readOneMaskedWSFrame(br *bufio.Reader) ([]byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return nil, err
	}
	length := int(hdr[1] & 0x7F)
	var mask [4]byte
	if _, err := io.ReadFull(br, mask[:]); err != nil {
		return nil, err
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(br, data); err != nil {
		return nil, err
	}
	for i := range data {
		data[i] ^= mask[i&3]
	}
	return data, nil
}

func writeUnmaskedWSFrame(w io.Writer, op byte, payload []byte) {
	hdr := []byte{0x80 | op}
	if len(payload) < 126 {
		hdr = append(hdr, byte(len(payload)))
	} else {
		hdr = append(hdr, 126, 0, 0)
		binary.BigEndian.PutUint16(hdr[len(hdr)-2:], uint16(len(payload)))
	}
	_, _ = w.Write(hdr)
	if len(payload) > 0 {
		_, _ = w.Write(payload)
	}
}

func TestForgeAccessParsingAndGitHubURLDetection(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"git@github.com:ortusnova/agentic-orchestration.git", "ortusnova/agentic-orchestration"},
		{"https://github.com/ortusnova/agentic-orchestration.git", "ortusnova/agentic-orchestration"},
		{"https://ghp_secret@github.com/ortusnova/agentic-orchestration", "ortusnova/agentic-orchestration"},
		{"ssh://git@github.com/ortusnova/agentic-orchestration.git", "ortusnova/agentic-orchestration"},
		{"https://gitlab.com/ortusnova/other.git", ""},
	} {
		if got := ParseGitHubRepoURL(tc.raw); got != tc.want {
			t.Errorf("ParseGitHubRepoURL(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	if got, err := NormalizeForgeAccess(""); err != nil || got != "off" {
		t.Fatalf("NormalizeForgeAccess(\"\") = %q, %v", got, err)
	}
	if got, err := NormalizeForgeAccess("read"); err != nil || got != "read" {
		t.Fatalf("NormalizeForgeAccess(read) = %q, %v", got, err)
	}
	if got, err := NormalizeForgeAccess("rw"); err != nil || got != "write" {
		t.Fatalf("NormalizeForgeAccess(rw) = %q, %v", got, err)
	}
	if _, err := NormalizeForgeAccess("admin"); err == nil {
		t.Fatal("expected invalid forge_access to fail closed")
	}

	repos, err := ParseForgeRepoFlags([]string{"ortusnova/agentic-orchestration:write", "ortusnova/other"}, "read")
	if err != nil {
		t.Fatalf("ParseForgeRepoFlags: %v", err)
	}
	if len(repos) != 2 || repos[0].Access != "write" || repos[1].Access != "read" {
		t.Fatalf("unexpected repos: %+v", repos)
	}
	cfg := buildSanitizedGitConfig("ortusnova/agentic-orchestration", []sanitizedBranchTrack{
		{Branch: "main", MergeRef: "refs/heads/main"},
	})
	if !strings.Contains(cfg, "url = https://github.com/ortusnova/agentic-orchestration.git") {
		t.Fatalf("sanitized git config missing HTTPS origin: %q", cfg)
	}
	if !strings.Contains(cfg, "[branch \"main\"]\n\tremote = origin\n\tmerge = refs/heads/main\n") {
		t.Fatalf("sanitized git config missing branch tracking section: %q", cfg)
	}
}

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeSandboxAgentHandshakeAndPrompt(t *testing.T) {
	t.Parallel()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- serveSandboxAgent(ctx, inR, outW, "sess-sandbox-42")
		_ = outW.Close()
	}()

	br := bufio.NewReader(outR)
	send := func(msg map[string]any) {
		t.Helper()
		b, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := inW.Write(append(b, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	read := func() map[string]any {
		t.Helper()
		line, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		var out map[string]any
		if err := json.Unmarshal(line, &out); err != nil {
			t.Fatalf("decode response %q: %v", string(line), err)
		}
		return out
	}

	send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	initResp := read()
	if res, _ := initResp["result"].(map[string]any); res == nil || res["protocolVersion"] != float64(1) {
		t.Fatalf("unexpected initialize response: %+v", initResp)
	}

	send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/workspace"}})
	newResp := read()
	if res, _ := newResp["result"].(map[string]any); res == nil || res["sessionId"] != "sess-sandbox-42" {
		t.Fatalf("unexpected session/new response: %+v", newResp)
	}

	send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": "sess-sandbox-42"}})
	upd := read()
	if upd["method"] != "session/update" {
		t.Fatalf("expected session/update before prompt result, got %+v", upd)
	}
	promptResp := read()
	if res, _ := promptResp["result"].(map[string]any); res == nil || res["stopReason"] != "end_turn" {
		t.Fatalf("unexpected session/prompt response: %+v", promptResp)
	}

	_ = inW.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serveSandboxAgent: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for sandbox-agent exit on EOF")
	}
}

func TestACPBrokerHeadlessInteractiveWithSandboxAgentStaysHealthy(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping subprocess build in short mode")
	}

	bin := filepath.Join(t.TempDir(), "acp-broker")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build acp-broker: %v\n%s", err, string(out))
	}

	dir := t.TempDir()
	tokFile := filepath.Join(dir, "viewer.token")
	if err := os.WriteFile(tokFile, []byte("test-viewer-token-0123456789abcdef\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, bin,
		"-session-mode=interactive",
		"-headless",
		"-registry-dir", dir,
		"-key", "int-test",
		"-http", "127.0.0.1:0",
		"-viewer-token-file", tokFile,
		"--",
		bin, "sandbox-agent",
	)
	cmd.Env = append(os.Environ(), "AO_SESSION_ID=sess-live-healthy")
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start acp-broker: %v", err)
	}

	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	// Poll registry record to verify broker stays up and completes headless bootstrap.
	deadline := time.Now().Add(4 * time.Second)
	bootstrapped := false
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			t.Fatalf("acp-broker exited prematurely: %v; stderr=%s", err, strings.TrimSpace(stderr.String()))
		default:
		}
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".json") {
				raw, _ := os.ReadFile(filepath.Join(dir, e.Name()))
				if strings.Contains(string(raw), "sess-live-healthy") {
					bootstrapped = true
					break
				}
			}
		}
		if bootstrapped {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !bootstrapped {
		_ = cmd.Process.Kill()
		t.Fatalf("acp-broker did not register bootstrapped session; stderr=%s", strings.TrimSpace(stderr.String()))
	}

	// Send interrupt and confirm clean shutdown.
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("signal acp-broker: %v", err)
	}
	select {
	case err := <-exited:
		_ = err
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for acp-broker to stop")
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestCLIMigrateAndForbiddenProviderKey(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "ctx.sqlite")
	var out, errBuf bytes.Buffer
	code := run(context.Background(), []string{"migrate", "--sqlite-path", dbPath, "--json"}, map[string]string{}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("migrate exited %d: %s", code, errBuf.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
		t.Fatalf("decode migrate JSON: %v (%s)", err, out.String())
	}
	if payload["backend"] != "sqlite" {
		t.Fatalf("unexpected backend: %+v", payload)
	}

	// Direct upstream LLM provider key fails closed with exit 2.
	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{"serve", "--sqlite-path", dbPath, "--no-embed"}, map[string]string{"OPENAI_API_KEY": "sk-12345"}, &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "OPENAI_API_KEY") {
		t.Fatalf("expected exit 2 refusing OPENAI_API_KEY, got %d (%s)", code, errBuf.String())
	}
}

func TestCLIServeBindsHealthzImmediately(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var out, errBuf bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{
			"serve",
			"--host", "127.0.0.1",
			"--port", strconv.Itoa(port),
			"--sqlite-path", filepath.Join(t.TempDir(), "serve.sqlite"),
			"--no-embed",
			"--operator-token", "test-op-tok",
		}, map[string]string{}, &out, &errBuf)
	}()

	url := "http://127.0.0.1:" + strconv.Itoa(port) + "/healthz"
	deadline := time.Now().Add(5 * time.Second)
	var ok bool
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ok = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	code := <-done
	if !ok {
		t.Fatalf("/healthz never returned 200 (stderr=%s)", errBuf.String())
	}
	if code != 0 {
		t.Fatalf("serve exited %d on clean cancel (stderr=%s)", code, errBuf.String())
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/org-context/internal/orgctx"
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

	// Plain text migrate output.
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"--log-level=DEBUG", "migrate", "--sqlite-path", dbPath}, map[string]string{}, &out, &errBuf); code != 0 || !strings.Contains(out.String(), "org-context migrate (sqlite)") {
		t.Fatalf("plain migrate = %d out=%q err=%q", code, out.String(), errBuf.String())
	}

	// Direct upstream LLM provider key fails closed with exit 2.
	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{"serve", "--sqlite-path", dbPath, "--no-embed"}, map[string]string{"OPENAI_API_KEY": "sk-12345"}, &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "OPENAI_API_KEY") {
		t.Fatalf("expected exit 2 refusing OPENAI_API_KEY, got %d (%s)", code, errBuf.String())
	}
}

func TestCLIIndexSubcommandAndConfigValidation(t *testing.T) {
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "origin")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("# CLI Index Test\n\nIndexed via org-context index subcommand.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")

	dbPath := filepath.Join(tmp, "index.sqlite")
	workdir := filepath.Join(tmp, "workdir")

	// Missing sources exits 2.
	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"index", "--sqlite-path", dbPath, "--no-embed"}, map[string]string{}, &out, &errBuf); code != 2 {
		t.Fatalf("index without sources exited %d, want 2 (%s)", code, errBuf.String())
	}

	// Malformed --source exits 2.
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"index", "--sqlite-path", dbPath, "--no-embed", "--source", "badspec"}, map[string]string{}, &out, &errBuf); code != 2 {
		t.Fatalf("index with bad --source exited %d, want 2", code)
	}

	// Successful index with --source, --tenant-id, --json, and --no-embed.
	out.Reset()
	errBuf.Reset()
	code := run(context.Background(), []string{
		"--log-level", "WARN",
		"index",
		"--sqlite-path", dbPath,
		"--workdir", workdir,
		"--tenant-id", "acme",
		"--branch", "main",
		"--source", "demo=" + repoDir,
		"--no-embed",
		"--json",
	}, map[string]string{}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("index exited %d: %s", code, errBuf.String())
	}
	var rep struct {
		Reports []struct {
			SourceID    string `json:"source_id"`
			DocsIndexed int    `json:"docs_indexed"`
		} `json:"reports"`
	}
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil || len(rep.Reports) != 1 || rep.Reports[0].DocsIndexed != 1 {
		t.Fatalf("unexpected index JSON: %s (err=%v)", out.String(), err)
	}

	// Plain-text index with --config and mock embeddings + OTLP endpoint.
	embedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": []float64{1, 0, 0}}},
		})
	}))
	defer embedSrv.Close()
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	cfgPath := filepath.Join(tmp, "sources.json")
	cfgJSON := `[{"tenant_id":"acme","id":"demo","repo_url":"` + repoDir + `","branch":"main"}]`
	_ = os.WriteFile(cfgPath, []byte(cfgJSON), 0o600)

	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{
		"index",
		"--sqlite-path", dbPath,
		"--workdir", workdir,
		"--config", cfgPath,
		"--egress-url", embedSrv.URL,
		"--embed-model", "bge-m3",
		"--embed-dim", "3",
		"--otlp-endpoint", otlpSrv.URL,
		"--deploy-env", "test",
	}, map[string]string{}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "indexed demo:") {
		t.Fatalf("index with config+embed exited %d out=%q err=%q", code, out.String(), errBuf.String())
	}

	// Serve fails closed (exit 2) when --trust-operator-proxy is enabled without --operator-proxy-secret.
	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{
		"serve",
		"--sqlite-path", dbPath,
		"--no-embed",
		"--trust-operator-proxy",
	}, map[string]string{}, &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "operator-proxy-secret") {
		t.Fatalf("expected exit 2 refusing proxy without secret, got %d (%s)", code, errBuf.String())
	}

	// Serve fails closed (exit 2) when --operator-token is unbound (no tenant binding).
	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{
		"serve",
		"--sqlite-path", dbPath,
		"--no-embed",
		"--operator-token", "bare-unbound-token",
	}, map[string]string{}, &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "explicit tenant") {
		t.Fatalf("expected exit 2 refusing unbound operator token, got %d (%s)", code, errBuf.String())
	}

	// Serve & index fail closed (exit 2) when --otlp-endpoint embeds userinfo credentials.
	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{
		"serve",
		"--sqlite-path", dbPath,
		"--no-embed",
		"--otlp-endpoint", "https://user:secret@otlp.example:4318",
	}, map[string]string{}, &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "userinfo") {
		t.Fatalf("expected exit 2 rejecting OTLP userinfo on serve, got %d (%s)", code, errBuf.String())
	}
	out.Reset()
	errBuf.Reset()
	code = run(context.Background(), []string{
		"index",
		"--sqlite-path", dbPath,
		"--workdir", workdir,
		"--tenant-id", "acme",
		"--source", "demo=" + repoDir,
		"--no-embed",
		"--otlp-endpoint", "https://user:secret@otlp.example:4318",
	}, map[string]string{}, &out, &errBuf)
	if code != 2 || !strings.Contains(errBuf.String(), "userinfo") {
		t.Fatalf("expected exit 2 rejecting OTLP userinfo on index, got %d (%s)", code, errBuf.String())
	}

	// Version, help, and unknown subcommand.
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"version"}, map[string]string{}, &out, &errBuf); code != 0 || !strings.Contains(out.String(), "org-context") {
		t.Fatalf("version = %d out=%q", code, out.String())
	}
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"--help"}, map[string]string{}, &out, &errBuf); code != 0 {
		t.Fatalf("--help = %d", code)
	}
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"bogus"}, map[string]string{}, &out, &errBuf); code != 2 {
		t.Fatalf("unknown subcommand = %d, want 2", code)
	}
}

func TestCLIHelpers(t *testing.T) {
	if dim, err := parseEmbedDim("none"); err != nil || dim != 0 {
		t.Fatalf("parseEmbedDim(none) = %d, %v", dim, err)
	}
	if _, err := parseEmbedDim("-5"); err == nil {
		t.Fatal("expected negative embed-dim rejected")
	}
	if !parseBoolEnv("true") || !parseBoolEnv("1") || !parseBoolEnv("YES") || parseBoolEnv("false") {
		t.Fatal("parseBoolEnv mismatch")
	}
	if parseIntEnv("42", 10) != 42 || parseIntEnv("bad", 10) != 10 {
		t.Fatal("parseIntEnv mismatch")
	}
	if parseFloatEnv("2.5", 1.0) != 2.5 || parseFloatEnv("bad", 1.0) != 1.0 {
		t.Fatal("parseFloatEnv mismatch")
	}
	if got := splitCSV(" a, , b ,c "); len(got) != 3 || got[0] != "a" || got[2] != "c" {
		t.Fatalf("splitCSV = %v", got)
	}
	tokFile := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(tokFile, []byte("from-file\n"), 0o600)
	if tok, err := resolveExclusiveToken("direct", tokFile, "", ""); err != nil || tok.Expose() != "from-file" {
		t.Fatalf("resolveExclusiveToken(file priority) = %q, %v", tok, err)
	}
	if tok, err := resolveExclusiveToken("direct", "", "env", ""); err != nil || tok.Expose() != "direct" {
		t.Fatalf("resolveExclusiveToken(direct) = %q, %v", tok, err)
	}
	_ = newLogger(&bytes.Buffer{}, "ERROR")
	if m := envMap(); m == nil {
		t.Fatal("envMap returned nil")
	}
}

func TestCLIServeOneShotAndBackgroundIndex(t *testing.T) {
	tmp := t.TempDir()
	davSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "PROPFIND":
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = w.Write([]byte(`<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">
				<d:response><d:href>/dav/s1/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat></d:response>
				<d:response><d:href>/dav/s1/doc.md</d:href><d:propstat><d:prop><d:getetag>"e1"</d:getetag><d:getcontentlength>20</d:getcontentlength></d:prop></d:propstat></d:response>
			</d:multistatus>`))
		case http.MethodGet:
			_, _ = w.Write([]byte("# DAV Doc\nhello\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer davSrv.Close()

	davCfg := filepath.Join(tmp, "dav.json")
	_ = os.WriteFile(davCfg, []byte(`[{"tenant_id":"default","space_id":"s1","webdav_url":"`+davSrv.URL+`/dav/s1","owner_principal":"alice"}]`), 0o600)

	// Run index --webdav-config --watch and cancel cleanly.
	watchCtx, watchCancel := context.WithCancel(context.Background())
	var wOut, wErr bytes.Buffer
	watchDone := make(chan int, 1)
	go func() {
		watchDone <- run(watchCtx, []string{
			"index",
			"--sqlite-path", filepath.Join(tmp, "watch.sqlite"),
			"--webdav-config", davCfg,
			"--no-embed",
			"--watch",
			"--interval", "60",
		}, map[string]string{}, &wOut, &wErr)
	}()
	time.Sleep(150 * time.Millisecond)
	watchCancel()
	if code := <-watchDone; code != 0 {
		t.Fatalf("watch index exited %d: %s", code, wErr.String())
	}

	// Run serve with synchronous one-shot --webdav-config (--index-interval 0).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	srvCtx, srvCancel := context.WithCancel(context.Background())
	defer srvCancel()
	var sOut, sErr bytes.Buffer
	srvDone := make(chan int, 1)
	go func() {
		srvDone <- run(srvCtx, []string{
			"serve",
			"--host", "127.0.0.1",
			"--port", strconv.Itoa(port),
			"--sqlite-path", filepath.Join(tmp, "oneshot.sqlite"),
			"--webdav-config", davCfg,
			"--index-interval", "0",
			"--no-embed",
			"--operator-token", "tenant-a:op-tok",
		}, map[string]string{}, &sOut, &sErr)
	}()

	readyURL := "http://127.0.0.1:" + strconv.Itoa(port) + "/readyz"
	deadline := time.Now().Add(5 * time.Second)
	var ready bool
	for time.Now().Before(deadline) {
		resp, err := http.Get(readyURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	srvCancel()
	if code := <-srvDone; !ready || code != 0 {
		t.Fatalf("one-shot serve ready=%v code=%d stderr=%s", ready, code, sErr.String())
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
			"--operator-token-tenant", "tenant-a",
			"--trust-operator-proxy",
			"--operator-proxy-secret", "test-proxy-secret",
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

func TestHardenedServerTimeoutsEgressTokenRedactionAndServeErrorShutdown(t *testing.T) {
	// 1. Verify hardened JSON-RPC http.Server timeouts and header limits.
	srv := newMCPHTTPServer(http.NotFoundHandler())
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 || srv.MaxHeaderBytes <= 0 {
		t.Fatalf("newMCPHTTPServer missing hardened defaults: %+v", srv)
	}

	// 2. Verify --egress-token-file secret is registered with SecretRedactor.
	tokFile := filepath.Join(t.TempDir(), "egress.tok")
	const fileSecret = "egress-file-secret-value-999"
	if err := os.WriteFile(tokFile, []byte(fileSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	redactor := orgctx.NewSecretRedactor()
	if _, _, err := buildEmbedder(map[string]string{}, "http://127.0.0.1:7691", "embed", "3", 8, 5.0, "", tokFile, false, redactor, nil); err != nil {
		t.Fatalf("buildEmbedder: %v", err)
	}
	if scrubbed := redactor.ScrubText("error with " + fileSecret); strings.Contains(scrubbed, fileSecret) {
		t.Fatalf("file-loaded egress token was not redacted: %q", scrubbed)
	}

	// 3. Verify serveWithBackground cancels background indexer and returns promptly
	// without deadlocking when httpSrv.Serve(ln) fails with an error.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close() // Force httpSrv.Serve(ln) to fail immediately.

	done := make(chan error, 1)
	go func() {
		done <- serveWithBackground(
			context.Background(),
			ln,
			newMCPHTTPServer(http.NotFoundHandler()),
			true,
			60.0,
			func(passCtx context.Context) {
				<-passCtx.Done()
			},
			nil,
		)
	}()

	select {
	case serr := <-done:
		if serr == nil {
			t.Fatal("expected serve error from closed listener, got nil")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serveWithBackground deadlocked on httpSrv.Serve error!")
	}
}

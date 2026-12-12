package workspace

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
)

func TestParseFilesURIAndTraversalRefusal(t *testing.T) {
	valid := []struct {
		raw       string
		space     string
		subpath   string
		canonical string
	}{
		{"files://brian/ortus-nova", "brian", "ortus-nova", "files://brian/ortus-nova"},
		{"files://brian/ortus-nova/", "brian", "ortus-nova", "files://brian/ortus-nova"},
		{"files://brian/ortus-nova/docs/adr", "brian", "ortus-nova/docs/adr", "files://brian/ortus-nova/docs/adr"},
		{"files://team-eng", "team-eng", "", "files://team-eng"},
		{"files://team-eng/", "team-eng", "", "files://team-eng"},
		{"files://user_1.space/my%20notes/day1.md", "user_1.space", "my notes/day1.md", "files://user_1.space/my notes/day1.md"},
	}
	for _, tc := range valid {
		spec, err := ParseFilesURI(tc.raw)
		if err != nil {
			t.Fatalf("ParseFilesURI(%q) unexpected error: %v", tc.raw, err)
		}
		if spec.Space != tc.space || spec.Subpath != tc.subpath || spec.CanonicalURI() != tc.canonical {
			t.Fatalf("ParseFilesURI(%q) = %+v (canonical=%q), want space=%q subpath=%q canonical=%q",
				tc.raw, spec, spec.CanonicalURI(), tc.space, tc.subpath, tc.canonical)
		}
	}

	invalid := []string{
		"",
		"http://brian/ortus-nova",
		"file:///etc/passwd",
		"files://",
		"files://../alice",
		"files://./brian",
		"files://brian:443/ortus-nova",
		"files://user:secret@brian/ortus-nova",
		"files://brian/ortus-nova?token=abc",
		"files://brian/ortus-nova#frag",
		"files://brian/../alice/notes",
		"files://brian/ortus-nova/../../alice",
		"files://brian/./ortus-nova",
		"files://brian//ortus-nova",
		"files://brian/ortus-nova/%2e%2e/alice",
		"files://brian/ortus-nova/%2E%2E/alice",
		"files://brian/ortus-nova/a%2fb",
		"files://brian/ortus-nova/a%5cb",
		"files://brian/ortus-nova/a\\b",
		"files://brian/ortus-nova/a%252e%252e/b",
		"files://brian/ortus-nova/\x00evil",
	}
	for _, raw := range invalid {
		if spec, err := ParseFilesURI(raw); err == nil {
			t.Fatalf("ParseFilesURI(%q) succeeded with %+v; expected fail-closed refusal", raw, spec)
		}
	}
}

func TestScopedMaterializationZeroCredentialsInSandboxAndLogs(t *testing.T) {
	const rawToken = "webdav-short-lived-secret-token-xyz987"
	dav := newFakeWebDAVServer(rawToken)
	defer dav.Close()

	// Seed scoped subfolder AND sibling/other-user folders that MUST NOT be materialized.
	dav.SeedFile("/dav/spaces/brian/ortus-nova/notes.md", []byte("# Notes\nhello ortus-nova\n"))
	dav.SeedFile("/dav/spaces/brian/ortus-nova/docs/plan.md", []byte("plan content"))
	dav.SeedFile("/dav/spaces/brian/private-taxes/2026.txt", []byte("do not materialize"))
	dav.SeedFile("/dav/spaces/alice/personal.md", []byte("alice private"))

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	provider, err := NewWebDAVProvider(WebDAVConfig{
		BaseURL: dav.URL(),
		Logger:  logger,
		TokenSource: TokenFunc(func(_ context.Context, spec FilesSpec, mode Mode) (secret.Token, error) {
			if spec.Space != "brian" || spec.Subpath != "ortus-nova" || mode != ModeReadWrite {
				t.Errorf("unexpected token request: spec=%+v mode=%s", spec, mode)
			}
			return secret.New(rawToken), nil
		}),
	})
	if err != nil {
		t.Fatalf("NewWebDAVProvider: %v", err)
	}

	reg := NewRegistry(provider)
	targetDir := filepath.Join(t.TempDir(), "workspace")
	ws, err := reg.Materialize(context.Background(), Binding{
		URI:            "files://brian/ortus-nova",
		Mode:           ModeReadWrite,
		MaxWorkspaceMB: 16,
		SessionID:      "sess-1",
		Principal:      "user:brian",
	}, targetDir)
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	defer func() { _ = reg.Cleanup(context.Background(), ws) }()

	// Verify ONLY ortus-nova files exist locally.
	gotNotes, err := os.ReadFile(filepath.Join(ws.LocalDir, "notes.md"))
	if err != nil || string(gotNotes) != "# Notes\nhello ortus-nova\n" {
		t.Fatalf("notes.md mismatch: content=%q err=%v", string(gotNotes), err)
	}
	gotPlan, err := os.ReadFile(filepath.Join(ws.LocalDir, "docs", "plan.md"))
	if err != nil || string(gotPlan) != "plan content" {
		t.Fatalf("docs/plan.md mismatch: content=%q err=%v", string(gotPlan), err)
	}

	// Verify sibling and other-user paths were NEVER requested from WebDAV.
	for _, req := range dav.Requests() {
		if strings.Contains(req.Path, "private-taxes") || strings.Contains(req.Path, "alice") {
			t.Fatalf("out-of-scope WebDAV request issued: %+v", req)
		}
	}

	// Verify ZERO WebDAV credentials in sandbox directory, env, Binding, or logs.
	if len(ws.SandboxEnv) != 0 {
		t.Fatalf("expected empty SandboxEnv, got %v", ws.SandboxEnv)
	}
	if !ws.Binding.Token.Empty() {
		t.Fatalf("expected ws.Binding.Token to be cleared after materialize")
	}
	if strings.Contains(logBuf.String(), rawToken) {
		t.Fatalf("raw WebDAV token leaked into logs: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "[redacted]") {
		t.Fatalf("expected secret.Token redacted placeholder in logs, got: %s", logBuf.String())
	}
	walkErr := filepath.WalkDir(ws.LocalDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, rErr := os.ReadFile(p)
		if rErr != nil {
			return rErr
		}
		if strings.Contains(string(data), rawToken) || strings.Contains(string(data), dav.URL()) {
			t.Fatalf("credential or WebDAV URL leaked into sandbox file %s", p)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walk sandbox dir: %v", walkErr)
	}
}

func TestAdversarialServerTraversalHrefAndSymlinkRefusedFailClosed(t *testing.T) {
	const rawToken = "tok-traversal-test"
	dav := newFakeWebDAVServer(rawToken)
	defer dav.Close()

	dav.SeedFile("/dav/spaces/brian/ortus-nova/ok.md", []byte("ok"))
	dav.mu.Lock()
	dav.injectBadPropHref = "/dav/spaces/brian/private/secrets.txt"
	dav.mu.Unlock()

	provider, err := NewWebDAVProvider(WebDAVConfig{BaseURL: dav.URL()})
	if err != nil {
		t.Fatalf("NewWebDAVProvider: %v", err)
	}

	targetDir := filepath.Join(t.TempDir(), "ws-bad-href")
	_, err = provider.Materialize(context.Background(), Binding{
		URI:   "files://brian/ortus-nova",
		Mode:  ModeReadWrite,
		Token: secret.New(rawToken),
	}, targetDir)
	if !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal on out-of-scope PROPFIND href, got: %v", err)
	}

	// Now remove bad href, materialize cleanly, then plant a symlink inside workspace.
	dav.mu.Lock()
	dav.injectBadPropHref = ""
	dav.mu.Unlock()

	wsDir := filepath.Join(t.TempDir(), "ws-symlink")
	ws, err := provider.Materialize(context.Background(), Binding{
		URI:   "files://brian/ortus-nova",
		Mode:  ModeReadWrite,
		Token: secret.New(rawToken),
	}, wsDir)
	if err != nil {
		t.Fatalf("Materialize clean: %v", err)
	}

	outsideFile := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outsideFile, []byte("host secret"), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(ws.LocalDir, "escape.txt")); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	dav.ResetRequests()
	_, err = provider.Checkpoint(context.Background(), ws)
	if !errors.Is(err, ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused on symlink in workspace, got: %v", err)
	}
	for _, req := range dav.Requests() {
		if req.Method == "PUT" || req.Method == "DELETE" || req.Method == "MKCOL" {
			t.Fatalf("mutating WebDAV request sent despite symlink refusal: %+v", req)
		}
	}
}

func TestReadOnlyModeEnforcementRefusesWrites(t *testing.T) {
	const rawToken = "tok-ro-test"
	dav := newFakeWebDAVServer(rawToken)
	defer dav.Close()

	dav.SeedFile("/dav/spaces/brian/ortus-nova/readme.md", []byte("immutable doc"))

	provider, err := NewWebDAVProvider(WebDAVConfig{BaseURL: dav.URL()})
	if err != nil {
		t.Fatalf("NewWebDAVProvider: %v", err)
	}

	wsDir := filepath.Join(t.TempDir(), "ws-ro")
	ws, err := provider.Materialize(context.Background(), Binding{
		URI:   "files://brian/ortus-nova",
		Mode:  ModeReadOnly,
		Token: secret.New(rawToken),
	}, wsDir)
	if err != nil {
		t.Fatalf("Materialize ro: %v", err)
	}
	defer func() { _ = provider.Cleanup(context.Background(), ws) }()

	if !ws.ReadOnly {
		t.Fatalf("expected ws.ReadOnly == true")
	}
	info, err := os.Stat(filepath.Join(ws.LocalDir, "readme.md"))
	if err != nil {
		t.Fatalf("stat readme.md: %v", err)
	}
	if info.Mode().Perm()&0o222 != 0 {
		t.Fatalf("expected read-only file mode without write bits, got %o", info.Mode().Perm())
	}

	// Unmodified ro checkpoint succeeds with zero writes.
	dav.ResetRequests()
	res, err := provider.Checkpoint(context.Background(), ws)
	if err != nil {
		t.Fatalf("unmodified ro Checkpoint failed: %v", err)
	}
	if res.Unchanged != 1 || len(res.Uploaded) != 0 {
		t.Fatalf("unexpected ro Checkpoint result: %+v", res)
	}
	if len(dav.Requests()) != 0 {
		t.Fatalf("expected zero WebDAV requests on ro Checkpoint, got %+v", dav.Requests())
	}

	// Adding a new file in ro workspace fails closed and performs zero WebDAV writes.
	rogue := filepath.Join(ws.LocalDir, "tamper.md")
	if err := os.WriteFile(rogue, []byte("rogue write"), 0o600); err != nil {
		t.Fatalf("write rogue file: %v", err)
	}
	dav.ResetRequests()
	if _, err := provider.Checkpoint(context.Background(), ws); !errors.Is(err, ErrReadOnlyWorkspace) {
		t.Fatalf("expected ErrReadOnlyWorkspace on local addition in ro mode, got: %v", err)
	}
	if len(dav.Requests()) != 0 {
		t.Fatalf("expected zero WebDAV requests on ro refusal, got %+v", dav.Requests())
	}
	_ = os.Remove(rogue)

	// Force-modifying an existing file in ro workspace also fails closed.
	readmePath := filepath.Join(ws.LocalDir, "readme.md")
	_ = os.Chmod(readmePath, 0o600)
	if err := os.WriteFile(readmePath, []byte("mutated"), 0o600); err != nil {
		t.Fatalf("mutate readme: %v", err)
	}
	dav.ResetRequests()
	if _, err := provider.Checkpoint(context.Background(), ws); !errors.Is(err, ErrReadOnlyWorkspace) {
		t.Fatalf("expected ErrReadOnlyWorkspace on local edit in ro mode, got: %v", err)
	}
	if len(dav.Requests()) != 0 {
		t.Fatalf("expected zero WebDAV requests on ro edit refusal, got %+v", dav.Requests())
	}
}

func TestScenarioConcurrentOfflineEditPreserves412ConflictCopyAndSyncsCleanEdits(t *testing.T) {
	const rawToken = "tok-sync-412"
	dav := newFakeWebDAVServer(rawToken)
	defer dav.Close()

	baseNotesETag := dav.SeedFile("/dav/spaces/brian/ortus-nova/notes.md", []byte("v1 original notes\n"))
	baseCleanETag := dav.SeedFile("/dav/spaces/brian/ortus-nova/clean.md", []byte("v1 clean file\n"))
	dav.SeedFile("/dav/spaces/brian/ortus-nova/delete-me.md", []byte("to be deleted\n"))
	dav.SeedFile("/dav/spaces/brian/ortus-nova/delete-conflict.md", []byte("v1 before air edit\n"))

	fixedNow := time.Date(2026, 12, 12, 21, 45, 0, 0, time.UTC)
	var surfaced []ConflictNotice

	provider, err := NewWebDAVProvider(WebDAVConfig{
		BaseURL: dav.URL(),
		Clock:   func() time.Time { return fixedNow },
		OnConflict: func(_ context.Context, notice ConflictNotice) {
			surfaced = append(surfaced, notice)
		},
	})
	if err != nil {
		t.Fatalf("NewWebDAVProvider: %v", err)
	}

	wsDir := filepath.Join(t.TempDir(), "ws-rw")
	ws, err := provider.Materialize(context.Background(), Binding{
		URI:       "files://brian/ortus-nova",
		Mode:      ModeReadWrite,
		Token:     secret.New(rawToken),
		SessionID: "sess-42",
		Principal: "user:brian",
	}, wsDir)
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	defer func() { _ = provider.Cleanup(context.Background(), ws) }()

	// Simulate "air" concurrently editing notes.md and delete-conflict.md offline.
	airNotesETag := dav.SeedFile("/dav/spaces/brian/ortus-nova/notes.md", []byte("v2 edited concurrently by air\n"))
	dav.SeedFile("/dav/spaces/brian/ortus-nova/delete-conflict.md", []byte("v2 edited concurrently by air\n"))

	// Meanwhile, the interactive sandbox modifies clean.md & notes.md, creates new/report.md,
	// and deletes delete-me.md & delete-conflict.md.
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "clean.md"), []byte("v2 edited by sandbox\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "notes.md"), []byte("v2 edited by sandbox (conflicting)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ws.LocalDir, "new"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "new", "report.md"), []byte("# New Report\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(ws.LocalDir, "delete-me.md")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(ws.LocalDir, "delete-conflict.md")); err != nil {
		t.Fatal(err)
	}

	dav.ResetRequests()
	syncRes, err := provider.Checkpoint(context.Background(), ws)
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// 1. Verify unmodified-upstream edits synced cleanly via If-Match.
	gotClean, _, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/clean.md")
	if !ok || string(gotClean) != "v2 edited by sandbox\n" {
		t.Fatalf("clean.md not synced: ok=%v data=%q", ok, string(gotClean))
	}
	var sawCleanIfMatch, sawNotesIfMatch, sawNewIfNoneMatch bool
	for _, req := range dav.Requests() {
		if req.Method == "PUT" && req.Path == "/dav/spaces/brian/ortus-nova/clean.md" && req.IfMatch == baseCleanETag {
			sawCleanIfMatch = true
		}
		if req.Method == "PUT" && req.Path == "/dav/spaces/brian/ortus-nova/notes.md" && req.IfMatch == baseNotesETag {
			sawNotesIfMatch = true
		}
		if req.Method == "PUT" && req.Path == "/dav/spaces/brian/ortus-nova/new/report.md" && req.IfNoneMatch == "*" {
			sawNewIfNoneMatch = true
		}
	}
	if !sawCleanIfMatch || !sawNotesIfMatch || !sawNewIfNoneMatch {
		t.Fatalf("missing expected conditional headers: clean=%v notes=%v new=%v reqs=%+v",
			sawCleanIfMatch, sawNotesIfMatch, sawNewIfNoneMatch, dav.Requests())
	}

	// 2. Verify new file uploaded and clean deletion succeeded.
	gotReport, _, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/new/report.md")
	if !ok || string(gotReport) != "# New Report\n" {
		t.Fatalf("new/report.md missing on server: ok=%v data=%q", ok, string(gotReport))
	}
	if _, _, exists := dav.GetFile("/dav/spaces/brian/ortus-nova/delete-me.md"); exists {
		t.Fatalf("delete-me.md should have been deleted on server")
	}

	// 3. Verify 412 collision on notes.md did NOT clobber air's revision and created conflict copy.
	gotUpstreamNotes, gotUpstreamETag, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/notes.md")
	if !ok || string(gotUpstreamNotes) != "v2 edited concurrently by air\n" || gotUpstreamETag != airNotesETag {
		t.Fatalf("upstream notes.md was clobbered! got=%q etag=%q", string(gotUpstreamNotes), gotUpstreamETag)
	}
	expectedCopy := "notes.conflict-sess-42-20261212T214500Z.md"
	gotCopy, _, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/" + expectedCopy)
	if !ok || string(gotCopy) != "v2 edited by sandbox (conflicting)\n" {
		t.Fatalf("conflict copy %q missing or wrong content on server: ok=%v data=%q", expectedCopy, ok, string(gotCopy))
	}
	localCopy, err := os.ReadFile(filepath.Join(ws.LocalDir, expectedCopy))
	if err != nil || string(localCopy) != "v2 edited by sandbox (conflicting)\n" {
		t.Fatalf("local conflict copy %q mismatch: err=%v data=%q", expectedCopy, err, string(localCopy))
	}

	// 4. Verify delete-conflict.md was NOT deleted on server because air modified it concurrently.
	gotDelConflict, _, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/delete-conflict.md")
	if !ok || string(gotDelConflict) != "v2 edited concurrently by air\n" {
		t.Fatalf("delete-conflict.md upstream revision was lost: ok=%v data=%q", ok, string(gotDelConflict))
	}

	// 5. Verify conflict notices surfaced to the session both in SyncResult and OnConflict callback.
	if !syncRes.HasConflicts() || len(syncRes.Conflicts) != 2 || len(surfaced) != 2 {
		t.Fatalf("expected 2 conflict notices, got syncRes=%+v surfaced=%+v", syncRes.Conflicts, surfaced)
	}
	if syncRes.Conflicts[0].Path != "notes.md" || syncRes.Conflicts[0].ConflictCopyPath != expectedCopy {
		t.Fatalf("unexpected primary conflict notice: %+v", syncRes.Conflicts[0])
	}
	if syncRes.Conflicts[0].BaseETag != baseNotesETag || syncRes.Conflicts[0].ServerETag != airNotesETag {
		t.Fatalf("conflict notice missing ETags: %+v", syncRes.Conflicts[0])
	}
	if len(syncRes.Notices) != 2 {
		t.Fatalf("expected 2 human-readable Notices, got %+v", syncRes.Notices)
	}
}

func TestMaxWorkspaceMBFailClosedGuards(t *testing.T) {
	const rawToken = "tok-size-limit"
	dav := newFakeWebDAVServer(rawToken)
	defer dav.Close()

	provider, err := NewWebDAVProvider(WebDAVConfig{
		BaseURL:               dav.URL(),
		DefaultMaxWorkspaceMB: 1,
		HardMaxWorkspaceMB:    4,
	})
	if err != nil {
		t.Fatalf("NewWebDAVProvider: %v", err)
	}

	// Validate rejects negative or above-hard-cap limits fail-closed.
	if err := provider.Validate(Binding{URI: "files://brian/s", Mode: ModeReadOnly, MaxWorkspaceMB: -1, Token: secret.New(rawToken)}); !errors.Is(err, ErrWorkspaceSizeLimitExceeded) {
		t.Fatalf("expected ErrWorkspaceSizeLimitExceeded for negative limit, got %v", err)
	}
	if err := provider.Validate(Binding{URI: "files://brian/s", Mode: ModeReadOnly, MaxWorkspaceMB: 5, Token: secret.New(rawToken)}); !errors.Is(err, ErrWorkspaceSizeLimitExceeded) {
		t.Fatalf("expected ErrWorkspaceSizeLimitExceeded above hard cap, got %v", err)
	}

	// 1) Declared Content-Length exceeds 1 MiB -> rejected fail-closed before writing.
	oversized := bytes.Repeat([]byte("A"), bytesPerMiB+64)
	dav.SeedFile("/dav/spaces/brian/big/huge.bin", oversized)

	dir1 := filepath.Join(t.TempDir(), "ws-big-declared")
	_, err = provider.Materialize(context.Background(), Binding{
		URI:            "files://brian/big",
		Mode:           ModeReadWrite,
		MaxWorkspaceMB: 1,
		Token:          secret.New(rawToken),
	}, dir1)
	if !errors.Is(err, ErrWorkspaceSizeLimitExceeded) {
		t.Fatalf("expected ErrWorkspaceSizeLimitExceeded on declared size, got %v", err)
	}

	// 2) Server omits Content-Length and streams > 1 MiB -> rejected mid-stream fail-closed.
	dav.mu.Lock()
	dav.omitContentLengths = true
	dav.mu.Unlock()
	dir2 := filepath.Join(t.TempDir(), "ws-big-stream")
	_, err = provider.Materialize(context.Background(), Binding{
		URI:            "files://brian/big",
		Mode:           ModeReadWrite,
		MaxWorkspaceMB: 1,
		Token:          secret.New(rawToken),
	}, dir2)
	if !errors.Is(err, ErrWorkspaceSizeLimitExceeded) {
		t.Fatalf("expected ErrWorkspaceSizeLimitExceeded on chunked stream, got %v", err)
	}

	// 3) Checkpoint refuses uploading when sandbox writes exceed max_workspace_mb.
	dav.mu.Lock()
	dav.omitContentLengths = false
	dav.mu.Unlock()
	dav.SeedFile("/dav/spaces/brian/small/ok.txt", []byte("small"))

	dir3 := filepath.Join(t.TempDir(), "ws-small")
	ws, err := provider.Materialize(context.Background(), Binding{
		URI:            "files://brian/small",
		Mode:           ModeReadWrite,
		MaxWorkspaceMB: 1,
		Token:          secret.New(rawToken),
	}, dir3)
	if err != nil {
		t.Fatalf("Materialize small: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "bloat.bin"), oversized, 0o600); err != nil {
		t.Fatal(err)
	}
	dav.ResetRequests()
	if _, err := provider.Checkpoint(context.Background(), ws); !errors.Is(err, ErrWorkspaceSizeLimitExceeded) {
		t.Fatalf("expected ErrWorkspaceSizeLimitExceeded on Checkpoint bloat, got %v", err)
	}
	if len(dav.Requests()) != 0 {
		t.Fatalf("expected zero PUTs when Checkpoint rejects oversized workspace, got %+v", dav.Requests())
	}
}

func TestConcurrentNewFile412AndRegistryValidation(t *testing.T) {
	const rawToken = "tok-new-412"
	dav := newFakeWebDAVServer(rawToken)
	defer dav.Close()

	dav.SeedFile("/dav/spaces/brian/ortus-nova/base.md", []byte("base"))

	fixedNow := time.Date(2026, 12, 12, 22, 0, 0, 0, time.UTC)
	provider, err := NewWebDAVProvider(WebDAVConfig{
		BaseURL: dav.URL(),
		Clock:   func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewWebDAVProvider: %v", err)
	}

	reg := NewRegistry(provider)
	if _, err := reg.Resolve("s3://bucket/path"); !errors.Is(err, ErrUnknownScheme) {
		t.Fatalf("expected ErrUnknownScheme for s3://, got %v", err)
	}
	if err := reg.Validate(Binding{URI: "files://brian/ortus-nova", Mode: "admin", Token: secret.New(rawToken)}); !errors.Is(err, ErrInvalidMode) {
		t.Fatalf("expected ErrInvalidMode for mode=admin, got %v", err)
	}
	if err := reg.Validate(Binding{URI: "files://brian/ortus-nova", Mode: ModeReadOnly}); !errors.Is(err, ErrMissingCredentials) {
		t.Fatalf("expected ErrMissingCredentials without token, got %v", err)
	}

	wsDir := filepath.Join(t.TempDir(), "ws-new-412")
	ws, err := reg.Materialize(context.Background(), Binding{
		URI:       "files://brian/ortus-nova",
		Mode:      ModeReadWrite,
		Token:     secret.New(rawToken),
		SessionID: "sess-99",
	}, wsDir)
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	defer func() { _ = reg.Cleanup(context.Background(), ws) }()

	// Concurrent offline creation of the exact same new filename by air.
	dav.SeedFile("/dav/spaces/brian/ortus-nova/draft.md", []byte("created by air"))
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "draft.md"), []byte("created by sandbox"), 0o600); err != nil {
		t.Fatal(err)
	}

	res, err := reg.Checkpoint(context.Background(), ws)
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if !res.HasConflicts() || len(res.Conflicts) != 1 {
		t.Fatalf("expected 1 conflict for concurrent new-file creation, got %+v", res)
	}
	// Air's draft.md remains untouched, sandbox's draft.md preserved in conflict copy.
	orig, _, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/draft.md")
	if !ok || string(orig) != "created by air" {
		t.Fatalf("upstream draft.md clobbered: ok=%v data=%q", ok, string(orig))
	}
	copyData, _, ok := dav.GetFile("/dav/spaces/brian/ortus-nova/" + res.Conflicts[0].ConflictCopyPath)
	if !ok || string(copyData) != "created by sandbox" {
		t.Fatalf("conflict copy missing or wrong: ok=%v data=%q", ok, string(copyData))
	}
}

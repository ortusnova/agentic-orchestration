package engineering

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// fakeHost is the commands a worker host runs for a gate: gh for checks and
// the pull request, git notes for the reviewers' verdicts.
func fakeHost(t *testing.T, head string) func(context.Context, ...string) (string, error) {
	t.Helper()
	return func(_ context.Context, argv ...string) (string, error) {
		switch {
		case len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "checks":
			if slices.Contains(argv, "--head") {
				return "", errors.New("gh pr checks does not accept --head")
			}
			return "pass build success\npass lint success\n", nil
		case len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "view":
			return `{"number":7,"url":"https://github.com/o/r/pull/7","headRefOid":"` + head + `"}`, nil
		case len(argv) >= 5 && argv[0] == "git" && argv[1] == "notes":
			return ReviewNote(strings.TrimPrefix(argv[4], "sortie-"), "passed", head[:7]), nil
		}
		return "", errors.New("no " + strings.Join(argv, " "))
	}
}

// TestCIGateReadsChecksAndReviewNotes drives the gate over the commands a
// worker host runs.
func TestCIGateReadsChecksAndReviewNotes(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"
	gate := &CIGate{Run: fakeHost(t, head)}
	ev, err := gate.Evaluate(context.Background(), deliverable.WorkstreamContext{WorkstreamID: "ws"}, StorySpec{
		StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", ReviewMode: "ui", RequireCI: true,
	}, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "passed" || !ev.CriteriaPassed || ev.ClickProofsHead != head || ev.PullRequestNumber != 7 {
		t.Fatalf("unexpected evidence: %+v", ev)
	}
	// A failed check fails the gate, and a stale click-proof does not pass
	// it.
	gate.Run = func(_ context.Context, argv ...string) (string, error) {
		if len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "checks" {
			return "fail test failure\n", nil
		}
		return "", errors.New("none")
	}
	ev, err = gate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{StoryID: "ONS-1"}, head)
	if err != nil || ev.CIStatus != "failed" || ev.ClickProofsHead != "" {
		t.Fatalf("a failed check is a failure: %+v %v", ev, err)
	}
	// A gate that cannot read CI fails when it must require it.
	gate.RequireCI = true
	gate.Run = func(_ context.Context, argv ...string) (string, error) {
		return "", errors.New("gh: not authenticated")
	}
	if _, err := gate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{StoryID: "ONS-1"}, head); !errors.Is(err, ErrEvidenceUnavailable) {
		t.Fatalf("an unread CI status fails a required gate, got %v", err)
	}
}

func TestCIGateHardeningEmptyChecksStrictNotesAndRealExec(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"

	// checkStatus never panics on blank/empty output and stays pending unless
	// at least one check actually passed and none are pending/skipping/failed.
	for _, empty := range []string{"", "   ", "\n\n"} {
		if got := checkStatus(empty); got != "pending" {
			t.Fatalf("checkStatus(%q) = %q, want pending", empty, got)
		}
	}
	if got := checkStatus("pass build success\n\nskipping e2e skipped\n"); got != "pending" {
		t.Fatalf("checkStatus with skipping = %q, want pending", got)
	}
	if got := checkStatus("pass build success\n\nfail lint failure\n"); got != "failed" {
		t.Fatalf("checkStatus with blank line + fail = %q, want failed", got)
	}

	// parseReviewVerdict rejects negated phrasing, missing SHA, empty headSHA,
	// or short non-commit SHAs.
	for _, bad := range []string{
		"sortie:criteria not passed " + head[:7],
		"sortie:criteria failed (previously passed) " + head[:7],
		"sortie:criteria passed",
		"sortie:click-proofs passed " + head[:7],
		"sortie:criteria passed abc",
	} {
		if parseReviewVerdict("criteria", bad, head) {
			t.Fatalf("parseReviewVerdict unexpectedly accepted %q", bad)
		}
	}
	if parseReviewVerdict("criteria", "sortie:criteria passed", "") {
		t.Fatal("parseReviewVerdict must reject empty headSHA")
	}
	if !parseReviewVerdict("criteria", ReviewNote("criteria", "passed", head[:7]), head) {
		t.Fatal("parseReviewVerdict must accept matching ReviewNote")
	}

	// Stale PR headRefOid must keep CIStatus from passing against a different SHA.
	staleGate := &CIGate{Run: func(_ context.Context, argv ...string) (string, error) {
		switch {
		case len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "checks":
			return "pass build success\n", nil
		case len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "view":
			return `{"number":7,"url":"https://github.com/o/r/pull/7","headRefOid":"ffffffffffffffffffffffffffffffffffffffff"}`, nil
		case len(argv) >= 2 && argv[0] == "git":
			return ReviewNote("criteria", "passed", head[:7]), nil
		}
		return "", nil
	}}
	ev, err := staleGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x"}, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" {
		t.Fatalf("CIStatus on stale PR head = %q, want pending", ev.CIStatus)
	}

	// CIGate with Run == nil works directly via PATH commands (handling gh exit code 8
	// as pending checks and using RepoDir for git notes).
	binDir := t.TempDir()
	ghScript := filepath.Join(binDir, "gh")
	writeFile(t, ghScript, "#!/bin/sh\nif [ \"$2\" = \"checks\" ]; then\n  printf 'pending build queued\\n'\n  exit 8\nfi\nif [ \"$2\" = \"view\" ]; then\n  printf '{\"number\":9,\"url\":\"https://github.com/o/r/pull/9\",\"headRefOid\":\"%s\"}\\n'\n  exit 0\nfi\nexit 1\n")
	if err := os.Chmod(ghScript, 0o700); err != nil { // #nosec G302 -- test script
		t.Fatal(err)
	}
	repoDir := t.TempDir()
	git(t, repoDir, "init", "--quiet", "-b", "main")
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	realGate := &CIGate{RepoDir: repoDir, RequireCI: true}
	ev, err = realGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x"}, head)
	if err != nil {
		t.Fatalf("CIGate with Run == nil failed on pending exit 8: %v", err)
	}
	if ev.CIStatus != "pending" {
		t.Fatalf("expected pending CI status on exit 8, got %q", ev.CIStatus)
	}

	// Reject repository/branch traversal or flag injection.
	for _, bad := range []StorySpec{
		{StoryID: "ONS-1", Repository: "o/..", Branch: "feat/x"},
		{StoryID: "ONS-1", Repository: "--upload-pack=x/repo", Branch: "feat/x"},
		{StoryID: "ONS-1", Repository: "o/r", Branch: "--exec=bad"},
	} {
		if _, err := (&CIGate{Run: fakeHost(t, head)}).Evaluate(context.Background(), deliverable.WorkstreamContext{}, bad, head); err == nil {
			t.Fatalf("expected CIGate to reject %+v", bad)
		}
	}
}

// TestGitHubSCMPushesOpensAndMerges exercises the GitHub REST client: it
// opens a pull request when none heads the branch and merges it.
func TestGitHubSCMPushesOpensAndMerges(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	head := "0123456789abcdef0123456789abcdef01234567"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer host-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == "GET" && r.URL.Path == "/repos/o/r/pulls":
			_, _ = w.Write([]byte("[]"))
		case r.Method == "POST" && r.URL.Path == "/repos/o/r/pulls":
			var body map[string]any
			_ = decodeJSON(r, &body)
			if body["head"] != "feat/x" || body["base"] != "main" {
				http.Error(w, "bad pull request", http.StatusUnprocessableEntity)
				return
			}
			_, _ = w.Write([]byte(`{"number":7,"html_url":"https://github.com/o/r/pull/7","head":{"sha":"` + head + `"}}`))
		case r.Method == "PUT" && r.URL.Path == "/repos/o/r/pulls/7/merge":
			var body map[string]any
			_ = decodeJSON(r, &body)
			if body["merge_method"] != "squash" || body["sha"] != head {
				http.Error(w, "bad merge", http.StatusUnprocessableEntity)
				return
			}
			_, _ = w.Write([]byte(`{"sha":"merge-api-sha","merged":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "token")
	writeFile(t, token, "host-token\n")
	scm := NewGitHubSCM(token, srv.Client())
	scm.API = srv.URL
	spec := StorySpec{StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", BaseBranch: "main", Title: "t"}
	pr, err := scm.EnsurePullRequest(context.Background(), spec, head, "summary")
	if err != nil {
		t.Fatal(err)
	}
	if pr.Number != 7 || pr.URL == "" {
		t.Fatalf("the pull request opened: %+v", pr)
	}
	sha, err := scm.MergePullRequest(context.Background(), spec, pr, "squash")
	if err != nil || sha != "merge-api-sha" {
		t.Fatalf("the pull request merged: %q %v", sha, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("calls: %v", calls)
	}
	// A missing token is a delivery failure, never an anonymous call.
	if _, err := NewGitHubSCM(filepath.Join(t.TempDir(), "absent"), srv.Client()).EnsurePullRequest(context.Background(), spec, head, ""); err == nil {
		t.Fatal("delivery without a token must fail")
	}
	// Path traversal in repository or RemoteDir escaping WorkspaceRoot fails.
	scm.WorkspaceRoot = t.TempDir()
	outside := t.TempDir()
	if _, err := scm.EnsurePullRequest(context.Background(), StorySpec{StoryID: "ONS-1", Repository: "o/..", Branch: "feat/x"}, head, ""); err == nil {
		t.Fatal("repository traversal must fail")
	}
	if _, err := scm.EnsurePullRequest(context.Background(), StorySpec{StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", RemoteDir: outside}, head, ""); err == nil {
		t.Fatal("remote_dir outside workspace_root must fail")
	}
}

func TestGitHubSCMPushUsesGitExtraHeaderAndRedactsSecrets(t *testing.T) {
	wsRoot := t.TempDir()
	repoDir := filepath.Join(wsRoot, "ONS-1")
	git(t, wsRoot, "init", "--quiet", "-b", "feat/x", repoDir)
	writeFile(t, filepath.Join(repoDir, "a.txt"), "hi\n")
	git(t, repoDir, "add", "-A")
	git(t, repoDir, "commit", "--quiet", "-m", "work")

	var gotAuth string
	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		http.Error(w, "denied for token ghp_SecretLeak12345", http.StatusForbidden)
	}))
	defer remoteSrv.Close()

	tokFile := filepath.Join(t.TempDir(), "gh-token")
	writeFile(t, tokFile, "ghp_SecretLeak12345\n")
	scm := NewGitHubSCM(tokFile, nil)
	scm.WorkspaceRoot = wsRoot
	scm.Remote = func(repo string) string { return remoteSrv.URL + "/" + repo + ".git" }
	_, err := scm.EnsurePullRequest(context.Background(), StorySpec{
		StoryID:    "ONS-1",
		Repository: "o/r",
		Branch:     "feat/x",
		RemoteDir:  repoDir,
	}, "head", "summary")
	if err == nil {
		t.Fatal("expected push error on HTTP 403")
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:ghp_SecretLeak12345"))
	if gotAuth != wantAuth {
		t.Fatalf("git push Authorization header = %q, want %q", gotAuth, wantAuth)
	}
	if strings.Contains(err.Error(), "ghp_SecretLeak12345") || strings.Contains(err.Error(), base64.StdEncoding.EncodeToString([]byte("x-access-token:ghp_SecretLeak12345"))) {
		t.Fatalf("push error leaked credential: %v", err)
	}
}

// TestSandboxExecutorLeavesNoCredentialInTheWorkspace checks that the
// executor commits the agent's work and reads its status without writing a
// token into the workspace.
func TestSandboxExecutorLeavesNoCredentialInTheWorkspace(t *testing.T) {
	root := seededWorkspace(t, "done")
	out, err := (&SandboxExecutor{}).RunSession(context.Background(), deliverableWorkstream{WorkstreamID: "ws"}, StorySpec{StoryID: "ONS-1", Branch: "sortie/ONS-1"}, workspaceAt(root))
	if err != nil || out.HeadSHA == "" {
		t.Fatalf("the session ends on the agent's head: %+v %v", out, err)
	}
	err = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		b, _ := os.ReadFile(path) // #nosec G304 -- a test's own workspace
		if bytes.Contains(b, []byte("hatchet-prod-token")) || bytes.Contains(b, []byte("Bearer ")) {
			return errors.New("the workspace holds a credential: " + path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func decodeJSON(r *http.Request, v any) error {
	defer func() { _ = r.Body.Close() }()
	return jsonNewDecoder(r.Body).Decode(v)
}

func TestCIGateRequiredChecksAndWarmVMProof(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"
	spec := StorySpec{StoryID: "ONS-9", Repository: "o/r", Branch: "feat/vm-gate", RequireCI: true}

	makeRun := func(checksOut, prHead string) func(context.Context, ...string) (string, error) {
		return func(_ context.Context, argv ...string) (string, error) {
			switch {
			case len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "checks":
				return checksOut, nil
			case len(argv) >= 3 && argv[0] == "gh" && argv[1] == "pr" && argv[2] == "view":
				return `{"number":42,"url":"https://github.com/o/r/pull/42","headRefOid":"` + prHead + `"}`, nil
			case len(argv) >= 5 && argv[0] == "git" && argv[1] == "notes":
				return ReviewNote(strings.TrimPrefix(argv[4], "sortie-"), "passed", head[:7]), nil
			}
			return "", errors.New("unexpected command")
		}
	}

	// 1. Missing required warm-vm check holds CIStatus at pending and leaves LiveProofPassed false.
	missingGate := &CIGate{
		Run:            makeRun("pass CI/Workbench success\npass CI/Go (worker-daemon) success\n", head),
		RequiredChecks: []string{"warm-vm"},
	}
	ev, err := missingGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" || ev.LiveProofPassed {
		t.Fatalf("missing required warm-vm check must stay pending with LiveProofPassed=false, got %+v", ev)
	}
	if checkPassed(ev, "warm-vm") || devVMProofPassed(ev) {
		t.Fatalf("missing warm-vm must not pass checkPassed/devVMProofPassed: %+v", ev)
	}

	// 2. Skipped/pending warm-vm check does not satisfy RequiredChecks or LiveProofPassed.
	skippedGate := &CIGate{
		Run:            makeRun("pass CI/Workbench success\nskipping CI/warm-vm skipped\n", head),
		RequiredChecks: []string{"warm-vm"},
	}
	ev, err = skippedGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") {
		t.Fatalf("skipped warm-vm must stay pending: %+v", ev)
	}

	// 3. Failed warm-vm check fails the gate fail-closed even if another warm-vm entry passed.
	failedGate := &CIGate{
		Run:            makeRun("pass CI/Workbench success\npass warm-vm success\nfail CI/warm-vm failure\n", head),
		RequiredChecks: []string{"warm-vm"},
	}
	ev, err = failedGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "failed" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") {
		t.Fatalf("failed warm-vm must fail closed: %+v", ev)
	}

	// 4. Stale PR headRefOid downgrades checks and never marks LiveProofPassed.
	staleGate := &CIGate{
		Run:            makeRun("pass CI/Workbench success\npass CI / warm-vm success\n", "ffffffffffffffffffffffffffffffffffffffff"),
		RequiredChecks: []string{"warm-vm"},
	}
	ev, err = staleGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") {
		t.Fatalf("stale PR head must not satisfy warm-vm proof: %+v", ev)
	}

	// 5. Passing workflow-prefixed warm-vm check on exact headSHA passes both RequiredChecks and LiveProofPassed.
	passingGate := &CIGate{
		Run:            makeRun("pass CI/Workbench success\npass CI / warm-vm success\n", head),
		RequiredChecks: []string{"warm-vm"},
	}
	ev, err = passingGate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "passed" || !ev.LiveProofPassed || !checkPassed(ev, "warm-vm") || !devVMProofPassed(ev) {
		t.Fatalf("passing warm-vm on matching head must satisfy gate and devVMProofPassed: %+v", ev)
	}
}

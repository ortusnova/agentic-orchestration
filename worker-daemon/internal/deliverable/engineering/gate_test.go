package engineering

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
		case argv[0] == "pr" && argv[1] == "checks":
			return "pass build success\npass lint success\n", nil
		case argv[0] == "pr" && argv[1] == "view":
			return `{"number":7,"url":"https://github.com/o/r/pull/7","headRefOid":"` + head + `"}`, nil
		case argv[0] == "git" && argv[1] == "notes":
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
		if argv[0] == "pr" && argv[1] == "checks" {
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

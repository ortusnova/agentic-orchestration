package engineering

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

type fakeGitHubGateServer struct {
	*httptest.Server
	mu          sync.Mutex
	prHead      string
	prNumber    int
	checkRuns   []CheckRun
	statuses    []CommitStatus
	failChecks  bool
	authHeaders []string
}

func newFakeGitHubGateServer(t *testing.T, prHead string) *fakeGitHubGateServer {
	t.Helper()
	f := &fakeGitHubGateServer{
		prHead:   prHead,
		prNumber: 7,
	}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.authHeaders = append(f.authHeaders, r.Header.Get("Authorization"))
		prHead := f.prHead
		prNumber := f.prNumber
		runs := append([]CheckRun(nil), f.checkRuns...)
		statuses := append([]CommitStatus(nil), f.statuses...)
		failChecks := f.failChecks
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pulls"):
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":   prNumber,
					"html_url": "https://github.com/o/r/pull/7",
					"head":     map[string]any{"sha": prHead},
				},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/check-runs"):
			if failChecks {
				http.Error(w, "api error", http.StatusBadGateway)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": len(runs),
				"check_runs":  runs,
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/status"):
			if failChecks {
				http.Error(w, "api error", http.StatusBadGateway)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    "success",
				"statuses": statuses,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

// TestCIGateEvaluatesGitHubRESTChecksAndNeutralVerdicts verifies that CIGate
// reads GitHub Check Runs and Commit Statuses via egress-routed REST API
// (zero gh CLI shelling, zero host github-token, zero retired-orchestrator git notes).
func TestCIGateEvaluatesGitHubRESTChecksAndNeutralVerdicts(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"
	gh := newFakeGitHubGateServer(t, head)
	gh.checkRuns = []CheckRun{
		{Name: "build", Status: "completed", Conclusion: "success"},
		{Name: "lint", Status: "completed", Conclusion: "success"},
		{Name: "ao/criteria", Status: "completed", Conclusion: "success"},
		{Name: "ao/click-proofs", Status: "completed", Conclusion: "success"},
	}

	scm, err := NewEgressGitHubSCM(EgressGitHubConfig{
		API:  gh.URL,
		HTTP: gh.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	gate := &CIGate{SCM: scm, RequireCI: true}
	ev, err := gate.Evaluate(context.Background(), deliverable.WorkstreamContext{WorkstreamID: "ws"}, StorySpec{
		StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", ReviewMode: "ui", RequireCI: true,
	}, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "passed" || !ev.CriteriaPassed || ev.ClickProofsHead != head || ev.PullRequestNumber != 7 {
		t.Fatalf("unexpected evidence: %+v", ev)
	}
	// Egress-routed SCM must NOT send a host-local Authorization header directly.
	for _, auth := range gh.authHeaders {
		if auth != "" {
			t.Fatalf("egress-routed SCM unexpectedly sent host Authorization header %q", auth)
		}
	}

	// Failed check run fails the gate and blocks click-proofs when missing.
	gh.mu.Lock()
	gh.checkRuns = []CheckRun{{Name: "test", Status: "completed", Conclusion: "failure"}}
	gh.mu.Unlock()
	ev, err = gate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{
		StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", ReviewMode: "ui",
	}, head)
	if err != nil || ev.CIStatus != "failed" || ev.ClickProofsHead != "" || ev.CriteriaPassed {
		t.Fatalf("failed check must fail gate: %+v %v", ev, err)
	}

	// Unreadable checks fail closed with ErrEvidenceUnavailable when RequireCI is true.
	gh.mu.Lock()
	gh.failChecks = true
	gh.mu.Unlock()
	if _, err := gate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{
		StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", RequireCI: true,
	}, head); !errors.Is(err, ErrEvidenceUnavailable) {
		t.Fatalf("unread CI status want ErrEvidenceUnavailable, got %v", err)
	}
}

func TestCIGateNeutralGitNotesAndHardening(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"

	// Neutral review verdicts accept ao:<kind> passed <sha> and reject retired prefixes and malformed lines.
	retiredPrefix := "sor" + "tie"
	for _, bad := range []string{
		retiredPrefix + ":criteria passed " + head[:7],
		"ao:criteria not passed " + head[:7],
		"ao:criteria failed (previously passed) " + head[:7],
		"ao:criteria passed",
		"ao:click-proofs passed " + head[:7],
		"ao:criteria passed abc",
	} {
		if parseReviewVerdict("criteria", bad, head) {
			t.Fatalf("parseReviewVerdict unexpectedly accepted %q", bad)
		}
	}
	if parseReviewVerdict("criteria", "ao:criteria passed", "") {
		t.Fatal("parseReviewVerdict must reject empty headSHA")
	}
	if !parseReviewVerdict("criteria", ReviewNote("criteria", "passed", head[:7]), head) {
		t.Fatal("parseReviewVerdict must accept matching neutral ReviewNote")
	}
	if strings.Contains(ReviewNote("criteria", "passed", head[:7]), retiredPrefix) {
		t.Fatalf("ReviewNote must be neutral (no retired prefix), got %q", ReviewNote("criteria", "passed", head[:7]))
	}

	// Neutral ao-criteria git note inside RepoDir works when no criteria check run exists.
	repoDir := t.TempDir()
	git(t, repoDir, "init", "--quiet", "-b", "main")
	writeFile(t, filepath.Join(repoDir, "README.md"), "hi\n")
	git(t, repoDir, "add", "-A")
	git(t, repoDir, "commit", "--quiet", "-m", "init")
	git(t, repoDir, "tag", "ONS-1")
	git(t, repoDir, "notes", "--ref", "ao-criteria", "add", "-m", ReviewNote("criteria", "passed", head[:7]), "ONS-1")

	gh := newFakeGitHubGateServer(t, head)
	gh.checkRuns = []CheckRun{{Name: "build", Status: "completed", Conclusion: "success"}}
	scm, err := NewEgressGitHubSCM(EgressGitHubConfig{API: gh.URL, HTTP: gh.Client()})
	if err != nil {
		t.Fatal(err)
	}
	gate := &CIGate{SCM: scm, RepoDir: repoDir}
	ev, err := gate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, StorySpec{
		StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x",
	}, head)
	if err != nil {
		t.Fatal(err)
	}
	if !ev.CriteriaPassed {
		t.Fatalf("expected neutral ao-criteria git note to satisfy CriteriaPassed: %+v", ev)
	}

	// Reject repository/branch traversal or flag injection.
	for _, bad := range []StorySpec{
		{StoryID: "ONS-1", Repository: "o/..", Branch: "feat/x"},
		{StoryID: "ONS-1", Repository: "--upload-pack=x/repo", Branch: "feat/x"},
		{StoryID: "ONS-1", Repository: "o/r", Branch: "--exec=bad"},
	} {
		if _, err := gate.Evaluate(context.Background(), deliverable.WorkstreamContext{}, bad, head); err == nil {
			t.Fatalf("expected CIGate to reject %+v", bad)
		}
	}
}

func TestCIGateRequiredChecksAndWarmVMProof(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"
	spec := StorySpec{StoryID: "ONS-9", Repository: "o/r", Branch: "feat/vm-gate", RequireCI: true}

	makeGate := func(runs []CheckRun, prHead string) *CIGate {
		gh := newFakeGitHubGateServer(t, prHead)
		gh.checkRuns = runs
		scm, err := NewEgressGitHubSCM(EgressGitHubConfig{API: gh.URL, HTTP: gh.Client()})
		if err != nil {
			t.Fatal(err)
		}
		return &CIGate{SCM: scm, RequiredChecks: []string{"warm-vm"}}
	}

	// 1. Missing required warm-vm check holds CIStatus at pending and leaves LiveProofPassed false.
	ev, err := makeGate([]CheckRun{
		{Name: "CI/Workbench", Status: "completed", Conclusion: "success"},
		{Name: "CI/Go (worker-daemon)", Status: "completed", Conclusion: "success"},
	}, head).Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") || devVMProofPassed(ev) {
		t.Fatalf("missing required warm-vm check must stay pending with LiveProofPassed=false, got %+v", ev)
	}

	// 2. Skipped/pending warm-vm check does not satisfy RequiredChecks or LiveProofPassed.
	ev, err = makeGate([]CheckRun{
		{Name: "CI/Workbench", Status: "completed", Conclusion: "success"},
		{Name: "CI/warm-vm", Status: "completed", Conclusion: "skipped"},
	}, head).Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") {
		t.Fatalf("skipped warm-vm must stay pending: %+v", ev)
	}

	// 3. Failed warm-vm check fails closed even if another warm-vm entry passed.
	ev, err = makeGate([]CheckRun{
		{Name: "CI/Workbench", Status: "completed", Conclusion: "success"},
		{Name: "warm-vm", Status: "completed", Conclusion: "success"},
		{Name: "CI/warm-vm", Status: "completed", Conclusion: "failure"},
	}, head).Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "failed" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") {
		t.Fatalf("failed warm-vm must fail closed: %+v", ev)
	}

	// 4. Stale PR head downgrades checks and never marks LiveProofPassed.
	ev, err = makeGate([]CheckRun{
		{Name: "CI/Workbench", Status: "completed", Conclusion: "success"},
		{Name: "CI / warm-vm", Status: "completed", Conclusion: "success"},
	}, "ffffffffffffffffffffffffffffffffffffffff").Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "pending" || ev.LiveProofPassed || checkPassed(ev, "warm-vm") {
		t.Fatalf("stale PR head must not satisfy warm-vm proof: %+v", ev)
	}

	// 5. Passing workflow-prefixed warm-vm Check Run on exact headSHA passes both RequiredChecks and LiveProofPassed.
	ev, err = makeGate([]CheckRun{
		{Name: "CI/Workbench", Status: "completed", Conclusion: "success"},
		{Name: "CI / warm-vm", Status: "completed", Conclusion: "success"},
	}, head).Evaluate(context.Background(), deliverable.WorkstreamContext{}, spec, head)
	if err != nil {
		t.Fatal(err)
	}
	if ev.CIStatus != "passed" || !ev.LiveProofPassed || !checkPassed(ev, "warm-vm") || !devVMProofPassed(ev) {
		t.Fatalf("passing warm-vm on matching head must satisfy gate and devVMProofPassed: %+v", ev)
	}
}

func TestEgressGitHubSCM_RoutesViaConnectProxyWithBearerAuth(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"

	// Upstream fake GitHub server receiving plain HTTP over the CONNECT tunnel.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			http.Error(w, "egress-routed client must not send host Authorization header", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/pulls":
			_, _ = w.Write([]byte("[]"))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/o/r/pulls":
			_, _ = w.Write([]byte(`{"number":12,"html_url":"https://github.com/o/r/pull/12","head":{"sha":"` + head + `"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	// Fake cp-egress proxy verifying Proxy-Authorization: Bearer <worker-tok>
	// on CONNECT and tunneling to upstream.
	var (
		mu             sync.Mutex
		connectTargets []string
		proxyAuths     []string
	)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		mu.Lock()
		connectTargets = append(connectTargets, r.Host)
		proxyAuths = append(proxyAuths, r.Header.Get("Proxy-Authorization"))
		mu.Unlock()
		if r.Header.Get("Proxy-Authorization") != "Bearer attempt-egress-tok" {
			http.Error(w, "proxy auth required", http.StatusProxyAuthRequired)
			return
		}
		up, err := net.Dial("tcp", r.Host)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = up.Close()
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		client, crw, err := hj.Hijack()
		if err != nil {
			_ = up.Close()
			return
		}
		_, _ = crw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
		_ = crw.Flush()
		done := make(chan struct{}, 2)
		go func() { _, _ = io.Copy(up, crw); done <- struct{}{} }()
		go func() { _, _ = io.Copy(client, up); done <- struct{}{} }()
		<-done
		_ = up.Close()
		_ = client.Close()
	}))
	defer proxy.Close()

	scm, err := NewEgressGitHubSCM(EgressGitHubConfig{
		EgressProxyURL: proxy.URL,
		BearerToken:    secret.New("attempt-egress-tok"),
		API:            upstream.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	spec := StorySpec{StoryID: "ONS-12", Repository: "o/r", Branch: "feat/egress", BaseBranch: "main", Title: "egress PR"}
	pr, err := scm.EnsurePullRequest(context.Background(), spec, head, "summary")
	if err != nil {
		t.Fatalf("egress-routed EnsurePullRequest: %v", err)
	}
	if pr.Number != 12 {
		t.Fatalf("PR number = %d, want 12", pr.Number)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(connectTargets) == 0 || proxyAuths[0] != "Bearer attempt-egress-tok" {
		t.Fatalf("expected CONNECT via egress proxy with Bearer auth, got targets=%v auths=%v", connectTargets, proxyAuths)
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
	// A missing token is a delivery failure, never an anonymous call in explicit-token mode.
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
	out, err := (&SandboxExecutor{}).RunSession(context.Background(), deliverableWorkstream{WorkstreamID: "ws"}, StorySpec{StoryID: "ONS-1", Branch: "ao/ONS-1"}, workspaceAt(root))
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

func TestCatalogWorkClassResolver(t *testing.T) {
	res, err := NewCatalogWorkClassResolver("")
	if err != nil {
		t.Fatalf("NewCatalogWorkClassResolver(presets): %v", err)
	}
	wc, ok, err := res.ResolveWorkClass(context.Background(), "autonomous-feature")
	if err != nil || !ok || wc.ID != "autonomous-feature" {
		t.Fatalf("ResolveWorkClass(autonomous-feature) = (%+v, %v, %v)", wc, ok, err)
	}
	if _, ok, err := res.ResolveWorkClass(context.Background(), "nonexistent"); err != nil || ok {
		t.Fatalf("ResolveWorkClass(nonexistent) = (%v, %v), want (false, nil)", ok, err)
	}
	badPath := filepath.Join(t.TempDir(), "bad.json")
	writeFile(t, badPath, `{invalid json`)
	if _, err := NewCatalogWorkClassResolver(badPath); err == nil {
		t.Fatal("invalid workclasses overlay must fail closed")
	}
}

func decodeJSON(r *http.Request, v any) error {
	defer func() { _ = r.Body.Close() }()
	return jsonNewDecoder(r.Body).Decode(v)
}

func TestDirectGitHubSCMAnonymousAndTokenModes(t *testing.T) {
	head := "1111111111111111111111111111111111111111"
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/demo/sample-app/pulls":
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/demo/sample-app/pulls":
			_, _ = w.Write([]byte(`{"number":3,"html_url":"http://fake-git/demo/sample-app/pull/3","head":{"sha":"` + head + `"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Direct anonymous mode works against plain-HTTP fake-git without CONNECT proxy or token file.
	anonSCM, err := NewDirectGitHubSCM(DirectGitHubConfig{
		API:            srv.URL,
		GitBaseURL:     srv.URL,
		AllowAnonymous: true,
	})
	if err != nil {
		t.Fatalf("NewDirectGitHubSCM(anon): %v", err)
	}
	if anonSCM.EgressRouted {
		t.Fatal("DirectGitHubSCM set EgressRouted=true, want false")
	}
	if got := anonSCM.remote("demo/sample-app"); got != srv.URL+"/demo/sample-app.git" {
		t.Fatalf("remote = %q, want %q", got, srv.URL+"/demo/sample-app.git")
	}
	spec := StorySpec{StoryID: "s-1", Title: "Demo", Repository: "demo/sample-app", Branch: "feat/demo", BaseBranch: "main"}
	pr, err := anonSCM.EnsurePullRequest(context.Background(), spec, head, "summary")
	if err != nil {
		t.Fatalf("EnsurePullRequest(anon): %v", err)
	}
	if pr.Number != 3 || gotAuth != "" {
		t.Fatalf("PR=%+v auth=%q, want #3 and empty auth", pr, gotAuth)
	}

	// 2. Direct mode with TokenFile sends Bearer auth.
	tokFile := filepath.Join(t.TempDir(), "forge-tok")
	writeFile(t, tokFile, "direct-forge-secret\n")
	tokSCM, err := NewDirectGitHubSCM(DirectGitHubConfig{
		API:        srv.URL,
		GitBaseURL: srv.URL,
		TokenFile:  tokFile,
	})
	if err != nil {
		t.Fatalf("NewDirectGitHubSCM(token): %v", err)
	}
	if _, err := tokSCM.EnsurePullRequest(context.Background(), spec, head, "summary"); err != nil {
		t.Fatalf("EnsurePullRequest(token): %v", err)
	}
	if gotAuth != "Bearer direct-forge-secret" {
		t.Fatalf("Authorization = %q, want Bearer direct-forge-secret", gotAuth)
	}

	// 3. Direct mode without AllowAnonymous and without TokenFile fails closed.
	strictSCM, err := NewDirectGitHubSCM(DirectGitHubConfig{
		API:        srv.URL,
		GitBaseURL: srv.URL,
	})
	if err != nil {
		t.Fatalf("NewDirectGitHubSCM(strict): %v", err)
	}
	if _, err := strictSCM.EnsurePullRequest(context.Background(), spec, head, "summary"); err == nil {
		t.Fatal("strict direct SCM without token must fail closed")
	}
}

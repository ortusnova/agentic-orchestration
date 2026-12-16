package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func startTestGitServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv, err := NewServer(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=Tester",
		"GIT_AUTHOR_EMAIL=tester@example.local",
		"GIT_COMMITTER_NAME=Tester",
		"GIT_COMMITTER_EMAIL=tester@example.local",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v (dir=%s): %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestSeededReposCloneTestsAndOpenSpecValidation(t *testing.T) {
	ts := startTestGitServer(t)

	// Health check
	hResp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = hResp.Body.Close() }()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", hResp.StatusCode)
	}

	// Repo metadata for seeded repos
	for _, slug := range []string{"demo/sample-app", "demo/sample-specs"} {
		resp, err := http.Get(ts.URL + "/repos/" + slug)
		if err != nil {
			t.Fatalf("GET /repos/%s: %v", slug, err)
		}
		var doc map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&doc)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /repos/%s status = %d", slug, resp.StatusCode)
		}
		if doc["full_name"] != slug || doc["default_branch"] != "main" {
			t.Fatalf("unexpected repo metadata for %s: %+v", slug, doc)
		}
	}

	// Clone demo/sample-app over smart-HTTP and run its Go unit tests.
	appDir := filepath.Join(t.TempDir(), "sample-app")
	runTestGit(t, "", "clone", "--quiet", ts.URL+"/demo/sample-app.git", appDir)
	for _, f := range []string{"README.md", "go.mod", "app.go", "app_test.go", ".gitignore"} {
		if _, err := os.Stat(filepath.Join(appDir, f)); err != nil {
			t.Fatalf("expected %s in sample-app: %v", f, err)
		}
	}
	goTest := exec.Command("go", "test", "./...")
	goTest.Dir = appDir
	goTest.Env = append(os.Environ(), "GOWORK=off")
	if out, err := goTest.CombinedOutput(); err != nil {
		t.Fatalf("sample-app go test failed: %v\n%s", err, string(out))
	}

	// Clone demo/sample-specs over smart-HTTP (including shallow fetch like PlanSyncer).
	specsDir := filepath.Join(t.TempDir(), "sample-specs")
	runTestGit(t, "", "clone", "--quiet", "--depth=1", "--branch", "main", ts.URL+"/demo/sample-specs.git", specsDir)
	for _, f := range []string{
		"openspec/config.yaml",
		"openspec/plan.yaml",
		"openspec/schemas/planning/plan.schema.json",
		"openspec/schemas/planning/breakdown.schema.json",
		"openspec/changes/demo-greeting/proposal.md",
		"openspec/changes/demo-greeting/design.md",
		"openspec/changes/demo-greeting/tasks.md",
		"openspec/changes/demo-greeting/specs/greeting/spec.md",
		"openspec/changes/demo-greeting/breakdown.yaml",
	} {
		if _, err := os.Stat(filepath.Join(specsDir, filepath.FromSlash(f))); err != nil {
			t.Fatalf("expected %s in sample-specs: %v", f, err)
		}
	}

	// Validate demo/sample-specs against the real pkg/openspec validator when running inside the monorepo.
	openspecModDir, err := filepath.Abs(filepath.Join("..", "..", "..", "..", "pkg", "openspec"))
	if err == nil {
		if _, statErr := os.Stat(filepath.Join(openspecModDir, "go.mod")); statErr == nil {
			valCmd := exec.Command("go", "run", "./cmd/openspec-plan", "validate", "--store", specsDir)
			valCmd.Dir = openspecModDir
			if out, valErr := valCmd.CombinedOutput(); valErr != nil {
				t.Fatalf("openspec-plan validate failed on demo/sample-specs: %v\n%s", valErr, string(out))
			}
		}
	}
}

func TestPullRequestFullLifecycleGitPushDiffMergeAndCI(t *testing.T) {
	ts := startTestGitServer(t)

	// Clone demo/sample-app, create a feature branch, modify README.md + add feature.txt, push.
	workDir := filepath.Join(t.TempDir(), "work")
	runTestGit(t, "", "clone", "--quiet", ts.URL+"/demo/sample-app.git", workDir)
	branch := "sortie/demo-greeting--add-greeting"
	runTestGit(t, workDir, "checkout", "-b", branch)

	readmePath := filepath.Join(workDir, "README.md")
	origReadme, err := os.ReadFile(readmePath)
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	if err := os.WriteFile(readmePath, append(origReadme, []byte("\nGreeting update.\n")...), 0o644); err != nil {
		t.Fatalf("write README.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "feature.txt"), []byte("hello from PR\n"), 0o644); err != nil {
		t.Fatalf("write feature.txt: %v", err)
	}
	runTestGit(t, workDir, "add", "README.md", "feature.txt")
	runTestGit(t, workDir, "commit", "-m", "Add greeting feature\n\nStory: demo-greeting/add-greeting")
	headSHA := runTestGit(t, workDir, "rev-parse", "HEAD")
	runTestGit(t, workDir, "push", "--quiet", "origin", branch)

	// Open PR via POST /repos/demo/sample-app/pulls
	createBody := fmt.Sprintf(`{"title":"Add greeting feature","head":%q,"base":"main","body":"Implements greeting.\n\nStory: demo-greeting/add-greeting"}`, branch)
	cResp, err := http.Post(ts.URL+"/repos/demo/sample-app/pulls", "application/json", strings.NewReader(createBody))
	if err != nil {
		t.Fatalf("POST pulls: %v", err)
	}
	defer func() { _ = cResp.Body.Close() }()
	if cResp.StatusCode != http.StatusCreated {
		raw, _ := io.ReadAll(cResp.Body)
		t.Fatalf("POST pulls status = %d, body=%s", cResp.StatusCode, string(raw))
	}
	var created PullRequest
	if err := json.NewDecoder(cResp.Body).Decode(&created); err != nil {
		t.Fatalf("decode created PR: %v", err)
	}
	if created.Number != 1 || created.State != "open" || created.Merged || created.Head.SHA != headSHA || created.Base.Ref != "main" {
		t.Fatalf("unexpected created PR: %+v", created)
	}

	// List PRs with state=open&head=demo:<branch>
	listURL := fmt.Sprintf("%s/repos/demo/sample-app/pulls?state=open&head=demo:%s&sort=updated&direction=desc&per_page=10&page=1", ts.URL, branch)
	lResp, err := http.Get(listURL)
	if err != nil {
		t.Fatalf("GET pulls: %v", err)
	}
	var listed []PullRequest
	_ = json.NewDecoder(lResp.Body).Decode(&listed)
	_ = lResp.Body.Close()
	if len(listed) != 1 || listed[0].Number != 1 {
		t.Fatalf("filtered pulls = %+v, want 1 PR", listed)
	}

	// Get single PR
	gResp, err := http.Get(ts.URL + "/repos/demo/sample-app/pulls/1")
	if err != nil {
		t.Fatalf("GET pull #1: %v", err)
	}
	var fetched PullRequest
	_ = json.NewDecoder(gResp.Body).Decode(&fetched)
	_ = gResp.Body.Close()
	if fetched.Number != 1 || fetched.Head.SHA != headSHA {
		t.Fatalf("fetched PR = %+v", fetched)
	}

	// Inspect PR files & patches
	fResp, err := http.Get(ts.URL + "/repos/demo/sample-app/pulls/1/files?per_page=100&page=1")
	if err != nil {
		t.Fatalf("GET pull files: %v", err)
	}
	var files []PRFile
	_ = json.NewDecoder(fResp.Body).Decode(&files)
	_ = fResp.Body.Close()
	if len(files) != 2 {
		t.Fatalf("expected 2 PR files, got %d: %+v", len(files), files)
	}
	byName := map[string]PRFile{}
	for _, f := range files {
		byName[f.Filename] = f
	}
	if byName["README.md"].Status != "modified" || !strings.Contains(byName["README.md"].Patch, "+Greeting update.") {
		t.Fatalf("unexpected README.md diff: %+v", byName["README.md"])
	}
	if byName["feature.txt"].Status != "added" || !strings.Contains(byName["feature.txt"].Patch, "+hello from PR") {
		t.Fatalf("unexpected feature.txt diff: %+v", byName["feature.txt"])
	}

	// Check runs & commit status & commit metadata
	crResp, err := http.Get(fmt.Sprintf("%s/repos/demo/sample-app/commits/%s/check-runs?per_page=100&page=1", ts.URL, headSHA))
	if err != nil {
		t.Fatalf("GET check-runs: %v", err)
	}
	var crDoc struct {
		TotalCount int        `json:"total_count"`
		CheckRuns  []CheckRun `json:"check_runs"`
	}
	_ = json.NewDecoder(crResp.Body).Decode(&crDoc)
	_ = crResp.Body.Close()
	if crDoc.TotalCount != 4 || len(crDoc.CheckRuns) != 4 || crDoc.CheckRuns[0].Conclusion != "success" {
		t.Fatalf("unexpected check-runs: %+v", crDoc)
	}

	stResp, err := http.Get(fmt.Sprintf("%s/repos/demo/sample-app/commits/%s/status", ts.URL, headSHA))
	if err != nil {
		t.Fatalf("GET status: %v", err)
	}
	var stDoc struct {
		State    string `json:"state"`
		Statuses []struct {
			Context string `json:"context"`
			State   string `json:"state"`
		} `json:"statuses"`
	}
	_ = json.NewDecoder(stResp.Body).Decode(&stDoc)
	_ = stResp.Body.Close()
	if stDoc.State != "success" || len(stDoc.Statuses) == 0 {
		t.Fatalf("unexpected commit status: %+v", stDoc)
	}

	cmResp, err := http.Get(fmt.Sprintf("%s/repos/demo/sample-app/commits/%s", ts.URL, headSHA))
	if err != nil {
		t.Fatalf("GET commit: %v", err)
	}
	var cmDoc struct {
		SHA    string `json:"sha"`
		Commit struct {
			Message string `json:"message"`
			Author  struct {
				Name  string `json:"name"`
				Email string `json:"email"`
				Date  string `json:"date"`
			} `json:"author"`
		} `json:"commit"`
	}
	_ = json.NewDecoder(cmResp.Body).Decode(&cmDoc)
	_ = cmResp.Body.Close()
	if cmDoc.SHA != headSHA || !strings.Contains(cmDoc.Commit.Message, "Story: demo-greeting/add-greeting") {
		t.Fatalf("unexpected commit doc: %+v", cmDoc)
	}

	// Merge PR via PUT /repos/demo/sample-app/pulls/1/merge
	mergeReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/repos/demo/sample-app/pulls/1/merge",
		strings.NewReader(fmt.Sprintf(`{"merge_method":"merge","sha":%q}`, headSHA)))
	mergeReq.Header.Set("Content-Type", "application/json")
	mResp, err := http.DefaultClient.Do(mergeReq)
	if err != nil {
		t.Fatalf("PUT merge: %v", err)
	}
	var mDoc struct {
		SHA     string `json:"sha"`
		Merged  bool   `json:"merged"`
		Message string `json:"message"`
	}
	_ = json.NewDecoder(mResp.Body).Decode(&mDoc)
	_ = mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK || !mDoc.Merged || mDoc.SHA == "" {
		t.Fatalf("unexpected merge response (%d): %+v", mResp.StatusCode, mDoc)
	}

	// Verify closed PR list reflects merge_commit_sha and merged=true
	closedResp, err := http.Get(ts.URL + "/repos/demo/sample-app/pulls?state=closed&sort=updated&direction=desc")
	if err != nil {
		t.Fatalf("GET closed pulls: %v", err)
	}
	var closedPRs []PullRequest
	_ = json.NewDecoder(closedResp.Body).Decode(&closedPRs)
	_ = closedResp.Body.Close()
	if len(closedPRs) != 1 || !closedPRs[0].Merged || closedPRs[0].MergeCommitSHA != mDoc.SHA || closedPRs[0].MergedAt == nil {
		t.Fatalf("unexpected closed PRs: %+v", closedPRs)
	}

	// Verify main branch in fresh clone actually contains feature.txt from the merged PR!
	verifyDir := filepath.Join(t.TempDir(), "verify-main")
	runTestGit(t, "", "clone", "--quiet", ts.URL+"/demo/sample-app.git", verifyDir)
	gotFeature, err := os.ReadFile(filepath.Join(verifyDir, "feature.txt"))
	if err != nil || string(gotFeature) != "hello from PR\n" {
		t.Fatalf("merged main missing feature.txt: got=%q err=%v", string(gotFeature), err)
	}
}

func TestAutoCreateRepoInstallationTokenAndScopedReset(t *testing.T) {
	ts := startTestGitServer(t)

	// GitHub App installation token endpoint
	tokResp, err := http.Post(ts.URL+"/app/installations/42/access_tokens", "application/json", nil)
	if err != nil {
		t.Fatalf("POST access_tokens: %v", err)
	}
	var tokDoc struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
	}
	_ = json.NewDecoder(tokResp.Body).Decode(&tokDoc)
	_ = tokResp.Body.Close()
	if tokResp.StatusCode != http.StatusCreated || tokDoc.Token == "" {
		t.Fatalf("unexpected token response (%d): %+v", tokResp.StatusCode, tokDoc)
	}
	if _, err := time.Parse(time.RFC3339, tokDoc.ExpiresAt); err != nil {
		t.Fatalf("invalid expires_at %q: %v", tokDoc.ExpiresAt, err)
	}

	// Auto-create bare repo on direct git push to a new owner/repo
	localDir := filepath.Join(t.TempDir(), "custom-repo")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, localDir, "init", "--quiet", "--initial-branch=main")
	if err := os.WriteFile(filepath.Join(localDir, "hello.txt"), []byte("pushed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, localDir, "add", "hello.txt")
	runTestGit(t, localDir, "commit", "-m", "initial")
	runTestGit(t, localDir, "push", "--quiet", ts.URL+"/dev/new-project.git", "main:refs/heads/main")

	// Verify auto-created repo is visible via REST API
	rResp, err := http.Get(ts.URL + "/repos/dev/new-project")
	if err != nil {
		t.Fatalf("GET auto-created repo: %v", err)
	}
	_ = rResp.Body.Close()
	if rResp.StatusCode != http.StatusOK {
		t.Fatalf("auto-created repo status = %d, want 200", rResp.StatusCode)
	}

	// Scoped reset: push two branches (keep-branch and e2e-run1-branch), open PRs for both,
	// reset with prefix=e2e-run1, verify only e2e-run1 is removed while keep-branch & PR remain!
	appDir := filepath.Join(t.TempDir(), "app-scoped")
	runTestGit(t, "", "clone", "--quiet", ts.URL+"/demo/sample-app.git", appDir)
	for _, br := range []string{"keep-branch", "e2e-run1-branch"} {
		runTestGit(t, appDir, "checkout", "-B", br, "origin/main")
		if err := os.WriteFile(filepath.Join(appDir, br+".txt"), []byte(br+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runTestGit(t, appDir, "add", br+".txt")
		runTestGit(t, appDir, "commit", "-m", "commit "+br)
		runTestGit(t, appDir, "push", "--quiet", "origin", br)
		pResp, err := http.Post(ts.URL+"/repos/demo/sample-app/pulls", "application/json",
			bytes.NewBufferString(fmt.Sprintf(`{"title":%q,"head":%q,"base":"main"}`, br, br)))
		if err != nil {
			t.Fatalf("POST pull %s: %v", br, err)
		}
		_ = pResp.Body.Close()
	}

	scResp, err := http.Post(ts.URL+"/__admin/reset?prefix=e2e-run1", "application/json", nil)
	if err != nil {
		t.Fatalf("POST scoped reset: %v", err)
	}
	var scDoc map[string]any
	_ = json.NewDecoder(scResp.Body).Decode(&scDoc)
	_ = scResp.Body.Close()
	if scResp.StatusCode != http.StatusOK || scDoc["mode"] != "scoped" {
		t.Fatalf("unexpected scoped reset response: %+v", scDoc)
	}

	openResp, err := http.Get(ts.URL + "/repos/demo/sample-app/pulls?state=open")
	if err != nil {
		t.Fatalf("GET open pulls after scoped reset: %v", err)
	}
	var openPRs []PullRequest
	_ = json.NewDecoder(openResp.Body).Decode(&openPRs)
	_ = openResp.Body.Close()
	if len(openPRs) != 1 || openPRs[0].Head.Ref != "keep-branch" {
		t.Fatalf("expected only keep-branch PR remaining, got %+v", openPRs)
	}

	// Full reset removes everything and re-seeds demo repos cleanly.
	fullResp, err := http.Post(ts.URL+"/__admin/reset", "application/json", nil)
	if err != nil {
		t.Fatalf("POST full reset: %v", err)
	}
	_ = fullResp.Body.Close()
	if fullResp.StatusCode != http.StatusOK {
		t.Fatalf("full reset status = %d", fullResp.StatusCode)
	}
	openAfterFull, _ := http.Get(ts.URL + "/repos/demo/sample-app/pulls?state=all")
	var prsAfterFull []PullRequest
	_ = json.NewDecoder(openAfterFull.Body).Decode(&prsAfterFull)
	_ = openAfterFull.Body.Close()
	if len(prsAfterFull) != 0 {
		t.Fatalf("expected 0 PRs after full reset, got %d", len(prsAfterFull))
	}
}

func TestConcurrentReadEndpointsRace(t *testing.T) {
	ts := startTestGitServer(t)

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for _, p := range []string{
				"/healthz",
				"/repos/demo/sample-app",
				"/repos/demo/sample-app/pulls?state=all",
				"/repos/demo/sample-app/commits/main/check-runs",
				"/repos/demo/sample-app/commits/main/status",
				"/repos/demo/sample-app/commits/main",
			} {
				resp, err := http.Get(ts.URL + p)
				if err != nil {
					t.Errorf("GET %s: %v", p, err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Errorf("GET %s status = %d, want 200", p, resp.StatusCode)
				}
			}
		})
	}
	wg.Wait()
}

func TestSquashMergePaginationCustomCheckRunsAndPersistence(t *testing.T) {
	dataDir := t.TempDir()
	srv1, err := NewServer(Config{DataDir: dataDir})
	if err != nil {
		t.Fatalf("NewServer 1: %v", err)
	}
	ts1 := httptest.NewServer(srv1.Handler())
	defer ts1.Close()

	workDir := filepath.Join(t.TempDir(), "work")
	runTestGit(t, "", "clone", "--quiet", ts1.URL+"/demo/sample-app.git", workDir)

	// Push 2 branches and open 2 PRs so we can test pagination + squash merge + conflict.
	var shas [2]string
	for idx, br := range []string{"feat-one", "feat-two"} {
		runTestGit(t, workDir, "checkout", "-B", br, "origin/main")
		fname := fmt.Sprintf("%s.txt", br)
		if err := os.WriteFile(filepath.Join(workDir, fname), []byte(br+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		runTestGit(t, workDir, "add", fname)
		runTestGit(t, workDir, "commit", "-m", "add "+fname)
		shas[idx] = runTestGit(t, workDir, "rev-parse", "HEAD")
		runTestGit(t, workDir, "push", "--quiet", "origin", br)
		resp, err := http.Post(ts1.URL+"/repos/demo/sample-app/pulls", "application/json",
			strings.NewReader(fmt.Sprintf(`{"title":%q,"head":%q,"base":"main"}`, br, br)))
		if err != nil {
			t.Fatalf("create PR %s: %v", br, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("create PR %s status = %d", br, resp.StatusCode)
		}
	}

	// Pagination with per_page=1 must emit Link rel="next"
	p1Resp, err := http.Get(ts1.URL + "/repos/demo/sample-app/pulls?state=open&per_page=1&page=1")
	if err != nil {
		t.Fatalf("GET pulls page 1: %v", err)
	}
	link := p1Resp.Header.Get("Link")
	_ = p1Resp.Body.Close()
	if !strings.Contains(link, `rel="next"`) {
		t.Fatalf("expected Link rel=next header, got %q", link)
	}

	// Stale SHA merge must return 409 Conflict
	badMerge, _ := http.NewRequest(http.MethodPut, ts1.URL+"/repos/demo/sample-app/pulls/1/merge",
		strings.NewReader(`{"merge_method":"squash","sha":"0000000000000000000000000000000000000000"}`))
	bmResp, err := http.DefaultClient.Do(badMerge)
	if err != nil {
		t.Fatalf("PUT stale merge: %v", err)
	}
	_ = bmResp.Body.Close()
	if bmResp.StatusCode != http.StatusConflict {
		t.Fatalf("stale SHA merge status = %d, want 409", bmResp.StatusCode)
	}

	// Squash merge PR #1 with matching SHA succeeds
	goodMerge, _ := http.NewRequest(http.MethodPut, ts1.URL+"/repos/demo/sample-app/pulls/1/merge",
		strings.NewReader(fmt.Sprintf(`{"merge_method":"squash","sha":%q}`, shas[0])))
	gmResp, err := http.DefaultClient.Do(goodMerge)
	if err != nil {
		t.Fatalf("PUT squash merge: %v", err)
	}
	_ = gmResp.Body.Close()
	if gmResp.StatusCode != http.StatusOK {
		t.Fatalf("squash merge status = %d, want 200", gmResp.StatusCode)
	}

	// Publish custom check run and verify retrieval
	crPost, err := http.Post(ts1.URL+"/repos/demo/sample-app/check-runs", "application/json",
		strings.NewReader(fmt.Sprintf(`{"name":"ao/custom-gate","head_sha":%q,"status":"completed","conclusion":"success"}`, shas[1])))
	if err != nil {
		t.Fatalf("POST check-runs: %v", err)
	}
	_ = crPost.Body.Close()
	if crPost.StatusCode != http.StatusCreated {
		t.Fatalf("POST check-runs status = %d, want 201", crPost.StatusCode)
	}

	// Restart Server on the same dataDir and verify persisted PRs + custom check runs survive!
	srv2, err := NewServer(Config{DataDir: dataDir})
	if err != nil {
		t.Fatalf("NewServer 2 (restart): %v", err)
	}
	ts2 := httptest.NewServer(srv2.Handler())
	defer ts2.Close()

	allResp, err := http.Get(ts2.URL + "/repos/demo/sample-app/pulls?state=all")
	if err != nil {
		t.Fatalf("GET pulls after restart: %v", err)
	}
	var allPRs []PullRequest
	_ = json.NewDecoder(allResp.Body).Decode(&allPRs)
	_ = allResp.Body.Close()
	if len(allPRs) != 2 {
		t.Fatalf("expected 2 persisted PRs after restart, got %d", len(allPRs))
	}

	crGet, err := http.Get(fmt.Sprintf("%s/repos/demo/sample-app/commits/%s/check-runs", ts2.URL, shas[1]))
	if err != nil {
		t.Fatalf("GET check-runs after restart: %v", err)
	}
	var crDoc struct {
		TotalCount int        `json:"total_count"`
		CheckRuns  []CheckRun `json:"check_runs"`
	}
	_ = json.NewDecoder(crGet.Body).Decode(&crDoc)
	_ = crGet.Body.Close()
	if crDoc.TotalCount != 5 {
		t.Fatalf("expected 5 check runs (4 defaults + ao/custom-gate), got %+v", crDoc)
	}
}

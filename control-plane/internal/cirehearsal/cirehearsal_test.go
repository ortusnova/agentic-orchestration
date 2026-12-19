package cirehearsal

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func generateTestRSAKeyPEM(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8: %v", err)
	}
	block := &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	return key, string(pem.EncodeToMemory(block))
}

func verifyRS256JWT(t *testing.T, jwtStr string, pub *rsa.PublicKey, wantIss string) {
	t.Helper()
	parts := strings.Split(jwtStr, ".")
	if len(parts) != 3 {
		t.Fatalf("jwt has %d parts, want 3", len(parts))
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var hdr struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		t.Fatalf("unmarshal header: %v", err)
	}
	if hdr.Alg != "RS256" || hdr.Typ != "JWT" {
		t.Fatalf("unexpected jwt header: %+v", hdr)
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	var claims struct {
		IAT int64  `json:"iat"`
		EXP int64  `json:"exp"`
		ISS string `json:"iss"`
	}
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if claims.ISS != wantIss {
		t.Fatalf("jwt iss = %q, want %q", claims.ISS, wantIss)
	}
	if claims.EXP <= claims.IAT {
		t.Fatalf("jwt exp %d <= iat %d", claims.EXP, claims.IAT)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("decode sig: %v", err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig); err != nil {
		t.Fatalf("RS256 signature verification failed: %v", err)
	}
}

func TestClassifyChangedFilesFailClosed(t *testing.T) {
	t.Run("docs and specs only skips rehearsal", func(t *testing.T) {
		cls := ClassifyChangedFiles([]ChangedFile{
			{Filename: "README.md"},
			{Filename: "docs/architecture/overview.md"},
			{Filename: "specs/unified-worker/spec.md"},
			{Filename: "openspec/changes/demo/breakdown.yaml"},
			{Filename: "LICENSE"},
			{Filename: ".gitignore"},
		})
		if cls.NeedsRehearsal {
			t.Fatalf("expected NeedsRehearsal=false for docs/specs-only PR, got %+v", cls)
		}
		if cls.Reason != "docs_or_specs_only" {
			t.Fatalf("reason = %q, want docs_or_specs_only", cls.Reason)
		}
		if len(cls.DocsOnlyFiles) != 6 {
			t.Fatalf("docs_only_files = %v, want 6", cls.DocsOnlyFiles)
		}
	})

	t.Run("empty list fails closed", func(t *testing.T) {
		cls := ClassifyChangedFiles(nil)
		if !cls.NeedsRehearsal {
			t.Fatalf("expected empty file list to fail closed with NeedsRehearsal=true")
		}
		if cls.Reason != "empty_changed_files_fail_closed" {
			t.Fatalf("reason = %q, want empty_changed_files_fail_closed", cls.Reason)
		}
	})

	runtimeCases := []struct {
		name  string
		files []ChangedFile
	}{
		{"go code", []ChangedFile{{Filename: "control-plane/internal/cirehearsal/poller.go"}}},
		{"mixed docs and runtime", []ChangedFile{{Filename: "README.md"}, {Filename: "deploy/cluster.yaml"}}},
		{"github workflow", []ChangedFile{{Filename: ".github/workflows/ci.yml"}}},
		{"github markdown still fails closed", []ChangedFile{{Filename: ".github/CODEOWNERS.md"}}},
		{"ael architecture file", []ChangedFile{{Filename: ".ael/control_plane/modules.k"}}},
		{"rename out of runtime", []ChangedFile{{Filename: "docs/moved.md", PreviousFilename: "scripts/boot.sh"}}},
		{"path traversal fails closed", []ChangedFile{{Filename: "docs/../../etc/passwd"}}},
		{"absolute path fails closed", []ChangedFile{{Filename: "/etc/hosts"}}},
		{"empty filename fails closed", []ChangedFile{{Filename: ""}}},
		{"makefile", []ChangedFile{{Filename: "Makefile"}}},
	}

	for _, tc := range runtimeCases {
		t.Run(tc.name, func(t *testing.T) {
			cls := ClassifyChangedFiles(tc.files)
			if !cls.NeedsRehearsal {
				t.Fatalf("ClassifyChangedFiles(%s) = NeedsRehearsal:false, want true", tc.name)
			}
			if len(cls.RuntimeFiles) == 0 {
				t.Fatalf("ClassifyChangedFiles(%s) returned empty RuntimeFiles", tc.name)
			}
		})
	}
}

type fakeGitHubCheckRun struct {
	CheckRun
	Repo    string
	AppID   int64
	AppSlug string
}

type fakeGitHubServer struct {
	mu               sync.Mutex
	server           *httptest.Server
	pubKey           *rsa.PublicKey
	appID            string
	installID        int64
	prsByRepo        map[string][]PullRequest
	filesByPR        map[string][]ChangedFile
	filesErrByPR     map[string]int
	listCheckRunsErr int
	foreignCheckRuns []fakeGitHubCheckRun
	checkRuns        []CheckRun
	checkRunRepos    map[int64]string
	createCalls      []CheckRunRequest
	updateCalls      []CheckRunRequest
	tokenCalls       int
	lastTokenPerm    map[string]string
	failNextLink     bool
}

func newFakeGitHubServer(t *testing.T, pub *rsa.PublicKey, nowFn func() time.Time) *fakeGitHubServer {
	t.Helper()
	f := &fakeGitHubServer{
		pubKey:        pub,
		appID:         "777",
		installID:     4242,
		prsByRepo:     map[string][]PullRequest{},
		filesByPR:     map[string][]ChangedFile{},
		filesErrByPR:  map[string]int{},
		checkRunRepos: map[int64]string{},
	}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-GitHub-Api-Version") != githubAPIVersion {
			http.Error(w, "missing api version", http.StatusBadRequest)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == fmt.Sprintf("/app/installations/%d/access_tokens", f.installID) {
			verifyRS256JWT(t, bearerToken(r.Header.Get("Authorization")), f.pubKey, f.appID)
			var reqBody struct {
				Repositories []string          `json:"repositories"`
				Permissions  map[string]string `json:"permissions"`
			}
			if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.mu.Lock()
			f.tokenCalls++
			f.lastTokenPerm = reqBody.Permissions
			n := f.tokenCalls
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      fmt.Sprintf("ghs_test_token_%d", n),
				"expires_at": nowFn().Add(time.Hour).Format(time.RFC3339),
			})
			return
		}

		// All repo endpoints require an installation bearer token.
		if !strings.HasPrefix(bearerToken(r.Header.Get("Authorization")), "ghs_test_token_") {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		// Route /repos/{owner}/{repo}/...
		rest, ok := strings.CutPrefix(r.URL.Path, "/repos/")
		if !ok {
			http.NotFound(w, r)
			return
		}
		parts := strings.Split(rest, "/")
		if len(parts) < 3 {
			http.NotFound(w, r)
			return
		}
		repo := parts[0] + "/" + parts[1]
		sub := parts[2:]

		switch {
		case r.Method == http.MethodGet && len(sub) == 1 && sub[0] == "pulls":
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			if page <= 0 {
				page = 1
			}
			f.mu.Lock()
			prs := append([]PullRequest(nil), f.prsByRepo[repo]...)
			failLink := f.failNextLink
			f.mu.Unlock()

			// Paginate 1 PR per page to exercise Link header pagination.
			start := page - 1
			var slice []map[string]any
			if start < len(prs) {
				pr := prs[start]
				lbls := make([]map[string]any, 0, len(pr.Labels))
				for _, name := range pr.Labels {
					lbls = append(lbls, map[string]any{"name": name})
				}
				slice = append(slice, map[string]any{
					"number":   pr.Number,
					"title":    pr.Title,
					"state":    "open",
					"draft":    pr.Draft,
					"html_url": pr.HTMLURL,
					"labels":   lbls,
					"head":     map[string]any{"sha": pr.HeadSHA, "ref": pr.HeadRef},
					"base":     map[string]any{"ref": pr.BaseRef},
				})
				if start+1 < len(prs) {
					if failLink {
						w.Header().Set("Link", `<https://evil.example.org/repos/x/y/pulls?page=2>; rel="next"`)
					} else {
						w.Header().Set("Link", fmt.Sprintf(`<%s/repos/%s/pulls?state=open&per_page=100&page=%d>; rel="next"`, f.server.URL, repo, page+1))
					}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(slice)

		case r.Method == http.MethodGet && len(sub) == 3 && sub[0] == "pulls" && sub[2] == "files":
			prKey := repo + "#" + sub[1]
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			if page <= 0 {
				page = 1
			}
			f.mu.Lock()
			errStatus := f.filesErrByPR[prKey]
			files := append([]ChangedFile(nil), f.filesByPR[prKey]...)
			f.mu.Unlock()
			if errStatus != 0 {
				http.Error(w, "api error", errStatus)
				return
			}
			start := page - 1
			var pageFiles []ChangedFile
			if start < len(files) {
				pageFiles = []ChangedFile{files[start]}
				if start+1 < len(files) {
					w.Header().Set("Link", fmt.Sprintf(`<%s/repos/%s/pulls/%s/files?per_page=100&page=%d>; rel="next"`, f.server.URL, repo, sub[1], page+1))
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(pageFiles)

		case r.Method == http.MethodGet && len(sub) == 3 && sub[0] == "commits" && sub[2] == "check-runs":
			sha := strings.ToLower(sub[1])
			wantName := r.URL.Query().Get("check_name")
			wantAppID, _ := strconv.ParseInt(r.URL.Query().Get("app_id"), 10, 64)
			f.mu.Lock()
			errStatus := f.listCheckRunsErr
			ownAppID, _ := strconv.ParseInt(f.appID, 10, 64)
			var matched []map[string]any
			for _, cr := range f.checkRuns {
				if f.checkRunRepos[cr.ID] != repo || !strings.EqualFold(cr.HeadSHA, sha) {
					continue
				}
				if wantName != "" && cr.Name != wantName {
					continue
				}
				if wantAppID > 0 && ownAppID > 0 && ownAppID != wantAppID {
					continue
				}
				matched = append(matched, map[string]any{
					"id":          cr.ID,
					"name":        cr.Name,
					"head_sha":    cr.HeadSHA,
					"status":      cr.Status,
					"conclusion":  cr.Conclusion,
					"html_url":    cr.HTMLURL,
					"details_url": cr.DetailsURL,
					"external_id": cr.ExternalID,
					"output":      cr.Output,
					"app":         map[string]any{"id": ownAppID, "slug": "ortus-nova-build-jobs"},
				})
			}
			for _, fc := range f.foreignCheckRuns {
				if fc.Repo != repo || !strings.EqualFold(fc.HeadSHA, sha) {
					continue
				}
				if wantName != "" && fc.Name != wantName {
					continue
				}
				if wantAppID > 0 && fc.AppID > 0 && fc.AppID != wantAppID {
					continue
				}
				matched = append(matched, map[string]any{
					"id":          fc.ID,
					"name":        fc.Name,
					"head_sha":    fc.HeadSHA,
					"status":      fc.Status,
					"conclusion":  fc.Conclusion,
					"html_url":    fc.HTMLURL,
					"details_url": fc.DetailsURL,
					"external_id": fc.ExternalID,
					"output":      fc.Output,
					"app":         map[string]any{"id": fc.AppID, "slug": fc.AppSlug},
				})
			}
			f.mu.Unlock()
			if errStatus != 0 {
				http.Error(w, "check runs list error", errStatus)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": len(matched),
				"check_runs":  matched,
			})

		case r.Method == http.MethodPost && len(sub) == 1 && sub[0] == "check-runs":
			var req CheckRunRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.mu.Lock()
			id := int64(len(f.checkRuns) + 100)
			cr := CheckRun{
				ID:         id,
				Name:       req.Name,
				HeadSHA:    req.HeadSHA,
				Status:     req.Status,
				Conclusion: req.Conclusion,
				DetailsURL: req.DetailsURL,
				ExternalID: req.ExternalID,
				HTMLURL:    fmt.Sprintf("https://github.com/%s/runs/%d", repo, id),
				Output:     req.Output,
			}
			f.checkRuns = append(f.checkRuns, cr)
			f.checkRunRepos[id] = repo
			f.createCalls = append(f.createCalls, req)
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(cr)

		case r.Method == http.MethodPatch && len(sub) == 2 && sub[0] == "check-runs":
			id, err := strconv.ParseInt(sub[1], 10, 64)
			if err != nil {
				http.Error(w, "bad id", http.StatusBadRequest)
				return
			}
			var req CheckRunRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.mu.Lock()
			var updated CheckRun
			found := false
			for i := range f.checkRuns {
				if f.checkRuns[i].ID == id {
					if req.Status != "" {
						f.checkRuns[i].Status = req.Status
					}
					if req.Conclusion != "" {
						f.checkRuns[i].Conclusion = req.Conclusion
					}
					if req.DetailsURL != "" {
						f.checkRuns[i].DetailsURL = req.DetailsURL
					}
					if req.ExternalID != "" {
						f.checkRuns[i].ExternalID = req.ExternalID
					}
					if req.Output != nil {
						f.checkRuns[i].Output = req.Output
					}
					updated = f.checkRuns[i]
					found = true
					break
				}
			}
			f.updateCalls = append(f.updateCalls, req)
			f.mu.Unlock()
			if !found {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(updated)

		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

type fakeDispatcher struct {
	mu       sync.Mutex
	requests []DispatchRequest
	err      error
	waitFn   func(ctx context.Context, runID string) (RehearsalOutcome, error)
}

func (d *fakeDispatcher) DispatchCIRehearsal(_ context.Context, req DispatchRequest) (DispatchReceipt, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.requests = append(d.requests, req)
	if d.err != nil {
		return DispatchReceipt{}, d.err
	}
	runID := fmt.Sprintf("wf-run-%d", len(d.requests))
	return DispatchReceipt{
		WorkflowRunID: runID,
		RunURL:        "https://hatchet.internal/workflow-runs/" + runID,
		Accepted:      true,
	}, nil
}

func (d *fakeDispatcher) WaitCIRehearsal(ctx context.Context, runID string) (RehearsalOutcome, error) {
	if d.waitFn != nil {
		return d.waitFn(ctx, runID)
	}
	return RehearsalOutcome{
		Conclusion:   ConclusionSuccess,
		Summary:      "warm-vm rehearsal succeeded",
		RunURL:       "https://hatchet.internal/workflow-runs/" + runID,
		Duration:     42 * time.Second,
		WorkerID:     "worker-nested-02",
		BaselineHash: "sha256-abc123",
	}, nil
}

func TestPollerDocsOnlyRuntimeDedupAndLabels(t *testing.T) {
	now := time.Date(2026, 12, 13, 20, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })

	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 10, Title: "Docs update", HeadSHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", HeadRef: "docs/readme", BaseRef: "main"},
		{Number: 11, Title: "Runtime change", HeadSHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", HeadRef: "feat/cluster", BaseRef: "main"},
	}
	ghSrv.filesByPR["acme/infra#10"] = []ChangedFile{
		{Filename: "README.md"},
		{Filename: "openspec/changes/demo/design.md"},
	}
	ghSrv.filesByPR["acme/infra#11"] = []ChangedFile{
		{Filename: "README.md"},
		{Filename: "cluster/apps/net/cilium.yaml"},
	}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	disp := &fakeDispatcher{}
	poller, err := NewPoller(PollerConfig{
		DeployEnv: "prod",
		Repositories: []RepoConfig{
			{
				Repository:         "acme/infra",
				Pack:               "homelab.smolmachine",
				Baseline:           "ci-master",
				BaselineCompatHash: "compat-hash-99",
			},
		},
		GitHub:        ghClient,
		Dispatcher:    disp,
		Waiter:        disp,
		ControlTokens: []string{"secret-ci-token"},
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	report := poller.PollOnce(t.Context())
	if len(report.Errors) != 0 {
		t.Fatalf("unexpected poll errors: %v", report.Errors)
	}
	if len(report.Results) != 2 {
		t.Fatalf("poll results = %d, want 2", len(report.Results))
	}

	// Verify docs-only PR #10 completed immediately with zero worker dispatches.
	docsRes := report.Results[0]
	if !docsRes.SkippedDocsOnly || docsRes.Dispatched {
		t.Fatalf("PR #10 should skip docs-only without dispatch: %+v", docsRes)
	}
	if docsRes.CheckRun.Name != CheckRunName || docsRes.CheckRun.Status != CheckStatusCompleted || docsRes.CheckRun.Conclusion != ConclusionSuccess {
		t.Fatalf("PR #10 check run = %+v, want warm-vm completed/success", docsRes.CheckRun)
	}

	// Verify runtime PR #11 dispatched exactly once with exact scalar DesiredWorkerLabels.
	runtimeRes := report.Results[1]
	if !runtimeRes.Dispatched || runtimeRes.SkippedDocsOnly {
		t.Fatalf("PR #11 should have dispatched: %+v", runtimeRes)
	}
	if runtimeRes.CheckRun.Status != CheckStatusCompleted || runtimeRes.CheckRun.Conclusion != ConclusionSuccess {
		t.Fatalf("PR #11 final check run = %+v, want completed/success", runtimeRes.CheckRun)
	}

	if len(disp.requests) != 1 {
		t.Fatalf("dispatch count = %d, want 1", len(disp.requests))
	}
	req := disp.requests[0]
	wantLabels := map[string]struct {
		val  string
		comp string
	}{
		"deploy_env":               {"prod", ComparatorEqual},
		"nested":                   {"true", ComparatorEqual},
		"backend":                  {"smolvm", ComparatorEqual},
		"pack_homelab_smolmachine": {"true", ComparatorEqual},
		"baseline_ci_master":       {"compat-hash-99", ComparatorEqual},
		"pressure_gate_open":       {"true", ComparatorEqual},
	}
	for k, want := range wantLabels {
		got, ok := req.DesiredWorkerLabels[k]
		if !ok || !got.Required || got.StrValue == nil || *got.StrValue != want.val || got.Comparator != want.comp || got.Weight != 0 {
			t.Fatalf("DesiredWorkerLabels[%q] = %+v, want required str=%q comp=%q weight=0", k, got, want.val, want.comp)
		}
	}
	wantSoft := map[string]struct {
		val    int32
		weight int32
	}{
		"cpu":     {PreferredMinCPU, PreferredMinCPUWeight},
		"mem_gib": {PreferredMinMemGiB, PreferredMinMemWeight},
	}
	for k, want := range wantSoft {
		got, ok := req.DesiredWorkerLabels[k]
		if !ok || got.Required || got.IntValue == nil || *got.IntValue != want.val ||
			got.Comparator != ComparatorGreaterThanOrEqual || got.Weight != want.weight {
			t.Fatalf("DesiredWorkerLabels[%q] = %+v, want soft required=false int=%d comp=%q weight=%d",
				k, got, want.val, ComparatorGreaterThanOrEqual, want.weight)
		}
	}

	// Verify least-privilege GitHub App permissions and token caching.
	ghSrv.mu.Lock()
	if ghSrv.tokenCalls != 1 {
		t.Fatalf("expected 1 cached installation token call, got %d", ghSrv.tokenCalls)
	}
	if ghSrv.lastTokenPerm["checks"] != "write" || ghSrv.lastTokenPerm["pull_requests"] != "read" || ghSrv.lastTokenPerm["contents"] != "read" {
		t.Fatalf("unexpected installation token permissions: %+v", ghSrv.lastTokenPerm)
	}
	// Create calls: PR#10 completed/success + PR#11 queued.
	// Update calls: PR#11 in_progress + PR#11 completed/success.
	if len(ghSrv.createCalls) != 2 || len(ghSrv.updateCalls) != 2 {
		t.Fatalf("check run calls = (%d creates, %d updates), want (2, 2)", len(ghSrv.createCalls), len(ghSrv.updateCalls))
	}
	if ghSrv.createCalls[1].Status != CheckStatusQueued || ghSrv.updateCalls[0].Status != CheckStatusInProgress || ghSrv.updateCalls[1].Status != CheckStatusCompleted {
		t.Fatalf("unexpected check run lifecycle transitions: create=%q update0=%q update1=%q",
			ghSrv.createCalls[1].Status, ghSrv.updateCalls[0].Status, ghSrv.updateCalls[1].Status)
	}
	ghSrv.mu.Unlock()

	// Second PollOnce deduplicates both already-seen (repo, pr, head_sha) tuples.
	report2 := poller.PollOnce(t.Context())
	if len(report2.Results) != 0 || len(report2.Errors) != 0 {
		t.Fatalf("expected second poll to deduplicate completely, got %+v", report2)
	}
	if len(disp.requests) != 1 {
		t.Fatalf("dispatch count after dedup = %d, want 1", len(disp.requests))
	}

	// Pushing a new commit SHA on PR #11 triggers a new rehearsal cleanly.
	ghSrv.mu.Lock()
	ghSrv.prsByRepo["acme/infra"][1].HeadSHA = "cccccccccccccccccccccccccccccccccccccccc"
	ghSrv.mu.Unlock()

	report3 := poller.PollOnce(t.Context())
	if len(report3.Results) != 1 || report3.Results[0].HeadSHA != "cccccccccccccccccccccccccccccccccccccccc" {
		t.Fatalf("expected updated head SHA to trigger new run, got %+v", report3)
	}
	if len(disp.requests) != 2 {
		t.Fatalf("dispatch count after new SHA = %d, want 2", len(disp.requests))
	}
}

func TestPollerFailClosedOnDispatchErrorTimeoutAndFilesError(t *testing.T) {
	now := time.Date(2026, 12, 13, 21, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)

	t.Run("dispatch failure marks warm-vm failed closed", func(t *testing.T) {
		ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
		ghSrv.prsByRepo["acme/infra"] = []PullRequest{
			{Number: 20, HeadSHA: "dddddddddddddddddddddddddddddddddddddddd"},
		}
		ghSrv.filesByPR["acme/infra#20"] = []ChangedFile{{Filename: "cmd/main.go"}}

		ghClient, err := NewGitHubAppClient(GitHubAppConfig{
			AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		disp := &fakeDispatcher{err: errors.New("hatchet unavailable")}
		poller, err := NewPoller(PollerConfig{
			DeployEnv:    "prod",
			Repositories: []RepoConfig{{Repository: "acme/infra"}},
			GitHub:       ghClient,
			Dispatcher:   disp,
			Now:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		rep := poller.PollOnce(t.Context())
		if len(rep.Errors) != 1 {
			t.Fatalf("expected 1 error on dispatch failure, got %v", rep.Errors)
		}
		if rep.Results[0].CheckRun.Status != CheckStatusCompleted || rep.Results[0].CheckRun.Conclusion != ConclusionFailure {
			t.Fatalf("expected completed/failure Check Run, got %+v", rep.Results[0].CheckRun)
		}
		// Unpinned baseline uses NOT_EQUAL "" so any healthy cached ci-base matches,
		// paired with baseline_ci_base_state == "fresh".
		lbl := disp.requests[0].DesiredWorkerLabels["baseline_ci_base"]
		if !lbl.Required || lbl.Comparator != ComparatorNotEqual || lbl.StrValue == nil || *lbl.StrValue != "" {
			t.Fatalf("unpinned baseline_ci_base = %+v, want required NOT_EQUAL empty", lbl)
		}
		stateLbl := disp.requests[0].DesiredWorkerLabels["baseline_ci_base_state"]
		if !stateLbl.Required || stateLbl.Comparator != ComparatorEqual || stateLbl.StrValue == nil || *stateLbl.StrValue != BaselineStateFresh {
			t.Fatalf("baseline_ci_base_state = %+v, want required EQUAL fresh", stateLbl)
		}
	})

	t.Run("rehearsal timeout marks warm-vm failed closed", func(t *testing.T) {
		ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
		ghSrv.prsByRepo["acme/infra"] = []PullRequest{
			{Number: 21, HeadSHA: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"},
		}
		ghSrv.filesByPR["acme/infra#21"] = []ChangedFile{{Filename: "nix/host.nix"}}

		ghClient, err := NewGitHubAppClient(GitHubAppConfig{
			AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		disp := &fakeDispatcher{
			waitFn: func(ctx context.Context, _ string) (RehearsalOutcome, error) {
				<-ctx.Done()
				return RehearsalOutcome{}, ctx.Err()
			},
		}
		poller, err := NewPoller(PollerConfig{
			DeployEnv:        "prod",
			Repositories:     []RepoConfig{{Repository: "acme/infra"}},
			RehearsalTimeout: 25 * time.Millisecond,
			GitHub:           ghClient,
			Dispatcher:       disp,
			Waiter:           disp,
			Now:              func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		rep := poller.PollOnce(t.Context())
		if len(rep.Errors) != 1 {
			t.Fatalf("expected timeout error, got %+v", rep)
		}
		if rep.Results[0].CheckRun.Status != CheckStatusCompleted || rep.Results[0].CheckRun.Conclusion != ConclusionFailure {
			t.Fatalf("expected completed/failure Check Run on timeout, got %+v", rep.Results[0].CheckRun)
		}
		if !strings.Contains(rep.Results[0].CheckRun.Output.Title, "timed out") {
			t.Fatalf("expected timeout diagnostic title, got %q", rep.Results[0].CheckRun.Output.Title)
		}
	})

	t.Run("PR files API failure fails closed without skipping", func(t *testing.T) {
		ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
		ghSrv.prsByRepo["acme/infra"] = []PullRequest{
			{Number: 22, HeadSHA: "ffffffffffffffffffffffffffffffffffffffff"},
		}
		ghSrv.filesErrByPR["acme/infra#22"] = http.StatusInternalServerError

		ghClient, err := NewGitHubAppClient(GitHubAppConfig{
			AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		disp := &fakeDispatcher{}
		poller, err := NewPoller(PollerConfig{
			DeployEnv:    "prod",
			Repositories: []RepoConfig{{Repository: "acme/infra"}},
			GitHub:       ghClient,
			Dispatcher:   disp,
			Now:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		rep := poller.PollOnce(t.Context())
		if len(rep.Errors) != 1 {
			t.Fatalf("expected 1 error on PR files failure, got %v", rep.Errors)
		}
		if rep.Results[0].CheckRun.Status != CheckStatusCompleted || rep.Results[0].CheckRun.Conclusion != ConclusionFailure {
			t.Fatalf("expected completed/failure Check Run on PR files API error, got %+v", rep.Results[0].CheckRun)
		}
		if len(disp.requests) != 0 {
			t.Fatalf("expected 0 dispatches when PR files fetch fails, got %d", len(disp.requests))
		}
	})

	t.Run("cross-origin pagination link rejected fail-closed", func(t *testing.T) {
		ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
		ghSrv.failNextLink = true
		ghSrv.prsByRepo["acme/infra"] = []PullRequest{
			{Number: 1, HeadSHA: "1111111111111111111111111111111111111111"},
			{Number: 2, HeadSHA: "2222222222222222222222222222222222222222"},
		}
		ghClient, err := NewGitHubAppClient(GitHubAppConfig{
			AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ghClient.ListOpenPullRequests(t.Context(), "acme/infra"); err == nil {
			t.Fatal("expected hostile cross-origin Link header to fail closed")
		}
	})
}

func TestAuthenticatedRehearseHTTPHandler(t *testing.T) {
	now := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	ghSrv.filesByPR["acme/infra#55"] = []ChangedFile{{Filename: "scripts/vm.sh"}}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	disp := &fakeDispatcher{}
	poller, err := NewPoller(PollerConfig{
		DeployEnv:     "prod",
		Repositories:  []RepoConfig{{Repository: "acme/infra"}},
		GitHub:        ghClient,
		Dispatcher:    disp,
		ControlTokens: []string{"control-plane-bearer-secret"},
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	poller.RegisterRoutes(mux)
	apiSrv := httptest.NewServer(mux)
	t.Cleanup(apiSrv.Close)

	payload := `{"repository":"acme/infra","pr_number":55,"head_sha":"1234567890abcdef1234567890abcdef12345678"}`

	// Missing token -> 401.
	resp, err := http.Post(apiSrv.URL+PathRehearse, "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing bearer status = %d, want 401", resp.StatusCode)
	}

	// Wrong token -> 401.
	reqBad, _ := http.NewRequest(http.MethodPost, apiSrv.URL+PathRehearse, strings.NewReader(payload))
	reqBad.Header.Set("Authorization", "Bearer wrong-token")
	respBad, err := http.DefaultClient.Do(reqBad)
	if err != nil {
		t.Fatal(err)
	}
	_ = respBad.Body.Close()
	if respBad.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad bearer status = %d, want 401", respBad.StatusCode)
	}

	// Valid bearer token -> 202 Accepted + dispatched.
	reqOK, _ := http.NewRequest(http.MethodPost, apiSrv.URL+PathRehearse, strings.NewReader(payload))
	reqOK.Header.Set("Authorization", "Bearer control-plane-bearer-secret")
	reqOK.Header.Set("Content-Type", "application/json")
	respOK, err := http.DefaultClient.Do(reqOK)
	if err != nil {
		t.Fatal(err)
	}
	var out PRResult
	if err := json.NewDecoder(respOK.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusAccepted {
		t.Fatalf("valid trigger status = %d, want 202", respOK.StatusCode)
	}
	if !out.Dispatched || out.Receipt.WorkflowRunID != "wf-run-1" {
		t.Fatalf("unexpected trigger result: %+v", out)
	}

	// Unconfigured repository fails closed with 400.
	unconfPayload := `{"repository":"acme/unknown","pr_number":55,"head_sha":"1234567890abcdef1234567890abcdef12345678"}`
	reqUnconf, _ := http.NewRequest(http.MethodPost, apiSrv.URL+PathRehearse, strings.NewReader(unconfPayload))
	reqUnconf.Header.Set("Authorization", "Bearer control-plane-bearer-secret")
	respUnconf, err := http.DefaultClient.Do(reqUnconf)
	if err != nil {
		t.Fatal(err)
	}
	_ = respUnconf.Body.Close()
	if respUnconf.StatusCode != http.StatusBadRequest {
		t.Fatalf("unconfigured repo status = %d, want 400", respUnconf.StatusCode)
	}
}

func TestHTTPHatchetDispatcher(t *testing.T) {
	var gotBody map[string]any
	var gotAuth string
	var pollCount int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-1/workflow-runs/trigger":
			if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"run":{"metadata":{"id":"run-xyz-1"}}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/workflow-runs/run-xyz-1":
			pollCount++
			w.Header().Set("Content-Type", "application/json")
			if pollCount == 1 {
				_, _ = w.Write([]byte(`{"run":{"status":"RUNNING"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"run":{"status":"COMPLETED","duration":42000,"output":{"conclusion":"success","summary":"warm-vm passed","worker_id":"worker-p1","baseline_hash":"hash-42"}}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/workflow-runs/run-fail-1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"run":{"status":"FAILED","errorMessage":"rehearsal exited 1"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	d, err := NewHTTPHatchetDispatcher(HatchetDispatcherConfig{
		BaseURL:      srv.URL,
		Tenant:       "tenant-1",
		Token:        "hatchet-secret",
		RunURLBase:   "https://hatchet.internal",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	desired, err := BuildDesiredWorkerLabels("prod", DefaultPackName, DefaultBaselineName, "hash-42")
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := d.DispatchCIRehearsal(t.Context(), DispatchRequest{
		Repository:          "acme/infra",
		PRNumber:            7,
		HeadSHA:             "abcdef0123456789abcdef0123456789abcdef01",
		CheckRunID:          101,
		DeployEnv:           "prod",
		Pack:                DefaultPackName,
		Baseline:            DefaultBaselineName,
		BaselineCompatHash:  "hash-42",
		DesiredWorkerLabels: desired,
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer hatchet-secret" {
		t.Fatalf("hatchet auth = %q, want Bearer hatchet-secret", gotAuth)
	}
	if gotBody["workflowName"] != WorkflowName {
		t.Fatalf("workflowName = %v, want %q", gotBody["workflowName"], WorkflowName)
	}
	if !receipt.Accepted || receipt.WorkflowRunID != "run-xyz-1" || receipt.RunURL != "https://hatchet.internal/workflow-runs/run-xyz-1" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	inputMap, _ := gotBody["input"].(map[string]any)
	rawLabels, _ := json.Marshal(inputMap["desired_worker_labels"])
	if !bytes.Contains(rawLabels, []byte(`"pack_homelab_smolmachine"`)) || !bytes.Contains(rawLabels, []byte(`"baseline_ci_base"`)) || !bytes.Contains(rawLabels, []byte(`"baseline_ci_base_state"`)) {
		t.Fatalf("missing pack/baseline labels in trigger payload: %s", string(rawLabels))
	}
	if !bytes.Contains(rawLabels, []byte(`"weight":100`)) || !bytes.Contains(rawLabels, []byte(`"weight":50`)) ||
		!bytes.Contains(rawLabels, []byte(`"GREATER_THAN_OR_EQUAL"`)) {
		t.Fatalf("missing soft weighted cpu/mem_gib labels in trigger payload: %s", string(rawLabels))
	}

	outcome, err := d.WaitCIRehearsal(t.Context(), "run-xyz-1")
	if err != nil {
		t.Fatalf("WaitCIRehearsal success run error: %v", err)
	}
	if outcome.Conclusion != ConclusionSuccess || outcome.WorkerID != "worker-p1" || outcome.BaselineHash != "hash-42" || pollCount < 2 {
		t.Fatalf("unexpected success outcome (polls=%d): %+v", pollCount, outcome)
	}

	failedOutcome, err := d.WaitCIRehearsal(t.Context(), "run-fail-1")
	if err != nil {
		t.Fatalf("WaitCIRehearsal failed run error: %v", err)
	}
	if failedOutcome.Conclusion != ConclusionFailure || failedOutcome.Error != "rehearsal exited 1" {
		t.Fatalf("unexpected failed outcome: %+v", failedOutcome)
	}
}

func TestPollerAsyncWaitCompletesInBackground(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 12, Title: "Async runtime change", HeadSHA: "cccccccccccccccccccccccccccccccccccccccc", HeadRef: "feat/async", BaseRef: "main"},
	}
	ghSrv.filesByPR["acme/infra#12"] = []ChangedFile{{Filename: "cluster/apps/demo.yaml"}}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	release := make(chan struct{})
	done := make(chan struct{})
	disp := &fakeDispatcher{
		waitFn: func(ctx context.Context, runID string) (RehearsalOutcome, error) {
			<-release
			defer close(done)
			return RehearsalOutcome{
				Conclusion: ConclusionSuccess,
				Summary:    "async warm-vm passed",
				RunURL:     "https://hatchet.internal/workflow-runs/" + runID,
			}, nil
		},
	}

	poller, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Waiter:       disp,
		AsyncWait:    true,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// PollOnce must return immediately without blocking on WaitCIRehearsal.
	report := poller.PollOnce(t.Context())
	if len(report.Errors) != 0 || len(report.Results) != 1 || !report.Results[0].Dispatched {
		t.Fatalf("unexpected async PollOnce report: %+v", report)
	}
	if report.Results[0].Outcome != nil {
		t.Fatalf("expected nil immediate Outcome when AsyncWait=true, got %+v", report.Results[0].Outcome)
	}

	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background WaitCIRehearsal")
	}

	// Wait briefly for the final UpdateCheckRun HTTP request to land.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ghSrv.mu.Lock()
		var lastStatus, lastConc string
		for _, cr := range ghSrv.checkRuns {
			lastStatus = cr.Status
			lastConc = cr.Conclusion
		}
		ghSrv.mu.Unlock()
		if lastStatus == CheckStatusCompleted && lastConc == ConclusionSuccess {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("background WaitCIRehearsal did not finalize GitHub Check Run to completed/success")
}

type fakePollLocker struct {
	mu       sync.Mutex
	held     bool
	err      error
	attempts int
	acquired int
	released int
}

func (l *fakePollLocker) TryLock(_ context.Context) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.attempts++
	if l.err != nil {
		return nil, false, l.err
	}
	if l.held {
		return nil, false, nil
	}
	l.held = true
	l.acquired++
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.held = false
		l.released++
	}, true, nil
}

func TestGitHubAppClientListCheckRunsFiltersForeignApps(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	defer ghSrv.server.Close()

	sha := "dddddddddddddddddddddddddddddddddddddddd"
	ghSrv.foreignCheckRuns = []fakeGitHubCheckRun{
		{
			CheckRun: CheckRun{ID: 501, Name: CheckRunName, HeadSHA: sha, Status: CheckStatusQueued},
			Repo:     "acme/infra",
			AppID:    15368, // GitHub Actions
			AppSlug:  "github-actions",
		},
	}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Foreign app's warm-vm Check Run must not appear as our app's Check Run.
	existing, err := ghClient.ListCheckRuns(t.Context(), "acme/infra", sha, CheckRunName)
	if err != nil {
		t.Fatalf("ListCheckRuns: %v", err)
	}
	if len(existing) != 0 {
		t.Fatalf("expected 0 own-app check runs when only github-actions exists, got %+v", existing)
	}

	// Create one check run from our own app and verify it is returned.
	created, err := ghClient.CreateCheckRun(t.Context(), "acme/infra", CheckRunRequest{
		Name:    CheckRunName,
		HeadSHA: sha,
		Status:  CheckStatusInProgress,
	})
	if err != nil {
		t.Fatalf("CreateCheckRun: %v", err)
	}
	existing, err = ghClient.ListCheckRuns(t.Context(), "acme/infra", sha, CheckRunName)
	if err != nil {
		t.Fatalf("ListCheckRuns after create: %v", err)
	}
	if len(existing) != 1 || existing[0].ID != created.ID {
		t.Fatalf("expected own-app check run %d, got %+v", created.ID, existing)
	}
}

func TestPollerDeduplicatesAgainstExistingCheckRunAcrossReplicas(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	defer ghSrv.server.Close()

	sha := "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 19, Title: "Runtime change", HeadSHA: sha, HeadRef: "feat/ha", BaseRef: "main"},
	}
	ghSrv.filesByPR["acme/infra#19"] = []ChangedFile{{Filename: "control-plane/internal/cirehearsal/poller.go"}}
	// Legacy github-actions check run with same name must NOT suppress our initial dispatch.
	ghSrv.foreignCheckRuns = []fakeGitHubCheckRun{
		{
			CheckRun: CheckRun{ID: 601, Name: CheckRunName, HeadSHA: sha, Status: CheckStatusQueued},
			Repo:     "acme/infra",
			AppID:    15368,
			AppSlug:  "github-actions",
		},
	}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	disp := &fakeDispatcher{}
	locker := &fakePollLocker{}

	newReplica := func() *Poller {
		p, pErr := NewPoller(PollerConfig{
			DeployEnv:    "prod",
			Repositories: []RepoConfig{{Repository: "acme/infra"}},
			GitHub:       ghClient,
			Dispatcher:   disp,
			Locker:       locker,
			Now:          func() time.Time { return now },
		})
		if pErr != nil {
			t.Fatal(pErr)
		}
		return p
	}

	replicaA := newReplica()
	replicaB := newReplica()

	repA := replicaA.PollOnce(t.Context())
	if len(repA.Errors) != 0 || len(repA.Results) != 1 || !repA.Results[0].Dispatched {
		t.Fatalf("replicaA PollOnce = %+v, want 1 dispatched result", repA)
	}

	// Replica B has a brand-new empty in-memory seen map (simulating a second HA pod
	// or pod restart), yet must deduplicate against the existing GitHub Check Run.
	repB := replicaB.PollOnce(t.Context())
	if len(repB.Errors) != 0 || len(repB.Results) != 0 {
		t.Fatalf("replicaB PollOnce = %+v, want empty deduplicated report", repB)
	}
	if len(ghSrv.createCalls) != 1 || len(disp.requests) != 1 {
		t.Fatalf("expected exactly 1 check run create and 1 dispatch across both replicas, got creates=%d dispatches=%d",
			len(ghSrv.createCalls), len(disp.requests))
	}

	// Explicit force=true Trigger must still bypass deduplication and create a fresh Check Run.
	forced, err := replicaB.Trigger(t.Context(), TriggerRequest{
		Repository: "acme/infra",
		PRNumber:   19,
		HeadSHA:    sha,
		Force:      true,
	})
	if err != nil {
		t.Fatalf("forced Trigger: %v", err)
	}
	if !forced.Dispatched || forced.Deduplicated {
		t.Fatalf("expected forced trigger to dispatch, got %+v", forced)
	}
	if len(ghSrv.createCalls) != 2 || len(disp.requests) != 2 {
		t.Fatalf("expected 2 check run creates and 2 dispatches after force=true, got creates=%d dispatches=%d",
			len(ghSrv.createCalls), len(disp.requests))
	}
}

func TestPollerPollOnceSerializesAndFailsClosedOnLockErrors(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	defer ghSrv.server.Close()

	sha := "ffffffffffffffffffffffffffffffffffffffff"
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 21, Title: "Lock test", HeadSHA: sha},
	}
	ghSrv.filesByPR["acme/infra#21"] = []ChangedFile{{Filename: "worker-daemon/cmd/worker-daemon/main.go"}}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	disp := &fakeDispatcher{}
	locker := &fakePollLocker{held: true} // another replica currently holds the lock

	poller, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Locker:       locker,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Lock held by another replica -> silent skip with zero GitHub/Hatchet calls.
	rep := poller.PollOnce(t.Context())
	if len(rep.Errors) != 0 || len(rep.Results) != 0 {
		t.Fatalf("expected empty report when lock is held, got %+v", rep)
	}
	if len(ghSrv.createCalls) != 0 || len(disp.requests) != 0 {
		t.Fatalf("expected zero creates/dispatches while lock held")
	}

	// Lock backend error -> fail closed with error reported and zero dispatches.
	locker.err = errors.New("postgres unavailable")
	rep = poller.PollOnce(t.Context())
	if len(rep.Errors) != 1 || !strings.Contains(rep.Errors[0], "poll lock") {
		t.Fatalf("expected poll lock error, got %+v", rep)
	}
	if len(ghSrv.createCalls) != 0 || len(disp.requests) != 0 {
		t.Fatalf("expected zero creates/dispatches on lock backend error")
	}

	// Release lock -> next sweep succeeds and releases lock cleanly.
	locker.err = nil
	locker.held = false
	rep = poller.PollOnce(t.Context())
	if len(rep.Errors) != 0 || len(rep.Results) != 1 || !rep.Results[0].Dispatched {
		t.Fatalf("expected sweep to succeed once lock is free, got %+v", rep)
	}
	if locker.acquired != 1 || locker.released != 1 {
		t.Fatalf("expected acquired=1 released=1, got acquired=%d released=%d", locker.acquired, locker.released)
	}
}

func TestPollerListCheckRunsTransientErrorUnclaimsAndRetries(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	defer ghSrv.server.Close()

	sha := "1234567890abcdef1234567890abcdef12345678"
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 25, Title: "Retry check", HeadSHA: sha},
	}
	ghSrv.filesByPR["acme/infra#25"] = []ChangedFile{{Filename: "deploy/cluster.yaml"}}
	ghSrv.listCheckRunsErr = http.StatusBadGateway

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	disp := &fakeDispatcher{}
	poller, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// First sweep encounters 502 listing existing Check Runs -> must NOT create a check run,
	// and must unclaim so the subsequent sweep retries cleanly.
	rep1 := poller.PollOnce(t.Context())
	if len(rep1.Errors) != 1 || len(ghSrv.createCalls) != 0 || len(disp.requests) != 0 {
		t.Fatalf("expected 1 error and 0 dispatches on list 502, got rep=%+v creates=%d dispatches=%d",
			rep1, len(ghSrv.createCalls), len(disp.requests))
	}

	ghSrv.mu.Lock()
	ghSrv.listCheckRunsErr = 0
	ghSrv.mu.Unlock()

	rep2 := poller.PollOnce(t.Context())
	if len(rep2.Errors) != 0 || len(rep2.Results) != 1 || !rep2.Results[0].Dispatched {
		t.Fatalf("expected retry sweep to succeed after list recovers, got %+v", rep2)
	}
}

func TestPollerStreamsLiveProgressAndHatchetLogsToCheckRun(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	sha := "abcdef1234567890abcdef1234567890abcdef12"
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 483, HeadSHA: sha, BaseRef: "master", HeadRef: "feat/phase1"},
	}
	ghSrv.filesByPR["acme/infra#483"] = []ChangedFile{
		{Filename: "lib/k8s/infra/otel-collector/deployment.yaml"},
	}

	var statusCalls int
	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/workflow-runs/trigger"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"run":{"metadata":{"id":"run-live-1"}}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/workflow-runs/run-live-1":
			statusCalls++
			if statusCalls == 1 {
				_, _ = w.Write([]byte(`{"run":{"status":"RUNNING"},"tasks":[{"taskExternalId":"task-live-1","status":"RUNNING","workerId":"worker-nested-1"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"run":{"status":"COMPLETED","duration":125000,"output":{"conclusion":"success","summary":"warm-vm passed","worker_id":"worker-nested-1"}}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/tasks/task-live-1/logs":
			_, _ = w.Write([]byte(`{"rows":[{"message":"[00:01:02Z] wakeup: cluster ready"},{"message":"PASS: steady-state base RAM within budget"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer hatchetSrv.Close()

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	disp, err := NewHTTPHatchetDispatcher(HatchetDispatcherConfig{
		BaseURL:      hatchetSrv.URL,
		Tenant:       "tenant-1",
		Token:        "hatchet-tok",
		RunURLBase:   "https://hatchet.example.test",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	poller, err := NewPoller(PollerConfig{
		DeployEnv:        "prod",
		Repositories:     []RepoConfig{{Repository: "acme/infra"}},
		GitHub:           ghClient,
		Dispatcher:       disp,
		Waiter:           disp,
		ProgressInterval: time.Millisecond,
		Now:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	rep := poller.PollOnce(t.Context())
	if len(rep.Errors) != 0 || len(rep.Results) != 1 || !rep.Results[0].Dispatched {
		t.Fatalf("PollOnce = %+v, want 1 dispatched success", rep)
	}

	ghSrv.mu.Lock()
	updates := append([]CheckRunRequest(nil), ghSrv.updateCalls...)
	ghSrv.mu.Unlock()

	foundLiveLog := false
	foundCompleted := false
	for _, u := range updates {
		if u.Status == CheckStatusInProgress && u.Output != nil && strings.Contains(u.Output.Text, "wakeup: cluster ready") {
			foundLiveLog = true
			if u.DetailsURL != "https://hatchet.example.test/workflow-runs/run-live-1" {
				t.Fatalf("progress DetailsURL = %q, want hatchet run URL", u.DetailsURL)
			}
			if !strings.Contains(u.Output.Title, "worker-nested-1") {
				t.Fatalf("progress Title = %q, want worker name", u.Output.Title)
			}
		}
		if u.Status == CheckStatusCompleted && u.Conclusion == ConclusionSuccess {
			foundCompleted = true
			if u.DetailsURL != "https://hatchet.example.test/workflow-runs/run-live-1" {
				t.Fatalf("completed DetailsURL = %q, want hatchet run URL", u.DetailsURL)
			}
		}
	}
	if !foundLiveLog {
		t.Fatalf("expected intermediate in_progress CheckRun update with live Hatchet log tail; updates=%+v", updates)
	}
	if !foundCompleted {
		t.Fatalf("expected final completed/success CheckRun update; updates=%+v", updates)
	}
}

func TestPollerAutoRedispatchesOnceOnRatchetApprovedLabel(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	sha := "11223344556677889900aabbccddeeff00112233"
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 483, HeadSHA: sha, BaseRef: "master", HeadRef: "feat/phase1"},
	}
	ghSrv.filesByPR["acme/infra#483"] = []ChangedFile{
		{Filename: "homelab/rehearsal_budget.py"},
	}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	disp := &fakeDispatcher{
		waitFn: func(_ context.Context, runID string) (RehearsalOutcome, error) {
			return RehearsalOutcome{
				Conclusion: ConclusionFailure,
				Summary:    "ratchet-guard: missing ratchet-approved label",
				RunURL:     "https://hatchet.internal/workflow-runs/" + runID,
			}, nil
		},
	}
	poller, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Waiter:       disp,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Initial sweep fails without ratchet-approved label.
	rep1 := poller.PollOnce(t.Context())
	if len(rep1.Errors) != 0 || len(rep1.Results) != 1 || !rep1.Results[0].Dispatched {
		t.Fatalf("rep1 = %+v, want initial dispatch", rep1)
	}
	if rep1.Results[0].CheckRun.Conclusion != ConclusionFailure {
		t.Fatalf("rep1 conclusion = %q, want failure", rep1.Results[0].CheckRun.Conclusion)
	}

	// 2. Without label, next sweep deduplicates cleanly.
	rep2 := poller.PollOnce(t.Context())
	if len(rep2.Results) != 0 || len(disp.requests) != 1 {
		t.Fatalf("rep2 should deduplicate without label: rep2=%+v dispatches=%d", rep2, len(disp.requests))
	}

	// 3. Human stamps `ratchet-approved` label -> next sweep auto-redispatches once!
	ghSrv.mu.Lock()
	ghSrv.prsByRepo["acme/infra"][0].Labels = []string{ApprovalLabel}
	ghSrv.mu.Unlock()

	// Even on a brand-new HA replica (empty in-memory seen map), it must auto-redispatch once.
	replicaB, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Waiter:       disp,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	// Keep failure outcome to verify we NEVER infinite-loop even if the approved retry fails too!
	rep3 := replicaB.PollOnce(t.Context())
	if len(rep3.Errors) != 0 || len(rep3.Results) != 1 || !rep3.Results[0].Dispatched {
		t.Fatalf("rep3 = %+v, want 1 auto-redispatch after ratchet-approved label", rep3)
	}
	if len(disp.requests) != 2 {
		t.Fatalf("dispatches = %d, want 2", len(disp.requests))
	}
	if rep3.Results[0].CheckRun.Output == nil || !strings.Contains(rep3.Results[0].CheckRun.Output.Text, ApprovalLabelMarker) {
		t.Fatalf("expected approval marker in retry CheckRun output, got %+v", rep3.Results[0].CheckRun.Output)
	}

	// 4. Subsequent sweep on a fresh replica sees the approval marker and must NOT re-dispatch again!
	replicaC, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Waiter:       disp,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	rep4 := replicaC.PollOnce(t.Context())
	if len(rep4.Results) != 0 || len(disp.requests) != 2 {
		t.Fatalf("rep4 must NOT loop after approved retry: rep4=%+v dispatches=%d", rep4, len(disp.requests))
	}
}

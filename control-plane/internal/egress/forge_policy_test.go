package egress

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newForgePolicyHarness(t *testing.T) *forgeHarness {
	t.Helper()
	fh := &forgeHarness{dir: filepath.Join(t.TempDir(), "forge"), nonos: map[string]*forgeNono{}}
	fh.harness = newHarnessWith(t, func(h *harness, cfg *Config) {
		h.nono.allowProfile(t, kitProfile)
		certPath, keyPath := writeTestCAPEM(t, h.ca)
		cfg.ForgeTokens = &ForgeTokens{
			Nono:    "nono",
			CACert:  certPath,
			CAKey:   keyPath,
			Dir:     fh.dir,
			Capture: []string{"cp-egress", CredentialCommand},
		}
	})
	fh.g.forge.start = fh.start
	return fh
}

func (fh *forgeHarness) doReq(egressToken, method, rawURL, owner, body string) (int, string) {
	fh.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, rawURL, rd)
	if err != nil {
		fh.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer sortie-credential-github-"+owner)
	resp, err := fh.agent(egressToken).Do(req)
	if err != nil {
		fh.t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, string(b)
}

// execution-state-and-sandboxes#Multi-repo sandboxes seed sibling repositories
// with strict per-repo read/write enforcement, scenario:
// Push or API write to a read-only sibling repository fails closed under the same GitHub owner.
func TestForgePerRepoEnforcementSameOwnerMixedRORW(t *testing.T) {
	fh := newForgePolicyHarness(t)

	reg := ForgeRegistration{
		Job:     "ONS-MULTI-1",
		Attempt: 1,
		Repositories: []ForgeRepository{
			{
				Repository:  "ortusnova/homelab",
				Access:      ForgeAccessRead,
				Permissions: map[string]string{"contents": "read", "metadata": "read"},
				Token:       "ghs_ro_homelab_secret",
			},
			{
				Repository:  "ortusnova/homelab-estate",
				Access:      ForgeAccessWrite,
				Permissions: map[string]string{"contents": "write", "pull_requests": "write"},
				Token:       "ghs_rw_estate_secret",
			},
		},
	}
	if st := fh.send(http.MethodPost, "", reg, controlToken); st != http.StatusNoContent {
		t.Fatalf("register multi-repo attempt: %d, want 204", st)
	}
	tok := fh.sortie.mint("ONS-MULTI-1", Flow)

	// 1. Authorized read operations on RO sibling ortusnova/homelab receive ONLY its RO token.
	allowedCases := []struct {
		name, method, url, want string
	}{
		{"RO git info/refs upload-pack", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?service=git-upload-pack", basicOf("ghs_ro_homelab_secret")},
		{"RO git POST upload-pack", http.MethodPost, "https://github.com/ortusnova/homelab.git/git-upload-pack", basicOf("ghs_ro_homelab_secret")},
		{"RO API GET contents", http.MethodGet, "https://api.github.com/repos/ortusnova/homelab/contents/lib/fleet-baseline/check.py", "Bearer ghs_ro_homelab_secret"},
		{"RO API HEAD repo", http.MethodHead, "https://api.github.com/repos/ortusnova/homelab", ""},
		// 2. Authorized read and write operations on RW repo ortusnova/homelab-estate receive ONLY its RW token.
		{"RW git info/refs receive-pack", http.MethodGet, "https://github.com/ortusnova/homelab-estate.git/info/refs?service=git-receive-pack", basicOf("ghs_rw_estate_secret")},
		{"RW git POST receive-pack", http.MethodPost, "https://github.com/ortusnova/homelab-estate.git/git-receive-pack", basicOf("ghs_rw_estate_secret")},
		{"RW API GET contents", http.MethodGet, "https://api.github.com/repos/ortusnova/homelab-estate/contents/README.md", "Bearer ghs_rw_estate_secret"},
		{"RW API POST pulls", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab-estate/pulls", "Bearer ghs_rw_estate_secret"},
		{"RW API PUT contents", http.MethodPut, "https://api.github.com/repos/ortusnova/homelab-estate/contents/test.txt", "Bearer ghs_rw_estate_secret"},
		{"RW API PUT pull merge", http.MethodPut, "https://api.github.com/repos/ortusnova/homelab-estate/pulls/12/merge", "Bearer ghs_rw_estate_secret"},
	}
	for _, tc := range allowedCases {
		st, got := fh.doReq(tok, tc.method, tc.url, "ortusnova", "")
		if st != http.StatusOK {
			t.Errorf("%s: status = %d body=%q, want 200", tc.name, st, got)
			continue
		}
		if tc.method != http.MethodHead && got != tc.want {
			t.Errorf("%s: upstream auth = %q, want %q", tc.name, got, tc.want)
		}
	}

	// 3. Refused operations: RO git-receive-pack, RO API write mutations, undeclared same-owner repo,
	//    ungranted permission scopes on RW repo, non-repo API paths, and path traversal tricks.
	refusedCases := []struct {
		name, method, url, wantCode string
	}{
		{"RO git info/refs receive-pack", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?service=git-receive-pack", "read_only_repository"},
		{"RO git info/refs receive-pack uppercase", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?service=GIT-RECEIVE-PACK", "read_only_repository"},
		{"RO git info/refs receive-pack url-encoded", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?service=git-%72eceive-pack", "read_only_repository"},
		{"RO git info/refs receive-pack uppercase key", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?SERVICE=git-%72eceive-pack", "read_only_repository"},
		{"RO git info/refs semicolon smuggling", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?foo=1;service=git-%72eceive-pack", "read_only_repository"},
		{"RO git info/refs unknown service", http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?service=git-unknown", "read_only_repository"},
		{"RO git POST receive-pack", http.MethodPost, "https://github.com/ortusnova/homelab.git/git-receive-pack", "read_only_repository"},
		{"RO git POST arbitrary mutation", http.MethodPost, "https://github.com/ortusnova/homelab.git/objects/push", "read_only_repository"},
		{"RO API POST pulls", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab/pulls", "read_only_repository"},
		{"RO API PUT contents", http.MethodPut, "https://api.github.com/repos/ortusnova/homelab/contents/README.md", "read_only_repository"},
		{"RO API PATCH issue", http.MethodPatch, "https://api.github.com/repos/ortusnova/homelab/issues/1", "read_only_repository"},
		{"RO API DELETE git ref", http.MethodDelete, "https://api.github.com/repos/ortusnova/homelab/git/refs/heads/main", "read_only_repository"},
		{"RW API ungranted actions write", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab-estate/actions/workflows/ci.yml/dispatches", "insufficient_permission"},
		{"RW API ungranted issues write", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab-estate/issues", "insufficient_permission"},
		{"RW API ungranted hooks admin write", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab-estate/hooks", "insufficient_permission"},
		{"RW API ungranted branch protection write", http.MethodPut, "https://api.github.com/repos/ortusnova/homelab-estate/branches/main/protection", "insufficient_permission"},
		{"RW API ungranted actions secrets write", http.MethodPut, "https://api.github.com/repos/ortusnova/homelab-estate/actions/secrets/DEPLOY_KEY", "insufficient_permission"},
		{"undeclared same-owner git read", http.MethodGet, "https://github.com/ortusnova/other-repo.git/info/refs?service=git-upload-pack", "undeclared_repository"},
		{"undeclared same-owner git push", http.MethodPost, "https://github.com/ortusnova/other-repo.git/git-receive-pack", "undeclared_repository"},
		{"undeclared same-owner API read", http.MethodGet, "https://api.github.com/repos/ortusnova/other-repo/contents/README.md", "undeclared_repository"},
		{"undeclared same-owner API write", http.MethodPost, "https://api.github.com/repos/ortusnova/other-repo/pulls", "undeclared_repository"},
		{"non-repo graphql mutation", http.MethodPost, "https://api.github.com/graphql", "undeclared_repository"},
		{"non-repo orgs endpoint", http.MethodGet, "https://api.github.com/orgs/ortusnova/repos", "undeclared_repository"},
		{"encoded path traversal escape", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab-estate/%2e%2e/homelab/pulls", "invalid_path"},
		{"encoded slash traversal escape", http.MethodPost, "https://api.github.com/repos/ortusnova/homelab-estate%2f..%2fhomelab/pulls", "invalid_path"},
	}
	for _, tc := range refusedCases {
		st, body := fh.doReq(tok, tc.method, tc.url, "ortusnova", "{}")
		if st != http.StatusForbidden {
			t.Errorf("%s: status = %d body=%q, want 403 Forbidden", tc.name, st, body)
			continue
		}
		if strings.Contains(body, "ghs_") {
			t.Errorf("%s: refusal body leaked raw token: %q", tc.name, body)
		}
		var errObj map[string]any
		if err := json.Unmarshal([]byte(body), &errObj); err != nil {
			t.Errorf("%s: refusal body not JSON: %v (%q)", tc.name, err, body)
			continue
		}
		if errObj["error"] != tc.wantCode {
			t.Errorf("%s: error code = %v, want %q (body=%q)", tc.name, errObj["error"], tc.wantCode, body)
		}
	}

	// 4. Verify Host header mismatch and HTTP method override headers fail closed.
	hostMismatchReq, err := http.NewRequest(http.MethodGet, "https://github.com/ortusnova/homelab.git/info/refs?service=git-upload-pack", nil)
	if err != nil {
		t.Fatal(err)
	}
	hostMismatchReq.Host = "api.github.com"
	hostMismatchReq.Header.Set("Authorization", "Bearer sortie-credential-github-ortusnova")
	resp, err := fh.agent(tok).Do(hostMismatchReq)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "invalid_host") {
		t.Errorf("mismatched Host header = (%d, %q), want 403 invalid_host", resp.StatusCode, string(body))
	}

	overrideReq, err := http.NewRequest(http.MethodGet, "https://api.github.com/repos/ortusnova/homelab/contents/README.md", nil)
	if err != nil {
		t.Fatal(err)
	}
	overrideReq.Header.Set("Authorization", "Bearer sortie-credential-github-ortusnova")
	overrideReq.Header.Set("X-HTTP-Method-Override", "DELETE")
	resp2, err := fh.agent(tok).Do(overrideReq)
	if err != nil {
		t.Fatal(err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden || !strings.Contains(string(body2), "method_override_forbidden") {
		t.Errorf("method override header = (%d, %q), want 403 method_override_forbidden", resp2.StatusCode, string(body2))
	}

	// Verify zero raw forge tokens ever appear in control-plane logs.
	if log := fh.log.String(); strings.Contains(log, "ghs_") {
		t.Errorf("gate log leaked raw forge token:\n%s", log)
	}
}

func TestForgePerRepoEnforcementWithSharedOwnerToken(t *testing.T) {
	fh := newForgePolicyHarness(t)

	// Single owner token paired with per-repo RO/RW declarations must still
	// strictly block writes to the RO repo and all access to undeclared repos.
	reg := ForgeRegistration{
		Job:     "ONS-SHARED-1",
		Attempt: 1,
		Tokens:  map[string]string{"ortusnova": "ghs_shared_owner_token"},
		Repositories: []ForgeRepository{
			{Repository: "ortusnova/homelab", Access: ForgeAccessRead},
			{Repository: "ortusnova/homelab-estate", Access: ForgeAccessWrite},
		},
	}
	if st := fh.send(http.MethodPost, "", reg, controlToken); st != http.StatusNoContent {
		t.Fatalf("register shared-owner multi-repo attempt: %d, want 204", st)
	}
	tok := fh.sortie.mint("ONS-SHARED-1", Flow)

	if st, got := fh.doReq(tok, http.MethodGet, "https://api.github.com/repos/ortusnova/homelab/contents/README.md", "ortusnova", ""); st != http.StatusOK || got != "Bearer ghs_shared_owner_token" {
		t.Fatalf("RO GET: %d %q, want 200 Bearer ghs_shared_owner_token", st, got)
	}
	if st, body := fh.doReq(tok, http.MethodPost, "https://github.com/ortusnova/homelab.git/git-receive-pack", "ortusnova", ""); st != http.StatusForbidden {
		t.Fatalf("RO git push with shared owner token: %d %q, want 403", st, body)
	}
	if st, body := fh.doReq(tok, http.MethodPut, "https://api.github.com/repos/ortusnova/homelab/contents/x", "ortusnova", "{}"); st != http.StatusForbidden {
		t.Fatalf("RO API PUT with shared owner token: %d %q, want 403", st, body)
	}
	if st, body := fh.doReq(tok, http.MethodGet, "https://api.github.com/repos/ortusnova/undeclared/contents/x", "ortusnova", ""); st != http.StatusForbidden {
		t.Fatalf("undeclared repo GET with shared owner token: %d %q, want 403", st, body)
	}
	if st, body := fh.doReq(tok, http.MethodGet, "https://api.github.com/repos/otherorg/undeclared/contents/x", "otherorg", ""); st != http.StatusForbidden {
		t.Fatalf("undeclared other-owner repo GET: %d %q, want 403", st, body)
	}
	if st, got := fh.doReq(tok, http.MethodPost, "https://github.com/ortusnova/homelab-estate.git/git-receive-pack", "ortusnova", ""); st != http.StatusOK || got != basicOf("ghs_shared_owner_token") {
		t.Fatalf("RW git push: %d %q, want 200 basic token", st, got)
	}
}

func TestForgePerRepoValidationAndRestoreAndCleanup(t *testing.T) {
	fh := newForgePolicyHarness(t)

	invalidRegs := map[string]ForgeRegistration{
		"contradictory read with write permission": {
			Job: "ONS-BAD", Attempt: 1,
			Repositories: []ForgeRepository{{
				Repository: "ortusnova/homelab", Access: ForgeAccessRead,
				Permissions: map[string]string{"contents": "write"},
				Token:       "ghs_x",
			}},
		},
		"contradictory write with read-only permissions": {
			Job: "ONS-BAD", Attempt: 1,
			Repositories: []ForgeRepository{{
				Repository: "ortusnova/homelab", Access: ForgeAccessWrite,
				Permissions: map[string]string{"contents": "read"},
				Token:       "ghs_x",
			}},
		},
		"missing token for repo and owner": {
			Job: "ONS-BAD", Attempt: 1,
			Tokens:       map[string]string{"other": "ghs_other"},
			Repositories: []ForgeRepository{{Repository: "ortusnova/homelab", Access: ForgeAccessRead}},
		},
		"duplicate repository case-insensitive": {
			Job: "ONS-BAD", Attempt: 1,
			Tokens: map[string]string{"ortusnova": "ghs_o"},
			Repositories: []ForgeRepository{
				{Repository: "ortusnova/homelab", Access: ForgeAccessRead},
				{Repository: "OrtusNova/HomeLab", Access: ForgeAccessWrite},
			},
		},
		"invalid repository format": {
			Job: "ONS-BAD", Attempt: 1,
			Tokens:       map[string]string{"ortusnova": "ghs_o"},
			Repositories: []ForgeRepository{{Repository: "ortusnova/../escape", Access: ForgeAccessRead}},
		},
		"invalid access value": {
			Job: "ONS-BAD", Attempt: 1,
			Tokens:       map[string]string{"ortusnova": "ghs_o"},
			Repositories: []ForgeRepository{{Repository: "ortusnova/homelab", Access: "admin"}},
		},
	}
	for name, reg := range invalidRegs {
		if st := fh.send(http.MethodPost, "", reg, controlToken); st != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", name, st)
		}
	}

	// Register a valid per-repo attempt, simulate gate restart, verify policy survives restore, then unregister cleanly.
	valid := ForgeRegistration{
		Job:     "ONS-RESTORE",
		Attempt: 1,
		Repositories: []ForgeRepository{
			{Repository: "ortusnova/homelab", Access: ForgeAccessRead, Token: "ghs_ro_restore"},
			{Repository: "ortusnova/homelab-estate", Access: ForgeAccessWrite, Token: "ghs_rw_restore"},
		},
	}
	if st := fh.send(http.MethodPost, "", valid, controlToken); st != http.StatusNoContent {
		t.Fatalf("register restore attempt: %d, want 204", st)
	}
	// Direct Credential check: undeclared repo and non-repo scope fail closed even at capture level.
	attemptDir := fh.g.forge.reg["ONS-RESTORE#1"].dir
	var buf bytes.Buffer
	if err := Credential(attemptDir, "bearer", "ortusnova/undeclared", &buf); err == nil {
		t.Errorf("Credential granted token for undeclared repo: %q", buf.String())
	}
	if err := Credential(attemptDir, "bearer", "graphql", &buf); err == nil {
		t.Errorf("Credential granted token for non-repo scope: %q", buf.String())
	}
	buf.Reset()
	if err := Credential(attemptDir, "bearer", "ortusnova/homelab", &buf); err != nil || buf.String() != "ghs_ro_restore" {
		t.Errorf("Credential for homelab = (%q, %v), want ghs_ro_restore", buf.String(), err)
	}

	// Restart forge registry and verify restored policy still refuses RO push and allows RW push.
	fh.g.forge.close()
	f2, err := newForge(fh.g.forge.cfg, fh.nono.pass, slog.New(slog.NewTextHandler(fh.log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	f2.start = fh.start
	f2.restore(time.Now())
	fh.g.forge = f2

	tok := fh.sortie.mint("ONS-RESTORE", Flow)
	if st, body := fh.doReq(tok, http.MethodPost, "https://github.com/ortusnova/homelab.git/git-receive-pack", "ortusnova", ""); st != http.StatusForbidden {
		t.Fatalf("after restore, RO push = %d %q, want 403", st, body)
	}
	if st, got := fh.doReq(tok, http.MethodPost, "https://github.com/ortusnova/homelab-estate.git/git-receive-pack", "ortusnova", ""); st != http.StatusOK || got != basicOf("ghs_rw_restore") {
		t.Fatalf("after restore, RW push = %d %q, want 200 rw token", st, got)
	}

	// Concurrent -race safety under simultaneous RO/RW requests and token refresh.
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if st, _ := fh.doReq(tok, http.MethodPost, "https://github.com/ortusnova/homelab.git/git-receive-pack", "ortusnova", ""); st != http.StatusForbidden {
				t.Errorf("concurrent RO push = %d, want 403", st)
			}
			if st, _ := fh.doReq(tok, http.MethodGet, "https://api.github.com/repos/ortusnova/homelab/contents/README.md", "ortusnova", ""); st != http.StatusOK {
				t.Errorf("concurrent RO GET = %d, want 200", st)
			}
		})
	}
	wg.Go(func() {
		refreshed := valid
		refreshed.Repositories = []ForgeRepository{
			{Repository: "ortusnova/homelab", Access: ForgeAccessRead, Token: "ghs_ro_refreshed"},
			{Repository: "ortusnova/homelab-estate", Access: ForgeAccessWrite, Token: "ghs_rw_refreshed"},
		}
		if st := fh.send(http.MethodPost, "", refreshed, controlToken); st != http.StatusNoContent {
			t.Errorf("concurrent refresh = %d, want 204", st)
		}
	})
	wg.Wait()

	// Unregister removes all token files and policy.json cleanly.
	if st := fh.send(http.MethodDelete, "?job=ONS-RESTORE&attempt=1", nil, controlToken); st != http.StatusNoContent {
		t.Fatalf("unregister: %d, want 204", st)
	}
	if entries, _ := os.ReadDir(fh.dir); len(entries) != 0 {
		t.Fatalf("forge dir still contains %d entries after unregister", len(entries))
	}
}

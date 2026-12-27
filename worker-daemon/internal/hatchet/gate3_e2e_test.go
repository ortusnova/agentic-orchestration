package hatchet_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

// gate3TokenGrant models an attempt token issued by ao-control's
// /api/v1/tokens/mint endpoint and returned by /api/v1/tokens/introspect.
type gate3TokenGrant struct {
	Token        string `json:"token"`
	Job          string `json:"job"`
	Attempt      int    `json:"attempt"`
	Flow         string `json:"flow"`
	WorkstreamID string `json:"workstream_id"`
	WorkClass    string `json:"workclass"`
	MaxRequests  int    `json:"max_requests"`
	Active       bool   `json:"active"`
	Revoked      bool   `json:"-"`
}

// gate3ControlPlane implements the real ao-control HTTP wire
// contracts for /api/v1/tokens/{mint,introspect,revoke,forge-token},
// /api/v1/bundles/{key}, and /api/v1/checkpoints/{key} with disk-backed
// storage and strict X-Content-SHA256 verification.
type gate3ControlPlane struct {
	server       *httptest.Server
	controlToken string
	storageDir   string

	mu            sync.Mutex
	tokens        map[string]*gate3TokenGrant
	introspected  int
	bundlePuts    int
	bundleGets    int
	checkpointPut int
	checkpointGet int
	reviewCalls   int
	tokenSeq      int
}

func newGate3ControlPlane(t *testing.T, controlToken string) *gate3ControlPlane {
	t.Helper()
	s := &gate3ControlPlane{
		controlToken: controlToken,
		storageDir:   t.TempDir(),
		tokens:       map[string]*gate3TokenGrant{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/tokens/mint", s.handleMint)
	mux.HandleFunc("/api/v1/tokens/introspect", s.handleIntrospect)
	mux.HandleFunc("/api/v1/tokens/revoke", s.handleRevoke)
	mux.HandleFunc("/api/v1/tokens/forge-token", s.handleForgeToken)
	mux.HandleFunc(cp.BundlesPrefix, func(w http.ResponseWriter, r *http.Request) {
		s.handleStorage(w, r, cp.BundleNamespaceBundles, cp.BundlesPrefix)
	})
	mux.HandleFunc(cp.CheckpointsPrefix, func(w http.ResponseWriter, r *http.Request) {
		s.handleStorage(w, r, cp.BundleNamespaceCheckpoints, cp.CheckpointsPrefix)
	})
	mux.HandleFunc(engineering.DefaultGatewayChatPath, s.handleReviewChat)
	s.server = httptest.NewServer(mux)
	t.Cleanup(s.server.Close)
	return s
}

func (s *gate3ControlPlane) bearerToken(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		return ""
	}
	return strings.TrimSpace(auth[len("bearer "):])
}

func (s *gate3ControlPlane) isAuthorizedControl(r *http.Request) bool {
	return s.bearerToken(r) == s.controlToken
}

func (s *gate3ControlPlane) isAuthorizedStorage(r *http.Request) bool {
	tok := s.bearerToken(r)
	if tok == "" {
		return false
	}
	if tok == s.controlToken {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.tokens[tok]
	return ok && g.Active && !g.Revoked
}

func (s *gate3ControlPlane) handleMint(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.isAuthorizedControl(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var req struct {
		Job          string `json:"job"`
		Attempt      int    `json:"attempt"`
		Flow         string `json:"flow"`
		WorkstreamID string `json:"workstream_id"`
		WorkClass    string `json:"workclass"`
		MaxRequests  int    `json:"max_requests"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.tokenSeq++
	tok := fmt.Sprintf("ao-att-%04d", s.tokenSeq)
	grant := &gate3TokenGrant{
		Token:        tok,
		Job:          req.Job,
		Attempt:      req.Attempt,
		Flow:         req.Flow,
		WorkstreamID: req.WorkstreamID,
		WorkClass:    req.WorkClass,
		MaxRequests:  req.MaxRequests,
		Active:       true,
	}
	s.tokens[tok] = grant
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(grant)
}

func (s *gate3ControlPlane) handleIntrospect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.isAuthorizedControl(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.introspected++
	g, ok := s.tokens[strings.TrimSpace(req.Token)]
	var copyGrant gate3TokenGrant
	active := ok && g.Active && !g.Revoked
	if active {
		copyGrant = *g
	}
	s.mu.Unlock()
	if !active {
		http.Error(w, "token inactive or unknown", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(copyGrant)
}

func (s *gate3ControlPlane) handleRevoke(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.isAuthorizedControl(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if g, ok := s.tokens[strings.TrimSpace(req.Token)]; ok {
		g.Revoked = true
		g.Active = false
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *gate3ControlPlane) handleForgeToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.isAuthorizedControl(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var req struct {
		Token      string `json:"token"`
		Repository string `json:"repository"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	g, ok := s.tokens[strings.TrimSpace(req.Token)]
	active := ok && g.Active && !g.Revoked
	s.mu.Unlock()
	if !active {
		http.Error(w, "token inactive", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"forge_token": "ghs_ephemeral_scoped_" + g.Job,
		"repository":  req.Repository,
	})
}

func (s *gate3ControlPlane) handleReviewChat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.isAuthorizedStorage(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var req struct {
		Model string `json:"model"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if req.Model != engineering.DefaultAdversarialReviewModel {
		http.Error(w, "unexpected review model alias: "+req.Model, http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.reviewCalls++
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":    "rev-gate3-001",
		"model": req.Model,
		"choices": []map[string]any{
			{
				"message": map[string]any{
					"role":    "assistant",
					"content": `{"passed":true,"summary":"cross-model adversarial review passed","findings":[]}`,
				},
			},
		},
	})
}

func (s *gate3ControlPlane) handleStorage(w http.ResponseWriter, r *http.Request, ns cp.BundleNamespace, prefix string) {
	if !s.isAuthorizedStorage(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	rawKey := strings.TrimPrefix(r.URL.Path, prefix)
	cleanKey, err := cp.SanitizeBundleKey(rawKey)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	diskPath := filepath.Join(s.storageDir, string(ns), filepath.FromSlash(cleanKey))
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sum := sha256.Sum256(data)
		digest := hex.EncodeToString(sum[:])
		if want := strings.ToLower(strings.TrimSpace(r.Header.Get(cp.HeaderContentSHA256))); want != "" && want != digest {
			http.Error(w, "sha256 mismatch", http.StatusUnprocessableEntity)
			return
		}
		if err := os.MkdirAll(filepath.Dir(diskPath), 0o700); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := os.WriteFile(diskPath, data, 0o600); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		s.mu.Lock()
		if ns == cp.BundleNamespaceBundles {
			s.bundlePuts++
		} else {
			s.checkpointPut++
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(cp.HeaderContentSHA256, digest)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(cp.BundleObjectMeta{
			Namespace:   ns,
			Key:         cleanKey,
			Size:        int64(len(data)),
			SHA256:      digest,
			ContentType: r.Header.Get("Content-Type"),
			UpdatedAt:   time.Now().UTC(),
		})
	case http.MethodGet, http.MethodHead:
		data, err := os.ReadFile(diskPath) // #nosec G304 -- sanitized key under test tempdir
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		sum := sha256.Sum256(data)
		digest := hex.EncodeToString(sum[:])
		s.mu.Lock()
		if ns == cp.BundleNamespaceBundles {
			s.bundleGets++
		} else {
			s.checkpointGet++
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set(cp.HeaderContentSHA256, digest)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	case http.MethodDelete:
		if err := os.Remove(diskPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *gate3ControlPlane) mintToken(t *testing.T, job, wsID, wc string, maxReqs int) string {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"job":           job,
		"attempt":       1,
		"flow":          "egress",
		"workstream_id": wsID,
		"workclass":     wc,
		"max_requests":  maxReqs,
	})
	req, err := http.NewRequest(http.MethodPost, s.server.URL+"/api/v1/tokens/mint", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+s.controlToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("mint token HTTP %d: %s", resp.StatusCode, raw)
	}
	var out gate3TokenGrant
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.Token
}

func (s *gate3ControlPlane) revokeToken(t *testing.T, tok string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"token": tok})
	req, err := http.NewRequest(http.MethodPost, s.server.URL+"/api/v1/tokens/revoke", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+s.controlToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("revoke token HTTP %d", resp.StatusCode)
	}
}

// gate3EgressProxy is a real HTTP/1.1 CONNECT proxy that authenticates every
// tunnel via ao-control token introspection
// (/api/v1/tokens/introspect), enforces per-attempt quota cutoffs (HTTP 429
// quota_exceeded), and rejects missing/revoked tokens (HTTP 407).
type gate3EgressProxy struct {
	server       *httptest.Server
	cpURL        string
	controlToken string

	mu            sync.Mutex
	usageByToken  map[string]int
	allowedCount  int
	rejectedAuth  int
	rejectedQuota int
}

func newGate3EgressProxy(t *testing.T, cpURL, controlToken string) *gate3EgressProxy {
	t.Helper()
	p := &gate3EgressProxy{
		cpURL:        cpURL,
		controlToken: controlToken,
		usageByToken: map[string]int{},
	}
	p.server = httptest.NewServer(http.HandlerFunc(p.handleConnect))
	t.Cleanup(p.server.Close)
	return p
}

func (p *gate3EgressProxy) introspect(ctx context.Context, tok string) (*gate3TokenGrant, error) {
	body, _ := json.Marshal(map[string]string{"token": tok})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cpURL+"/api/v1/tokens/introspect", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+p.controlToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("introspect status %d", resp.StatusCode)
	}
	var grant gate3TokenGrant
	if err := json.NewDecoder(resp.Body).Decode(&grant); err != nil {
		return nil, err
	}
	return &grant, nil
}

func (p *gate3EgressProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		http.Error(w, "CONNECT required", http.StatusMethodNotAllowed)
		return
	}
	auth := strings.TrimSpace(r.Header.Get("Proxy-Authorization"))
	if !strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		p.mu.Lock()
		p.rejectedAuth++
		p.mu.Unlock()
		http.Error(w, "missing proxy bearer token", http.StatusProxyAuthRequired)
		return
	}
	tok := strings.TrimSpace(auth[len("bearer "):])
	grant, err := p.introspect(r.Context(), tok)
	if err != nil || !grant.Active {
		p.mu.Lock()
		p.rejectedAuth++
		p.mu.Unlock()
		http.Error(w, "attempt token inactive or unknown", http.StatusProxyAuthRequired)
		return
	}

	p.mu.Lock()
	p.usageByToken[tok]++
	used := p.usageByToken[tok]
	if grant.MaxRequests > 0 && used > grant.MaxRequests {
		p.rejectedQuota++
		p.mu.Unlock()
		http.Error(w, "quota_exceeded", http.StatusTooManyRequests)
		return
	}
	p.allowedCount++
	p.mu.Unlock()

	up, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(r.Context(), "tcp", r.Host)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		_ = up.Close()
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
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
}

// gate3GitHubAPI serves the GitHub REST API backed by a real local bare Git
// repository for Check Runs (warm-vm, tests, lint, ao/criteria), PR diff files,
// PR open, and PR merge.
type gate3GitHubAPI struct {
	server   *httptest.Server
	bareRepo string
	repoName string

	mu          sync.Mutex
	prs         map[int]*gate3PR
	nextPR      int
	checkRuns   map[string][]engineering.CheckRun
	prFiles     map[string][]map[string]any // keyed by headSHA when overridden
	mergedCount int
	openedCount int
}

type gate3PR struct {
	Number  int
	Title   string
	Head    string
	Base    string
	HeadSHA string
	Body    string
	Merged  bool
	MergeID string
}

func newGate3GitHubAPI(t *testing.T, repoName string) *gate3GitHubAPI {
	t.Helper()
	bare := t.TempDir()
	gitRun(t, bare, "init", "--quiet", "--bare", "-b", "main")

	// Seed initial main commit into the bare repo.
	seed := t.TempDir()
	gitRun(t, seed, "init", "--quiet", "-b", "main")
	writeFileIn(t, filepath.Join(seed, "README.md"), "gate3 seed\n")
	gitRun(t, seed, "add", "-A")
	gitRun(t, seed, "commit", "--quiet", "-m", "initial commit")
	gitRun(t, seed, "push", "--quiet", bare, "refs/heads/main:refs/heads/main")

	api := &gate3GitHubAPI{
		bareRepo:  bare,
		repoName:  repoName,
		prs:       map[int]*gate3PR{},
		nextPR:    1,
		checkRuns: map[string][]engineering.CheckRun{},
		prFiles:   map[string][]map[string]any{},
	}
	api.server = httptest.NewServer(http.HandlerFunc(api.serveHTTP))
	t.Cleanup(api.server.Close)
	return api
}

func (a *gate3GitHubAPI) createSeedBundle(t *testing.T, branch string) []byte {
	t.Helper()
	work := t.TempDir()
	gitRun(t, work, "clone", "--quiet", a.bareRepo, ".")
	gitRun(t, work, "checkout", "--quiet", "-b", branch)
	bundlePath := filepath.Join(t.TempDir(), "seed.bundle")
	gitRun(t, work, "bundle", "create", "--quiet", bundlePath, "refs/heads/main", "refs/heads/"+branch)
	raw, err := os.ReadFile(bundlePath) // #nosec G304 -- test bundle file
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (a *gate3GitHubAPI) setCheckRuns(sha string, runs []engineering.CheckRun) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checkRuns[sha] = runs
}

func (a *gate3GitHubAPI) bareHead(branch string) string {
	cmd := exec.Command("git", "-C", a.bareRepo, "rev-parse", "refs/heads/"+branch)
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func (a *gate3GitHubAPI) bareChangedFiles(base, head string) []map[string]any {
	cmd := exec.Command("git", "-C", a.bareRepo, "diff", "--name-status", "refs/heads/"+base+".."+head)
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	var files []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		st := "modified"
		switch fields[0] {
		case "A":
			st = "added"
		case "D":
			st = "removed"
		}
		files = append(files, map[string]any{
			"filename": fields[1],
			"status":   st,
			"patch":    "@@ -0,0 +1 @@\n+verified\n",
		})
	}
	return files
}

func (a *gate3GitHubAPI) serveHTTP(w http.ResponseWriter, r *http.Request) {
	prefix := "/repos/" + a.repoName
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	sub := strings.TrimPrefix(r.URL.Path, prefix)
	w.Header().Set("Content-Type", "application/json")

	switch {
	case sub == "/pulls" && r.Method == http.MethodGet:
		headQuery := r.URL.Query().Get("head")
		_, wantBranch, _ := strings.Cut(headQuery, ":")
		a.mu.Lock()
		var out []map[string]any
		for _, pr := range a.prs {
			if !pr.Merged && (wantBranch == "" || pr.Head == wantBranch) {
				out = append(out, map[string]any{
					"number":   pr.Number,
					"html_url": fmt.Sprintf("https://github.com/%s/pull/%d", a.repoName, pr.Number),
					"head":     map[string]any{"sha": pr.HeadSHA},
				})
			}
		}
		a.mu.Unlock()
		if out == nil {
			out = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(out)

	case sub == "/pulls" && r.Method == http.MethodPost:
		var req struct {
			Title string `json:"title"`
			Head  string `json:"head"`
			Base  string `json:"base"`
			Body  string `json:"body"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		headSHA := a.bareHead(req.Head)
		if headSHA == "" {
			http.Error(w, "branch not pushed to bare repo", http.StatusUnprocessableEntity)
			return
		}
		a.mu.Lock()
		num := a.nextPR
		a.nextPR++
		pr := &gate3PR{
			Number:  num,
			Title:   req.Title,
			Head:    req.Head,
			Base:    req.Base,
			HeadSHA: headSHA,
			Body:    req.Body,
		}
		a.prs[num] = pr
		a.openedCount++
		a.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"number":   pr.Number,
			"html_url": fmt.Sprintf("https://github.com/%s/pull/%d", a.repoName, pr.Number),
			"head":     map[string]any{"sha": pr.HeadSHA},
		})

	case strings.HasPrefix(sub, "/pulls/") && strings.HasSuffix(sub, "/files") && r.Method == http.MethodGet:
		numStr := strings.TrimSuffix(strings.TrimPrefix(sub, "/pulls/"), "/files")
		num, _ := strconv.Atoi(numStr)
		a.mu.Lock()
		pr := a.prs[num]
		var override []map[string]any
		if pr != nil {
			override = a.prFiles[pr.HeadSHA]
		}
		a.mu.Unlock()
		if pr == nil {
			http.NotFound(w, r)
			return
		}
		files := override
		if files == nil {
			files = a.bareChangedFiles(pr.Base, pr.HeadSHA)
		}
		if files == nil {
			files = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(files)

	case strings.HasPrefix(sub, "/pulls/") && strings.HasSuffix(sub, "/merge") && r.Method == http.MethodPut:
		numStr := strings.TrimSuffix(strings.TrimPrefix(sub, "/pulls/"), "/merge")
		num, _ := strconv.Atoi(numStr)
		var req struct {
			MergeMethod string `json:"merge_method"`
			SHA         string `json:"sha"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		a.mu.Lock()
		pr := a.prs[num]
		if pr == nil {
			a.mu.Unlock()
			http.NotFound(w, r)
			return
		}
		if req.SHA != "" && pr.HeadSHA != req.SHA {
			a.mu.Unlock()
			http.Error(w, "head sha mismatch", http.StatusConflict)
			return
		}
		pr.Merged = true
		pr.MergeID = "merge-" + pr.HeadSHA[:8]
		a.mergedCount++
		mergeSHA := pr.MergeID
		a.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sha":     mergeSHA,
			"merged":  true,
			"message": "Pull Request successfully merged",
		})

	case strings.HasPrefix(sub, "/commits/") && strings.HasSuffix(sub, "/check-runs") && r.Method == http.MethodGet:
		ref := strings.TrimSuffix(strings.TrimPrefix(sub, "/commits/"), "/check-runs")
		a.mu.Lock()
		runs := append([]engineering.CheckRun(nil), a.checkRuns[ref]...)
		a.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": len(runs),
			"check_runs":  runs,
		})

	case strings.HasPrefix(sub, "/commits/") && strings.HasSuffix(sub, "/status") && r.Method == http.MethodGet:
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state":    "success",
			"statuses": []engineering.CommitStatus{},
		})

	default:
		http.NotFound(w, r)
	}
}

// egressConnectProbe dials targetAddr via an HTTP CONNECT proxy carrying tok
// and returns the proxy CONNECT status code.
func egressConnectProbe(proxyURL, tok, targetAddr string) (int, error) {
	u, err := url.Parse(proxyURL)
	if err != nil {
		return 0, err
	}
	conn, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: http.Header{},
	}
	if tok != "" {
		req.Header.Set("Proxy-Authorization", "Bearer "+tok)
	}
	if err := req.Write(conn); err != nil {
		return 0, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// gate3SessionExecutor wraps the real engineering.SandboxExecutor so each
// worker simulates an isolated sandbox turn (making real egress proxy requests,
// writing workspace files, committing, and exporting cross-worker Git snapshot
// bundles via ControlPlaneBundles.UploadSnapshot).
type gate3SessionExecutor struct {
	workerID   string
	proxyURL   string
	targetAddr string
	bundles    *engineering.ControlPlaneBundles
	sandbox    *engineering.SandboxExecutor

	mu           sync.Mutex
	activeToken  string
	connectCalls int
	phase        int
}

func (e *gate3SessionExecutor) setToken(tok string, connectCalls, phase int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.activeToken = tok
	e.connectCalls = connectCalls
	e.phase = phase
}

func (e *gate3SessionExecutor) RunSession(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (engineering.ExecutionOutput, error) {
	e.mu.Lock()
	tok := e.activeToken
	calls := e.connectCalls
	phase := e.phase
	e.mu.Unlock()

	for range calls {
		code, err := egressConnectProbe(e.proxyURL, tok, e.targetAddr)
		if err != nil {
			return engineering.ExecutionOutput{}, fmt.Errorf("egress probe: %w", err)
		}
		if code == http.StatusTooManyRequests {
			if err := os.MkdirAll(filepath.Join(space.RootDir, ".ao"), 0o700); err != nil {
				return engineering.ExecutionOutput{}, err
			}
			if err := os.WriteFile(filepath.Join(space.RootDir, ".ao", "status"), []byte("quota_exceeded\n"), 0o600); err != nil {
				return engineering.ExecutionOutput{}, err
			}
			return e.sandbox.RunSession(ctx, ws, spec, space)
		}
		if code != http.StatusOK {
			return engineering.ExecutionOutput{}, fmt.Errorf("egress CONNECT refused: HTTP %d", code)
		}
	}

	switch phase {
	case 1:
		// Phase 1 on worker-a: write first deliverable file and export snapshot.
		if err := os.WriteFile(filepath.Join(space.RootDir, "phase1.txt"), []byte("built-by-"+e.workerID+"\n"), 0o600); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.MkdirAll(filepath.Join(space.RootDir, ".ao"), 0o700); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.WriteFile(filepath.Join(space.RootDir, ".ao", "status"), []byte("done\n"), 0o600); err != nil {
			return engineering.ExecutionOutput{}, err
		}
	case 2:
		// Phase 2 on worker-b: verify worker-a's phase1.txt was restored from
		// shared bundle storage, then commit phase2.txt on top.
		b, err := os.ReadFile(filepath.Join(space.RootDir, "phase1.txt")) // #nosec G304 -- workspace file
		if err != nil {
			return engineering.ExecutionOutput{}, fmt.Errorf("cross-worker handoff missing phase1.txt: %w", err)
		}
		if !strings.Contains(string(b), "built-by-worker-a") {
			return engineering.ExecutionOutput{}, fmt.Errorf("unexpected phase1.txt content: %q", string(b))
		}
		if err := os.WriteFile(filepath.Join(space.RootDir, "phase2.txt"), []byte("finished-by-"+e.workerID+"\n"), 0o600); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.MkdirAll(filepath.Join(space.RootDir, ".ao"), 0o700); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.WriteFile(filepath.Join(space.RootDir, ".ao", "status"), []byte("done\n"), 0o600); err != nil {
			return engineering.ExecutionOutput{}, err
		}
	case 3:
		// Protected-path test: modify .github/CODEOWNERS to prove fail-closed CheckPaths.
		if err := os.MkdirAll(filepath.Join(space.RootDir, ".github"), 0o700); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.WriteFile(filepath.Join(space.RootDir, ".github", "CODEOWNERS"), []byte("* @rogue\n"), 0o600); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.MkdirAll(filepath.Join(space.RootDir, ".ao"), 0o700); err != nil {
			return engineering.ExecutionOutput{}, err
		}
		if err := os.WriteFile(filepath.Join(space.RootDir, ".ao", "status"), []byte("done\n"), 0o600); err != nil {
			return engineering.ExecutionOutput{}, err
		}
	}
	return e.sandbox.RunSession(ctx, ws, spec, space)
}

// TestGate3EngineeringEndToEndCrossWorkerAndCutover proves the complete Gate 3
// lifecycle across two distinct Pomerium-mTLS Hatchet workers (worker-a and
// worker-b):
//  1. Fail-closed RBAC ApprovalAttestation verification on prepare_workspace.
//  2. Shared /api/v1/bundles/ seed fetch and cross-worker snapshot +
//     /api/v1/checkpoints/ handoff from worker-a to worker-b.
//  3. Attempt-token introspection and egress quota cutoff producing
//     non-retryable deliverable.ErrQuotaStopped (zero blind retry).
//  4. verify_gate on worker-b enforcing pkg/workclass CheckPaths fail-closed on
//     protected paths, warm-vm CI Check Run via egress-routed neutral CIGate,
//     and criteria review.
//  5. ship_deliverable on worker-b re-verifying RBAC ApprovalAttestation,
//     pushing via egress-routed SCM to a real bare Git repo, re-inspecting PR
//     diff, and opening + squash-merging the verified PR.
func TestGate3EngineeringEndToEndCrossWorkerAndCutover(t *testing.T) {
	const (
		deployEnv    = "prod"
		tenantID     = "tenant-gate3"
		hatchetTok   = "hatchet-gate3-bearer"
		controlTok   = "ao-control-gate3-secret"
		repoName     = "ortusnova/agentic-orchestration"
		storyID      = "ONS-G3"
		branchName   = "story/ONS-G3"
		workstreamID = "ws-gate3-e2e"
	)

	// 1. Real in-process control-plane (tokens + shared bundles + checkpoints),
	// real HTTP CONNECT egress proxy, real local bare Git repo + fake GitHub
	// REST API, and real Pomerium-mTLS multi-worker Hatchet v1 gRPC engine.
	controlPlane := newGate3ControlPlane(t, controlTok)
	egressProxy := newGate3EgressProxy(t, controlPlane.server.URL, controlTok)
	githubAPI := newGate3GitHubAPI(t, repoName)
	ghURL, err := url.Parse(githubAPI.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	engine, issueWorker := hatchet.ExportNewMultiWorkerEngine(t, deployEnv, tenantID, hatchetTok)

	// Upload the story's Git seed bundle to shared /api/v1/bundles/<ws>/seed.bundle.
	seedData := githubAPI.createSeedBundle(t, branchName)
	adminBundleClient := &cp.BundleClient{
		BaseURL:     controlPlane.server.URL,
		BearerToken: secret.New(controlTok),
	}
	if _, err := adminBundleClient.Put(context.Background(), cp.BundleNamespaceBundles, workstreamID+"/seed.bundle", seedData, "application/octet-stream"); err != nil {
		t.Fatalf("upload seed bundle: %v", err)
	}

	// Mint an attempt token for the engineering run.
	attemptToken := controlPlane.mintToken(t, storyID, workstreamID, workclass.PresetAutonomousFeature, 50)
	workClasses, err := engineering.NewCatalogWorkClassResolver("")
	if err != nil {
		t.Fatalf("NewCatalogWorkClassResolver: %v", err)
	}

	type workerRig struct {
		id       string
		worker   *hatchet.Worker
		sessions *gate3SessionExecutor
		scm      *engineering.GitHubSCM
		ckpts    *workspace.HTTPCheckpointStore
		stop     func() error
	}
	var exportSeq atomic.Uint64
	startGate3Worker := func(workerID string) *workerRig {
		t.Helper()
		fix := issueWorker(workerID)
		cfg := engine.WorkerConfig(fix, workerID, config.BackendSmolvm, deployEnv)
		cfg.Hatchet.BundlesURL = controlPlane.server.URL
		cfg.Hatchet.EgressURL = egressProxy.server.URL
		wsRoot := filepath.Join(cfg.StateDir, "workspaces")

		bc := &cp.BundleClient{
			BaseURL:        controlPlane.server.URL,
			BearerToken:    secret.New(attemptToken),
			IdentityHeader: "X-Worker-Identity",
			WorkerID:       workerID,
		}
		cpBundles := &engineering.ControlPlaneBundles{Client: bc}
		ckpts := &workspace.HTTPCheckpointStore{Client: bc}

		scm, err := engineering.NewEgressGitHubSCM(engineering.EgressGitHubConfig{
			EgressProxyURL: egressProxy.server.URL,
			BearerToken:    secret.New(attemptToken),
			WorkspaceRoot:  wsRoot,
			API:            githubAPI.server.URL,
			Timeout:        15 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewEgressGitHubSCM(%s): %v", workerID, err)
		}
		scm.Remote = func(string) string { return githubAPI.bareRepo }
		gates := &engineering.CIGate{
			SCM:            scm,
			RequireCI:      true,
			RequiredChecks: []string{"warm-vm"},
		}
		exportFn := func(ctx context.Context, spec engineering.StorySpec, root, branch string) (string, error) {
			gw := &engineering.GitWorkspaces{Root: wsRoot}
			tmpBundle := filepath.Join(wsRoot, fmt.Sprintf("export-%s-%d.bundle", workerID, exportSeq.Add(1)))
			defer func() { _ = os.Remove(tmpBundle) }()
			if err := gw.Export(ctx, root, branch, tmpBundle); err != nil {
				return "", err
			}
			return cpBundles.UploadSnapshot(ctx, engineering.WorkstreamKey{
				WorkstreamID: workstreamID,
				Branch:       branch,
			}, fmt.Sprintf("%s-snap-%d", workerID, exportSeq.Add(1)), tmpBundle)
		}
		sessExec := &gate3SessionExecutor{
			workerID:   workerID,
			proxyURL:   egressProxy.server.URL,
			targetAddr: ghURL.Host,
			bundles:    cpBundles,
			sandbox:    &engineering.SandboxExecutor{Export: exportFn},
		}
		reviewer := &engineering.GatewayAdversarialReviewer{
			BaseURL:     controlPlane.server.URL,
			BearerToken: secret.New(attemptToken),
		}
		adapter := &engineering.Adapter{
			Workspaces:  &engineering.GitWorkspaces{Root: wsRoot, Bundles: cpBundles},
			Sessions:    sessExec,
			Gates:       gates,
			SCM:         scm,
			WorkClasses: workClasses,
			Reviewer:    reviewer,
			Diffs:       scm,
		}
		reg := deliverable.NewRegistry()
		if err := reg.Register(adapter); err != nil {
			t.Fatal(err)
		}
		steps, err := engineering.Steps(reg)
		if err != nil {
			t.Fatal(err)
		}
		tlsCfg, err := cp.TLSConfig(cfg.ControlPlane.TLS)
		if err != nil {
			t.Fatal(err)
		}
		w, err := hatchet.NewWorker(hatchet.Options{
			Config:   cfg,
			Registry: hatchet.ExportMustRegistry(t, steps...),
			Probe:    hatchet.ExportStaticProbe(hatchet.ExportDefaultSnap()),
			Log:      hatchet.ExportDiscardLogger(),
			TLS:      tlsCfg,
		})
		if err != nil {
			t.Fatalf("NewWorker(%s): %v", workerID, err)
		}
		stop := hatchet.ExportRunWorker(t, w)
		hatchet.ExportWaitFor(t, workerID+" registration", func() bool { return w.WorkerID() != "" })
		return &workerRig{id: workerID, worker: w, sessions: sessExec, scm: scm, ckpts: ckpts, stop: stop}
	}

	hatchet.ExportBackoffShort(t)
	workerA := startGate3Worker("worker-a")
	workerB := startGate3Worker("worker-b")

	var taskSeq atomic.Int64
	dispatchStep := func(rig *workerRig, step, payload string) *dispatcher.StepActionEvent {
		t.Helper()
		taskID := fmt.Sprintf("gate3-task-%d", taskSeq.Add(1))
		a := &dispatcher.AssignedAction{
			TenantId:          tenantID,
			WorkflowRunId:     "wf-gate3-run",
			ActionId:          hatchet.Action(engineering.Kind, step),
			ActionType:        dispatcher.ActionType_START_STEP_RUN,
			ActionPayload:     payload,
			JobId:             "job-" + taskID,
			JobRunId:          "jobrun-" + taskID,
			TaskId:            "task-" + taskID,
			TaskRunExternalId: taskID,
			TaskName:          step,
			RetryCount:        0,
		}
		engine.DispatchTo(rig.worker.WorkerID(), a)
		var final *dispatcher.StepActionEvent
		hatchet.ExportWaitFor(t, fmt.Sprintf("%s on %s (%s)", step, rig.id, taskID), func() bool {
			if ev, ok := engine.HasEvent(taskID, dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED); ok {
				final = ev
				return true
			}
			if ev, ok := engine.HasEvent(taskID, dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED); ok {
				final = ev
				return true
			}
			return false
		})
		return final
	}

	makePayload := func(input map[string]any, parents map[string]json.RawMessage) string {
		t.Helper()
		if parents == nil {
			parents = map[string]json.RawMessage{}
		}
		raw, err := json.Marshal(map[string]any{
			"input":   input,
			"parents": parents,
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}

	validApproval := map[string]any{
		"approved_by": "approver@example.com",
		"roles":       []string{"approver"},
		"auth_method": "oidc",
		"audit_id":    "audit-gate3-001",
		"status":      "approved",
	}

	baseStoryInput := func(approval any) map[string]any {
		m := map[string]any{
			"deploy_env":     deployEnv,
			"workstream_id":  workstreamID,
			"work_class_id":  workclass.PresetAutonomousFeature,
			"story_id":       storyID,
			"repository":     repoName,
			"base_branch":    "main",
			"branch":         branchName,
			"title":          "Gate 3 E2E cross-worker story",
			"require_ci":     true,
			"auto_merge":     true,
			"merge_strategy": "squash",
		}
		if approval != nil {
			m["approval"] = approval
		}
		return m
	}

	// ---- Step 1: RBAC ApprovalAttestation fail-closed checks on worker-a ----
	for name, badApproval := range map[string]any{
		"missing approval": nil,
		"revoked approval": map[string]any{
			"approved_by": "approver@example.com",
			"roles":       []string{"approver"},
			"auth_method": "oidc",
			"audit_id":    "audit-revoked",
			"status":      "rejected",
		},
		"non-approver role": map[string]any{
			"approved_by": "viewer@example.com",
			"roles":       []string{"viewer"},
			"auth_method": "oidc",
			"audit_id":    "audit-viewer",
			"status":      "approved",
		},
	} {
		ev := dispatchStep(workerA, deliverable.StepPrepareWorkspace, makePayload(baseStoryInput(badApproval), nil))
		if ev.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED {
			t.Fatalf("%s: expected STEP_EVENT_TYPE_FAILED, got %v (%s)", name, ev.GetEventType(), ev.GetEventPayload())
		}
		if !ev.GetShouldNotRetry() {
			t.Fatalf("%s: expected ShouldNotRetry=true for RBAC refusal", name)
		}
	}

	// ---- Step 1b: prepare_workspace succeeds on worker-a with valid RBAC ----
	prepA := dispatchStep(workerA, deliverable.StepPrepareWorkspace, makePayload(baseStoryInput(validApproval), nil))
	if prepA.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("prepare_workspace on worker-a failed: %s", prepA.GetEventPayload())
	}
	var wsA deliverable.Workspace
	if err := json.Unmarshal([]byte(prepA.GetEventPayload()), &wsA); err != nil {
		t.Fatalf("decode worker-a workspace: %v", err)
	}
	if wsA.Metadata["approval_audit_id"] != "audit-gate3-001" {
		t.Fatalf("worker-a workspace missing approval_audit_id: %+v", wsA.Metadata)
	}

	// ---- Step 2: execute_session on worker-a + cross-worker checkpoint handoff ----
	workerA.sessions.setToken(attemptToken, 1, 1)
	sessA := dispatchStep(workerA, deliverable.StepExecuteSession, makePayload(
		baseStoryInput(validApproval),
		map[string]json.RawMessage{"prepare_workspace": json.RawMessage(prepA.GetEventPayload())},
	))
	if sessA.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("execute_session on worker-a failed: %s", sessA.GetEventPayload())
	}
	var resA deliverable.SessionResult
	if err := json.Unmarshal([]byte(sessA.GetEventPayload()), &resA); err != nil {
		t.Fatalf("decode worker-a session result: %v", err)
	}
	if resA.SnapshotRef == "" {
		t.Fatalf("worker-a session did not export cross-worker snapshot_ref: %+v", resA)
	}

	// Also prove shared /api/v1/checkpoints/ cross-worker Put (worker-a) -> Get (worker-b).
	ckptPayload := []byte(`{"workstream":"ws-gate3-e2e","from":"worker-a","phase":1}`)
	ckptRef, err := workerA.ckpts.Put(context.Background(), workstreamID+"/handoff.tar", ckptPayload)
	if err != nil {
		t.Fatalf("worker-a HTTPCheckpointStore.Put: %v", err)
	}
	restoredCkpt, err := workerB.ckpts.Get(context.Background(), ckptRef)
	if err != nil {
		t.Fatalf("worker-b HTTPCheckpointStore.Get: %v", err)
	}
	if !bytes.Equal(restoredCkpt, ckptPayload) {
		t.Fatalf("cross-worker checkpoint mismatch: got %q, want %q", restoredCkpt, ckptPayload)
	}

	// Handoff to worker-b: prepare_workspace restores worker-a's snapshot via
	// RestoreSnapshot from shared /api/v1/bundles/.
	resumeInput := baseStoryInput(validApproval)
	resumeInput["resume_snapshot_ref"] = resA.SnapshotRef
	resumeInput["resume_from_worker_id"] = "worker-a"
	prepB := dispatchStep(workerB, deliverable.StepPrepareWorkspace, makePayload(resumeInput, nil))
	if prepB.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("prepare_workspace resume on worker-b failed: %s", prepB.GetEventPayload())
	}
	var wsB deliverable.Workspace
	if err := json.Unmarshal([]byte(prepB.GetEventPayload()), &wsB); err != nil {
		t.Fatalf("decode worker-b workspace: %v", err)
	}
	if wsB.ResumedFrom != "worker-a" || wsB.SnapshotRef != resA.SnapshotRef {
		t.Fatalf("worker-b workspace did not record cross-worker resume metadata: %+v", wsB)
	}
	if wsB.RootDir == wsA.RootDir {
		t.Fatalf("worker-b must use its own isolated workspace dir, got same %q", wsB.RootDir)
	}

	// execute_session on worker-b verifies phase1.txt from worker-a and commits phase2.txt.
	workerB.sessions.setToken(attemptToken, 1, 2)
	sessB := dispatchStep(workerB, deliverable.StepExecuteSession, makePayload(
		resumeInput,
		map[string]json.RawMessage{"prepare_workspace": json.RawMessage(prepB.GetEventPayload())},
	))
	if sessB.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("execute_session on worker-b failed: %s", sessB.GetEventPayload())
	}
	var resB deliverable.SessionResult
	if err := json.Unmarshal([]byte(sessB.GetEventPayload()), &resB); err != nil {
		t.Fatalf("decode worker-b session result: %v", err)
	}
	headSHA := resB.Metadata["head_sha"]
	if headSHA == "" || headSHA == resA.Metadata["head_sha"] {
		t.Fatalf("worker-b did not produce a new head commit on top of worker-a: worker-a=%q worker-b=%q", resA.Metadata["head_sha"], headSHA)
	}

	// ---- Step 3: Egress quota enforcement -> deliverable.ErrQuotaStopped ----
	quotaToken := controlPlane.mintToken(t, "ONS-QUOTA", "ws-quota", workclass.PresetAutonomousFeature, 1)
	workerA.sessions.setToken(quotaToken, 2, 1) // 1st CONNECT succeeds, 2nd hits HTTP 429 quota_exceeded
	quotaEv := dispatchStep(workerA, deliverable.StepExecuteSession, makePayload(
		baseStoryInput(validApproval),
		map[string]json.RawMessage{"prepare_workspace": json.RawMessage(prepA.GetEventPayload())},
	))
	if quotaEv.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED {
		t.Fatalf("quota-exceeded session should fail with ErrQuotaStopped, got %v (%s)", quotaEv.GetEventType(), quotaEv.GetEventPayload())
	}
	if !quotaEv.GetShouldNotRetry() {
		t.Fatalf("quota-exceeded session must NOT retry blindly (ShouldNotRetry=false): %s", quotaEv.GetEventPayload())
	}
	if !strings.Contains(strings.ToLower(quotaEv.GetEventPayload()), "quota") {
		t.Fatalf("quota-exceeded failure payload missing quota detail: %s", quotaEv.GetEventPayload())
	}
	// Revoking a token immediately blocks egress CONNECT with 407.
	controlPlane.revokeToken(t, quotaToken)
	if code, err := egressConnectProbe(egressProxy.server.URL, quotaToken, ghURL.Host); err != nil || code != http.StatusProxyAuthRequired {
		t.Fatalf("revoked attempt token CONNECT = (%d, %v), want HTTP 407", code, err)
	}

	// ---- Step 4a: verify_gate fail-closed on protected paths (pkg/workclass) ----
	protectedWS := baseStoryInput(validApproval)
	protectedWS["story_id"] = "ONS-PROT"
	protectedWS["branch"] = "story/ONS-PROT"
	protectedSeed := githubAPI.createSeedBundle(t, "story/ONS-PROT")
	if _, err := adminBundleClient.Put(context.Background(), cp.BundleNamespaceBundles, "ws-prot/seed.bundle", protectedSeed, "application/octet-stream"); err != nil {
		t.Fatal(err)
	}
	protectedWS["workstream_id"] = "ws-prot"
	prepProt := dispatchStep(workerB, deliverable.StepPrepareWorkspace, makePayload(protectedWS, nil))
	if prepProt.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("prepare_workspace protected test failed: %s", prepProt.GetEventPayload())
	}
	workerB.sessions.setToken(attemptToken, 0, 3)
	sessProt := dispatchStep(workerB, deliverable.StepExecuteSession, makePayload(
		protectedWS,
		map[string]json.RawMessage{"prepare_workspace": json.RawMessage(prepProt.GetEventPayload())},
	))
	if sessProt.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("execute_session protected test failed: %s", sessProt.GetEventPayload())
	}
	var resProt deliverable.SessionResult
	_ = json.Unmarshal([]byte(sessProt.GetEventPayload()), &resProt)
	var wsProt deliverable.Workspace
	_ = json.Unmarshal([]byte(prepProt.GetEventPayload()), &wsProt)
	// Push branch and open PR through the real egress-routed SCM so GitHub CI
	// and InspectPRDiff inspect the real changed-file list (.github/CODEOWNERS).
	if _, err := workerB.scm.EnsurePullRequest(context.Background(), engineering.StorySpec{
		StoryID:    "ONS-PROT",
		Repository: repoName,
		BaseBranch: "main",
		Branch:     "story/ONS-PROT",
		Title:      "Protected path change",
		RemoteDir:  wsProt.RootDir,
	}, resProt.Metadata["head_sha"], "protected path change"); err != nil {
		t.Fatalf("open protected PR: %v", err)
	}
	// Even with ALL green Check Runs on head, touching .github/CODEOWNERS MUST fail closed!
	githubAPI.setCheckRuns(resProt.Metadata["head_sha"], []engineering.CheckRun{
		{Name: "warm-vm", Status: "completed", Conclusion: "success"},
		{Name: "tests", Status: "completed", Conclusion: "success"},
		{Name: "lint", Status: "completed", Conclusion: "success"},
		{Name: "ao/criteria", Status: "completed", Conclusion: "success"},
	})
	gateProt := dispatchStep(workerB, deliverable.StepVerifyGate, makePayload(
		protectedWS,
		map[string]json.RawMessage{
			"prepare_workspace": json.RawMessage(prepProt.GetEventPayload()),
			"execute_session":   json.RawMessage(sessProt.GetEventPayload()),
		},
	))
	if gateProt.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED {
		t.Fatalf("protected path edit must fail closed in verify_gate, got %v (%s)", gateProt.GetEventType(), gateProt.GetEventPayload())
	}
	if !gateProt.GetShouldNotRetry() ||
		!strings.Contains(gateProt.GetEventPayload(), workclass.PresetArchBoundary) ||
		!strings.Contains(gateProt.GetEventPayload(), ".github/CODEOWNERS") {
		t.Fatalf("protected path escalation = ShouldNotRetry=%v payload=%s, want non-retryable arch-boundary escalation naming .github/CODEOWNERS",
			gateProt.GetShouldNotRetry(), gateProt.GetEventPayload())
	}

	// ---- Step 4b: verify_gate passes on worker-b with warm-vm CI + criteria ----
	// Push the clean cross-worker branch and open its PR via egress-routed SCM
	// so CI Check Runs and PR diff inspection run against the real PR head.
	if _, err := workerB.scm.EnsurePullRequest(context.Background(), engineering.StorySpec{
		StoryID:    storyID,
		Repository: repoName,
		BaseBranch: "main",
		Branch:     branchName,
		Title:      "Gate 3 E2E cross-worker story",
		RemoteDir:  wsB.RootDir,
	}, headSHA, "Gate 3 E2E cross-worker story"); err != nil {
		t.Fatalf("open story PR: %v", err)
	}
	githubAPI.setCheckRuns(headSHA, []engineering.CheckRun{
		{Name: "warm-vm", Status: "completed", Conclusion: "success"},
		{Name: "tests", Status: "completed", Conclusion: "success"},
		{Name: "lint", Status: "completed", Conclusion: "success"},
		{Name: "ao/criteria", Status: "completed", Conclusion: "success"},
	})
	gateB := dispatchStep(workerB, deliverable.StepVerifyGate, makePayload(
		resumeInput,
		map[string]json.RawMessage{
			"prepare_workspace": json.RawMessage(prepB.GetEventPayload()),
			"execute_session":   json.RawMessage(sessB.GetEventPayload()),
		},
	))
	if gateB.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("verify_gate on worker-b failed: %s", gateB.GetEventPayload())
	}
	var gateRes deliverable.GateResult
	if err := json.Unmarshal([]byte(gateB.GetEventPayload()), &gateRes); err != nil {
		t.Fatalf("decode worker-b gate result: %v", err)
	}
	if !gateRes.Passed || gateRes.Evidence["ci_status"] != "passed" || gateRes.Evidence["protected_paths_clean"] != "true" {
		t.Fatalf("unexpected verify_gate output: %+v", gateRes)
	}

	// ---- Step 5a: ship_deliverable re-verifies RBAC fail-closed ----
	revokedShipInput := baseStoryInput(map[string]any{
		"approved_by": "approver@example.com",
		"roles":       []string{"approver"},
		"auth_method": "oidc",
		"audit_id":    "audit-revoked-ship",
		"status":      "withdrawn",
	})
	shipDenied := dispatchStep(workerB, deliverable.StepShipDeliverable, makePayload(
		revokedShipInput,
		map[string]json.RawMessage{
			"prepare_workspace": json.RawMessage(prepB.GetEventPayload()),
			"execute_session":   json.RawMessage(sessB.GetEventPayload()),
			"verify_gate":       json.RawMessage(gateB.GetEventPayload()),
		},
	))
	if shipDenied.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED || !shipDenied.GetShouldNotRetry() {
		t.Fatalf("revoked approval at ship_deliverable must fail closed without retry: type=%v retry=%v payload=%s",
			shipDenied.GetEventType(), !shipDenied.GetShouldNotRetry(), shipDenied.GetEventPayload())
	}

	// ---- Step 5b: ship_deliverable succeeds on worker-b (push + PR open + merge) ----
	shipB := dispatchStep(workerB, deliverable.StepShipDeliverable, makePayload(
		resumeInput,
		map[string]json.RawMessage{
			"prepare_workspace": json.RawMessage(prepB.GetEventPayload()),
			"execute_session":   json.RawMessage(sessB.GetEventPayload()),
			"verify_gate":       json.RawMessage(gateB.GetEventPayload()),
		},
	))
	if shipB.GetEventType() != dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED {
		t.Fatalf("ship_deliverable on worker-b failed: %s", shipB.GetEventPayload())
	}
	var shipRes deliverable.ShipResult
	if err := json.Unmarshal([]byte(shipB.GetEventPayload()), &shipRes); err != nil {
		t.Fatalf("decode worker-b ship result: %v", err)
	}
	if !shipRes.Shipped || shipRes.Metadata["merged"] != "true" || shipRes.Metadata["protected_paths_clean"] != "true" {
		t.Fatalf("unexpected ship_deliverable output: %+v", shipRes)
	}

	// Verify the real bare Git repository has the pushed branch at headSHA
	// containing BOTH worker-a's phase1.txt and worker-b's phase2.txt!
	if got := githubAPI.bareHead(branchName); got != headSHA {
		t.Fatalf("bare repo %s = %q, want %q", branchName, got, headSHA)
	}
	for _, wantFile := range []string{"phase1.txt", "phase2.txt"} {
		out, err := exec.Command("git", "-C", githubAPI.bareRepo, "show", headSHA+":"+wantFile).CombinedOutput()
		if err != nil {
			t.Fatalf("bare repo missing %s at %s: %v (%s)", wantFile, headSHA, err, out)
		}
	}

	// Verify every real security and storage seam was exercised end-to-end.
	controlPlane.mu.Lock()
	introspected := controlPlane.introspected
	bPuts, bGets := controlPlane.bundlePuts, controlPlane.bundleGets
	cPuts, cGets := controlPlane.checkpointPut, controlPlane.checkpointGet
	reviews := controlPlane.reviewCalls
	controlPlane.mu.Unlock()
	if introspected < 5 || bPuts < 2 || bGets < 2 || cPuts < 1 || cGets < 1 || reviews != 1 {
		t.Fatalf("control-plane seam counts unexpected: introspect=%d bundles(put=%d,get=%d) checkpoints(put=%d,get=%d) reviews=%d",
			introspected, bPuts, bGets, cPuts, cGets, reviews)
	}

	egressProxy.mu.Lock()
	allowed, rejQuota, rejAuth := egressProxy.allowedCount, egressProxy.rejectedQuota, egressProxy.rejectedAuth
	egressProxy.mu.Unlock()
	if allowed < 4 || rejQuota < 1 || rejAuth < 1 {
		t.Fatalf("egress proxy enforcement counts too low: allowed=%d quota_rejected=%d auth_rejected=%d",
			allowed, rejQuota, rejAuth)
	}

	githubAPI.mu.Lock()
	opened, merged := githubAPI.openedCount, githubAPI.mergedCount
	githubAPI.mu.Unlock()
	if opened != 2 || merged != 1 {
		t.Fatalf("github PR counts: opened=%d merged=%d, want 2 opened (1 protected unmerged + 1 clean merged) and 1 merged", opened, merged)
	}

	if err := workerA.stop(); err != nil {
		t.Fatalf("worker-a clean shutdown: %v", err)
	}
	if err := workerB.stop(); err != nil {
		t.Fatalf("worker-b clean shutdown: %v", err)
	}
	if !engine.Unsubscribed(workerA.worker.WorkerID()) || !engine.Unsubscribed(workerB.worker.WorkerID()) {
		t.Fatalf("expected both workers to unsubscribe cleanly on shutdown")
	}
}

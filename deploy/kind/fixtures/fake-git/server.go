package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/cgi" // #nosec G504 -- Go >= 1.26; used strictly to bridge local git-http-backend CGI in dev fixture
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxJSONBodyBytes  = 2 << 20
	defaultGitTimeout = 60 * time.Second
	defaultPerPage    = 30
	maxPerPage        = 100
	defaultGitAuthor  = "AO Dev"
	defaultGitEmail   = "ao-dev@example.local"
	fakeInstallToken  = "ghs_dev_fake_installation_token" // #nosec G101 -- deterministic offline dev fixture token
	stateFileName     = "state.json"
	defaultBranchName = "main"
)

var (
	reNamePart   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$`)
	reBranchName = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)
	reGitRef     = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)
)

// Config configures the fake-git fixture server.
type Config struct {
	DataDir string
	BaseURL string
	GitBin  string
	Logger  *slog.Logger
	Now     func() time.Time
}

// Server serves Git smart-HTTP backed by bare repositories alongside a
// GitHub-compatible REST API for local development and offline E2E suites.
type Server struct {
	dataDir        string
	baseURL        string
	gitBin         string
	gitHTTPBackend string
	log            *slog.Logger
	nowFn          func() time.Time

	mu    sync.Mutex
	state persistedState
}

type persistedState struct {
	NextPRNumber map[string]int            `json:"next_pr_number"`
	PullRequests map[string][]*PullRequest `json:"pull_requests"`
	CheckRuns    map[string][]CheckRun     `json:"check_runs,omitempty"`
}

// PullRequest mirrors the GitHub REST API pull request resource.
type PullRequest struct {
	Number         int     `json:"number"`
	State          string  `json:"state"`
	Title          string  `json:"title"`
	Body           string  `json:"body"`
	Draft          bool    `json:"draft"`
	HTMLURL        string  `json:"html_url"`
	URL            string  `json:"url"`
	User           PRUser  `json:"user"`
	Head           PRRef   `json:"head"`
	Base           PRRef   `json:"base"`
	Merged         bool    `json:"merged"`
	MergedAt       *string `json:"merged_at"`
	MergeCommitSHA string  `json:"merge_commit_sha"`
	ClosedAt       *string `json:"closed_at"`
	CreatedAt      string  `json:"created_at"`
	UpdatedAt      string  `json:"updated_at"`
}

// PRUser mirrors the minimal GitHub user object.
type PRUser struct {
	Login string `json:"login"`
}

// PRRef mirrors the GitHub pull request head/base reference object.
type PRRef struct {
	Ref  string     `json:"ref"`
	SHA  string     `json:"sha"`
	Repo *PRRefRepo `json:"repo,omitempty"`
}

// PRRefRepo holds the repository full_name inside a PR head/base ref.
type PRRefRepo struct {
	FullName string `json:"full_name"`
}

// PRFile mirrors one entry returned by GET /repos/{o}/{r}/pulls/{n}/files.
type PRFile struct {
	Filename         string `json:"filename"`
	PreviousFilename string `json:"previous_filename,omitempty"`
	Status           string `json:"status"`
	Patch            string `json:"patch,omitempty"`
}

// CheckRun mirrors one entry in GET /repos/{o}/{r}/commits/{ref}/check-runs.
type CheckRun struct {
	ID         int    `json:"id"`
	Name       string `json:"name"`
	HeadSHA    string `json:"head_sha"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url,omitempty"`
}

// NewServer initializes dataDir, locates git-http-backend, loads persisted PR
// state, and idempotently pre-seeds demo/sample-app and demo/sample-specs.
func NewServer(cfg Config) (*Server, error) {
	dataDir := strings.TrimSpace(cfg.DataDir)
	if dataDir == "" {
		return nil, errors.New("fake-git: data-dir is required")
	}
	absDataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("fake-git: resolve data-dir: %w", err)
	}
	if err := os.MkdirAll(absDataDir, 0o750); err != nil {
		return nil, fmt.Errorf("fake-git: create data-dir: %w", err)
	}
	gitBin := strings.TrimSpace(cfg.GitBin)
	if gitBin == "" {
		gitBin = "git"
	}
	httpBackend, err := locateGitHTTPBackend(gitBin)
	if err != nil {
		return nil, err
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	s := &Server{
		dataDir:        absDataDir,
		baseURL:        strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		gitBin:         gitBin,
		gitHTTPBackend: httpBackend,
		log:            log,
		nowFn:          nowFn,
		state: persistedState{
			NextPRNumber: make(map[string]int),
			PullRequests: make(map[string][]*PullRequest),
			CheckRuns:    make(map[string][]CheckRun),
		},
	}
	if err := s.loadState(); err != nil {
		return nil, err
	}
	if err := s.seedDefaults(context.Background()); err != nil {
		return nil, err
	}
	return s, nil
}

func locateGitHTTPBackend(gitBin string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, gitBin, "--exec-path").Output() // #nosec G204 -- controlled git binary
	if err != nil {
		return "", fmt.Errorf("fake-git: git --exec-path: %w", err)
	}
	execPath := strings.TrimSpace(string(out))
	candidate := filepath.Join(execPath, "git-http-backend")
	if info, statErr := os.Stat(candidate); statErr == nil && !info.IsDir() {
		return candidate, nil
	}
	return "", fmt.Errorf("fake-git: git-http-backend not found at %s", candidate)
}

// Handler returns the root HTTP handler routing REST API, admin, and Git
// smart-HTTP requests.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /repos/{owner}/{repo}", s.handleGetRepo)
	mux.HandleFunc("POST /user/repos", s.handleCreateRepo)
	mux.HandleFunc("POST /orgs/{owner}/repos", s.handleCreateRepo)
	mux.HandleFunc("POST /__admin/repos", s.handleCreateRepo)
	mux.HandleFunc("GET /repos/{owner}/{repo}/pulls", s.handleListPulls)
	mux.HandleFunc("POST /repos/{owner}/{repo}/pulls", s.handleCreatePull)
	mux.HandleFunc("GET /repos/{owner}/{repo}/pulls/{number}", s.handleGetPull)
	mux.HandleFunc("GET /repos/{owner}/{repo}/pulls/{number}/files", s.handlePullFiles)
	mux.HandleFunc("PUT /repos/{owner}/{repo}/pulls/{number}/merge", s.handleMergePull)
	mux.HandleFunc("GET /repos/{owner}/{repo}/commits/{ref}/check-runs", s.handleListCheckRuns)
	mux.HandleFunc("POST /repos/{owner}/{repo}/check-runs", s.handleCreateCheckRun)
	mux.HandleFunc("GET /repos/{owner}/{repo}/commits/{ref}/status", s.handleCommitStatus)
	mux.HandleFunc("GET /repos/{owner}/{repo}/commits/{sha}", s.handleGetCommit)
	mux.HandleFunc("POST /app/installations/{id}/access_tokens", s.handleInstallationToken)
	mux.HandleFunc("POST /__admin/reset", s.handleAdminReset)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isGitSmartHTTPPath(r.URL.Path) {
			s.handleGitSmartHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// --- Git Smart-HTTP ----------------------------------------------------------

func isGitSmartHTTPPath(p string) bool {
	trimmed := strings.TrimPrefix(p, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) < 3 {
		return false
	}
	if !strings.HasSuffix(parts[1], ".git") {
		return false
	}
	repoName := strings.TrimSuffix(parts[1], ".git")
	if !validSlugPart(parts[0]) || !validSlugPart(repoName) {
		return false
	}
	sub := strings.Join(parts[2:], "/")
	return sub == "info/refs" || sub == "HEAD" || sub == "git-upload-pack" || sub == "git-receive-pack" || strings.HasPrefix(sub, "objects/")
}

func (s *Server) handleGitSmartHTTP(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.Split(trimmed, "/")
	owner := parts[0]
	repo := strings.TrimSuffix(parts[1], ".git")
	if !validSlugPart(owner) || !validSlugPart(repo) {
		writeGitHubError(w, http.StatusBadRequest, "invalid repository path")
		return
	}

	barePath := s.bareRepoPath(owner, repo)
	if _, err := os.Stat(filepath.Join(barePath, "HEAD")); os.IsNotExist(err) {
		isPush := r.URL.Query().Get("service") == "git-receive-pack" || strings.HasSuffix(r.URL.Path, "/git-receive-pack")
		if isPush {
			s.mu.Lock()
			_, initErr := s.ensureBareRepo(r.Context(), owner, repo)
			s.mu.Unlock()
			if initErr != nil {
				writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("auto-create repo failed: %v", initErr))
				return
			}
		} else {
			writeGitHubError(w, http.StatusNotFound, "repository not found")
			return
		}
	}

	cgiHandler := &cgi.Handler{
		Path: s.gitHTTPBackend,
		Dir:  s.dataDir,
		Env: []string{
			"GIT_PROJECT_ROOT=" + s.dataDir,
			"GIT_HTTP_EXPORT_ALL=1",
			"REMOTE_USER=dev",
			"PATH=" + os.Getenv("PATH"),
		},
		Logger: nil,
	}
	cgiHandler.ServeHTTP(w, r)
}

// --- Repository Metadata & Creation ------------------------------------------

func (s *Server) handleGetRepo(w http.ResponseWriter, r *http.Request) {
	owner := strings.TrimSpace(r.PathValue("owner"))
	repo := strings.TrimSuffix(strings.TrimSpace(r.PathValue("repo")), ".git")
	if !validSlugPart(owner) || !validSlugPart(repo) {
		writeGitHubError(w, http.StatusBadRequest, "invalid repository name")
		return
	}
	barePath := s.bareRepoPath(owner, repo)
	if _, err := os.Stat(filepath.Join(barePath, "HEAD")); err != nil {
		writeGitHubError(w, http.StatusNotFound, "Not Found")
		return
	}
	base := s.requestBaseURL(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"id":             stableRepoID(owner + "/" + repo),
		"name":           repo,
		"full_name":      owner + "/" + repo,
		"private":        false,
		"default_branch": defaultBranchName,
		"clone_url":      fmt.Sprintf("%s/%s/%s.git", base, owner, repo),
		"html_url":       fmt.Sprintf("%s/%s/%s", base, owner, repo),
		"owner":          map[string]string{"login": owner},
	})
}

func (s *Server) handleCreateRepo(w http.ResponseWriter, r *http.Request) {
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		Owner string `json:"owner"`
		Name  string `json:"name"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		writeGitHubError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	owner := strings.TrimSpace(req.Owner)
	if owner == "" {
		owner = strings.TrimSpace(r.PathValue("owner"))
	}
	if owner == "" {
		owner = "demo"
	}
	name := strings.TrimSuffix(strings.TrimSpace(req.Name), ".git")
	if !validSlugPart(owner) || !validSlugPart(name) {
		writeGitHubError(w, http.StatusUnprocessableEntity, "invalid owner or repository name")
		return
	}

	s.mu.Lock()
	_, err := s.ensureBareRepo(r.Context(), owner, name)
	s.mu.Unlock()
	if err != nil {
		writeGitHubError(w, http.StatusInternalServerError, err.Error())
		return
	}
	base := s.requestBaseURL(r)
	writeJSON(w, http.StatusCreated, map[string]any{
		"id":             stableRepoID(owner + "/" + name),
		"name":           name,
		"full_name":      owner + "/" + name,
		"private":        false,
		"default_branch": defaultBranchName,
		"clone_url":      fmt.Sprintf("%s/%s/%s.git", base, owner, name),
		"html_url":       fmt.Sprintf("%s/%s/%s", base, owner, name),
		"owner":          map[string]string{"login": owner},
	})
}

// --- Pull Requests -----------------------------------------------------------

func (s *Server) handleListPulls(w http.ResponseWriter, r *http.Request) {
	owner, repo, slug, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	stateFilter := strings.ToLower(strings.TrimSpace(q.Get("state")))
	if stateFilter == "" {
		stateFilter = "open"
	}
	headFilter := strings.TrimSpace(q.Get("head"))
	if headFilter != "" {
		if prefixOwner, branch, hasColon := strings.Cut(headFilter, ":"); hasColon {
			if prefixOwner != "" && prefixOwner != owner {
				writeJSON(w, http.StatusOK, []*PullRequest{})
				return
			}
			headFilter = branch
		}
	}
	baseFilter := strings.TrimSpace(q.Get("base"))
	sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort")))
	if sortBy == "" {
		sortBy = "created"
	}
	direction := strings.ToLower(strings.TrimSpace(q.Get("direction")))
	if direction == "" {
		direction = "desc"
	}
	perPage, page := parsePagination(q)

	s.mu.Lock()
	var filtered []*PullRequest
	for _, pr := range s.state.PullRequests[slug] {
		if stateFilter != "all" && pr.State != stateFilter {
			continue
		}
		if headFilter != "" && pr.Head.Ref != headFilter {
			continue
		}
		if baseFilter != "" && pr.Base.Ref != baseFilter {
			continue
		}
		cp := clonePR(pr)
		if cp.State == "open" {
			if sha, err := s.resolveBranchSHA(r.Context(), barePath, cp.Head.Ref); err == nil && sha != "" {
				cp.Head.SHA = sha
			}
		}
		filtered = append(filtered, cp)
	}
	s.mu.Unlock()

	sort.Slice(filtered, func(i, j int) bool {
		var left, right string
		if sortBy == "updated" {
			left, right = filtered[i].UpdatedAt, filtered[j].UpdatedAt
		} else {
			left, right = filtered[i].CreatedAt, filtered[j].CreatedAt
		}
		if left == right {
			if direction == "asc" {
				return filtered[i].Number < filtered[j].Number
			}
			return filtered[i].Number > filtered[j].Number
		}
		if direction == "asc" {
			return left < right
		}
		return left > right
	})

	start := (page - 1) * perPage
	if start >= len(filtered) {
		writeJSON(w, http.StatusOK, []*PullRequest{})
		return
	}
	end := min(start+perPage, len(filtered))
	if end < len(filtered) {
		nextQ := url.Values{}
		for k, vs := range q {
			for _, v := range vs {
				nextQ.Add(k, v)
			}
		}
		nextQ.Set("page", strconv.Itoa(page+1))
		nextQ.Set("per_page", strconv.Itoa(perPage))
		nextURL := fmt.Sprintf("%s/repos/%s/%s/pulls?%s", s.requestBaseURL(r), owner, repo, nextQ.Encode())
		w.Header().Set("Link", fmt.Sprintf(`<%s>; rel="next"`, nextURL))
	}
	writeJSON(w, http.StatusOK, filtered[start:end])
}

func (s *Server) handleCreatePull(w http.ResponseWriter, r *http.Request) {
	owner, repo, slug, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		Title string `json:"title"`
		Head  string `json:"head"`
		Base  string `json:"base"`
		Body  string `json:"body"`
		Draft bool   `json:"draft"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		writeGitHubError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	headBranch := strings.TrimSpace(req.Head)
	if _, b, hasColon := strings.Cut(headBranch, ":"); hasColon {
		headBranch = b
	}
	baseBranch := strings.TrimSpace(req.Base)
	if baseBranch == "" {
		baseBranch = defaultBranchName
	}
	if !validBranch(headBranch) || !validBranch(baseBranch) {
		writeGitHubError(w, http.StatusUnprocessableEntity, "invalid head or base branch")
		return
	}
	headSHA, err := s.resolveBranchSHA(r.Context(), barePath, headBranch)
	if err != nil {
		writeGitHubError(w, http.StatusUnprocessableEntity, fmt.Sprintf("head branch %q not found", headBranch))
		return
	}
	baseSHA, err := s.resolveBranchSHA(r.Context(), barePath, baseBranch)
	if err != nil {
		writeGitHubError(w, http.StatusUnprocessableEntity, fmt.Sprintf("base branch %q not found", baseBranch))
		return
	}

	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = headBranch
	}
	now := s.nowFn().UTC().Format(time.RFC3339)
	baseURL := s.requestBaseURL(r)

	s.mu.Lock()
	for _, existing := range s.state.PullRequests[slug] {
		if existing.State == "open" && existing.Head.Ref == headBranch && existing.Base.Ref == baseBranch {
			s.mu.Unlock()
			writeGitHubError(w, http.StatusUnprocessableEntity, "A pull request already exists for this head and base branch")
			return
		}
	}
	num := s.state.NextPRNumber[slug] + 1
	s.state.NextPRNumber[slug] = num
	pr := &PullRequest{
		Number:  num,
		State:   "open",
		Title:   title,
		Body:    req.Body,
		Draft:   req.Draft,
		HTMLURL: fmt.Sprintf("%s/%s/%s/pull/%d", baseURL, owner, repo, num),
		URL:     fmt.Sprintf("%s/repos/%s/%s/pulls/%d", baseURL, owner, repo, num),
		User:    PRUser{Login: "ao-bot"},
		Head: PRRef{
			Ref:  headBranch,
			SHA:  headSHA,
			Repo: &PRRefRepo{FullName: slug},
		},
		Base: PRRef{
			Ref:  baseBranch,
			SHA:  baseSHA,
			Repo: &PRRefRepo{FullName: slug},
		},
		Merged:    false,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.state.PullRequests[slug] = append(s.state.PullRequests[slug], pr)
	saveErr := s.saveStateLocked()
	out := clonePR(pr)
	s.mu.Unlock()
	if saveErr != nil {
		writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("persist PR state: %v", saveErr))
		return
	}
	writeJSON(w, http.StatusCreated, out)
}

func (s *Server) handleGetPull(w http.ResponseWriter, r *http.Request) {
	_, _, slug, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	num, err := strconv.Atoi(strings.TrimSpace(r.PathValue("number")))
	if err != nil || num <= 0 {
		writeGitHubError(w, http.StatusBadRequest, "invalid pull request number")
		return
	}
	s.mu.Lock()
	pr := s.findPRLocked(slug, num)
	var out *PullRequest
	if pr != nil {
		out = clonePR(pr)
	}
	s.mu.Unlock()
	if out == nil {
		writeGitHubError(w, http.StatusNotFound, "Not Found")
		return
	}
	if out.State == "open" {
		if sha, err := s.resolveBranchSHA(r.Context(), barePath, out.Head.Ref); err == nil && sha != "" {
			out.Head.SHA = sha
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handlePullFiles(w http.ResponseWriter, r *http.Request) {
	_, _, slug, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	num, err := strconv.Atoi(strings.TrimSpace(r.PathValue("number")))
	if err != nil || num <= 0 {
		writeGitHubError(w, http.StatusBadRequest, "invalid pull request number")
		return
	}
	s.mu.Lock()
	pr := s.findPRLocked(slug, num)
	var baseRef, headRef, state string
	if pr != nil {
		baseRef = pr.Base.SHA
		headRef = pr.Head.SHA
		state = pr.State
		if state == "open" {
			if curHead, herr := s.resolveBranchSHA(r.Context(), barePath, pr.Head.Ref); herr == nil && curHead != "" {
				headRef = curHead
			}
			if curBase, berr := s.resolveBranchSHA(r.Context(), barePath, pr.Base.Ref); berr == nil && curBase != "" {
				baseRef = curBase
			}
		}
	}
	s.mu.Unlock()
	if pr == nil {
		writeGitHubError(w, http.StatusNotFound, "Not Found")
		return
	}

	files, err := s.diffPRFiles(r.Context(), barePath, baseRef, headRef)
	if err != nil {
		writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("compute diff: %v", err))
		return
	}
	perPage, page := parsePagination(r.URL.Query())
	start := (page - 1) * perPage
	if start >= len(files) {
		writeJSON(w, http.StatusOK, []PRFile{})
		return
	}
	end := min(start+perPage, len(files))
	writeJSON(w, http.StatusOK, files[start:end])
}

func (s *Server) diffPRFiles(ctx context.Context, barePath, baseSHA, headSHA string) ([]PRFile, error) {
	rangeSpec := baseSHA + "..." + headSHA
	rawNames, err := s.runBareGit(ctx, barePath, "diff", "--name-status", "-z", "-M", "-C", rangeSpec)
	if err != nil {
		// Fall back to two-dot diff when commits share no merge base.
		rangeSpec = baseSHA + ".." + headSHA
		rawNames, err = s.runBareGit(ctx, barePath, "diff", "--name-status", "-z", "-M", "-C", rangeSpec)
		if err != nil {
			return nil, err
		}
	}
	if len(rawNames) == 0 {
		return []PRFile{}, nil
	}
	tokens := bytes.Split(rawNames, []byte{0})
	if len(tokens) > 0 && len(tokens[len(tokens)-1]) == 0 {
		tokens = tokens[:len(tokens)-1]
	}

	var files []PRFile
	for i := 0; i < len(tokens); {
		statusToken := string(tokens[i])
		i++
		if statusToken == "" {
			continue
		}
		code := statusToken[0]
		switch code {
		case 'R', 'C':
			if i+1 >= len(tokens) {
				return nil, fmt.Errorf("truncated git diff status %q", statusToken)
			}
			prev := string(tokens[i])
			curr := string(tokens[i+1])
			i += 2
			st := "renamed"
			if code == 'C' {
				st = "copied"
			}
			patch, _ := s.fileUnifiedPatch(ctx, barePath, rangeSpec, prev, curr)
			files = append(files, PRFile{
				Filename:         curr,
				PreviousFilename: prev,
				Status:           st,
				Patch:            patch,
			})
		case 'A', 'M', 'D', 'T':
			if i >= len(tokens) {
				return nil, fmt.Errorf("truncated git diff status %q", statusToken)
			}
			path := string(tokens[i])
			i++
			st := "modified"
			switch code {
			case 'A':
				st = "added"
			case 'D':
				st = "removed"
			}
			patch, _ := s.fileUnifiedPatch(ctx, barePath, rangeSpec, path)
			files = append(files, PRFile{
				Filename: path,
				Status:   st,
				Patch:    patch,
			})
		default:
			if i < len(tokens) {
				i++
			}
		}
	}
	return files, nil
}

func (s *Server) fileUnifiedPatch(ctx context.Context, barePath, rangeSpec string, paths ...string) (string, error) {
	args := append([]string{"diff", "--no-color", "-M", "-C", "-U3", rangeSpec, "--"}, paths...)
	raw, err := s.runBareGit(ctx, barePath, args...)
	if err != nil {
		return "", err
	}
	return stripDiffFileHeader(string(raw)), nil
}

func stripDiffFileHeader(diffText string) string {
	idx := strings.Index(diffText, "@@ ")
	if idx < 0 {
		return ""
	}
	return strings.TrimRight(diffText[idx:], "\n")
}

func (s *Server) handleMergePull(w http.ResponseWriter, r *http.Request) {
	_, _, slug, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	num, err := strconv.Atoi(strings.TrimSpace(r.PathValue("number")))
	if err != nil || num <= 0 {
		writeGitHubError(w, http.StatusBadRequest, "invalid pull request number")
		return
	}
	var req struct {
		MergeMethod   string `json:"merge_method"`
		SHA           string `json:"sha"`
		CommitTitle   string `json:"commit_title"`
		CommitMessage string `json:"commit_message"`
	}
	if r.Body != nil {
		raw, ok := readBoundedBody(w, r)
		if !ok {
			return
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			if err := json.Unmarshal(raw, &req); err != nil {
				writeGitHubError(w, http.StatusBadRequest, "invalid JSON body")
				return
			}
		}
	}
	method := strings.ToLower(strings.TrimSpace(req.MergeMethod))
	if method == "" {
		method = "merge"
	}
	switch method {
	case "merge", "squash", "rebase":
	default:
		writeGitHubError(w, http.StatusUnprocessableEntity, fmt.Sprintf("unsupported merge_method %q", method))
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	pr := s.findPRLocked(slug, num)
	if pr == nil {
		writeGitHubError(w, http.StatusNotFound, "Not Found")
		return
	}
	if pr.Merged {
		writeGitHubError(w, http.StatusMethodNotAllowed, "Pull Request is already merged")
		return
	}
	if pr.State != "open" {
		writeGitHubError(w, http.StatusMethodNotAllowed, "Pull Request is not open")
		return
	}

	curHeadSHA, err := s.resolveBranchSHA(r.Context(), barePath, pr.Head.Ref)
	if err != nil {
		writeGitHubError(w, http.StatusConflict, fmt.Sprintf("head branch %q no longer exists", pr.Head.Ref))
		return
	}
	if wantSHA := strings.TrimSpace(req.SHA); wantSHA != "" && wantSHA != curHeadSHA {
		writeGitHubError(w, http.StatusConflict, fmt.Sprintf("Head branch was modified: expected %s, got %s", wantSHA, curHeadSHA))
		return
	}
	curBaseSHA, err := s.resolveBranchSHA(r.Context(), barePath, pr.Base.Ref)
	if err != nil {
		writeGitHubError(w, http.StatusConflict, fmt.Sprintf("base branch %q no longer exists", pr.Base.Ref))
		return
	}

	commitMsg := buildMergeCommitMessage(pr, req.CommitTitle, req.CommitMessage)
	mergeSHA, err := s.performBareMerge(r.Context(), barePath, pr.Base.Ref, pr.Head.Ref, method, commitMsg)
	if err != nil {
		writeGitHubError(w, http.StatusConflict, fmt.Sprintf("Pull Request could not be merged: %v", err))
		return
	}

	now := s.nowFn().UTC().Format(time.RFC3339)
	pr.Head.SHA = curHeadSHA
	pr.Base.SHA = curBaseSHA
	pr.State = "closed"
	pr.Merged = true
	pr.MergeCommitSHA = mergeSHA
	pr.MergedAt = &now
	pr.ClosedAt = &now
	pr.UpdatedAt = now
	if err := s.saveStateLocked(); err != nil {
		writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("persist merged PR state: %v", err))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"sha":     mergeSHA,
		"merged":  true,
		"message": "Pull Request successfully merged",
	})
}

func buildMergeCommitMessage(pr *PullRequest, title, msg string) string {
	t := strings.TrimSpace(title)
	if t == "" {
		t = fmt.Sprintf("Merge pull request #%d from %s\n\n%s", pr.Number, pr.Head.Ref, pr.Title)
	}
	if extra := strings.TrimSpace(msg); extra != "" {
		return t + "\n\n" + extra
	}
	if body := strings.TrimSpace(pr.Body); body != "" {
		return t + "\n\n" + body
	}
	return t
}

func (s *Server) performBareMerge(ctx context.Context, barePath, baseBranch, headBranch, method, commitMsg string) (string, error) {
	tmpDir, err := os.MkdirTemp("", "fake-git-merge-*")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if _, err := s.runGit(ctx, "", "clone", "--quiet", "--branch", baseBranch, barePath, tmpDir); err != nil {
		return "", fmt.Errorf("clone base: %w", err)
	}
	if _, err := s.runGit(ctx, tmpDir, "fetch", "--quiet", "origin", "refs/heads/"+headBranch+":refs/remotes/origin/"+headBranch); err != nil {
		return "", fmt.Errorf("fetch head: %w", err)
	}
	target := "refs/remotes/origin/" + headBranch
	switch method {
	case "squash":
		if _, err := s.runGit(ctx, tmpDir, "merge", "--quiet", "--squash", target); err != nil {
			return "", fmt.Errorf("squash merge: %w", err)
		}
		if _, err := s.runGit(ctx, tmpDir, "commit", "--quiet", "-m", commitMsg); err != nil {
			return "", fmt.Errorf("commit squash: %w", err)
		}
	case "rebase":
		if _, err := s.runGit(ctx, tmpDir, "checkout", "--quiet", "-B", headBranch, target); err != nil {
			return "", fmt.Errorf("checkout head for rebase: %w", err)
		}
		if _, err := s.runGit(ctx, tmpDir, "rebase", "--quiet", baseBranch); err != nil {
			return "", fmt.Errorf("rebase onto base: %w", err)
		}
		if _, err := s.runGit(ctx, tmpDir, "checkout", "--quiet", baseBranch); err != nil {
			return "", fmt.Errorf("checkout base after rebase: %w", err)
		}
		if _, err := s.runGit(ctx, tmpDir, "merge", "--quiet", "--ff-only", headBranch); err != nil {
			return "", fmt.Errorf("ff-only after rebase: %w", err)
		}
	default:
		if _, err := s.runGit(ctx, tmpDir, "merge", "--quiet", "--no-ff", "-m", commitMsg, target); err != nil {
			return "", fmt.Errorf("merge: %w", err)
		}
	}

	if _, err := s.runGit(ctx, tmpDir, "push", "--quiet", "origin", "HEAD:refs/heads/"+baseBranch); err != nil {
		return "", fmt.Errorf("push merged base: %w", err)
	}
	shaOut, err := s.runGit(ctx, tmpDir, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(shaOut)), nil
}

// --- Check Runs, Commit Status, Commits & App Tokens -------------------------

func (s *Server) handleListCheckRuns(w http.ResponseWriter, r *http.Request) {
	owner, repo, slug, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	ref := strings.TrimSpace(r.PathValue("ref"))
	if !validRef(ref) {
		writeGitHubError(w, http.StatusBadRequest, "invalid commit ref")
		return
	}
	resolvedSHA := ref
	if out, err := s.runBareGit(r.Context(), barePath, "rev-parse", "--verify", ref+"^{commit}"); err == nil {
		resolvedSHA = strings.TrimSpace(string(out))
	}

	baseURL := s.requestBaseURL(r)
	key := slug + "@" + resolvedSHA
	s.mu.Lock()
	custom := append([]CheckRun(nil), s.state.CheckRuns[key]...)
	s.mu.Unlock()

	defaultNames := []string{"ci", "tests", "lint", "ao/criteria"}
	overridden := make(map[string]struct{}, len(custom))
	for _, c := range custom {
		overridden[strings.ToLower(strings.TrimSpace(c.Name))] = struct{}{}
	}
	runs := make([]CheckRun, 0, len(custom)+len(defaultNames))
	for i, name := range defaultNames {
		if _, exists := overridden[strings.ToLower(name)]; exists {
			continue
		}
		runs = append(runs, CheckRun{
			ID:         i + 1,
			Name:       name,
			HeadSHA:    resolvedSHA,
			Status:     "completed",
			Conclusion: "success",
			HTMLURL:    fmt.Sprintf("%s/%s/%s/runs/%d", baseURL, owner, repo, i+1),
		})
	}
	runs = append(runs, custom...)

	perPage, page := parsePagination(r.URL.Query())
	start := (page - 1) * perPage
	var pageRuns []CheckRun
	if start < len(runs) {
		end := min(start+perPage, len(runs))
		pageRuns = runs[start:end]
	} else {
		pageRuns = []CheckRun{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total_count": len(runs),
		"check_runs":  pageRuns,
	})
}

func (s *Server) handleCreateCheckRun(w http.ResponseWriter, r *http.Request) {
	owner, repo, slug, _, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		Name       string `json:"name"`
		HeadSHA    string `json:"head_sha"`
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		writeGitHubError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Name) == "" || !validRef(strings.TrimSpace(req.HeadSHA)) {
		writeGitHubError(w, http.StatusUnprocessableEntity, "name and head_sha are required")
		return
	}
	status := strings.TrimSpace(req.Status)
	if status == "" {
		status = "completed"
	}
	conclusion := strings.TrimSpace(req.Conclusion)
	if conclusion == "" && status == "completed" {
		conclusion = "success"
	}

	key := slug + "@" + strings.TrimSpace(req.HeadSHA)
	s.mu.Lock()
	existing := s.state.CheckRuns[key]
	cr := CheckRun{
		ID:         len(existing) + 2,
		Name:       strings.TrimSpace(req.Name),
		HeadSHA:    strings.TrimSpace(req.HeadSHA),
		Status:     status,
		Conclusion: conclusion,
		HTMLURL:    fmt.Sprintf("%s/%s/%s/runs/%d", s.requestBaseURL(r), owner, repo, len(existing)+2),
	}
	s.state.CheckRuns[key] = append(existing, cr)
	_ = s.saveStateLocked()
	s.mu.Unlock()

	writeJSON(w, http.StatusCreated, cr)
}

func (s *Server) handleCommitStatus(w http.ResponseWriter, r *http.Request) {
	owner, repo, _, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	ref := strings.TrimSpace(r.PathValue("ref"))
	if !validRef(ref) {
		writeGitHubError(w, http.StatusBadRequest, "invalid commit ref")
		return
	}
	resolvedSHA := ref
	if out, err := s.runBareGit(r.Context(), barePath, "rev-parse", "--verify", ref+"^{commit}"); err == nil {
		resolvedSHA = strings.TrimSpace(string(out))
	}
	baseURL := s.requestBaseURL(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"state":       "success",
		"sha":         resolvedSHA,
		"total_count": 1,
		"statuses": []map[string]any{
			{
				"context":     "ci",
				"state":       "success",
				"description": "Deterministic fake-git CI check passed",
				"target_url":  fmt.Sprintf("%s/%s/%s/commit/%s", baseURL, owner, repo, resolvedSHA),
			},
		},
	})
}

func (s *Server) handleGetCommit(w http.ResponseWriter, r *http.Request) {
	owner, repo, _, barePath, ok := s.resolveExistingRepo(w, r)
	if !ok {
		return
	}
	sha := strings.TrimSpace(r.PathValue("sha"))
	if !validRef(sha) {
		writeGitHubError(w, http.StatusBadRequest, "invalid commit sha")
		return
	}
	out, err := s.runBareGit(r.Context(), barePath, "show", "-s", "--format=%H%x00%an%x00%ae%x00%aI%x00%B", sha)
	if err != nil {
		writeGitHubError(w, http.StatusNotFound, "Not Found")
		return
	}
	parts := bytes.SplitN(out, []byte{0}, 5)
	if len(parts) < 5 {
		writeGitHubError(w, http.StatusInternalServerError, "unexpected git show output")
		return
	}
	fullSHA := strings.TrimSpace(string(parts[0]))
	authorName := string(parts[1])
	authorEmail := string(parts[2])
	authorDate := strings.TrimSpace(string(parts[3]))
	message := strings.TrimRight(string(parts[4]), "\r\n")

	baseURL := s.requestBaseURL(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"sha":      fullSHA,
		"html_url": fmt.Sprintf("%s/%s/%s/commit/%s", baseURL, owner, repo, fullSHA),
		"commit": map[string]any{
			"message": message,
			"author": map[string]any{
				"name":  authorName,
				"email": authorEmail,
				"date":  authorDate,
			},
		},
	})
}

func (s *Server) handleInstallationToken(w http.ResponseWriter, _ *http.Request) {
	expiresAt := s.nowFn().UTC().Add(time.Hour).Format(time.RFC3339)
	writeJSON(w, http.StatusCreated, map[string]any{
		"token":      fakeInstallToken,
		"expires_at": expiresAt,
	})
}

// --- Admin Reset -------------------------------------------------------------

func (s *Server) handleAdminReset(w http.ResponseWriter, r *http.Request) {
	prefix := strings.TrimSpace(r.URL.Query().Get("prefix"))
	if r.Body != nil {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if err == nil && len(bytes.TrimSpace(raw)) > 0 {
			var body struct {
				Prefix string `json:"prefix"`
			}
			if json.Unmarshal(raw, &body) == nil && strings.TrimSpace(body.Prefix) != "" {
				prefix = strings.TrimSpace(body.Prefix)
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if prefix == "" {
		entries, err := os.ReadDir(s.dataDir)
		if err != nil {
			writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("read data-dir: %v", err))
			return
		}
		for _, e := range entries {
			if err := os.RemoveAll(filepath.Join(s.dataDir, e.Name())); err != nil {
				writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("clear %s: %v", e.Name(), err))
				return
			}
		}
		s.state = persistedState{
			NextPRNumber: make(map[string]int),
			PullRequests: make(map[string][]*PullRequest),
			CheckRuns:    make(map[string][]CheckRun),
		}
		if err := s.seedDefaults(r.Context()); err != nil {
			writeGitHubError(w, http.StatusInternalServerError, fmt.Sprintf("re-seed defaults: %v", err))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "reset",
			"mode":   "full",
		})
		return
	}

	// Scoped non-destructive reset: remove only matching branches & PRs.
	removedBranches := 0
	removedPRs := 0

	for slug, prs := range s.state.PullRequests {
		kept := prs[:0]
		for _, pr := range prs {
			if matchesPrefixBranch(pr.Head.Ref, prefix) {
				removedPRs++
				continue
			}
			kept = append(kept, pr)
		}
		s.state.PullRequests[slug] = kept
	}

	owners, _ := os.ReadDir(s.dataDir)
	for _, ownerEnt := range owners {
		if !ownerEnt.IsDir() {
			continue
		}
		ownerDir := filepath.Join(s.dataDir, ownerEnt.Name())
		repos, _ := os.ReadDir(ownerDir)
		for _, repoEnt := range repos {
			if !repoEnt.IsDir() || !strings.HasSuffix(repoEnt.Name(), ".git") {
				continue
			}
			barePath := filepath.Join(ownerDir, repoEnt.Name())
			ctx := r.Context()
			out, err := s.runBareGit(ctx, barePath, "for-each-ref", "--format=%(refname:short)", "refs/heads")
			if err != nil {
				continue
			}
			var matchingBranches []string
			for line := range strings.SplitSeq(string(out), "\n") {
				branch := strings.TrimSpace(line)
				if branch == "" || branch == defaultBranchName {
					continue
				}
				if matchesPrefixBranch(branch, prefix) {
					matchingBranches = append(matchingBranches, branch)
				}
			}
			for _, branch := range matchingBranches {
				if _, derr := s.runBareGit(ctx, barePath, "update-ref", "-d", "refs/heads/"+branch); derr == nil {
					removedBranches++
				}
			}
		}
	}
	_ = s.saveStateLocked()

	writeJSON(w, http.StatusOK, map[string]any{
		"status":           "reset",
		"mode":             "scoped",
		"prefix":           prefix,
		"removed_branches": removedBranches,
		"removed_prs":      removedPRs,
	})
}

func matchesPrefixBranch(branch, prefix string) bool {
	return strings.HasPrefix(branch, prefix) ||
		strings.HasPrefix(branch, "story/"+prefix) ||
		strings.HasPrefix(branch, "ao/"+prefix)
}

// --- Git & State Helpers -----------------------------------------------------

func (s *Server) bareRepoPath(owner, repo string) string {
	return filepath.Join(s.dataDir, owner, repo+".git")
}

func (s *Server) ensureBareRepo(ctx context.Context, owner, repo string) (string, error) {
	barePath := s.bareRepoPath(owner, repo)
	if _, err := os.Stat(filepath.Join(barePath, "HEAD")); err == nil {
		return barePath, nil
	}
	if err := os.MkdirAll(filepath.Dir(barePath), 0o750); err != nil {
		return "", fmt.Errorf("create owner dir: %w", err)
	}
	if _, err := s.runGit(ctx, "", "init", "--quiet", "--bare", "--initial-branch="+defaultBranchName, barePath); err != nil {
		return "", fmt.Errorf("git init --bare: %w", err)
	}
	if _, err := s.runBareGit(ctx, barePath, "config", "http.receivepack", "true"); err != nil {
		return "", fmt.Errorf("git config http.receivepack: %w", err)
	}
	if _, err := s.runBareGit(ctx, barePath, "config", "receive.denyNonFastForwards", "false"); err != nil {
		return "", fmt.Errorf("git config receive.denyNonFastForwards: %w", err)
	}
	return barePath, nil
}

func (s *Server) resolveBranchSHA(ctx context.Context, barePath, branch string) (string, error) {
	out, err := s.runBareGit(ctx, barePath, "rev-parse", "--verify", "refs/heads/"+branch)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func (s *Server) runBareGit(ctx context.Context, barePath string, args ...string) ([]byte, error) {
	full := append([]string{"--git-dir=" + barePath}, args...)
	return s.runGit(ctx, "", full...)
}

func (s *Server) runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	runCtx, cancel := context.WithTimeout(ctx, defaultGitTimeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, s.gitBin, args...) // #nosec G204,G702 -- controlled git binary with validated repository/ref args
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME="+defaultGitAuthor,
		"GIT_AUTHOR_EMAIL="+defaultGitEmail,
		"GIT_COMMITTER_NAME="+defaultGitAuthor,
		"GIT_COMMITTER_EMAIL="+defaultGitEmail,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		if msg != "" {
			return nil, fmt.Errorf("%w: %s", err, msg)
		}
		return nil, err
	}
	return stdout.Bytes(), nil
}

func (s *Server) resolveExistingRepo(w http.ResponseWriter, r *http.Request) (owner, repo, slug, barePath string, ok bool) {
	owner = strings.TrimSpace(r.PathValue("owner"))
	repo = strings.TrimSuffix(strings.TrimSpace(r.PathValue("repo")), ".git")
	if !validSlugPart(owner) || !validSlugPart(repo) {
		writeGitHubError(w, http.StatusBadRequest, "invalid repository name")
		return "", "", "", "", false
	}
	barePath = s.bareRepoPath(owner, repo)
	if _, err := os.Stat(filepath.Join(barePath, "HEAD")); err != nil {
		writeGitHubError(w, http.StatusNotFound, "Not Found")
		return "", "", "", "", false
	}
	return owner, repo, owner + "/" + repo, barePath, true
}

func (s *Server) findPRLocked(slug string, number int) *PullRequest {
	for _, pr := range s.state.PullRequests[slug] {
		if pr.Number == number {
			return pr
		}
	}
	return nil
}

func (s *Server) loadState() error {
	path := filepath.Join(s.dataDir, stateFileName)
	raw, err := os.ReadFile(path) // #nosec G304 -- state file inside server dataDir
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("fake-git: read state: %w", err)
	}
	var st persistedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("fake-git: decode state: %w", err)
	}
	if st.NextPRNumber == nil {
		st.NextPRNumber = make(map[string]int)
	}
	if st.PullRequests == nil {
		st.PullRequests = make(map[string][]*PullRequest)
	}
	if st.CheckRuns == nil {
		st.CheckRuns = make(map[string][]CheckRun)
	}
	s.state = st
	return nil
}

func (s *Server) saveStateLocked() error {
	raw, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(s.dataDir, stateFileName)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (s *Server) requestBaseURL(r *http.Request) string {
	if s.baseURL != "" {
		return s.baseURL
	}
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = "localhost:8091"
	}
	return scheme + "://" + host
}

func clonePR(pr *PullRequest) *PullRequest {
	if pr == nil {
		return nil
	}
	cp := *pr
	if pr.Head.Repo != nil {
		r := *pr.Head.Repo
		cp.Head.Repo = &r
	}
	if pr.Base.Repo != nil {
		r := *pr.Base.Repo
		cp.Base.Repo = &r
	}
	if pr.MergedAt != nil {
		v := *pr.MergedAt
		cp.MergedAt = &v
	}
	if pr.ClosedAt != nil {
		v := *pr.ClosedAt
		cp.ClosedAt = &v
	}
	return &cp
}

func parsePagination(q url.Values) (perPage, page int) {
	perPage = defaultPerPage
	page = 1
	if raw := strings.TrimSpace(q.Get("per_page")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			perPage = min(n, maxPerPage)
		}
	}
	if raw := strings.TrimSpace(q.Get("page")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			page = n
		}
	}
	return perPage, page
}

func validSlugPart(s string) bool {
	return reNamePart.MatchString(s) && !strings.Contains(s, "..")
}

func validBranch(s string) bool {
	return s != "" && !strings.HasPrefix(s, "-") && !strings.HasPrefix(s, "/") &&
		!strings.HasSuffix(s, "/") && !strings.Contains(s, "..") && reBranchName.MatchString(s)
}

func validRef(s string) bool {
	return s != "" && !strings.HasPrefix(s, "-") && !strings.Contains(s, "..") && reGitRef.MatchString(s)
}

func stableRepoID(slug string) int {
	h := 17
	for i := range len(slug) {
		h = h*31 + int(slug[i])
	}
	if h < 0 {
		h = -h
	}
	return h%900000 + 1000
}

func readBoundedBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Body == nil {
		return nil, true
	}
	defer func() { _ = r.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		writeGitHubError(w, http.StatusBadRequest, "failed to read request body")
		return nil, false
	}
	if len(raw) > maxJSONBodyBytes {
		writeGitHubError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return nil, false
	}
	return raw, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeGitHubError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{
		"message": message,
	})
}

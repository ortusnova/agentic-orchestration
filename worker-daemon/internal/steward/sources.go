package steward

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

// ChangeSnapshot describes an active or archived OpenSpec change in a
// configured planning_store.
type ChangeSnapshot struct {
	ID            string            `json:"id"`
	Path          string            `json:"path"`
	Proposal      string            `json:"proposal,omitempty"`
	Design        string            `json:"design,omitempty"`
	TasksMarkdown string            `json:"tasks_markdown,omitempty"`
	UpdatedAt     time.Time         `json:"updated_at"`
	Archived      bool              `json:"archived,omitempty"`
	ArchiveName   string            `json:"archive_name,omitempty"`
	SupersededBy  string            `json:"superseded_by,omitempty"`
	Files         map[string][]byte `json:"files,omitempty"`
}

// PlanningStore reads goals.yaml and OpenSpec change state from a configured
// planning_store repository.
type PlanningStore interface {
	ReadGoals(ctx context.Context) ([]byte, error)
	ListChanges(ctx context.Context) ([]ChangeSnapshot, error)
	ReadFile(ctx context.Context, relPath string) ([]byte, error)
}

// MutationKind identifies a file mutation applied to a planning_store branch.
type MutationKind string

const (
	MutationWrite  MutationKind = "write"
	MutationDelete MutationKind = "delete"
)

// FileMutation is a single deterministic file operation planned by spec-steward.
type FileMutation struct {
	Kind    MutationKind `json:"kind"`
	Path    string       `json:"path"`
	Content []byte       `json:"content,omitempty"`
}

// PRRequest describes a clean hygiene pull request opened against the
// configured planning_store.
type PRRequest struct {
	Repository    string         `json:"repository"`
	BaseBranch    string         `json:"base_branch"`
	Branch        string         `json:"branch"`
	CommitMessage string         `json:"commit_message"`
	Title         string         `json:"title"`
	Body          string         `json:"body"`
	Mutations     []FileMutation `json:"mutations"`
}

// PRResult describes a pull request created against the planning_store.
type PRResult struct {
	Number    int    `json:"number"`
	URL       string `json:"url"`
	Branch    string `json:"branch"`
	CommitSHA string `json:"commit_sha"`
}

// PlanningStoreWriter applies validated file mutations and opens a clean PR on
// the configured planning_store.
type PlanningStoreWriter interface {
	OpenHygienePR(ctx context.Context, req PRRequest) (PRResult, error)
}

// SCMPRCreator creates a pull request once a clean branch has been committed
// (and pushed when configured) in the planning_store.
type SCMPRCreator interface {
	CreatePR(ctx context.Context, repo, baseBranch, headBranch, title, body string) (PRResult, error)
}

// HTTPPlanningStore implements PlanningStore and PlanningStoreWriter by
// calling ao-control's /api/v1/planning-store/{snapshot,hygiene-pr} endpoints
// authenticated via an internal control-plane bearer token. This allows
// in-cluster stewards-worker pods to inspect goals.yaml/openspec/changes/ and
// open validated spec-hygiene PRs with zero public internet egress and zero
// direct GitHub tokens.
type HTTPPlanningStore struct {
	BaseURL   string
	Token     secret.Secret
	TokenFile string
	HTTP      *http.Client
	Timeout   time.Duration
}

var (
	_ PlanningStore       = (*HTTPPlanningStore)(nil)
	_ PlanningStoreWriter = (*HTTPPlanningStore)(nil)
)

type httpPlanningStoreSnapshot struct {
	GoalsYAML string            `json:"goals_yaml"`
	Changes   []ChangeSnapshot  `json:"changes"`
	Files     map[string]string `json:"files,omitempty"`
}

func (s *HTTPPlanningStore) fetchSnapshot(ctx context.Context) (httpPlanningStoreSnapshot, error) {
	if s == nil || strings.TrimSpace(s.BaseURL) == "" {
		return httpPlanningStoreSnapshot{}, errors.New("steward: planning_store url is required")
	}
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endpoint := strings.TrimRight(strings.TrimSpace(s.BaseURL), "/")
	if !strings.HasSuffix(endpoint, "/snapshot") {
		endpoint += "/snapshot"
	}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return httpPlanningStoreSnapshot{}, err
	}
	req.Header.Set("Accept", "application/json")
	tok, err := resolveBearerToken(s.Token.Expose(), s.TokenFile)
	if err != nil {
		return httpPlanningStoreSnapshot{}, fmt.Errorf("steward: read planning_store token_file: %w", err)
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if tid := strings.TrimSpace(cp.TenantIDFromContext(ctx)); tid != "" {
		req.Header.Set(cp.HeaderTenantID, tid)
	}
	client := s.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return httpPlanningStoreSnapshot{}, fmt.Errorf("steward: planning_store GET: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return httpPlanningStoreSnapshot{}, fmt.Errorf("steward: read planning_store body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return httpPlanningStoreSnapshot{}, fmt.Errorf("steward: planning_store HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var snap httpPlanningStoreSnapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		return httpPlanningStoreSnapshot{}, fmt.Errorf("steward: decode planning_store snapshot: %w", err)
	}
	return snap, nil
}

// ReadGoals fetches goals.yaml from the remote planning-store snapshot.
func (s *HTTPPlanningStore) ReadGoals(ctx context.Context) ([]byte, error) {
	snap, err := s.fetchSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	if snap.GoalsYAML != "" {
		return []byte(snap.GoalsYAML), nil
	}
	if raw, ok := snap.Files["goals.yaml"]; ok && raw != "" {
		return []byte(raw), nil
	}
	return nil, os.ErrNotExist
}

// ListChanges fetches active and archived OpenSpec change snapshots.
func (s *HTTPPlanningStore) ListChanges(ctx context.Context) ([]ChangeSnapshot, error) {
	snap, err := s.fetchSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	for i := range snap.Changes {
		if snap.Changes[i].Archived {
			snap.Changes[i].Proposal = ""
			snap.Changes[i].Design = ""
			snap.Changes[i].TasksMarkdown = ""
			snap.Changes[i].Files = nil
			continue
		}
		if snap.Changes[i].Files == nil {
			snap.Changes[i].Files = make(map[string][]byte)
		}
		if snap.Changes[i].Proposal != "" {
			snap.Changes[i].Files["proposal.md"] = []byte(snap.Changes[i].Proposal)
		}
		if snap.Changes[i].Design != "" {
			snap.Changes[i].Files["design.md"] = []byte(snap.Changes[i].Design)
		}
		if snap.Changes[i].TasksMarkdown != "" {
			snap.Changes[i].Files["tasks.md"] = []byte(snap.Changes[i].TasksMarkdown)
		}
	}
	return snap.Changes, nil
}

// ReadFile fetches a relative file from the planning-store snapshot.
func (s *HTTPPlanningStore) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	clean := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(relPath)), "./")
	if clean == "" || clean == "." || strings.HasPrefix(clean, "..") || strings.HasPrefix(clean, "/") {
		return nil, fmt.Errorf("steward: invalid planning_store path %q", relPath)
	}
	snap, err := s.fetchSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	if clean == "goals.yaml" && snap.GoalsYAML != "" {
		return []byte(snap.GoalsYAML), nil
	}
	if content, ok := snap.Files[clean]; ok {
		return []byte(content), nil
	}
	return nil, os.ErrNotExist
}

// OpenHygienePR submits validated file mutations to ao-control's
// POST /api/v1/planning-store/hygiene-pr endpoint so in-cluster steward
// workers can open planning_store PRs without holding raw forge credentials.
func (s *HTTPPlanningStore) OpenHygienePR(ctx context.Context, req PRRequest) (PRResult, error) {
	if s == nil || strings.TrimSpace(s.BaseURL) == "" {
		return PRResult{}, errors.New("steward: planning_store url is required")
	}
	if len(req.Mutations) == 0 {
		return PRResult{}, errors.New("steward: no file mutations provided")
	}
	for _, m := range req.Mutations {
		if err := ValidateMutablePlanningPath(m.Path); err != nil {
			return PRResult{}, err
		}
	}

	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	base := strings.TrimRight(strings.TrimSpace(s.BaseURL), "/")
	base = strings.TrimSuffix(base, "/snapshot")
	endpoint := base + "/hygiene-pr"

	payload, err := json.Marshal(req)
	if err != nil {
		return PRResult{}, fmt.Errorf("steward: encode hygiene PR request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(cctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return PRResult{}, err
	}
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("Content-Type", "application/json")
	tok, err := resolveBearerToken(s.Token.Expose(), s.TokenFile)
	if err != nil {
		return PRResult{}, fmt.Errorf("steward: read planning_store token_file: %w", err)
	}
	if tok != "" {
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	}
	if tid := strings.TrimSpace(cp.TenantIDFromContext(ctx)); tid != "" {
		httpReq.Header.Set(cp.HeaderTenantID, tid)
	}

	client := s.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return PRResult{}, fmt.Errorf("steward: planning_store POST hygiene-pr: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return PRResult{}, fmt.Errorf("steward: read planning_store hygiene-pr response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return PRResult{}, fmt.Errorf("steward: planning_store hygiene-pr HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var res PRResult
	if err := json.Unmarshal(body, &res); err != nil {
		return PRResult{}, fmt.Errorf("steward: decode planning_store hygiene-pr result: %w", err)
	}
	return res, nil
}

func resolveBearerToken(inline, tokenFile string) (string, error) {
	if trimmed := strings.TrimSpace(inline); trimmed != "" {
		return trimmed, nil
	}
	if strings.TrimSpace(tokenFile) == "" {
		return "", nil
	}
	raw, err := os.ReadFile(tokenFile) // #nosec G304 -- operator-configured token file
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func isReadOnlyMCPEndpoint(rawURL string) bool {
	return strings.Contains(strings.TrimSpace(rawURL), "/mcp/ro/")
}

func callJSONRPCMCPTool(ctx context.Context, client *http.Client, endpoint, token, identityHeader, workerID, tool string, args any) (json.RawMessage, error) {
	mc := &cp.MCPClient{
		Endpoint:       endpoint,
		BearerToken:    secret.New(token),
		IdentityHeader: identityHeader,
		WorkerID:       workerID,
		HTTP:           client,
	}
	raw, err := mc.CallToolRaw(ctx, tool, args)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage("{}"), nil
	}
	return raw, nil
}

// GitPlanningStore implements PlanningStore and PlanningStoreWriter over any
// configured Git checkout of a planning_store repository.
type GitPlanningStore struct {
	Dir         string
	GoalsPath   string // default: "goals.yaml"
	OpenSpecDir string // default: "openspec"
	BaseBranch  string // default: "main"
	Git         string // default: "git"
	AuthorName  string // default: "spec-steward"
	AuthorEmail string // default: "spec-steward@ao.invalid"
	PRCreator   SCMPRCreator
	Timeout     time.Duration // default: 30s

	mu sync.Mutex
}

func (s *GitPlanningStore) goalsRelPath() string {
	if strings.TrimSpace(s.GoalsPath) == "" {
		return "goals.yaml"
	}
	return filepath.ToSlash(strings.TrimSpace(s.GoalsPath))
}

func (s *GitPlanningStore) openSpecRelDir() string {
	if strings.TrimSpace(s.OpenSpecDir) == "" {
		return "openspec"
	}
	return filepath.ToSlash(strings.TrimSpace(s.OpenSpecDir))
}

func (s *GitPlanningStore) baseBranch() string {
	if strings.TrimSpace(s.BaseBranch) == "" {
		return "main"
	}
	return strings.TrimSpace(s.BaseBranch)
}

// ReadGoals reads the configured goals.yaml from the planning_store.
func (s *GitPlanningStore) ReadGoals(ctx context.Context) ([]byte, error) {
	return s.ReadFile(ctx, s.goalsRelPath())
}

// ReadFile reads a file relative to the planning_store root, refusing path
// traversal outside s.Dir.
func (s *GitPlanningStore) ReadFile(_ context.Context, relPath string) ([]byte, error) {
	if s == nil || strings.TrimSpace(s.Dir) == "" {
		return nil, errors.New("steward: planning_store dir is required")
	}
	full, err := safeJoin(s.Dir, relPath)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(full) // #nosec G304 -- path containment verified by safeJoin
}

var (
	archivePrefixRE = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}-(.+)$`)
	supersededByRE  = regexp.MustCompile(`(?im)^(?:\*\*|)?superseded[\s_-]*by(?:\*\*|)?\s*:\s*` + "`?" + `([A-Za-z0-9][A-Za-z0-9._-]*)` + "`?")
)

// ListChanges scans active changes under <openspec>/changes/<id>/ and archived
// changes under <openspec>/changes/archive/<dir>/.
func (s *GitPlanningStore) ListChanges(ctx context.Context) ([]ChangeSnapshot, error) {
	if s == nil || strings.TrimSpace(s.Dir) == "" {
		return nil, errors.New("steward: planning_store dir is required")
	}
	changesRoot, err := safeJoin(s.Dir, filepath.Join(s.openSpecRelDir(), "changes"))
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(changesRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("steward: read changes dir: %w", err)
	}

	var out []ChangeSnapshot
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == "archive" {
			archived, err := s.listArchivedChanges(ctx, filepath.Join(changesRoot, "archive"))
			if err != nil {
				return nil, err
			}
			out = append(out, archived...)
			continue
		}
		relDir := filepath.ToSlash(filepath.Join(s.openSpecRelDir(), "changes", name))
		snap, err := s.readChangeDir(ctx, name, relDir, filepath.Join(changesRoot, name), false, "")
		if err != nil {
			return nil, err
		}
		out = append(out, snap)
	}
	slices.SortFunc(out, func(a, b ChangeSnapshot) int {
		if a.Archived != b.Archived {
			if !a.Archived {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

func (s *GitPlanningStore) listArchivedChanges(ctx context.Context, archiveDir string) ([]ChangeSnapshot, error) {
	entries, err := os.ReadDir(archiveDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("steward: read archive dir: %w", err)
	}
	out := make([]ChangeSnapshot, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dirName := entry.Name()
		changeID := dirName
		if m := archivePrefixRE.FindStringSubmatch(dirName); len(m) == 2 {
			changeID = m[1]
		}
		relDir := filepath.ToSlash(filepath.Join(s.openSpecRelDir(), "changes", "archive", dirName))
		snap, err := s.readChangeDir(ctx, changeID, relDir, filepath.Join(archiveDir, dirName), true, dirName)
		if err != nil {
			return nil, err
		}
		out = append(out, snap)
	}
	return out, nil
}

func (s *GitPlanningStore) readChangeDir(ctx context.Context, id, relDir, absDir string, archived bool, archiveName string) (ChangeSnapshot, error) {
	snap := ChangeSnapshot{
		ID:          id,
		Path:        relDir,
		Archived:    archived,
		ArchiveName: archiveName,
		Files:       make(map[string][]byte),
	}

	root, err := os.OpenRoot(absDir)
	if err != nil {
		return ChangeSnapshot{}, fmt.Errorf("steward: open change dir %s: %w", id, err)
	}
	defer func() { _ = root.Close() }()

	var latestMod time.Time
	err = filepath.WalkDir(absDir, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(absDir, p)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		data, err := root.ReadFile(rel)
		if err != nil {
			return err
		}
		snap.Files[slashRel] = data
		if info, err := d.Info(); err == nil && info.ModTime().After(latestMod) {
			latestMod = info.ModTime().UTC()
		}
		switch slashRel {
		case "proposal.md":
			snap.Proposal = string(data)
		case "design.md":
			snap.Design = string(data)
		case "tasks.md":
			snap.TasksMarkdown = string(data)
		}
		return nil
	})
	if err != nil {
		return ChangeSnapshot{}, fmt.Errorf("steward: scan change %s: %w", id, err)
	}

	snap.SupersededBy = extractSupersededBy(snap.Proposal, snap.Design)
	if archived {
		snap.Proposal = ""
		snap.Design = ""
		snap.TasksMarkdown = ""
		snap.Files = nil
	}
	if gitTime, ok := s.gitLastCommitTime(ctx, relDir); ok {
		snap.UpdatedAt = gitTime
	} else {
		snap.UpdatedAt = latestMod
	}
	return snap, nil
}

func extractSupersededBy(proposal, design string) string {
	for _, doc := range []string{proposal, design} {
		if m := supersededByRE.FindStringSubmatch(doc); len(m) == 2 {
			return strings.TrimSpace(m[1])
		}
	}
	return ""
}

func (s *GitPlanningStore) gitLastCommitTime(ctx context.Context, relPath string) (time.Time, bool) {
	if _, err := os.Stat(filepath.Join(s.Dir, ".git")); err != nil {
		return time.Time{}, false
	}
	out, err := s.gitOutput(ctx, "log", "-1", "--format=%ct", "--", relPath)
	if err != nil {
		return time.Time{}, false
	}
	secStr := strings.TrimSpace(out)
	if secStr == "" {
		return time.Time{}, false
	}
	sec, err := strconv.ParseInt(secStr, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(sec, 0).UTC(), true
}

// OpenHygienePR validates EVERY mutation in req.Mutations against
// ValidateMutablePlanningPath before touching disk, applies them onto a clean
// Git branch in s.Dir, commits them, and invokes PRCreator when configured.
// It never touches openspec/decisions/ or keys.yaml.
func (s *GitPlanningStore) OpenHygienePR(ctx context.Context, req PRRequest) (PRResult, error) {
	if s == nil || strings.TrimSpace(s.Dir) == "" {
		return PRResult{}, errors.New("steward: planning_store dir is required")
	}
	if len(req.Mutations) == 0 {
		return PRResult{}, errors.New("steward: no mutations to apply")
	}
	if strings.TrimSpace(req.Branch) == "" || strings.HasPrefix(req.Branch, "-") || strings.Contains(req.Branch, "..") {
		return PRResult{}, fmt.Errorf("steward: invalid branch name %q", req.Branch)
	}

	// Strict preflight validation of EVERY mutation before modifying any file.
	for _, m := range req.Mutations {
		if err := ValidateMutablePlanningPath(m.Path); err != nil {
			return PRResult{}, err
		}
		if m.Kind != MutationWrite && m.Kind != MutationDelete {
			return PRResult{}, fmt.Errorf("steward: unsupported mutation kind %q", m.Kind)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	base := strings.TrimSpace(req.BaseBranch)
	if base == "" {
		base = s.baseBranch()
	}

	// Remember starting branch/ref so we restore clean state after committing
	// the hygiene branch.
	origRef, _ := s.gitOutput(ctx, "symbolic-ref", "--quiet", "--short", "HEAD")
	origRef = strings.TrimSpace(origRef)
	if origRef == "" {
		origRef = base
	}

	if err := s.git(ctx, "checkout", "-B", req.Branch, base); err != nil {
		return PRResult{}, fmt.Errorf("steward: checkout hygiene branch %s: %w", req.Branch, err)
	}
	committed := false
	var createdPaths []string
	defer func() {
		if !committed {
			_ = s.git(ctx, "reset", "--hard", base)
			for _, p := range createdPaths {
				_ = os.Remove(p)
				pruneEmptyParents(filepath.Dir(p), s.Dir)
			}
		}
		_ = s.git(ctx, "checkout", origRef)
	}()

	for _, m := range req.Mutations {
		full, err := safeJoin(s.Dir, m.Path)
		if err != nil {
			return PRResult{}, err
		}
		if err := rejectSymlinkTarget(s.Dir, m.Path); err != nil {
			return PRResult{}, err
		}
		switch m.Kind {
		case MutationWrite:
			_, statErr := os.Lstat(full)
			existed := statErr == nil
			if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
				return PRResult{}, fmt.Errorf("steward: mkdir %s: %w", m.Path, err)
			}
			if err := os.WriteFile(full, m.Content, 0o600); err != nil {
				return PRResult{}, fmt.Errorf("steward: write %s: %w", m.Path, err)
			}
			if !existed {
				createdPaths = append(createdPaths, full)
			}
		case MutationDelete:
			if err := os.Remove(full); err != nil && !errors.Is(err, os.ErrNotExist) {
				return PRResult{}, fmt.Errorf("steward: delete %s: %w", m.Path, err)
			}
			pruneEmptyParents(filepath.Dir(full), s.Dir)
		}
	}

	// Stage only the explicitly validated paths.
	stagePaths := make([]string, 0, len(req.Mutations))
	for _, m := range req.Mutations {
		stagePaths = append(stagePaths, filepath.ToSlash(m.Path))
	}
	addArgs := append([]string{"add", "-A", "--"}, stagePaths...)
	if err := s.git(ctx, addArgs...); err != nil {
		return PRResult{}, fmt.Errorf("steward: git add: %w", err)
	}

	// Verify staged files contain zero protected paths as a final defense-in-depth check.
	stagedOut, err := s.gitOutput(ctx, "diff", "--cached", "--name-only")
	if err != nil {
		return PRResult{}, fmt.Errorf("steward: inspect staged files: %w", err)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(stagedOut), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if err := ValidateMutablePlanningPath(line); err != nil {
			_ = s.git(ctx, "reset", "--hard", base)
			return PRResult{}, err
		}
	}

	authorName := s.AuthorName
	if authorName == "" {
		authorName = "spec-steward"
	}
	authorEmail := s.AuthorEmail
	if authorEmail == "" {
		authorEmail = "spec-steward@ao.invalid"
	}
	commitMsg := strings.TrimSpace(req.CommitMessage)
	if commitMsg == "" {
		commitMsg = req.Title
	}
	if err := s.git(ctx, "-c", "user.name="+authorName, "-c", "user.email="+authorEmail, "commit", "-m", commitMsg); err != nil {
		return PRResult{}, fmt.Errorf("steward: git commit: %w", err)
	}
	committed = true
	shaOut, err := s.gitOutput(ctx, "rev-parse", "HEAD")
	if err != nil {
		return PRResult{}, fmt.Errorf("steward: git rev-parse: %w", err)
	}
	commitSHA := strings.TrimSpace(shaOut)

	if s.PRCreator != nil {
		res, err := s.PRCreator.CreatePR(ctx, req.Repository, base, req.Branch, req.Title, req.Body)
		if err != nil {
			return PRResult{}, fmt.Errorf("steward: create planning_store PR: %w", err)
		}
		if res.Branch == "" {
			res.Branch = req.Branch
		}
		if res.CommitSHA == "" {
			res.CommitSHA = commitSHA
		}
		return res, nil
	}

	return PRResult{
		Branch:    req.Branch,
		CommitSHA: commitSHA,
	}, nil
}

func (s *GitPlanningStore) git(ctx context.Context, argv ...string) error {
	_, err := s.gitOutput(ctx, argv...)
	return err
}

func (s *GitPlanningStore) gitOutput(ctx context.Context, argv ...string) (string, error) {
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	gitBin := s.Git
	if gitBin == "" {
		gitBin = "git"
	}
	args := append([]string{"-C", s.Dir, "--no-optional-locks"}, argv...)
	cmd := exec.CommandContext(cctx, gitBin, args...) // #nosec G204 -- git path and repo dir are operator-configured
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w: %s", argv[0], err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func safeJoin(root, rel string) (string, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	cleaned := filepath.Clean(filepath.FromSlash(rel))
	if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: invalid relative path %q", ErrProtectedPathMutation, rel)
	}
	full := filepath.Join(absRoot, cleaned)
	relCheck, err := filepath.Rel(absRoot, full)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: path escapes planning_store root %q", ErrProtectedPathMutation, rel)
	}
	return full, nil
}

func rejectSymlinkTarget(root, rel string) error {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	cleaned := filepath.ToSlash(filepath.Clean(filepath.FromSlash(rel)))
	cur := absRoot
	for seg := range strings.SplitSeq(cleaned, "/") {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink %q cannot be mutated", ErrProtectedPathMutation, rel)
		}
	}
	return nil
}

func pruneEmptyParents(dir, stopAt string) {
	absStop, err := filepath.Abs(stopAt)
	if err != nil {
		return
	}
	cur, err := filepath.Abs(dir)
	if err != nil {
		return
	}
	for cur != absStop && strings.HasPrefix(cur, absStop+string(filepath.Separator)) {
		entries, err := os.ReadDir(cur)
		if err != nil || len(entries) > 0 {
			return
		}
		if err := os.Remove(cur); err != nil {
			return
		}
		cur = filepath.Dir(cur)
	}
}

// WorkstreamRecord represents an open/in-flight workstream reported by
// factory-state.
type WorkstreamRecord struct {
	ID              string    `json:"id"`
	GoalID          string    `json:"goal_id,omitempty"`
	ChangeID        string    `json:"change_id,omitempty"`
	PlanFingerprint string    `json:"plan_fingerprint,omitempty"`
	WorkClass       WorkClass `json:"work_class,omitempty"`
	State           string    `json:"state"` // queued, running, review, open_pr, waiting_human
	SpawnDepth      int       `json:"spawn_depth,omitempty"`
	PRNumber        int       `json:"pr_number,omitempty"`
	PRURL           string    `json:"pr_url,omitempty"`
	Repository      string    `json:"repository,omitempty"`
	Branch          string    `json:"branch,omitempty"`
	UpdatedAt       time.Time `json:"updated_at,omitempty"`
}

// IsInFlight reports whether w is still open / in-flight.
func (w WorkstreamRecord) IsInFlight() bool {
	switch strings.ToLower(strings.TrimSpace(w.State)) {
	case "queued", "running", "in_progress", "active", "review", "open", "open_pr", "waiting_human", "pending":
		return true
	default:
		return false
	}
}

// OutcomeStatus classifies a historical workstream completion/rejection.
type OutcomeStatus string

const (
	OutcomeFailed    OutcomeStatus = "failed"
	OutcomeRejected  OutcomeStatus = "rejected"
	OutcomeCancelled OutcomeStatus = "cancelled"
	OutcomeMerged    OutcomeStatus = "merged"
	OutcomeDelivered OutcomeStatus = "delivered"
)

// WorkstreamOutcome records a prior execution outcome used for cooldown guards.
type WorkstreamOutcome struct {
	WorkstreamID    string        `json:"workstream_id,omitempty"`
	GoalID          string        `json:"goal_id,omitempty"`
	ChangeID        string        `json:"change_id,omitempty"`
	PlanFingerprint string        `json:"plan_fingerprint"`
	Status          OutcomeStatus `json:"status"`
	Reason          string        `json:"reason,omitempty"`
	FinishedAt      time.Time     `json:"finished_at"`
}

// MergedPR represents a verified merged pull request observed by factory-state
// or a pr.merged event.
type MergedPR struct {
	Repository string    `json:"repository"`
	Number     int       `json:"number"`
	Title      string    `json:"title,omitempty"`
	Branch     string    `json:"branch,omitempty"`
	MergeSHA   string    `json:"merge_sha,omitempty"`
	MergedAt   time.Time `json:"merged_at,omitempty"`
	ChangeID   string    `json:"change_id,omitempty"`
	StoryID    string    `json:"story_id,omitempty"`
	TaskRefs   []string  `json:"task_refs,omitempty"`
	Verified   bool      `json:"verified,omitempty"`
}

// PromotedRelease represents a verified promoted release digest observed by
// factory-state or a release.promoted event.
type PromotedRelease struct {
	Repository  string    `json:"repository,omitempty"`
	Digest      string    `json:"digest"`
	Tag         string    `json:"tag,omitempty"`
	Environment string    `json:"environment,omitempty"`
	PromotedAt  time.Time `json:"promoted_at,omitempty"`
	ChangeID    string    `json:"change_id,omitempty"`
	StoryIDs    []string  `json:"story_ids,omitempty"`
	TaskRefs    []string  `json:"task_refs,omitempty"`
	CommitSHAs  []string  `json:"commit_shas,omitempty"`
	Verified    bool      `json:"verified,omitempty"`
}

// FactoryState is the live snapshot returned by factory-state.
type FactoryState struct {
	GeneratedAt           time.Time           `json:"generated_at,omitempty"`
	OpenPRCount           int                 `json:"open_pr_count"`
	OpenWorkstreams       []WorkstreamRecord  `json:"open_workstreams,omitempty"`
	RecentOutcomes        []WorkstreamOutcome `json:"recent_outcomes,omitempty"`
	OpenInboxFingerprints []string            `json:"open_inbox_fingerprints,omitempty"`
	OpenHygienePRs        []string            `json:"open_hygiene_prs,omitempty"` // hygiene fingerprints already open
	MergedPRs             []MergedPR          `json:"merged_prs,omitempty"`
	PromotedReleases      []PromotedRelease   `json:"promoted_releases,omitempty"`
}

// EffectiveOpenPRCount returns the conservative count of open PRs across the
// factory (the maximum of the explicit OpenPRCount and workstreams carrying an
// open PR number/URL or open_pr state).
func (s FactoryState) EffectiveOpenPRCount() int {
	counted := 0
	for _, ws := range s.OpenWorkstreams {
		if !ws.IsInFlight() {
			continue
		}
		if ws.PRNumber > 0 || ws.PRURL != "" || strings.EqualFold(ws.State, "open_pr") {
			counted++
		}
	}
	return max(s.OpenPRCount, counted)
}

// FactoryStateReader fetches live factory-state snapshots.
type FactoryStateReader interface {
	ReadFactoryState(ctx context.Context) (FactoryState, error)
}

// HTTPFactoryStateClient reads FactoryState from a factory-state HTTP or
// read-only MCP (/mcp/ro/factory-state) endpoint.
type HTTPFactoryStateClient struct {
	BaseURL        string
	Token          secret.Secret
	TokenFile      string
	IdentityHeader string
	WorkerID       string
	HTTP           *http.Client
	Timeout        time.Duration
}

// ReadFactoryState performs a read-only query against factory-state.
func (c *HTTPFactoryStateClient) ReadFactoryState(ctx context.Context) (FactoryState, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return FactoryState{}, errors.New("steward: factory-state base URL is required")
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	tok, err := resolveBearerToken(c.Token.Expose(), c.TokenFile)
	if err != nil {
		return FactoryState{}, fmt.Errorf("steward: read factory-state token_file: %w", err)
	}
	if isReadOnlyMCPEndpoint(c.BaseURL) {
		return c.readFactoryStateMCP(cctx, client, tok)
	}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, strings.TrimRight(c.BaseURL, "/"), nil)
	if err != nil {
		return FactoryState{}, err
	}
	req.Header.Set("Accept", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if tid := strings.TrimSpace(cp.TenantIDFromContext(ctx)); tid != "" {
		req.Header.Set(cp.HeaderTenantID, tid)
	}
	resp, err := client.Do(req)
	if err != nil {
		return FactoryState{}, fmt.Errorf("steward: factory-state GET: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return FactoryState{}, fmt.Errorf("steward: read factory-state body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return FactoryState{}, fmt.Errorf("steward: factory-state HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var state FactoryState
	if err := json.Unmarshal(body, &state); err != nil {
		return FactoryState{}, fmt.Errorf("steward: decode factory-state: %w", err)
	}
	return state, nil
}

func (c *HTTPFactoryStateClient) readFactoryStateMCP(ctx context.Context, client *http.Client, tok string) (FactoryState, error) {
	state := FactoryState{GeneratedAt: time.Now().UTC()}

	prRaw, err := callJSONRPCMCPTool(ctx, client, c.BaseURL, tok, c.IdentityHeader, c.WorkerID, "list_prs", map[string]any{"state": "open", "limit": 50})
	if err != nil {
		return FactoryState{}, fmt.Errorf("steward: factory-state mcp list_prs: %w", err)
	}
	var prResp struct {
		Count int `json:"count"`
		PRs   []struct {
			Number     int    `json:"number"`
			Title      string `json:"title"`
			State      string `json:"state"`
			URL        string `json:"url"`
			HTMLURL    string `json:"html_url"`
			HeadRef    string `json:"head_ref"`
			Repository string `json:"repository"`
		} `json:"prs"`
	}
	if err := json.Unmarshal(prRaw, &prResp); err == nil {
		state.OpenPRCount = max(prResp.Count, len(prResp.PRs))
		for _, pr := range prResp.PRs {
			prURL := pr.URL
			if prURL == "" {
				prURL = pr.HTMLURL
			}
			state.OpenWorkstreams = append(state.OpenWorkstreams, WorkstreamRecord{
				ID:         fmt.Sprintf("pr-%d", pr.Number),
				State:      "open_pr",
				PRNumber:   pr.Number,
				PRURL:      prURL,
				Repository: pr.Repository,
				Branch:     pr.HeadRef,
			})
		}
	}

	runsRaw, err := callJSONRPCMCPTool(ctx, client, c.BaseURL, tok, c.IdentityHeader, c.WorkerID, "list_hatchet_runs", map[string]any{"limit": 50})
	if err == nil {
		var runResp struct {
			Runs []struct {
				ID           string `json:"id"`
				WorkflowName string `json:"workflow_name"`
				Status       string `json:"status"`
			} `json:"runs"`
		}
		if err := json.Unmarshal(runsRaw, &runResp); err == nil {
			for _, run := range runResp.Runs {
				st := strings.ToLower(strings.TrimSpace(run.Status))
				if st == "running" || st == "queued" || st == "pending" {
					state.OpenWorkstreams = append(state.OpenWorkstreams, WorkstreamRecord{
						ID:    run.ID,
						State: st,
					})
				}
			}
		}
	}
	return state, nil
}

// TelemetryFailure captures a recent failure signal observed in openobserve-ro.
type TelemetryFailure struct {
	PlanFingerprint string    `json:"plan_fingerprint,omitempty"`
	GoalID          string    `json:"goal_id,omitempty"`
	ChangeID        string    `json:"change_id,omitempty"`
	Repository      string    `json:"repository,omitempty"`
	Message         string    `json:"message,omitempty"`
	Count           int       `json:"count,omitempty"`
	LastSeen        time.Time `json:"last_seen"`
}

// ObservabilitySnapshot is the read-only telemetry summary returned by
// openobserve-ro.
type ObservabilitySnapshot struct {
	Window             time.Duration      `json:"window"`
	TotalHits          int                `json:"total_hits"`
	ErrorCount         int                `json:"error_count"`
	WarnCount          int                `json:"warn_count"`
	DeferralCount      int                `json:"deferral_count"`
	RecentFailures     []TelemetryFailure `json:"recent_failures,omitempty"`
	DegradedComponents []string           `json:"degraded_components,omitempty"`
}

// OpenObserveReader queries openobserve-ro for recent errors, deferrals, and
// fingerprint-scoped failure telemetry.
type OpenObserveReader interface {
	QueryTelemetry(ctx context.Context, window time.Duration) (ObservabilitySnapshot, error)
}

// HTTPOpenObserveClient is a read-only client for OpenObserve's _search API
// or cp-egress's read-only MCP endpoint (/mcp/ro/openobserve-ro). It never
// performs write or ingest operations.
type HTTPOpenObserveClient struct {
	BaseURL        string
	Org            string // default: "default"
	Stream         string // default: "default"
	Token          secret.Secret
	TokenFile      string
	IdentityHeader string
	WorkerID       string
	Username       string
	Password       secret.Secret
	HTTP           *http.Client
	Timeout        time.Duration
	Now            func() time.Time
}

// QueryTelemetry issues a read-only query against OpenObserve (either via
// /mcp/ro/openobserve-ro JSON-RPC or /api/<org>/_search) and summarizes hits,
// errors, deferrals, and plan_fingerprint failures.
func (c *HTTPOpenObserveClient) QueryTelemetry(ctx context.Context, window time.Duration) (ObservabilitySnapshot, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return ObservabilitySnapshot{Window: window}, errors.New("steward: openobserve-ro base URL is required")
	}
	if window <= 0 {
		window = time.Hour
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	org := strings.TrimSpace(c.Org)
	if org == "" {
		org = "default"
	}
	stream := strings.TrimSpace(c.Stream)
	if stream == "" {
		stream = "default"
	}
	nowFn := c.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	end := nowFn().UTC()
	start := end.Add(-window)

	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	tok, err := resolveBearerToken(c.Token.Expose(), c.TokenFile)
	if err != nil {
		return ObservabilitySnapshot{}, fmt.Errorf("steward: read openobserve-ro token_file: %w", err)
	}
	if isReadOnlyMCPEndpoint(c.BaseURL) {
		raw, err := callJSONRPCMCPTool(cctx, client, c.BaseURL, tok, c.IdentityHeader, c.WorkerID, "search_logs", map[string]any{
			"start_time": start.UnixMicro(),
			"end_time":   end.UnixMicro(),
			"limit":      200,
		})
		if err != nil {
			return ObservabilitySnapshot{}, fmt.Errorf("steward: openobserve-ro mcp search_logs: %w", err)
		}
		return parseOpenObserveSearchResponse(raw, window)
	}

	payload := map[string]any{
		"query": map[string]any{
			"sql":        fmt.Sprintf("SELECT * FROM %q ORDER BY _timestamp DESC", stream),
			"start_time": start.UnixMicro(),
			"end_time":   end.UnixMicro(),
			"from":       0,
			"size":       500,
		},
	}
	rawReq, err := json.Marshal(payload)
	if err != nil {
		return ObservabilitySnapshot{}, err
	}

	endpoint := strings.TrimRight(c.BaseURL, "/")
	if !strings.HasSuffix(endpoint, "/_search") {
		endpoint = fmt.Sprintf("%s/api/%s/_search", endpoint, org)
	}
	req, err := http.NewRequestWithContext(cctx, http.MethodPost, endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return ObservabilitySnapshot{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if tid := strings.TrimSpace(cp.TenantIDFromContext(ctx)); tid != "" {
		req.Header.Set(cp.HeaderTenantID, tid)
	} else if c.Username != "" {
		creds := base64.StdEncoding.EncodeToString([]byte(c.Username + ":" + c.Password.Expose()))
		req.Header.Set("Authorization", "Basic "+creds)
	}

	resp, err := client.Do(req)
	if err != nil {
		return ObservabilitySnapshot{}, fmt.Errorf("steward: openobserve-ro query: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return ObservabilitySnapshot{}, fmt.Errorf("steward: read openobserve-ro body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ObservabilitySnapshot{}, fmt.Errorf("steward: openobserve-ro HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	return parseOpenObserveSearchResponse(body, window)
}

func parseOpenObserveSearchResponse(body []byte, window time.Duration) (ObservabilitySnapshot, error) {
	var envelope struct {
		Hits []map[string]any `json:"hits"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return ObservabilitySnapshot{}, fmt.Errorf("steward: decode openobserve-ro response: %w", err)
	}

	snap := ObservabilitySnapshot{
		Window:    window,
		TotalHits: len(envelope.Hits),
	}
	failuresByFP := make(map[string]*TelemetryFailure)
	for _, hit := range envelope.Hits {
		level := strings.ToLower(stringField(hit, "level", "severity"))
		msg := stringField(hit, "message", "msg", "error")
		reason := stringField(hit, "deferral_reason", "deferral")
		if reason != "" {
			snap.DeferralCount++
		}
		switch level {
		case "error", "err", "fatal", "critical":
			snap.ErrorCount++
		case "warn", "warning":
			snap.WarnCount++
		}
		fp := stringField(hit, "plan_fingerprint")
		if fp != "" && (level == "error" || level == "err" || level == "fatal" || level == "critical" || strings.EqualFold(stringField(hit, "status"), "failed")) {
			ts := timestampField(hit)
			existing, ok := failuresByFP[fp]
			if !ok {
				failuresByFP[fp] = &TelemetryFailure{
					PlanFingerprint: fp,
					GoalID:          stringField(hit, "goal_id"),
					ChangeID:        stringField(hit, "change_id"),
					Repository:      stringField(hit, "repository"),
					Message:         msg,
					Count:           1,
					LastSeen:        ts,
				}
			} else {
				existing.Count++
				if ts.After(existing.LastSeen) {
					existing.LastSeen = ts
					if msg != "" {
						existing.Message = msg
					}
				}
			}
		}
	}
	for _, f := range failuresByFP {
		snap.RecentFailures = append(snap.RecentFailures, *f)
	}
	slices.SortFunc(snap.RecentFailures, func(a, b TelemetryFailure) int {
		return strings.Compare(a.PlanFingerprint, b.PlanFingerprint)
	})
	return snap, nil
}

func stringField(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func timestampField(m map[string]any) time.Time {
	for _, k := range []string{"_timestamp", "timestamp", "time", "ts"} {
		v, ok := m[k]
		if !ok {
			continue
		}
		switch t := v.(type) {
		case float64:
			// OpenObserve _timestamp is microseconds since epoch.
			if t > 1e14 {
				return time.UnixMicro(int64(t)).UTC()
			}
			if t > 1e11 {
				return time.UnixMilli(int64(t)).UTC()
			}
			return time.Unix(int64(t), 0).UTC()
		case string:
			if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
				return parsed.UTC()
			}
		}
	}
	return time.Time{}
}

// ArchBoundaryProposal is a single human-approval-only proposal batched into
// the operator inbox by planner-steward rather than autonomously executed.
type ArchBoundaryProposal struct {
	GoalID                 string    `json:"goal_id"`
	ChangeID               string    `json:"change_id,omitempty"`
	SliceKey               string    `json:"slice_key"`
	PlanFingerprint        string    `json:"plan_fingerprint"`
	WorkClass              WorkClass `json:"work_class"`
	Title                  string    `json:"title"`
	Description            string    `json:"description,omitempty"`
	Repository             string    `json:"repository,omitempty"`
	TargetPaths            []string  `json:"target_paths,omitempty"`
	Rationale              string    `json:"rationale,omitempty"`
	RequiresSignedApproval bool      `json:"requires_signed_approval"`
}

// InboxProposalBatch groups all arch-boundary proposals discovered during one
// planner-steward tick so an operator reviews them in one batch.
type InboxProposalBatch struct {
	BatchID     string                 `json:"batch_id"`
	Node        string                 `json:"node"`
	DeployEnv   string                 `json:"deploy_env"`
	GeneratedAt time.Time              `json:"generated_at"`
	Proposals   []ArchBoundaryProposal `json:"proposals"`
}

// InboxBatchReceipt acknowledges a submitted operator inbox proposal batch.
type InboxBatchReceipt struct {
	BatchID  string `json:"batch_id"`
	Accepted int    `json:"accepted"`
}

// OperatorInbox receives batched arch-boundary proposals awaiting signed human
// approval.
type OperatorInbox interface {
	SubmitProposalBatch(ctx context.Context, batch InboxProposalBatch) (InboxBatchReceipt, error)
}

// MemoryOperatorInbox stores submitted batches in memory (for tests and local
// dry integration).
type MemoryOperatorInbox struct {
	mu      sync.Mutex
	Batches []InboxProposalBatch
}

// SubmitProposalBatch appends batch and returns an acceptance receipt.
func (m *MemoryOperatorInbox) SubmitProposalBatch(_ context.Context, batch InboxProposalBatch) (InboxBatchReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Batches = append(m.Batches, batch)
	return InboxBatchReceipt{
		BatchID:  batch.BatchID,
		Accepted: len(batch.Proposals),
	}, nil
}

// EventPusher is the protobuf-free subset of *hatchet.Services needed to
// publish Hatchet events.
type EventPusher = hatchet.EventEmitter

// EventOperatorInbox publishes arch-boundary proposal batches to Hatchet's
// EventsService under EventKey (default: "operator.inbox.proposal_batch").
type EventOperatorInbox struct {
	Events   EventPusher
	EventKey string
}

// SubmitProposalBatch pushes batch to Hatchet EventsService.
func (e *EventOperatorInbox) SubmitProposalBatch(ctx context.Context, batch InboxProposalBatch) (InboxBatchReceipt, error) {
	if e == nil || e.Events == nil {
		return InboxBatchReceipt{}, errors.New("steward: operator inbox event pusher is nil")
	}
	key := strings.TrimSpace(e.EventKey)
	if key == "" {
		key = "operator.inbox.proposal_batch"
	}
	if _, err := e.Events.EmitEvent(ctx, key, batch); err != nil {
		return InboxBatchReceipt{}, err
	}
	return InboxBatchReceipt{
		BatchID:  batch.BatchID,
		Accepted: len(batch.Proposals),
	}, nil
}

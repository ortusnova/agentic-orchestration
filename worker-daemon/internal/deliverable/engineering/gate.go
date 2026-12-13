package engineering

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// CIGate collects CI, criteria-review, click-proof and human-approval
// evidence for a pull request head from the Forge the repository lives on.
//
// Every command runs on the worker host, authenticated there (a gh/forgejo
// credential the operator gave the host, never the guest), so the evidence a
// gate reads is never a credential an agent could see.
type CIGate struct {
	// Run runs argv and returns its standard output.
	Run func(ctx context.Context, argv ...string) (string, error)
	// RepoDir optionally names the git checkout holding review notes.
	RepoDir string
	// Timeout bounds one command. Default: 2 minutes.
	Timeout time.Duration
	// HumanApproval, when set, hears whether an operator approved the
	// story's human-review gate.
	HumanApproval func(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec) (bool, error)
	// RequireCI fails the gate when the CI status cannot be read, rather
	// than letting it pass unread.
	RequireCI bool
	// RequiredChecks optionally lists CI check names (for example "warm-vm")
	// that must be present and passing on headSHA for CIStatus to read "passed".
	RequiredChecks []string
}

// ErrEvidenceUnavailable is a gate whose evidence a worker could not read.
var ErrEvidenceUnavailable = errors.New("engineering: gate evidence is unavailable")

// Evaluate reads the head's CI status and the story's review evidence.
func (g *CIGate) Evaluate(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, headSHA string) (GateEvidence, error) {
	if g == nil {
		return GateEvidence{}, errors.New("engineering: no gate evidence source is configured")
	}
	if spec.Repository != "" && !validRepository(spec.Repository) {
		return GateEvidence{}, fmt.Errorf("engineering: %q is not an owner/repository", spec.Repository)
	}
	if spec.Branch != "" && !validBranchName(spec.Branch) {
		return GateEvidence{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if g.Run == nil && (spec.Repository == "" || spec.Branch == "") {
		return GateEvidence{}, errors.New("engineering: repository and branch are required to evaluate CI gates")
	}
	ev := GateEvidence{CIStatus: "pending"}
	pr, perr := g.pullRequest(ctx, spec)
	if perr == nil {
		ev.PullRequestURL, ev.PullRequestNumber = pr.URL, pr.Number
	}

	checksArgv := []string{"gh", "pr", "checks"}
	switch {
	case spec.Branch != "":
		checksArgv = append(checksArgv, spec.Branch)
	case perr == nil && pr.Number > 0:
		checksArgv = append(checksArgv, strconv.Itoa(pr.Number))
	}
	if spec.Repository != "" {
		checksArgv = append(checksArgv, "--repo", spec.Repository)
	}
	checksArgv = append(checksArgv, "--json", "bucket,name,state", "--jq", `.[] | "\(.bucket) \(.name) \(.state)"`)

	out, err := g.run(ctx, checksArgv...)
	switch {
	case err == nil:
		ev.CIStatus, ev.Checks = parseChecks(out)
		staleHead := perr == nil && pr.HeadSHA != "" && headSHA != "" && !shaPrefixMatches(pr.HeadSHA, headSHA)
		if staleHead {
			if ev.CIStatus == "passed" {
				ev.CIStatus = "pending"
			}
			for k, st := range ev.Checks {
				if st == "passed" {
					ev.Checks[k] = "pending"
				}
			}
		}
		if len(g.RequiredChecks) > 0 {
			ev.CIStatus = applyRequiredChecks(ev.CIStatus, ev.Checks, g.RequiredChecks)
		}
		if !staleHead && devVMProofPassed(ev) {
			ev.LiveProofPassed = true
		}
	case g.RequireCI:
		return ev, fmt.Errorf("%w: CI checks for %s: %v", ErrEvidenceUnavailable, headSHA, err)
	}
	// Criteria review and click proofs are the reviewer's verdicts on the
	// head, committed beside the story: "sortie:criteria passed <sha>" and
	// "sortie:click-proofs passed <sha>".
	ev.CriteriaPassed, ev.CriteriaSummary = g.verdict(ctx, spec, "criteria", headSHA)
	if spec.ReviewMode == "ui" && g.verdictPassed(ctx, spec, "click-proofs", headSHA) {
		ev.ClickProofsHead = headSHA
	}
	if spec.ReviewMode == "human" && g.HumanApproval != nil {
		approved, aerr := g.HumanApproval(ctx, ws, spec)
		if aerr != nil {
			return ev, fmt.Errorf("engineering: human approval: %w", aerr)
		}
		ev.HumanApproved = approved
	}
	return ev, nil
}

func (g *CIGate) run(ctx context.Context, argv ...string) (string, error) {
	if g.Run != nil {
		return g.Run(ctx, argv...)
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout())
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) // #nosec G204 -- the gate's command is fixed to gh or git with validated flags
	var out, errOut strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		// `gh pr checks` exits with status 8 while still emitting check rows when
		// one or more checks are pending.
		if argv[0] == "gh" && len(argv) >= 3 && argv[1] == "pr" && argv[2] == "checks" {
			if ee, ok := errors.AsType[*exec.ExitError](err); ok && ee != nil && ee.ExitCode() == 8 && strings.TrimSpace(out.String()) != "" {
				return out.String(), nil
			}
		}
		return "", fmt.Errorf("%s: %w: %s", argv[0], err, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

func (g *CIGate) timeout() time.Duration {
	if g.Timeout <= 0 {
		return 2 * time.Minute
	}
	return g.Timeout
}

func (g *CIGate) verdictPassed(ctx context.Context, spec StorySpec, kind, headSHA string) bool {
	passed, _ := g.verdict(ctx, spec, kind, headSHA)
	return passed
}

// verdict reports whether the story's review note of kind records a pass on
// headSHA, and the note it read.
func (g *CIGate) verdict(ctx context.Context, spec StorySpec, kind, headSHA string) (bool, string) {
	if !validStoryID(spec.StoryID) {
		return false, "the story id cannot name a note"
	}
	argv := []string{"git"}
	if g.RepoDir != "" {
		if g.Run == nil {
			argv = append(argv, hostGitArgs(g.RepoDir)...)
		} else {
			argv = append(argv, "-C", g.RepoDir)
		}
	} else if g.Run == nil {
		argv = append(argv, hostGitArgs("")...)
	}
	argv = append(argv, "notes", "show", "--ref", "sortie-"+kind, spec.StoryID)
	out, err := g.run(ctx, argv...)
	if err != nil {
		return false, fmt.Sprintf("no %s note for %s: %v", kind, spec.StoryID, err)
	}
	return parseReviewVerdict(kind, out, headSHA), strings.TrimSpace(out)
}

func parseReviewVerdict(kind, out, headSHA string) bool {
	head := strings.ToLower(strings.TrimSpace(headSHA))
	if !validCommitRef(head) {
		return false
	}
	wantPrefix := "sortie:" + strings.ToLower(kind)
	for line := range strings.SplitSeq(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		if strings.ToLower(fields[0]) == wantPrefix && strings.ToLower(fields[1]) == "passed" &&
			validCommitRef(fields[2]) && shaPrefixMatches(head, fields[2]) {
			return true
		}
	}
	return false
}

func shaPrefixMatches(full, prefix string) bool {
	a, b := strings.ToLower(strings.TrimSpace(full)), strings.ToLower(strings.TrimSpace(prefix))
	if len(a) < 7 || len(b) < 7 {
		return false
	}
	if len(a) >= len(b) {
		return strings.HasPrefix(a, b)
	}
	return strings.HasPrefix(b, a)
}

// pullRequest reads the pull request the story's branch heads.
func (g *CIGate) pullRequest(ctx context.Context, spec StorySpec) (PullRequest, error) {
	argv := []string{"gh", "pr", "view"}
	if spec.Branch != "" {
		argv = append(argv, spec.Branch)
	}
	if spec.Repository != "" {
		argv = append(argv, "--repo", spec.Repository)
	}
	argv = append(argv, "--json", "number,url,headRefOid")
	out, err := g.run(ctx, argv...)
	if err != nil {
		return PullRequest{}, err
	}
	return parsePRView(out)
}

// parsePRView reads `gh pr view --json number,url,headRefOid`.
func parsePRView(out string) (PullRequest, error) {
	var v struct {
		Number     int    `json:"number"`
		URL        string `json:"url"`
		HeadRefOid string `json:"headRefOid"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &v); err != nil {
		return PullRequest{}, fmt.Errorf("engineering: decode the pull request: %w", err)
	}
	return PullRequest{Number: v.Number, URL: v.URL, HeadSHA: v.HeadRefOid}, nil
}

// checkStatus maps the checks' buckets to passed, failed or pending: any
// failure fails the gate, any pending/unknown or empty result holds it.
func checkStatus(out string) string {
	status, _ := parseChecks(out)
	return status
}

// parseChecks parses `gh pr checks --json bucket,name,state` lines formatted as
// "<bucket> <name...> <state>" into the aggregate status and per-check map.
// Duplicate check names collapse fail-closed (failed > pending > passed).
func parseChecks(out string) (string, map[string]string) {
	seen := 0
	anyFailed := false
	anyPending := false
	checks := make(map[string]string)
	for line := range strings.SplitSeq(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		seen++
		var rowStatus string
		switch strings.ToLower(fields[0]) {
		case "fail", "cancel", "cancelled", "canceled", "action_required", "timed_out", "error":
			rowStatus = "failed"
			anyFailed = true
		case "pass":
			rowStatus = "passed"
		case "pending", "in_progress", "queued", "waiting", "skipped", "skipping":
			rowStatus = "pending"
			anyPending = true
		default:
			rowStatus = "pending"
			anyPending = true
		}
		var rawName string
		switch {
		case len(fields) >= 3:
			rawName = strings.Join(fields[1:len(fields)-1], " ")
		case len(fields) == 2:
			rawName = fields[1]
		}
		name := strings.ToLower(strings.TrimSpace(rawName))
		if name != "" {
			checks[name] = mergeCheckOutcome(checks[name], rowStatus)
		}
	}
	if len(checks) == 0 {
		checks = nil
	}
	switch {
	case anyFailed:
		return "failed", checks
	case seen == 0 || anyPending:
		return "pending", checks
	default:
		return "passed", checks
	}
}

func mergeCheckOutcome(existing, next string) string {
	if existing == "" {
		return next
	}
	if existing == "failed" || next == "failed" {
		return "failed"
	}
	if existing == "pending" || next == "pending" {
		return "pending"
	}
	return "passed"
}

// lookupCheckStatus resolves a required check name against parsed CI checks,
// matching either exact check name or workflow-prefixed "<workflow>/<name>" /
// "<workflow> / <name>" forms fail-closed.
func lookupCheckStatus(checks map[string]string, required string) (string, bool) {
	want := strings.ToLower(strings.TrimSpace(required))
	if want == "" || len(checks) == 0 {
		return "", false
	}
	matched := ""
	found := false
	for k, v := range checks {
		nk := strings.ToLower(strings.TrimSpace(k))
		if nk == want || strings.HasSuffix(nk, "/"+want) || strings.HasSuffix(nk, " / "+want) {
			matched = mergeCheckOutcome(matched, strings.ToLower(strings.TrimSpace(v)))
			found = true
		}
	}
	return matched, found
}

func applyRequiredChecks(current string, checks map[string]string, required []string) string {
	status := current
	for _, req := range required {
		if strings.TrimSpace(req) == "" {
			continue
		}
		st, ok := lookupCheckStatus(checks, req)
		if !ok {
			if status == "passed" {
				status = "pending"
			}
			continue
		}
		switch st {
		case "failed":
			return "failed"
		case "passed":
		default:
			if status == "passed" {
				status = "pending"
			}
		}
	}
	return status
}

// ReviewNote is the note a reviewer commits for a story: a line naming the
// kind, the verdict and the head it judged.
func ReviewNote(kind, verdict, sha string) string {
	return fmt.Sprintf("sortie:%s %s %s", kind, verdict, sha)
}

// ---- GitHub SCM -----------------------------------------------------------

// GitHubSCM is the SCMClient over the GitHub REST API: it pushes the story's
// branch, opens or updates its pull request, and merges it when the adapter's
// rules allow. The token is the worker host's GitHub credential, read from a
// file at each call: it never enters a machine and is never logged.
type GitHubSCM struct {
	// TokenFile holds the worker host's GitHub token.
	TokenFile string
	// WorkspaceRoot optionally restricts spec.RemoteDir to directories inside
	// the worker's managed workspace root.
	WorkspaceRoot string
	// API is the REST API root. Default: https://api.github.com.
	API string
	// HTTP is the HTTP client used for REST calls (never a Pomerium mTLS client).
	HTTP *http.Client
	// Git is the git command. Default: git on PATH.
	Git string
	// Remote, when set, maps a repository to the URL git pushes to;
	// default: https://github.com/<repository>.git.
	Remote func(repository string) string
	// Timeout bounds one API call. Default: 30 seconds.
	Timeout time.Duration
}

// NewGitHubSCM returns the GitHub SCM for a host token file.
func NewGitHubSCM(tokenFile string, client *http.Client) *GitHubSCM {
	return &GitHubSCM{TokenFile: tokenFile, HTTP: client}
}

var (
	repositoryPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
	ghTokenRE         = regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+)\b`)
	bearerRE          = regexp.MustCompile(`(?i)(bearer\s+|basic\s+)[A-Za-z0-9._+/=-]+`)
	urlCredRE         = regexp.MustCompile(`(://)[^:@/\s]+:[^@/\s]+@`)
)

func validRepository(repo string) bool {
	if !repositoryPattern.MatchString(repo) || strings.HasPrefix(repo, "-") {
		return false
	}
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || owner == "." || owner == ".." || name == "." || name == ".." {
		return false
	}
	return true
}

// EnsurePullRequest pushes the story's branch to the repository and returns
// the pull request that heads it, opening one when none exists.
func (g *GitHubSCM) EnsurePullRequest(ctx context.Context, spec StorySpec, headSHA, summary string) (PullRequest, error) {
	if g == nil {
		return PullRequest{}, errors.New("engineering: no SCM client is configured")
	}
	if !validRepository(spec.Repository) {
		return PullRequest{}, fmt.Errorf("engineering: %q is not an owner/repository", spec.Repository)
	}
	if !validBranchName(spec.Branch) {
		return PullRequest{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if spec.BaseBranch != "" && !validBranchName(spec.BaseBranch) {
		return PullRequest{}, fmt.Errorf("engineering: invalid base_branch %q", spec.BaseBranch)
	}
	if spec.RemoteDir != "" {
		if err := g.push(ctx, spec); err != nil {
			return PullRequest{}, err
		}
	}
	pr, err := g.findPullRequest(ctx, spec)
	if err == nil {
		if headSHA != "" && pr.HeadSHA != "" && pr.HeadSHA != headSHA {
			return PullRequest{}, fmt.Errorf("engineering: open PR #%d head %s does not match verified head %s", pr.Number, pr.HeadSHA, headSHA)
		}
		return pr, nil
	}
	if !errors.Is(err, errNoPullRequest) {
		return PullRequest{}, err
	}
	return g.openPullRequest(ctx, spec, headSHA, summary)
}

var errNoPullRequest = errors.New("engineering: no pull request heads the branch")

func (g *GitHubSCM) push(ctx context.Context, spec StorySpec) error {
	tok, err := g.token()
	if err != nil {
		return err
	}
	remoteDir := spec.RemoteDir
	if g.WorkspaceRoot != "" {
		confined, err := confineDir(g.WorkspaceRoot, remoteDir)
		if err != nil {
			return fmt.Errorf("engineering: invalid remote_dir: %w", err)
		}
		remoteDir = confined
	}
	if dotGitInfo, err := os.Lstat(filepath.Join(remoteDir, ".git")); err == nil && dotGitInfo.Mode()&os.ModeSymlink != 0 {
		return errors.New("engineering: refusing remote_dir with symlink .git")
	}
	remote := g.remote(spec.Repository)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	git := g.Git
	if git == "" {
		git = "git"
	}
	args := append(hostGitArgs(remoteDir), "push", "--quiet", "--no-verify", "--", remote, "refs/heads/"+spec.Branch+":refs/heads/"+spec.Branch)
	cmd := exec.CommandContext(ctx, git, args...) // #nosec G204 -- validated remote and host git flags
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + tok))
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	if headerKey, ok := gitExtraHeaderKey(remote); ok {
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0="+headerKey,
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+basic,
		)
	}
	cmd.Env = env
	var errOut strings.Builder
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("engineering: push %s: %w: %s", spec.Branch, err, redactSecret(strings.TrimSpace(errOut.String()), tok, basic))
	}
	return nil
}

func gitExtraHeaderKey(remote string) (string, bool) {
	u, err := url.Parse(remote)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", false
	}
	return fmt.Sprintf("http.%s://%s/.extraheader", u.Scheme, u.Host), true
}

func (g *GitHubSCM) remote(repository string) string {
	if g.Remote != nil {
		return g.Remote(repository)
	}
	return "https://github.com/" + repository + ".git"
}

// findPullRequest returns the open pull request whose head is the story's
// branch.
func (g *GitHubSCM) findPullRequest(ctx context.Context, spec StorySpec) (PullRequest, error) {
	var prs []struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
		Head    struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	query := url.Values{"state": {"open"}, "head": {spec.RepositoryOwner() + ":" + spec.Branch}}
	path := "/repos/" + spec.Repository + "/pulls?" + query.Encode()
	if err := g.call(ctx, http.MethodGet, path, nil, &prs); err != nil {
		return PullRequest{}, err
	}
	if len(prs) == 0 {
		return PullRequest{}, errNoPullRequest
	}
	return PullRequest{Number: prs[0].Number, URL: prs[0].HTMLURL, HeadSHA: prs[0].Head.SHA}, nil
}

func (g *GitHubSCM) openPullRequest(ctx context.Context, spec StorySpec, headSHA, summary string) (PullRequest, error) {
	body := map[string]any{
		"title": firstNonEmpty(spec.Title, spec.StoryID),
		"head":  spec.Branch,
		"base":  firstNonEmpty(spec.BaseBranch, "main"),
		"body":  firstNonEmpty(summary, spec.Title, spec.StoryID),
	}
	var pr struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
		Head    struct {
			SHA string `json:"sha"`
		} `json:"head"`
	}
	if err := g.call(ctx, http.MethodPost, "/repos/"+spec.Repository+"/pulls", body, &pr); err != nil {
		return PullRequest{}, err
	}
	sha := pr.Head.SHA
	if sha == "" {
		sha = headSHA
	}
	return PullRequest{Number: pr.Number, URL: pr.HTMLURL, HeadSHA: sha}, nil
}

// MergePullRequest merges a verified pull request: merge, squash or rebase,
// by the adapter's rule.
func (g *GitHubSCM) MergePullRequest(ctx context.Context, spec StorySpec, pr PullRequest, strategy string) (string, error) {
	if g == nil {
		return "", errors.New("engineering: no SCM client is configured")
	}
	if !validRepository(spec.Repository) {
		return "", fmt.Errorf("engineering: %q is not an owner/repository", spec.Repository)
	}
	if pr.Number <= 0 {
		return "", errors.New("engineering: pull request number must be positive")
	}
	method := "merge"
	switch strategy {
	case "squash", "rebase":
		method = strategy
	case "", "merge":
	default:
		return "", fmt.Errorf("engineering: unknown merge strategy %q", strategy)
	}
	body := map[string]any{"merge_method": method, "sha": pr.HeadSHA}
	var out struct {
		SHA     string `json:"sha"`
		Merged  bool   `json:"merged"`
		Message string `json:"message"`
	}
	if err := g.call(ctx, http.MethodPut, fmt.Sprintf("/repos/%s/pulls/%d/merge", spec.Repository, pr.Number), body, &out); err != nil {
		return "", err
	}
	if !out.Merged && out.SHA == "" {
		return "", fmt.Errorf("engineering: the pull request did not merge: %s", out.Message)
	}
	return out.SHA, nil
}

func (g *GitHubSCM) call(ctx context.Context, method, path string, body, out any) error {
	api := g.API
	if api == "" {
		api = "https://api.github.com"
	}
	var r *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	} else {
		r = bytes.NewReader(nil)
	}
	timeout := g.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(api, "/")+path, r)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	tok, err := g.token()
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	client := g.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("engineering: github %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("engineering: github %s %s: read body: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("engineering: github %s %s: HTTP %d: %s", method, path, resp.StatusCode, redactSecret(strings.TrimSpace(string(raw)), tok))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("engineering: github %s %s: decode: %w", method, path, err)
		}
	}
	return nil
}

func (g *GitHubSCM) token() (string, error) {
	if g.TokenFile == "" {
		return "", errors.New("engineering: the SCM client has no token file")
	}
	b, err := os.ReadFile(g.TokenFile) // #nosec G304 -- the operator names the token file
	if err != nil {
		return "", fmt.Errorf("engineering: read the github token: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", errors.New("engineering: the github token file is empty")
	}
	return tok, nil
}

// redactSecret removes explicit secrets, bearer/basic auth headers, GitHub
// tokens, and embedded URL credentials from diagnostics.
func redactSecret(s string, secrets ...string) string {
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[redacted]")
		}
	}
	s = ghTokenRE.ReplaceAllString(s, "[redacted]")
	s = bearerRE.ReplaceAllString(s, "${1}[redacted]")
	s = urlCredRE.ReplaceAllString(s, "${1}[redacted]@")
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return ' '
		}
		return r
	}, s)
}

// RepositoryOwner is the owner of the story's repository.
func (spec StorySpec) RepositoryOwner() string {
	owner, _, _ := strings.Cut(spec.Repository, "/")
	return owner
}

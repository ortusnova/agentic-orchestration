package engineering

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// CIGate collects CI Check Runs, Commit Statuses, neutral criteria/click-proof
// verdicts, and human-approval evidence for a pull request head over the
// egress-routed GitHub REST API (zero host gh CLI shelling, zero host
// github-token files, and zero legacy git notes).
type CIGate struct {
	// SCM is the egress-routed GitHub REST client used to query PR metadata,
	// Check Runs, and Commit Statuses.
	SCM *GitHubSCM
	// RepoDir optionally names a local git checkout holding neutral
	// ao-criteria / ao-click-proofs git notes as a fallback when criteria or
	// click-proof Check Runs are not published on headSHA.
	RepoDir string
	// Git is the git command used when RepoDir is inspected. Default: git on PATH.
	Git string
	// Timeout bounds one local git command. Default: 2 minutes.
	Timeout time.Duration
	// VerdictSource optionally overrides neutral criteria / click-proof verdict
	// resolution (e.g. from ao-control or in tests). Returning ok=false falls
	// through to Check Runs / neutral git notes.
	VerdictSource func(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, kind, headSHA string) (passed bool, summary string, ok bool)
	// HumanApproval, when set, hears whether an operator approved the
	// story's human-review gate.
	HumanApproval func(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec) (bool, error)
	// RequireCI fails the gate when CI status cannot be read, rather than
	// letting it pass unread.
	RequireCI bool
	// RequiredChecks optionally lists CI check names (for example "warm-vm")
	// that must be present and passing on headSHA for CIStatus to read "passed".
	RequiredChecks []string
}

// ErrEvidenceUnavailable is a gate whose evidence a worker could not read.
var ErrEvidenceUnavailable = errors.New("engineering: gate evidence is unavailable")

// CheckRun represents one GitHub Check Run returned by
// GET /repos/{owner}/{repo}/commits/{ref}/check-runs.
type CheckRun struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url,omitempty"`
}

// CommitStatus represents one GitHub Commit Status context returned by
// GET /repos/{owner}/{repo}/commits/{ref}/status.
type CommitStatus struct {
	Context     string `json:"context"`
	State       string `json:"state"`
	Description string `json:"description,omitempty"`
	TargetURL   string `json:"target_url,omitempty"`
}

// Evaluate reads the head's CI Check Runs / Commit Statuses and neutral review
// evidence over the GitHub REST API.
func (g *CIGate) Evaluate(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, headSHA string) (GateEvidence, error) {
	if g == nil {
		return GateEvidence{}, errors.New("engineering: no gate evidence source is configured")
	}
	if !validRepository(spec.Repository) {
		return GateEvidence{}, fmt.Errorf("engineering: %q is not an owner/repository", spec.Repository)
	}
	if spec.Branch != "" && !validBranchName(spec.Branch) {
		return GateEvidence{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if g.SCM == nil {
		return GateEvidence{}, errors.New("engineering: egress-routed SCM client is required to evaluate CI gates")
	}

	ev := GateEvidence{CIStatus: "pending"}
	pr, perr := g.SCM.FindPullRequest(ctx, spec)
	if perr == nil {
		ev.PullRequestURL, ev.PullRequestNumber = pr.URL, pr.Number
	}

	checkRef := strings.TrimSpace(headSHA)
	if checkRef == "" && perr == nil {
		checkRef = strings.TrimSpace(pr.HeadSHA)
	}
	staleHead := perr == nil && pr.HeadSHA != "" && headSHA != "" && !shaPrefixMatches(pr.HeadSHA, headSHA)

	if checkRef != "" {
		runs, runErr := g.SCM.ListCommitCheckRuns(ctx, spec.Repository, checkRef)
		statuses, statusErr := g.SCM.GetCommitStatus(ctx, spec.Repository, checkRef)
		switch {
		case runErr == nil || statusErr == nil:
			ev.CIStatus, ev.Checks = aggregateGitHubChecks(runs, statuses)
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
		case g.RequireCI || spec.RequireCI:
			switch {
			case runErr != nil && statusErr != nil:
				return ev, fmt.Errorf("%w: CI checks for %s: check-runs=%w; status=%w", ErrEvidenceUnavailable, checkRef, runErr, statusErr)
			case runErr != nil:
				return ev, fmt.Errorf("%w: CI checks for %s: check-runs=%w", ErrEvidenceUnavailable, checkRef, runErr)
			case statusErr != nil:
				return ev, fmt.Errorf("%w: CI checks for %s: status=%w", ErrEvidenceUnavailable, checkRef, statusErr)
			default:
				return ev, fmt.Errorf("%w: CI checks for %s: unavailable", ErrEvidenceUnavailable, checkRef)
			}
		}
	} else if g.RequireCI || spec.RequireCI {
		return ev, fmt.Errorf("%w: head SHA is required to read CI checks", ErrEvidenceUnavailable)
	}

	ev.CriteriaPassed, ev.CriteriaSummary = g.evaluateVerdict(ctx, ws, spec, "criteria", headSHA, ev.Checks, staleHead)
	if spec.ReviewMode == "ui" {
		if passed, _ := g.evaluateVerdict(ctx, ws, spec, "click-proofs", headSHA, ev.Checks, staleHead); passed {
			ev.ClickProofsHead = headSHA
		}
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

func (g *CIGate) timeout() time.Duration {
	if g.Timeout <= 0 {
		return 2 * time.Minute
	}
	return g.Timeout
}

func (g *CIGate) evaluateVerdict(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, kind, headSHA string, checks map[string]string, staleHead bool) (bool, string) {
	if g.VerdictSource != nil {
		if passed, summary, ok := g.VerdictSource(ctx, ws, spec, kind, headSHA); ok {
			return passed, summary
		}
	}
	if !staleHead && len(checks) > 0 {
		if passed, name, found := checkRunVerdict(checks, kind); found {
			if passed {
				return true, fmt.Sprintf("check %q passed on %s", name, headSHA)
			}
			return false, fmt.Sprintf("check %q did not pass on %s", name, headSHA)
		}
	}
	if g.RepoDir != "" {
		return g.gitNoteVerdict(ctx, spec, kind, headSHA)
	}
	return false, fmt.Sprintf("no %s verdict recorded for %s", kind, headSHA)
}

func checkRunVerdict(checks map[string]string, kind string) (passed bool, matchedName string, found bool) {
	var candidates []string
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "criteria":
		candidates = []string{"ao/criteria", "criteria-review", "criteria"}
	case "click-proofs":
		candidates = []string{"ao/click-proofs", "ui-click-proofs", "click-proofs"}
	default:
		candidates = []string{"ao/" + strings.ToLower(strings.TrimSpace(kind))}
	}
	for _, name := range candidates {
		if st, ok := lookupCheckStatus(checks, name); ok {
			return st == "passed", name, true
		}
	}
	return false, "", false
}

// gitNoteVerdict inspects neutral ao-<kind> git notes inside RepoDir.
func (g *CIGate) gitNoteVerdict(ctx context.Context, spec StorySpec, kind, headSHA string) (bool, string) {
	if !validStoryID(spec.StoryID) {
		return false, "the story id cannot name a note"
	}
	gitBin := g.Git
	if gitBin == "" {
		gitBin = "git"
	}
	cctx, cancel := context.WithTimeout(ctx, g.timeout())
	defer cancel()
	args := append(hostGitArgs(g.RepoDir), "notes", "--ref", "ao-"+kind, "show", spec.StoryID)
	cmd := exec.CommandContext(cctx, gitBin, args...) // #nosec G204 -- fixed neutral git notes command with validated story ID
	var out, errOut strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return false, fmt.Sprintf("no ao-%s note for %s: %v", kind, spec.StoryID, strings.TrimSpace(errOut.String()))
	}
	return parseReviewVerdict(kind, out.String(), headSHA), strings.TrimSpace(out.String())
}

func parseReviewVerdict(kind, out, headSHA string) bool {
	head := strings.ToLower(strings.TrimSpace(headSHA))
	if !validCommitRef(head) {
		return false
	}
	wantPrefix := "ao:" + strings.ToLower(kind)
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

func mapCheckRunOutcome(status, conclusion string) string {
	st := strings.ToLower(strings.TrimSpace(status))
	if st != "completed" {
		return "pending"
	}
	switch strings.ToLower(strings.TrimSpace(conclusion)) {
	case "success":
		return "passed"
	case "failure", "cancelled", "canceled", "timed_out", "action_required":
		return "failed"
	default:
		// skipped, neutral, stale, empty, or unknown stay pending fail-closed.
		return "pending"
	}
}

func mapCommitStatusOutcome(state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "success":
		return "passed"
	case "failure", "error":
		return "failed"
	default:
		return "pending"
	}
}

// aggregateGitHubChecks merges GitHub Check Runs and Commit Statuses into an
// aggregate status ("passed", "failed", "pending") and normalized per-check
// outcome map. Duplicate names collapse fail-closed (failed > pending > passed).
func aggregateGitHubChecks(runs []CheckRun, statuses []CommitStatus) (string, map[string]string) {
	seen := 0
	anyFailed := false
	anyPending := false
	checks := make(map[string]string)

	record := func(rawName, outcome string) {
		seen++
		switch outcome {
		case "failed":
			anyFailed = true
		case "pending":
			anyPending = true
		}
		name := strings.ToLower(strings.TrimSpace(rawName))
		if name != "" {
			checks[name] = mergeCheckOutcome(checks[name], outcome)
		}
	}

	for _, run := range runs {
		record(run.Name, mapCheckRunOutcome(run.Status, run.Conclusion))
	}
	for _, st := range statuses {
		record(st.Context, mapCommitStatusOutcome(st.State))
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

// ReviewNote formats a neutral review verdict line naming the kind, verdict,
// and commit SHA it judged.
func ReviewNote(kind, verdict, sha string) string {
	return fmt.Sprintf("ao:%s %s %s", kind, verdict, sha)
}

// ---- GitHub SCM -----------------------------------------------------------

// EgressGitHubConfig configures an egress-routed GitHubSCM that sends Git and
// REST API traffic through cp-egress -> nono with zero host-local GitHub token
// files on the worker.
type EgressGitHubConfig struct {
	// EgressProxyURL is the cp-egress CONNECT proxy URL (http:// or https://).
	EgressProxyURL string
	// EgressTLS is the optional client TLS config (e.g. Pomerium mTLS) used
	// solely when dialing EgressProxyURL; it is never shared with GitHub TLS.
	EgressTLS *tls.Config
	// TokenFile optionally points to a worker/attempt bearer token sent in
	// Proxy-Authorization on CONNECT to cp-egress.
	TokenFile string
	// BearerToken optionally supplies a static proxy bearer token (for tests).
	BearerToken secret.Secret
	// TokenFunc optionally resolves a dynamic proxy bearer token per CONNECT.
	TokenFunc func(ctx context.Context) (string, error)
	// WorkspaceRoot restricts spec.RemoteDir to directories inside the worker's
	// managed workspace root.
	WorkspaceRoot string
	// API optionally overrides https://api.github.com (for tests).
	API string
	// Remote optionally overrides the git remote URL builder (default:
	// https://github.com/<repository>.git).
	Remote func(repository string) string
	// HTTP optionally overrides the HTTP client directly (for tests).
	HTTP *http.Client
	// Timeout bounds one REST API call. Default: 30 seconds.
	Timeout time.Duration
}

// DirectGitHubConfig configures a direct (non-egress-routed) GitHub-compatible
// SCM client for in-cluster or local dev forges (e.g. http://fake-git:8091).
type DirectGitHubConfig struct {
	// API is the GitHub-compatible REST API base URL.
	API string
	// GitBaseURL is the Git HTTP(S) base URL used to build <base>/<repo>.git
	// push remotes (defaults to API when empty).
	GitBaseURL string
	// TokenFile optionally points to a bearer/git token file on disk.
	TokenFile string
	// AllowAnonymous permits unauthenticated REST and git push requests when
	// TokenFile is empty (strictly for plain-HTTP local/in-cluster dev forges).
	AllowAnonymous bool
	// WorkspaceRoot restricts spec.RemoteDir to directories inside the worker's
	// managed workspace root.
	WorkspaceRoot string
	// HTTP optionally overrides the HTTP client directly.
	HTTP *http.Client
	// Timeout bounds one REST API call. Default: 30 seconds.
	Timeout time.Duration
}

// GitHubSCM is the SCMClient over the GitHub REST API: it pushes the story's
// branch, opens or updates its pull request, queries Check Runs / Commit
// Statuses, and merges verified PRs.
//
// In production Hatchet mode (EgressRouted == true), GitHubSCM holds zero
// host-local GitHub credentials: requests flow through cp-egress -> nono where
// scoped GitHub App installation tokens are injected outside the worker.
type GitHubSCM struct {
	// EgressRouted routes REST and git traffic through cp-egress -> nono so
	// no host-local GitHub token file is required or sent to GitHub.
	EgressRouted bool
	// EgressProxyURL is the cp-egress HTTP(S) CONNECT proxy URL.
	EgressProxyURL string
	// EgressTLS is the TLS config used exclusively when dialing EgressProxyURL.
	EgressTLS *tls.Config
	// EgressTokenFile / EgressBearerToken / EgressTokenFunc supply the proxy
	// bearer token for Proxy-Authorization on CONNECT to cp-egress.
	EgressTokenFile   string
	EgressBearerToken secret.Secret
	EgressTokenFunc   func(ctx context.Context) (string, error)

	// TokenFile optionally holds an explicit GitHub token file (legacy/test/direct
	// mode; unused when EgressRouted is true).
	TokenFile string
	// AllowAnonymous, when true alongside EgressRouted == false and an empty
	// TokenFile, permits unauthenticated REST and git push requests against
	// local/in-cluster dev forges without failing closed on missing TokenFile.
	AllowAnonymous bool
	// WorkspaceRoot optionally restricts spec.RemoteDir to directories inside
	// the worker's managed workspace root.
	WorkspaceRoot string
	// API is the REST API root. Default: https://api.github.com.
	API string
	// HTTP is the HTTP client used for REST calls (never carries Pomerium mTLS
	// directly to GitHub).
	HTTP *http.Client
	// Git is the git command. Default: git on PATH.
	Git string
	// Remote, when set, maps a repository to the URL git pushes to;
	// default: https://github.com/<repository>.git.
	Remote func(repository string) string
	// Timeout bounds one API call. Default: 30 seconds.
	Timeout time.Duration
}

// NewGitHubSCM returns a GitHubSCM authenticated by an explicit token file
// (retained for unit tests; production Hatchet runtimes use NewEgressGitHubSCM).
func NewGitHubSCM(tokenFile string, client *http.Client) *GitHubSCM {
	return &GitHubSCM{TokenFile: tokenFile, HTTP: client}
}

// NewEgressGitHubSCM returns a zero-host-GitHub-credential GitHubSCM routed
// through cp-egress -> nono.
func NewEgressGitHubSCM(cfg EgressGitHubConfig) (*GitHubSCM, error) {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	scm := &GitHubSCM{
		EgressRouted:      true,
		EgressProxyURL:    strings.TrimSpace(cfg.EgressProxyURL),
		EgressTLS:         cfg.EgressTLS,
		EgressTokenFile:   strings.TrimSpace(cfg.TokenFile),
		EgressBearerToken: secret.New(strings.TrimSpace(cfg.BearerToken.Expose())),
		EgressTokenFunc:   cfg.TokenFunc,
		WorkspaceRoot:     cfg.WorkspaceRoot,
		API:               strings.TrimSpace(cfg.API),
		Remote:            cfg.Remote,
		HTTP:              cfg.HTTP,
		Timeout:           timeout,
	}
	if scm.EgressProxyURL != "" {
		u, err := url.Parse(scm.EgressProxyURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("engineering: invalid egress_proxy_url %q", cfg.EgressProxyURL)
		}
		if scm.HTTP == nil {
			scm.HTTP = &http.Client{
				Timeout: timeout,
				Transport: &http.Transport{
					Proxy:                 nil,
					DialContext:           scm.dialViaEgressProxy,
					DisableKeepAlives:     true,
					TLSHandshakeTimeout:   10 * time.Second,
					IdleConnTimeout:       90 * time.Second,
					ResponseHeaderTimeout: timeout,
				},
			}
		}
	} else if scm.HTTP == nil {
		scm.HTTP = &http.Client{Timeout: timeout}
	}
	return scm, nil
}

// NewDirectGitHubSCM constructs a direct (EgressRouted: false) GitHub-compatible
// SCM client for custom in-cluster or local dev forges without CONNECT tunneling
// through cp-egress.
func NewDirectGitHubSCM(cfg DirectGitHubConfig) (*GitHubSCM, error) {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	apiURL := strings.TrimRight(strings.TrimSpace(cfg.API), "/")
	gitBase := strings.TrimRight(strings.TrimSpace(cfg.GitBaseURL), "/")
	if gitBase == "" {
		gitBase = apiURL
	}
	if apiURL == "" && gitBase == "" {
		return nil, errors.New("engineering: direct GitHub SCM requires api or git_base_url")
	}
	for label, raw := range map[string]string{"api": apiURL, "git_base_url": gitBase} {
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("engineering: invalid direct forge %s %q", label, raw)
		}
	}
	client := cfg.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	var remoteFn func(string) string
	if gitBase != "" {
		remoteFn = func(repository string) string {
			return gitBase + "/" + strings.TrimPrefix(repository, "/") + ".git"
		}
	}
	return &GitHubSCM{
		EgressRouted:   false,
		TokenFile:      strings.TrimSpace(cfg.TokenFile),
		AllowAnonymous: cfg.AllowAnonymous,
		WorkspaceRoot:  cfg.WorkspaceRoot,
		API:            apiURL,
		Remote:         remoteFn,
		HTTP:           client,
		Timeout:        timeout,
	}, nil
}

var repositoryPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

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
	ctx = WithEgressScope(ctx, EgressScope{Job: spec.StoryID, Repository: spec.Repository, Write: true})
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

// FindPullRequest returns the open pull request whose head is spec.Branch.
func (g *GitHubSCM) FindPullRequest(ctx context.Context, spec StorySpec) (PullRequest, error) {
	if g == nil {
		return PullRequest{}, errors.New("engineering: no SCM client is configured")
	}
	if !validRepository(spec.Repository) {
		return PullRequest{}, fmt.Errorf("engineering: %q is not an owner/repository", spec.Repository)
	}
	if !validBranchName(spec.Branch) {
		return PullRequest{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	ctx = WithEgressScope(ctx, EgressScope{Job: spec.StoryID, Repository: spec.Repository, Write: false})
	return g.findPullRequest(ctx, spec)
}

// ListCommitCheckRuns fetches paginated GitHub Check Runs for ref on repo.
func (g *GitHubSCM) ListCommitCheckRuns(ctx context.Context, repo, ref string) ([]CheckRun, error) {
	if g == nil {
		return nil, errors.New("engineering: no SCM client is configured")
	}
	if !validRepository(repo) {
		return nil, fmt.Errorf("engineering: %q is not an owner/repository", repo)
	}
	if !validGitDiffRef(ref) {
		return nil, fmt.Errorf("engineering: invalid commit ref %q", ref)
	}
	ctx = WithEgressScope(ctx, EgressScope{Repository: repo, Write: false})
	const perPage = 100
	const maxPages = 10
	var all []CheckRun
	for page := 1; page <= maxPages; page++ {
		var resp struct {
			TotalCount int        `json:"total_count"`
			CheckRuns  []CheckRun `json:"check_runs"`
		}
		path := fmt.Sprintf("/repos/%s/commits/%s/check-runs?per_page=%d&page=%d", repo, url.PathEscape(ref), perPage, page)
		if err := g.call(ctx, http.MethodGet, path, nil, &resp); err != nil {
			return nil, err
		}
		all = append(all, resp.CheckRuns...)
		if len(resp.CheckRuns) < perPage || (resp.TotalCount > 0 && len(all) >= resp.TotalCount) {
			break
		}
	}
	return all, nil
}

// GetCommitStatus fetches combined GitHub Commit Status contexts for ref on repo.
func (g *GitHubSCM) GetCommitStatus(ctx context.Context, repo, ref string) ([]CommitStatus, error) {
	if g == nil {
		return nil, errors.New("engineering: no SCM client is configured")
	}
	if !validRepository(repo) {
		return nil, fmt.Errorf("engineering: %q is not an owner/repository", repo)
	}
	if !validGitDiffRef(ref) {
		return nil, fmt.Errorf("engineering: invalid commit ref %q", ref)
	}
	ctx = WithEgressScope(ctx, EgressScope{Repository: repo, Write: false})
	var resp struct {
		State    string         `json:"state"`
		Statuses []CommitStatus `json:"statuses"`
	}
	path := fmt.Sprintf("/repos/%s/commits/%s/status", repo, url.PathEscape(ref))
	if err := g.call(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Statuses, nil
}

func (g *GitHubSCM) push(ctx context.Context, spec StorySpec) error {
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
	gitBin := g.Git
	if gitBin == "" {
		gitBin = "git"
	}
	args := append(hostGitArgs(remoteDir), "push", "--quiet", "--no-verify", "--", remote, "refs/heads/"+spec.Branch+":refs/heads/"+spec.Branch)
	cmd := exec.CommandContext(ctx, gitBin, args...) // #nosec G204 -- validated remote and host git flags
	env := append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var secretsToRedact []string

	if g.EgressRouted {
		if g.EgressProxyURL != "" {
			localProxyURL, stopProxy, err := g.startLocalEgressForwarder(ctx)
			if err != nil {
				return fmt.Errorf("engineering: start egress proxy for git push: %w", err)
			}
			defer stopProxy()
			env = append(env, "HTTPS_PROXY="+localProxyURL, "HTTP_PROXY="+localProxyURL, "https_proxy="+localProxyURL, "http_proxy="+localProxyURL)
		}
	} else if !g.AllowAnonymous || g.TokenFile != "" {
		tok, err := g.token()
		if err != nil {
			return err
		}
		basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + tok))
		secretsToRedact = append(secretsToRedact, tok, basic)
		if headerKey, ok := gitExtraHeaderKey(remote); ok {
			env = append(env,
				"GIT_CONFIG_COUNT=1",
				"GIT_CONFIG_KEY_0="+headerKey,
				"GIT_CONFIG_VALUE_0=Authorization: Basic "+basic,
			)
		}
	}
	cmd.Env = env
	var errOut strings.Builder
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("engineering: push %s: %w: %s", spec.Branch, err, redactSecret(strings.TrimSpace(errOut.String()), secretsToRedact...))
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
	ctx = WithEgressScope(ctx, EgressScope{Job: spec.StoryID, Repository: spec.Repository, Write: true})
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
	var tok string
	if !g.EgressRouted && (!g.AllowAnonymous || g.TokenFile != "") {
		tok, err = g.token()
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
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
	clear(b)
	if tok == "" {
		return "", errors.New("engineering: the github token file is empty")
	}
	return tok, nil
}

func (g *GitHubSCM) egressToken(ctx context.Context) (string, error) {
	if tok := egressTokenFromContext(ctx); tok != "" {
		return tok, nil
	}
	if g.EgressTokenFunc != nil {
		tok, err := g.EgressTokenFunc(ctx)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(tok), nil
	}
	if g.EgressTokenFile != "" {
		b, err := os.ReadFile(g.EgressTokenFile) // #nosec G304 -- operator-configured egress bearer token file
		if err != nil {
			return "", fmt.Errorf("engineering: read egress token: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		clear(b)
		return tok, nil
	}
	return strings.TrimSpace(g.EgressBearerToken.Expose()), nil
}

// dialViaEgressProxy establishes an HTTP/1.1 CONNECT tunnel through
// g.EgressProxyURL (using g.EgressTLS only on the outer proxy hop so Pomerium
// mTLS credentials never leak onto the inner GitHub TLS connection).
func (g *GitHubSCM) dialViaEgressProxy(ctx context.Context, _, targetAddr string) (net.Conn, error) {
	proxyURL, err := url.Parse(g.EgressProxyURL)
	if err != nil || proxyURL.Host == "" {
		return nil, fmt.Errorf("engineering: invalid egress proxy URL %q", g.EgressProxyURL)
	}
	proxyAddr := proxyURL.Host
	if _, _, splitErr := net.SplitHostPort(proxyAddr); splitErr != nil {
		if proxyURL.Scheme == "https" {
			proxyAddr = net.JoinHostPort(proxyURL.Hostname(), "443")
		} else {
			proxyAddr = net.JoinHostPort(proxyURL.Hostname(), "80")
		}
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("engineering: dial egress proxy %s: %w", proxyAddr, err)
	}
	if proxyURL.Scheme == "https" {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if g.EgressTLS != nil {
			tlsCfg = g.EgressTLS.Clone()
		}
		if tlsCfg.ServerName == "" {
			tlsCfg.ServerName = proxyURL.Hostname()
		}
		tlsCfg.NextProtos = []string{"http/1.1"}
		tc := tls.Client(conn, tlsCfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("engineering: egress proxy TLS handshake: %w", err)
		}
		conn = tc
	}
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: http.Header{},
	}
	if tok, err := g.egressToken(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	} else if tok != "" {
		req.Header.Set("Proxy-Authorization", "Bearer "+tok)
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	if err := req.Write(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("engineering: write egress CONNECT: %w", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("engineering: read egress CONNECT response: %w", err)
	}
	_ = conn.SetDeadline(time.Time{})
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("engineering: egress CONNECT %s refused: HTTP %d: %s", targetAddr, resp.StatusCode, redactSecret(strings.TrimSpace(string(body))))
	}
	return &egressBufferedConn{Conn: conn, r: br}, nil
}

type egressBufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *egressBufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// startLocalEgressForwarder starts an ephemeral loopback proxy used solely by a
// single `git push` invocation so git routes through cp-egress without putting
// bearer tokens in git CLI arguments or environment variables.
func (g *GitHubSCM) startLocalEgressForwarder(ctx context.Context) (string, func(), error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{
		ReadHeaderTimeout: 15 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodConnect {
				http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
				return
			}
			up, derr := g.dialViaEgressProxy(inheritEgressContext(r.Context(), ctx), "tcp", r.Host)
			if derr != nil {
				http.Error(w, "egress proxy dial failed", http.StatusBadGateway)
				return
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				_ = up.Close()
				http.Error(w, "hijack unsupported", http.StatusInternalServerError)
				return
			}
			client, crw, herr := hj.Hijack()
			if herr != nil {
				_ = up.Close()
				return
			}
			_, _ = crw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
			_ = crw.Flush()
			relayHijackedTunnel(client, up, crw)
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	stop := func() {
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}
	return "http://" + ln.Addr().String(), stop, nil
}

// relayHijackedTunnel copies traffic bidirectionally between client and up,
// closing both ends once either direction finishes and waiting for both copy
// goroutines to drain before returning.
func relayHijackedTunnel(client, up net.Conn, crw *bufio.ReadWriter) {
	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			_ = up.Close()
			_ = client.Close()
		})
	}
	defer closeBoth()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(up, crw)
		closeBoth()
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(client, up)
		closeBoth()
	}()
	wg.Wait()
}

// redactSecret removes explicit secrets, bearer/basic auth headers, GitHub
// tokens, API keys, and embedded URL credentials via pkg/secret.Scrub.
func redactSecret(s string, secrets ...string) string {
	s = secret.Scrub(s, secrets...)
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

package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

var (
	reGitRemoteSlug = regexp.MustCompile(`^(?:https?://[^/]+/|ssh://[^/]+/|git@[^:]+:)([^/\s]+)/([^/\s]+?)(?:\.git)?/?$`)
	reSpecChange    = regexp.MustCompile(`^openspec/changes/([^/]+)/`)
	reSpecBreakdown = regexp.MustCompile(`^openspec/changes/([^/]+)/breakdown\.yaml$`)
)

// SpecPullRequest is the raw open pull request data returned by SpecPRClient.
type SpecPullRequest struct {
	Number     int    `json:"number"`
	Title      string `json:"title"`
	HTMLURL    string `json:"html_url"`
	Author     string `json:"author"`
	Draft      bool   `json:"draft"`
	HeadBranch string `json:"head_branch"`
	HeadSHA    string `json:"head_sha"`
	BaseBranch string `json:"base_branch"`
	UpdatedAt  string `json:"updated_at"`
}

// SpecPRSummary is the wire DTO returned for each pull request in GET /api/v1/spec-prs.
type SpecPRSummary struct {
	Number           int      `json:"number"`
	Title            string   `json:"title"`
	URL              string   `json:"url"`
	Repository       string   `json:"repository"`
	Author           string   `json:"author"`
	Draft            bool     `json:"draft"`
	HeadBranch       string   `json:"head_branch"`
	HeadSHA          string   `json:"head_sha"`
	BaseBranch       string   `json:"base_branch"`
	UpdatedAt        string   `json:"updated_at"`
	Changes          []string `json:"changes"`
	BreakdownChanges []string `json:"breakdown_changes"`
	HasBreakdown     bool     `json:"has_breakdown"`
}

// SpecPRListResponse is the JSON payload returned by GET /api/v1/spec-prs.
type SpecPRListResponse struct {
	Repository string          `json:"repository"`
	Pulls      []SpecPRSummary `json:"pulls"`
	Total      int             `json:"total"`
}

// SpecPRClient abstracts read-only open PR and PR file lookups against a Git
// forge (GitHub or Forgejo).
type SpecPRClient interface {
	ListOpenPulls(ctx context.Context, owner, repo string, limit int) ([]SpecPullRequest, error)
	PullFiles(ctx context.Context, owner, repo string, number int) ([]string, error)
}

// SpecStoreRepoResolver resolves the spec store checkout path and optional
// configured "owner/repo" slug for a project query parameter.
type SpecStoreRepoResolver func(project string) (storePath string, configuredRepo string, found bool)

// ParseRepoSlug parses "owner/repo" or a GitHub/Forgejo HTTPS/SSH remote URL
// into (owner, repo, true).
func ParseRepoSlug(raw string) (string, string, bool) {
	val := strings.TrimSpace(raw)
	if val == "" {
		return "", "", false
	}
	if !strings.Contains(val, "://") && !strings.Contains(val, "@") && strings.Count(val, "/") == 1 {
		owner, repo, _ := strings.Cut(val, "/")
		repo = strings.TrimSuffix(repo, ".git")
		if owner != "" && repo != "" {
			return owner, repo, true
		}
		return "", "", false
	}
	m := reGitRemoteSlug.FindStringSubmatch(val)
	if len(m) != 3 {
		return "", "", false
	}
	return m[1], m[2], true
}

// DetectSpecStoreRepo determines (owner, repo) from configuredRepo or the Git
// origin remote of storePath.
func DetectSpecStoreRepo(ctx context.Context, storePath, configuredRepo string) (string, string, bool) {
	if owner, repo, ok := ParseRepoSlug(configuredRepo); ok {
		return owner, repo, true
	}
	dir := strings.TrimSpace(storePath)
	if dir == "" {
		return "", "", false
	}
	cmd := exec.CommandContext(ctx, "git", "remote", "get-url", "origin") // #nosec G702 -- fixed git binary and static args; Dir is operator-configured spec store checkout
	cmd.Dir = filepath.Clean(dir)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		return "", "", false
	}
	return ParseRepoSlug(stdout.String())
}

// ListSpecPRs fetches open pull requests on the resolved spec store repository
// and summarizes touched OpenSpec changes and breakdown files.
func ListSpecPRs(
	ctx context.Context,
	client SpecPRClient,
	storePath string,
	configuredRepo string,
	limit int,
) (SpecPRListResponse, error) {
	if client == nil {
		return SpecPRListResponse{Repository: "", Pulls: []SpecPRSummary{}, Total: 0}, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	owner, repo, ok := DetectSpecStoreRepo(ctx, storePath, configuredRepo)
	if !ok {
		return SpecPRListResponse{Repository: "", Pulls: []SpecPRSummary{}, Total: 0}, nil
	}
	repoSlug := owner + "/" + repo
	rawPulls, err := client.ListOpenPulls(ctx, owner, repo, limit)
	if err != nil {
		return SpecPRListResponse{}, err
	}

	pulls := make([]SpecPRSummary, 0, len(rawPulls))
	for _, pr := range rawPulls {
		if pr.Number <= 0 {
			continue
		}
		files, filesErr := client.PullFiles(ctx, owner, repo, pr.Number)
		if filesErr != nil {
			files = nil
		}
		pulls = append(pulls, summarizeSpecPR(pr, files, repoSlug))
		if len(pulls) >= limit {
			break
		}
	}
	return SpecPRListResponse{
		Repository: repoSlug,
		Pulls:      pulls,
		Total:      len(pulls),
	}, nil
}

func summarizeSpecPR(pr SpecPullRequest, files []string, repoSlug string) SpecPRSummary {
	changeSet := make(map[string]struct{})
	bdSet := make(map[string]struct{})
	for _, fname := range files {
		if m := reSpecChange.FindStringSubmatch(fname); len(m) == 2 && m[1] != "archive" {
			changeSet[m[1]] = struct{}{}
		}
		if m := reSpecBreakdown.FindStringSubmatch(fname); len(m) == 2 && m[1] != "archive" {
			bdSet[m[1]] = struct{}{}
		}
	}
	changes := make([]string, 0, len(changeSet))
	for c := range changeSet {
		changes = append(changes, c)
	}
	sort.Strings(changes)

	breakdowns := make([]string, 0, len(bdSet))
	for c := range bdSet {
		breakdowns = append(breakdowns, c)
	}
	sort.Strings(breakdowns)

	base := strings.TrimSpace(pr.BaseBranch)
	if base == "" {
		base = "main"
	}
	return SpecPRSummary{
		Number:           pr.Number,
		Title:            pr.Title,
		URL:              pr.HTMLURL,
		Repository:       repoSlug,
		Author:           pr.Author,
		Draft:            pr.Draft,
		HeadBranch:       pr.HeadBranch,
		HeadSHA:          pr.HeadSHA,
		BaseBranch:       base,
		UpdatedAt:        pr.UpdatedAt,
		Changes:          changes,
		BreakdownChanges: breakdowns,
		HasBreakdown:     len(breakdowns) > 0,
	}
}

// RegisterSpecPRRoutes mounts GET /api/v1/spec-prs on mux (retiring the legacy
// 409 POST /api/v1/spec-prs/{number}/approve handoff).
func RegisterSpecPRRoutes(
	mux *http.ServeMux,
	auth *Authenticator,
	resolver SpecStoreRepoResolver,
	client SpecPRClient,
) {
	if auth == nil {
		return
	}
	mux.Handle("GET /api/v1/spec-prs", auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		project := strings.TrimSpace(q.Get("project"))
		limit := 30
		if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
			n, err := strconv.Atoi(rawLimit)
			if err != nil || n <= 0 {
				writeError(w, http.StatusBadRequest, "validation_error", "limit must be a positive integer")
				return
			}
			limit = n
		}

		var storePath, configuredRepo string
		if resolver != nil {
			sp, cr, found := resolver(project)
			if project != "" && !found {
				writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", project))
				return
			}
			storePath, configuredRepo = sp, cr
		}

		res, err := ListSpecPRs(r.Context(), client, storePath, configuredRepo, limit)
		if err != nil {
			if _, isForge := errors.AsType[*ForgeError](err); isForge {
				writeError(w, http.StatusBadGateway, "forge_error", err.Error())
				return
			}
			writeLedgerDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	})))
}

// HTTPSpecPRClient implements SpecPRClient against GitHub or Forgejo REST APIs.
type HTTPSpecPRClient struct {
	kind    domain.ForgeKind
	baseURL string
	token   string
	client  *http.Client
}

// NewHTTPSpecPRClient builds an HTTPSpecPRClient for github or forgejo.
func NewHTTPSpecPRClient(kind domain.ForgeKind, baseURL, token string, client *http.Client) (*HTTPSpecPRClient, error) {
	if !domain.IsValidForgeKind(kind) {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge kind %q", kind))
	}
	cleanURL := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if cleanURL == "" {
		if kind == domain.ForgeKindGitHub {
			cleanURL = "https://api.github.com"
		} else {
			return nil, domain.NewError(domain.ErrCodeValidation, "forgejo requires a base URL")
		}
	}
	if !strings.HasPrefix(cleanURL, "http://") && !strings.HasPrefix(cleanURL, "https://") {
		return nil, domain.NewError(domain.ErrCodeValidation, "forge base URL must start with http:// or https://")
	}
	if client == nil {
		client = &http.Client{Timeout: defaultForgeHTTPTimeout}
	}
	return &HTTPSpecPRClient{
		kind:    kind,
		baseURL: cleanURL,
		token:   strings.TrimSpace(token),
		client:  client,
	}, nil
}

// ListOpenPulls returns open pull requests for owner/repo.
func (c *HTTPSpecPRClient) ListOpenPulls(ctx context.Context, owner, repo string, limit int) ([]SpecPullRequest, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	var endpoint string
	if c.kind == domain.ForgeKindGitHub {
		endpoint = fmt.Sprintf("%s/repos/%s/%s/pulls?state=open&sort=updated&direction=desc&per_page=%d",
			c.baseURL, url.PathEscape(owner), url.PathEscape(repo), limit)
	} else {
		endpoint = fmt.Sprintf("%s/api/v1/repos/%s/%s/pulls?state=open&sort=recentupdate&limit=%d",
			c.baseURL, url.PathEscape(owner), url.PathEscape(repo), limit)
	}
	raw, err := c.doGet(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, &ForgeError{Forge: c.kind, Message: "invalid spec PR list JSON", Cause: err}
	}
	out := make([]SpecPullRequest, 0, len(items))
	for _, m := range items {
		pr := SpecPullRequest{
			Number:    intFromMap(m, "number"),
			Title:     stringFromMap(m, "title"),
			HTMLURL:   stringFromMap(m, "html_url"),
			UpdatedAt: stringFromMap(m, "updated_at"),
		}
		if d, ok := m["draft"].(bool); ok {
			pr.Draft = d
		}
		if u, ok := m["user"].(map[string]any); ok {
			pr.Author = stringFromMap(u, "login")
		}
		if h, ok := m["head"].(map[string]any); ok {
			pr.HeadBranch = stringFromMap(h, "ref")
			pr.HeadSHA = stringFromMap(h, "sha")
		}
		if b, ok := m["base"].(map[string]any); ok {
			pr.BaseBranch = stringFromMap(b, "ref")
		}
		out = append(out, pr)
	}
	return out, nil
}

// PullFiles returns the list of file paths modified by PR number.
func (c *HTTPSpecPRClient) PullFiles(ctx context.Context, owner, repo string, number int) ([]string, error) {
	var endpoint string
	if c.kind == domain.ForgeKindGitHub {
		endpoint = fmt.Sprintf("%s/repos/%s/%s/pulls/%d/files?per_page=100",
			c.baseURL, url.PathEscape(owner), url.PathEscape(repo), number)
	} else {
		endpoint = fmt.Sprintf("%s/api/v1/repos/%s/%s/pulls/%d/files?limit=100",
			c.baseURL, url.PathEscape(owner), url.PathEscape(repo), number)
	}
	raw, err := c.doGet(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, &ForgeError{Forge: c.kind, Message: "invalid spec PR files JSON", Cause: err}
	}
	out := make([]string, 0, len(items))
	for _, m := range items {
		if fn := stringFromMap(m, "filename"); fn != "" {
			out = append(out, fn)
		}
	}
	return out, nil
}

func (c *HTTPSpecPRClient) doGet(ctx context.Context, endpoint string) ([]byte, error) {
	baseParsed, err := url.Parse(c.baseURL)
	if err != nil {
		return nil, &ForgeError{Forge: c.kind, Message: "invalid forge base URL", Cause: err}
	}
	targetParsed, err := url.Parse(endpoint)
	if err != nil || !strings.EqualFold(targetParsed.Scheme, baseParsed.Scheme) || !strings.EqualFold(targetParsed.Host, baseParsed.Host) {
		return nil, &ForgeError{Forge: c.kind, Message: "refused cross-origin forge endpoint"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetParsed.String(), http.NoBody) // #nosec G704 -- target validated same-origin with operator-configured forge baseURL
	if err != nil {
		return nil, &ForgeError{Forge: c.kind, Message: "build request failed", Cause: err}
	}
	if c.kind == domain.ForgeKindGitHub {
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
	} else {
		req.Header.Set("Accept", "application/json")
		if c.token != "" {
			req.Header.Set("Authorization", "token "+c.token)
		}
	}
	resp, err := c.client.Do(req) // #nosec G704 -- target validated same-origin with operator-configured forge baseURL
	if err != nil {
		return nil, &ForgeError{Forge: c.kind, Message: "request failed", Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxForgeResponseBytes))
	if err != nil {
		return nil, &ForgeError{Forge: c.kind, StatusCode: resp.StatusCode, Message: "read response failed", Cause: err}
	}
	if resp.StatusCode >= 400 {
		return nil, &ForgeError{Forge: c.kind, StatusCode: resp.StatusCode, Message: fmt.Sprintf("HTTP %d from forge", resp.StatusCode)}
	}
	return body, nil
}

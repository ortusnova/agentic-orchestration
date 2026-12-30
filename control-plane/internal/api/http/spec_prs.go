package apihttp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/forge"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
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

// TenantSpecStoreRepoResolver is the tenant-scoped counterpart of
// SpecStoreRepoResolver used in multi-tenant mode to ensure each tenant only
// queries spec PRs for repositories owned by that tenant.
type TenantSpecStoreRepoResolver func(ctx context.Context, tenantID domain.TenantID, project string) (storePath string, configuredRepo string, found bool)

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
	var tenantResolver TenantSpecStoreRepoResolver
	if resolver != nil {
		tenantResolver = func(_ context.Context, _ domain.TenantID, project string) (string, string, bool) {
			return resolver(project)
		}
	}
	RegisterTenantSpecPRRoutes(mux, auth, tenantResolver, client)
}

// RegisterTenantSpecPRRoutes mounts GET /api/v1/spec-prs on mux with explicit
// tenant-scoped repository resolution.
func RegisterTenantSpecPRRoutes(
	mux *http.ServeMux,
	auth *Authenticator,
	resolver TenantSpecStoreRepoResolver,
	client SpecPRClient,
) {
	if auth == nil {
		return
	}
	tr := NewTypedRouter(mux, auth)
	tr.HandleTenantFunc("GET /api/v1/spec-prs", RouteSecurity{
		Role:        domain.RoleOperator,
		AuditAction: "spec_pr.list",
	}, func(w http.ResponseWriter, r *http.Request) {
		_, tenantID, ok := requirePrincipalTenant(w, r)
		if !ok {
			return
		}
		ctx := ContextWithTenantID(r.Context(), tenantID)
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
			sp, cr, found := resolver(ctx, tenantID, project)
			if project != "" && !found {
				writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("unknown project %q", project))
				return
			}
			storePath, configuredRepo = sp, cr
		}

		res, err := ListSpecPRs(ctx, client, storePath, configuredRepo, limit)
		if err != nil {
			if _, isForge := errors.AsType[*ForgeError](err); isForge {
				slog.Error("spec PR forge lookup failed", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
				writeError(w, http.StatusBadGateway, "forge_error", "upstream forge request failed")
				return
			}
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	})
}

// HTTPSpecPRClient implements SpecPRClient (and ports.HygienePRClient) by
// delegating directly to the canonical control-plane/internal/forge adapter.
type HTTPSpecPRClient struct {
	kind    domain.ForgeKind
	client  ports.OpenPRClient
	hygiene ports.HygienePRClient
}

// NewHTTPSpecPRClient builds an HTTPSpecPRClient for github or forgejo backed
// by control-plane/internal/forge.
func NewHTTPSpecPRClient(kind domain.ForgeKind, baseURL, token string, client *http.Client) (*HTTPSpecPRClient, error) {
	prov, err := forge.NewProvider(kind, baseURL, token, client)
	if err != nil {
		return nil, err
	}
	prClient, ok := prov.(ports.OpenPRClient)
	if !ok {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("forge provider %q does not support open PR inspection", kind))
	}
	hygieneClient, _ := prov.(ports.HygienePRClient)
	return &HTTPSpecPRClient{
		kind:    kind,
		client:  prClient,
		hygiene: hygieneClient,
	}, nil
}

// HygienePRClient aliases ports.HygienePRClient so cmd/ao-control wires
// planning-store PR writers strictly through apihttp without importing ports/forge.
type HygienePRClient = ports.HygienePRClient

// OpenHygienePR commits validated planning_store mutations and opens a PR via
// the underlying forge provider.
func (c *HTTPSpecPRClient) OpenHygienePR(ctx context.Context, req ports.HygienePRRequest) (ports.HygienePRResult, error) {
	if c == nil || c.hygiene == nil {
		return ports.HygienePRResult{}, &ForgeError{Forge: c.kind, Message: "planning store PR writer is not configured"}
	}
	return c.hygiene.OpenHygienePR(ctx, req)
}

type mintedGitHubHygienePRClient struct {
	baseURL    string
	mintToken  func(ctx context.Context, repo string) (string, error)
	httpClient *http.Client
	fallback   HygienePRClient
}

// NewMintedGitHubHygienePRClient returns a HygienePRClient that mints a fresh
// short-lived repository-scoped GitHub token per PR via mintToken, falling back
// to fallback when minting is unavailable.
func NewMintedGitHubHygienePRClient(
	baseURL string,
	mintToken func(ctx context.Context, repo string) (string, error),
	httpClient *http.Client,
	fallback HygienePRClient,
) HygienePRClient {
	return &mintedGitHubHygienePRClient{
		baseURL:    strings.TrimSpace(baseURL),
		mintToken:  mintToken,
		httpClient: httpClient,
		fallback:   fallback,
	}
}

func (c *mintedGitHubHygienePRClient) OpenHygienePR(ctx context.Context, req ports.HygienePRRequest) (ports.HygienePRResult, error) {
	if c.mintToken != nil {
		tok, err := c.mintToken(ctx, req.Owner+"/"+req.Repo)
		if err == nil && strings.TrimSpace(tok) != "" {
			prov, pErr := forge.NewGitHubProvider(c.baseURL, tok, c.httpClient)
			if pErr != nil {
				return ports.HygienePRResult{}, pErr
			}
			return prov.OpenHygienePR(ctx, req)
		}
		if c.fallback == nil {
			if err != nil {
				return ports.HygienePRResult{}, &ForgeError{
					Forge:   domain.ForgeKindGitHub,
					Message: "mint repository token for hygiene PR failed",
					Cause:   err,
				}
			}
			return ports.HygienePRResult{}, &ForgeError{
				Forge:   domain.ForgeKindGitHub,
				Message: "minted repository token for hygiene PR was empty",
			}
		}
	}
	if c.fallback == nil {
		return ports.HygienePRResult{}, &ForgeError{
			Forge:   domain.ForgeKindGitHub,
			Message: "planning store PR writer is not configured",
		}
	}
	return c.fallback.OpenHygienePR(ctx, req)
}

// ListOpenPulls returns open pull requests for owner/repo.
func (c *HTTPSpecPRClient) ListOpenPulls(ctx context.Context, owner, repo string, limit int) ([]SpecPullRequest, error) {
	if c == nil || c.client == nil {
		return nil, &ForgeError{Forge: c.kind, Message: "spec PR client is not configured"}
	}
	raw, err := c.client.ListOpenPulls(ctx, owner, repo, limit)
	if err != nil {
		return nil, err
	}
	out := make([]SpecPullRequest, 0, len(raw))
	for _, pr := range raw {
		out = append(out, SpecPullRequest{
			Number:     pr.Number,
			Title:      pr.Title,
			HTMLURL:    pr.HTMLURL,
			Author:     pr.Author,
			Draft:      pr.Draft,
			HeadBranch: pr.HeadBranch,
			HeadSHA:    pr.HeadSHA,
			BaseBranch: pr.BaseBranch,
			UpdatedAt:  pr.UpdatedAt,
		})
	}
	return out, nil
}

// PullFiles returns the list of file paths modified by PR number.
func (c *HTTPSpecPRClient) PullFiles(ctx context.Context, owner, repo string, number int) ([]string, error) {
	if c == nil || c.client == nil {
		return nil, &ForgeError{Forge: c.kind, Message: "spec PR client is not configured"}
	}
	return c.client.PullFiles(ctx, owner, repo, number)
}

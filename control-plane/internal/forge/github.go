package forge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

var (
	_ ports.ForgeProvider   = (*GitHubProvider)(nil)
	_ ports.OpenPRClient    = (*GitHubProvider)(nil)
	_ ports.HygienePRClient = (*GitHubProvider)(nil)
)

// GitHubProvider implements ports.ForgeProvider for the GitHub REST API and
// GitHub pull_request webhooks.
type GitHubProvider struct {
	http httpClient
}

// NewGitHubProvider constructs a GitHubProvider targeting baseURL (defaulting
// to https://api.github.com when empty).
func NewGitHubProvider(baseURL, token string, client *http.Client) (*GitHubProvider, error) {
	hc, err := newHTTPClient(domain.ForgeKindGitHub, baseURL, token, client)
	if err != nil {
		return nil, err
	}
	return &GitHubProvider{http: hc}, nil
}

// Kind returns domain.ForgeKindGitHub.
func (p *GitHubProvider) Kind() domain.ForgeKind {
	return domain.ForgeKindGitHub
}

// PullsSince paginates closed GitHub pull requests ordered by most recently
// updated via Link rel="next" headers, stopping once timestamps precede since.
func (p *GitHubProvider) PullsSince(ctx context.Context, repository, since string) ([]ports.ForgePR, error) {
	owner, repo, err := splitRepository(domain.ForgeKindGitHub, repository)
	if err != nil {
		return nil, err
	}
	if p.http.baseURL == "" {
		return nil, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "forge base URL is not configured"}
	}
	nextURL := fmt.Sprintf("%s/repos/%s/%s/pulls?state=closed&sort=updated&direction=desc&per_page=100",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo))

	var out []ports.ForgePR
	for page := 0; nextURL != "" && page < maxPaginationPages; page++ {
		raw, hdr, err := p.http.doGet(ctx, nextURL, p.setHeaders)
		if err != nil {
			return nil, err
		}
		var items []map[string]any
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid pull list JSON", Cause: err}
		}
		if len(items) == 0 {
			break
		}
		reachedCursor := false
		for _, m := range items {
			pr := ParsePRFromMap(m)
			ts := pr.EffectiveTimestamp()
			if since != "" && ts != "" && CompareRFC3339(ts, since) < 0 {
				reachedCursor = true
				break
			}
			out = append(out, pr)
		}
		if reachedCursor {
			break
		}
		nextURL = ParseNextLink(hdr.Get("Link"))
	}
	return out, nil
}

// CommitMessage fetches the commit message for sha from GitHub.
func (p *GitHubProvider) CommitMessage(ctx context.Context, repository, sha string) (string, error) {
	owner, repo, err := splitRepository(domain.ForgeKindGitHub, repository)
	if err != nil {
		return "", err
	}
	cleanSHA := strings.TrimSpace(sha)
	if cleanSHA == "" {
		return "", nil
	}
	if p.http.baseURL == "" {
		return "", &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "forge base URL is not configured"}
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/commits/%s",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(cleanSHA))
	raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
	if err != nil {
		return "", err
	}
	return decodeCommitMessage(domain.ForgeKindGitHub, raw)
}

// ListOpenPulls returns open pull requests for owner/repo ordered by recent update.
func (p *GitHubProvider) ListOpenPulls(ctx context.Context, owner, repo string, limit int) ([]ports.OpenPullRequest, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	endpoint := fmt.Sprintf("%s/repos/%s/%s/pulls?state=open&sort=updated&direction=desc&per_page=%d",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), limit)
	raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
	if err != nil {
		return nil, err
	}
	return decodeOpenPullRequests(domain.ForgeKindGitHub, raw)
}

// PullFiles returns the file paths modified by PR number on GitHub.
func (p *GitHubProvider) PullFiles(ctx context.Context, owner, repo string, number int) ([]string, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/%s/pulls/%d/files?per_page=100",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), number)
	raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
	if err != nil {
		return nil, err
	}
	return decodePullFiles(domain.ForgeKindGitHub, raw)
}

// OpenHygienePR commits req.Mutations atomically to req.Branch via GitHub's
// Git Data API and opens (or idempotently returns an existing open) pull request.
func (p *GitHubProvider) OpenHygienePR(ctx context.Context, req ports.HygienePRRequest) (ports.HygienePRResult, error) {
	norm, err := normalizeHygienePRRequest(domain.ForgeKindGitHub, req)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	if p.http.baseURL == "" {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "forge base URL is not configured"}
	}
	ownerEsc := url.PathEscape(norm.Owner)
	repoEsc := url.PathEscape(norm.Repo)
	repoBase := fmt.Sprintf("%s/repos/%s/%s", p.http.baseURL, ownerEsc, repoEsc)

	// 1. Idempotency check: return any existing open PR for this branch/base.
	existingURL := fmt.Sprintf("%s/pulls?state=open&head=%s&base=%s&per_page=10",
		repoBase, url.QueryEscape(norm.Owner+":"+norm.Branch), url.QueryEscape(norm.BaseBranch))
	if rawExisting, _, listErr := p.http.doGet(ctx, existingURL, p.setHeaders); listErr == nil {
		if existing, decErr := decodeOpenPullRequests(domain.ForgeKindGitHub, rawExisting); decErr == nil {
			for _, pr := range existing {
				if pr.HeadBranch == norm.Branch && (pr.BaseBranch == "" || pr.BaseBranch == norm.BaseBranch) {
					return ports.HygienePRResult{
						Number:    pr.Number,
						URL:       pr.HTMLURL,
						Branch:    norm.Branch,
						CommitSHA: pr.HeadSHA,
					}, nil
				}
			}
		}
	}

	// 2. Resolve base branch HEAD commit SHA.
	refEndpoint := fmt.Sprintf("%s/git/ref/heads/%s", repoBase, escapePathSegments(norm.BaseBranch))
	refRaw, _, err := p.http.doGet(ctx, refEndpoint, p.setHeaders)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	var refResp struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := json.Unmarshal(refRaw, &refResp); err != nil || strings.TrimSpace(refResp.Object.SHA) == "" {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid base ref response", Cause: err}
	}
	baseCommitSHA := strings.TrimSpace(refResp.Object.SHA)

	// 3. Resolve base commit tree SHA.
	commitRaw, _, err := p.http.doGet(ctx, fmt.Sprintf("%s/git/commits/%s", repoBase, url.PathEscape(baseCommitSHA)), p.setHeaders)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	var commitResp struct {
		Tree struct {
			SHA string `json:"sha"`
		} `json:"tree"`
	}
	if err := json.Unmarshal(commitRaw, &commitResp); err != nil || strings.TrimSpace(commitResp.Tree.SHA) == "" {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid base commit response", Cause: err}
	}
	baseTreeSHA := strings.TrimSpace(commitResp.Tree.SHA)

	// 4. Create blobs for writes and assemble atomic tree entries (sha: null deletes).
	type ghTreeEntry struct {
		Path string  `json:"path"`
		Mode string  `json:"mode"`
		Type string  `json:"type"`
		SHA  *string `json:"sha"`
	}
	treeEntries := make([]ghTreeEntry, 0, len(norm.Mutations))
	for _, m := range norm.Mutations {
		if m.Kind == "delete" {
			treeEntries = append(treeEntries, ghTreeEntry{
				Path: m.Path,
				Mode: "100644",
				Type: "blob",
				SHA:  nil,
			})
			continue
		}
		blobRaw, _, bErr := p.http.doJSON(ctx, http.MethodPost, repoBase+"/git/blobs", map[string]string{
			"content":  base64.StdEncoding.EncodeToString(m.Content),
			"encoding": "base64",
		}, p.setHeaders)
		if bErr != nil {
			return ports.HygienePRResult{}, bErr
		}
		var blobResp struct {
			SHA string `json:"sha"`
		}
		if err := json.Unmarshal(blobRaw, &blobResp); err != nil || strings.TrimSpace(blobResp.SHA) == "" {
			return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid blob response", Cause: err}
		}
		sha := strings.TrimSpace(blobResp.SHA)
		treeEntries = append(treeEntries, ghTreeEntry{
			Path: m.Path,
			Mode: "100644",
			Type: "blob",
			SHA:  &sha,
		})
	}

	// 5. Create new tree on top of baseTreeSHA.
	treeRaw, _, err := p.http.doJSON(ctx, http.MethodPost, repoBase+"/git/trees", map[string]any{
		"base_tree": baseTreeSHA,
		"tree":      treeEntries,
	}, p.setHeaders)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	var treeResp struct {
		SHA string `json:"sha"`
	}
	if err := json.Unmarshal(treeRaw, &treeResp); err != nil || strings.TrimSpace(treeResp.SHA) == "" {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid tree response", Cause: err}
	}
	newTreeSHA := strings.TrimSpace(treeResp.SHA)

	// 6. Create commit pointing to newTreeSHA with parent baseCommitSHA.
	newCommitRaw, _, err := p.http.doJSON(ctx, http.MethodPost, repoBase+"/git/commits", map[string]any{
		"message": norm.CommitMessage,
		"tree":    newTreeSHA,
		"parents": []string{baseCommitSHA},
	}, p.setHeaders)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	var newCommitResp struct {
		SHA string `json:"sha"`
	}
	if err := json.Unmarshal(newCommitRaw, &newCommitResp); err != nil || strings.TrimSpace(newCommitResp.SHA) == "" {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid commit response", Cause: err}
	}
	newCommitSHA := strings.TrimSpace(newCommitResp.SHA)

	// 7. Create or update refs/heads/<branch>.
	_, _, refErr := p.http.doJSON(ctx, http.MethodPost, repoBase+"/git/refs", map[string]string{
		"ref": "refs/heads/" + norm.Branch,
		"sha": newCommitSHA,
	}, p.setHeaders)
	if refErr != nil {
		var fe *ports.ForgeError
		if errors.As(refErr, &fe) && fe.StatusCode == http.StatusUnprocessableEntity {
			patchURL := fmt.Sprintf("%s/git/refs/heads/%s", repoBase, escapePathSegments(norm.Branch))
			if _, _, patchErr := p.http.doJSON(ctx, http.MethodPatch, patchURL, map[string]any{
				"sha":   newCommitSHA,
				"force": true,
			}, p.setHeaders); patchErr != nil {
				return ports.HygienePRResult{}, patchErr
			}
		} else {
			return ports.HygienePRResult{}, refErr
		}
	}

	// 8. Open pull request.
	prRaw, _, err := p.http.doJSON(ctx, http.MethodPost, repoBase+"/pulls", map[string]any{
		"title": norm.Title,
		"body":  norm.Body,
		"head":  norm.Branch,
		"base":  norm.BaseBranch,
	}, p.setHeaders)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	var prResp struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
	}
	if err := json.Unmarshal(prRaw, &prResp); err != nil || prResp.Number <= 0 {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindGitHub, Message: "invalid pull request response", Cause: err}
	}
	return ports.HygienePRResult{
		Number:    prResp.Number,
		URL:       strings.TrimSpace(prResp.HTMLURL),
		Branch:    norm.Branch,
		CommitSHA: newCommitSHA,
	}, nil
}

// VerifyWebhookSignature verifies the GitHub X-Hub-Signature-256 HMAC-SHA256
// header in constant time, failing closed when secret or signature is missing.
func (p *GitHubProvider) VerifyWebhookSignature(headers http.Header, body []byte, secret string) error {
	if secret == "" {
		return &ports.WebhookAuthError{
			Code:    "webhook_not_configured",
			Message: "forge webhook secret is not configured",
		}
	}
	hubSig := HeaderLookup(headers, "X-Hub-Signature-256")
	if hubSig == "" {
		return &ports.WebhookAuthError{
			Code:    "missing_signature",
			Message: "missing X-Hub-Signature-256 header",
		}
	}
	return verifyHubSignature256(hubSig, computeHMACSHA256(secret, body))
}

// ParsePullRequestWebhook decodes a GitHub pull_request webhook payload into a
// normalized ports.WebhookPREvent.
func (p *GitHubProvider) ParsePullRequestWebhook(headers http.Header, body []byte) (ports.WebhookPREvent, bool, error) {
	return parsePullRequestWebhook(
		domain.ForgeKindGitHub,
		headers,
		body,
		[]string{"X-GitHub-Event"},
		[]string{"X-GitHub-Delivery"},
	)
}

func (p *GitHubProvider) setHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if !p.http.token.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+p.http.token.Expose())
	}
}

package forge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

var (
	_ ports.ForgeProvider = (*GitHubProvider)(nil)
	_ ports.OpenPRClient  = (*GitHubProvider)(nil)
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

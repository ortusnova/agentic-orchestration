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
	_ ports.ForgeProvider   = (*ForgejoProvider)(nil)
	_ ports.OpenPRClient    = (*ForgejoProvider)(nil)
	_ ports.HygienePRClient = (*ForgejoProvider)(nil)
)

// ForgejoProvider implements ports.ForgeProvider for the Forgejo/Gitea REST API
// and Forgejo/Gitea pull_request webhooks.
type ForgejoProvider struct {
	http     httpClient
	pageSize int
}

// NewForgejoProvider constructs a ForgejoProvider targeting baseURL.
func NewForgejoProvider(baseURL, token string, client *http.Client) (*ForgejoProvider, error) {
	hc, err := newHTTPClient(domain.ForgeKindForgejo, baseURL, token, client)
	if err != nil {
		return nil, err
	}
	return &ForgejoProvider{
		http:     hc,
		pageSize: DefaultPageSize,
	}, nil
}

// Kind returns domain.ForgeKindForgejo.
func (p *ForgejoProvider) Kind() domain.ForgeKind {
	return domain.ForgeKindForgejo
}

// PullsSince paginates closed Forgejo/Gitea pull requests sorted by recent
// update and stops once timestamps precede since.
func (p *ForgejoProvider) PullsSince(ctx context.Context, repository, since string) ([]ports.ForgePR, error) {
	owner, repo, err := splitRepository(domain.ForgeKindForgejo, repository)
	if err != nil {
		return nil, err
	}
	if p.http.baseURL == "" {
		return nil, &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "forge base URL is not configured"}
	}
	pageSize := p.pageSize
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}

	var out []ports.ForgePR
	for page := 1; page <= maxPaginationPages; page++ {
		endpoint := fmt.Sprintf("%s/api/v1/repos/%s/%s/pulls?state=closed&sort=recentupdate&limit=%d&page=%d",
			p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), pageSize, page)
		raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
		if err != nil {
			return nil, err
		}
		var items []map[string]any
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "invalid pull list JSON", Cause: err}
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
		if reachedCursor || len(items) < pageSize {
			break
		}
	}
	return out, nil
}

// CommitMessage fetches the commit message for sha from Forgejo/Gitea.
func (p *ForgejoProvider) CommitMessage(ctx context.Context, repository, sha string) (string, error) {
	owner, repo, err := splitRepository(domain.ForgeKindForgejo, repository)
	if err != nil {
		return "", err
	}
	cleanSHA := strings.TrimSpace(sha)
	if cleanSHA == "" {
		return "", nil
	}
	if p.http.baseURL == "" {
		return "", &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "forge base URL is not configured"}
	}
	endpoint := fmt.Sprintf("%s/api/v1/repos/%s/%s/git/commits/%s",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(cleanSHA))
	raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
	if err != nil {
		return "", err
	}
	return decodeCommitMessage(domain.ForgeKindForgejo, raw)
}

// ListOpenPulls returns open pull requests for owner/repo ordered by recent update.
func (p *ForgejoProvider) ListOpenPulls(ctx context.Context, owner, repo string, limit int) ([]ports.OpenPullRequest, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	endpoint := fmt.Sprintf("%s/api/v1/repos/%s/%s/pulls?state=open&sort=recentupdate&limit=%d",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), limit)
	raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
	if err != nil {
		return nil, err
	}
	return decodeOpenPullRequests(domain.ForgeKindForgejo, raw)
}

// PullFiles returns the file paths modified by PR number on Forgejo/Gitea.
func (p *ForgejoProvider) PullFiles(ctx context.Context, owner, repo string, number int) ([]string, error) {
	endpoint := fmt.Sprintf("%s/api/v1/repos/%s/%s/pulls/%d/files?limit=100",
		p.http.baseURL, url.PathEscape(owner), url.PathEscape(repo), number)
	raw, _, err := p.http.doGet(ctx, endpoint, p.setHeaders)
	if err != nil {
		return nil, err
	}
	return decodePullFiles(domain.ForgeKindForgejo, raw)
}

// OpenHygienePR commits req.Mutations atomically to req.Branch via Forgejo's
// multi-file contents API and opens (or idempotently returns an existing open)
// pull request.
func (p *ForgejoProvider) OpenHygienePR(ctx context.Context, req ports.HygienePRRequest) (ports.HygienePRResult, error) {
	norm, err := normalizeHygienePRRequest(domain.ForgeKindForgejo, req)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	if p.http.baseURL == "" {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "forge base URL is not configured"}
	}
	ownerEsc := url.PathEscape(norm.Owner)
	repoEsc := url.PathEscape(norm.Repo)
	repoBase := fmt.Sprintf("%s/api/v1/repos/%s/%s", p.http.baseURL, ownerEsc, repoEsc)

	// 1. Idempotency check: return any existing open PR matching branch/base.
	if existing, listErr := p.ListOpenPulls(ctx, norm.Owner, norm.Repo, 50); listErr == nil {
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

	// 2. Inspect existing file SHAs on base branch to choose create/update/delete.
	type fjFileOp struct {
		Operation string `json:"operation"`
		Path      string `json:"path"`
		Content   string `json:"content,omitempty"`
		SHA       string `json:"sha,omitempty"`
	}
	ops := make([]fjFileOp, 0, len(norm.Mutations))
	for _, m := range norm.Mutations {
		contentURL := fmt.Sprintf("%s/contents/%s?ref=%s", repoBase, escapePathSegments(m.Path), url.QueryEscape(norm.BaseBranch))
		rawFile, _, getErr := p.http.doGet(ctx, contentURL, p.setHeaders)
		existingSHA := ""
		if getErr == nil {
			var fMeta struct {
				SHA string `json:"sha"`
			}
			if uErr := json.Unmarshal(rawFile, &fMeta); uErr == nil {
				existingSHA = strings.TrimSpace(fMeta.SHA)
			}
		} else {
			var fe *ports.ForgeError
			if !errors.As(getErr, &fe) || fe.StatusCode != http.StatusNotFound {
				return ports.HygienePRResult{}, getErr
			}
		}
		if m.Kind == "delete" {
			if existingSHA == "" {
				continue
			}
			ops = append(ops, fjFileOp{
				Operation: "delete",
				Path:      m.Path,
				SHA:       existingSHA,
			})
			continue
		}
		op := "create"
		if existingSHA != "" {
			op = "update"
		}
		ops = append(ops, fjFileOp{
			Operation: op,
			Path:      m.Path,
			Content:   base64.StdEncoding.EncodeToString(m.Content),
			SHA:       existingSHA,
		})
	}
	if len(ops) == 0 {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "no applicable file mutations to commit"}
	}

	// 3. Apply all mutations atomically onto req.Branch.
	commitRaw, _, err := p.http.doJSON(ctx, http.MethodPost, repoBase+"/contents", map[string]any{
		"branch":     norm.BaseBranch,
		"new_branch": norm.Branch,
		"message":    norm.CommitMessage,
		"files":      ops,
	}, p.setHeaders)
	if err != nil {
		return ports.HygienePRResult{}, err
	}
	var commitResp struct {
		Commit struct {
			SHA string `json:"sha"`
		} `json:"commit"`
	}
	if err := json.Unmarshal(commitRaw, &commitResp); err != nil {
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "invalid contents commit response", Cause: err}
	}
	commitSHA := strings.TrimSpace(commitResp.Commit.SHA)

	// 4. Open pull request.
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
		return ports.HygienePRResult{}, &ports.ForgeError{Forge: domain.ForgeKindForgejo, Message: "invalid pull request response", Cause: err}
	}
	return ports.HygienePRResult{
		Number:    prResp.Number,
		URL:       strings.TrimSpace(prResp.HTMLURL),
		Branch:    norm.Branch,
		CommitSHA: commitSHA,
	}, nil
}

// VerifyWebhookSignature verifies X-Forgejo-Signature, X-Gitea-Signature,
// and/or X-Hub-Signature-256 HMAC-SHA256 headers in constant time. Every
// present signature header must match; missing secret or missing headers fail
// closed.
func (p *ForgejoProvider) VerifyWebhookSignature(headers http.Header, body []byte, secret string) error {
	if secret == "" {
		return &ports.WebhookAuthError{
			Code:    "webhook_not_configured",
			Message: "forge webhook secret is not configured",
		}
	}
	forgejoSig := FirstHeaderValue(headers, "X-Forgejo-Signature", "X-Gitea-Signature")
	hubSig := HeaderLookup(headers, "X-Hub-Signature-256")
	if forgejoSig == "" && hubSig == "" {
		return &ports.WebhookAuthError{
			Code:    "missing_signature",
			Message: "missing X-Forgejo-Signature, X-Gitea-Signature, or X-Hub-Signature-256 header",
		}
	}

	expectedBytes := computeHMACSHA256(secret, body)
	if forgejoSig != "" {
		rawHex := forgejoSig
		if len(rawHex) >= 7 && strings.EqualFold(rawHex[:7], "sha256=") {
			rawHex = strings.TrimSpace(rawHex[7:])
		}
		if !verifyHMACSHA256Hex(expectedBytes, rawHex) {
			return &ports.WebhookAuthError{
				Code:    "invalid_signature",
				Message: "X-Forgejo-Signature verification failed",
			}
		}
	}
	if hubSig != "" {
		if err := verifyHubSignature256(hubSig, expectedBytes); err != nil {
			return err
		}
	}
	return nil
}

// ParsePullRequestWebhook decodes a Forgejo/Gitea pull_request webhook payload
// into a normalized ports.WebhookPREvent.
func (p *ForgejoProvider) ParsePullRequestWebhook(headers http.Header, body []byte) (ports.WebhookPREvent, bool, error) {
	return parsePullRequestWebhook(
		domain.ForgeKindForgejo,
		headers,
		body,
		[]string{"X-Forgejo-Event", "X-Gitea-Event", "X-GitHub-Event"},
		[]string{"X-Forgejo-Delivery", "X-Gitea-Delivery", "X-GitHub-Delivery"},
	)
}

func (p *ForgejoProvider) setHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/json")
	if !p.http.token.IsEmpty() {
		req.Header.Set("Authorization", "token "+p.http.token.Expose())
	}
}

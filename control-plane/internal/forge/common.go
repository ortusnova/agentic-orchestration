// Package forge implements ports.ForgeProvider adapters for GitHub and
// Forgejo/Gitea REST APIs, webhook HMAC-SHA256 verification, and pull_request
// webhook payload normalization.
package forge

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// DefaultHTTPTimeout is the default timeout for outbound Git forge HTTP requests.
	DefaultHTTPTimeout = 15 * time.Second
	// MaxResponseBytes caps upstream Git forge HTTP response bodies at 4 MiB.
	MaxResponseBytes = 4 << 20
	// DefaultPageSize is the default per-page size for offset-paginated forges.
	DefaultPageSize = 50

	maxPaginationPages = 100
)

var reLinkNext = regexp.MustCompile(`<([^>]+)>;\s*rel="next"`)

// WebhookPayloadError reports malformed or incomplete webhook JSON payloads.
type WebhookPayloadError struct {
	Message string
}

func (e *WebhookPayloadError) Error() string { return e.Message }

// NewProvider constructs a ports.ForgeProvider for github or forgejo.
func NewProvider(kind domain.ForgeKind, baseURL, token string, client *http.Client) (ports.ForgeProvider, error) {
	if !domain.IsValidForgeKind(kind) {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge kind %q", kind))
	}
	switch kind {
	case domain.ForgeKindGitHub:
		return NewGitHubProvider(baseURL, token, client)
	case domain.ForgeKindForgejo:
		return NewForgejoProvider(baseURL, token, client)
	default:
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge kind %q", kind))
	}
}

// WebhookProvider returns a stateless ports.ForgeProvider capable of verifying
// webhook signatures and parsing pull_request webhook payloads for kind without
// requiring an outbound API base URL.
func WebhookProvider(kind domain.ForgeKind) (ports.ForgeProvider, error) {
	switch kind {
	case domain.ForgeKindGitHub:
		return &GitHubProvider{}, nil
	case domain.ForgeKindForgejo:
		return &ForgejoProvider{}, nil
	default:
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge kind %q", kind))
	}
}

// SignGitHubWebhook computes the GitHub X-Hub-Signature-256 header value.
func SignGitHubWebhook(secret string, rawBody []byte) string {
	return "sha256=" + hex.EncodeToString(computeHMACSHA256(secret, rawBody))
}

// SignForgejoWebhook computes the Forgejo X-Forgejo-Signature hex digest value.
func SignForgejoWebhook(secret string, rawBody []byte) string {
	return hex.EncodeToString(computeHMACSHA256(secret, rawBody))
}

// DetectWebhookForge determines the ForgeKind from an optional forgeHint or
// inbound webhook headers.
func DetectWebhookForge(headers http.Header, forgeHint string) domain.ForgeKind {
	hint := domain.ForgeKind(strings.ToLower(strings.TrimSpace(forgeHint)))
	if domain.IsValidForgeKind(hint) {
		return hint
	}
	if HeaderLookup(headers, "X-Forgejo-Signature") != "" ||
		HeaderLookup(headers, "X-Gitea-Signature") != "" ||
		HeaderLookup(headers, "X-Forgejo-Event") != "" ||
		HeaderLookup(headers, "X-Forgejo-Delivery") != "" ||
		HeaderLookup(headers, "X-Gitea-Event") != "" ||
		HeaderLookup(headers, "X-Gitea-Delivery") != "" {
		return domain.ForgeKindForgejo
	}
	return domain.ForgeKindGitHub
}

// VerifyWebhookSignature verifies GitHub X-Hub-Signature-256 and/or Forgejo
// X-Forgejo-Signature / X-Gitea-Signature HMAC-SHA256 headers in constant time.
// Returns the detected ForgeKind or a *ports.WebhookAuthError fail-closed.
func VerifyWebhookSignature(rawBody []byte, headers http.Header, secret, forgeHint string) (domain.ForgeKind, error) {
	kind := DetectWebhookForge(headers, forgeHint)
	provider, err := WebhookProvider(kind)
	if err != nil {
		return "", &ports.WebhookAuthError{
			Code:    "invalid_forge",
			Message: err.Error(),
		}
	}
	if err := provider.VerifyWebhookSignature(headers, rawBody, secret); err != nil {
		return "", err
	}
	return kind, nil
}

// WebhookEventType returns the lowercased webhook event type header for kind.
func WebhookEventType(headers http.Header, kind domain.ForgeKind) string {
	var raw string
	switch kind {
	case domain.ForgeKindForgejo:
		raw = FirstHeaderValue(headers, "X-Forgejo-Event", "X-Gitea-Event", "X-GitHub-Event")
	default:
		raw = FirstHeaderValue(headers, "X-GitHub-Event", "X-Forgejo-Event", "X-Gitea-Event")
	}
	return strings.ToLower(strings.TrimSpace(raw))
}

// ParseNextLink extracts the rel="next" URL from an HTTP Link header.
func ParseNextLink(linkHeader string) string {
	if m := reLinkNext.FindStringSubmatch(linkHeader); len(m) == 2 {
		return strings.TrimSpace(m[1])
	}
	return ""
}

// ParseRateLimitHeaders extracts Retry-After and X-RateLimit-Reset from HTTP
// response headers.
func ParseRateLimitHeaders(hdr http.Header, now time.Time) (time.Duration, time.Time) {
	var retryAfter time.Duration
	if raw := strings.TrimSpace(hdr.Get("Retry-After")); raw != "" {
		if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
			retryAfter = time.Duration(secs * float64(time.Second))
		} else if t, err := http.ParseTime(raw); err == nil && t.After(now) {
			retryAfter = t.Sub(now)
		}
	}
	var resetAt time.Time
	if raw := strings.TrimSpace(hdr.Get("X-RateLimit-Reset")); raw != "" {
		if epoch, err := strconv.ParseInt(raw, 10, 64); err == nil && epoch > 0 {
			resetAt = time.Unix(epoch, 0).UTC()
		}
	}
	return retryAfter, resetAt
}

// ParsePRFromMap decodes a GitHub or Forgejo pull request JSON object into a
// normalized ports.ForgePR.
func ParsePRFromMap(m map[string]any) ports.ForgePR {
	pr := ports.ForgePR{
		Number:         intFromMap(m, "number"),
		Title:          stringFromMap(m, "title"),
		Body:           stringFromMap(m, "body"),
		State:          stringFromMap(m, "state"),
		MergedAt:       stringFromMap(m, "merged_at"),
		UpdatedAt:      stringFromMap(m, "updated_at"),
		ClosedAt:       stringFromMap(m, "closed_at"),
		HTMLURL:        stringFromMap(m, "html_url"),
		URL:            stringFromMap(m, "url"),
		MergeCommitSHA: stringFromMap(m, "merge_commit_sha"),
	}
	if b, ok := m["merged"].(bool); ok {
		pr.Merged = b
	}
	if head, ok := m["head"].(map[string]any); ok {
		pr.HeadBranch = stringFromMap(head, "ref")
	}
	if mc, ok := m["merge_commit"].(map[string]any); ok {
		pr.MergeCommitMessage = stringFromMap(mc, "message")
	}
	return pr
}

// HeaderLookup returns the first non-empty trimmed header value matching name
// case-insensitively.
func HeaderLookup(h http.Header, name string) string {
	if h == nil {
		return ""
	}
	if v := strings.TrimSpace(h.Get(name)); v != "" {
		return v
	}
	for k, vals := range h {
		if strings.EqualFold(k, name) {
			for _, v := range vals {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}

// FirstHeaderValue returns the first non-empty header value among keys.
func FirstHeaderValue(h http.Header, keys ...string) string {
	for _, k := range keys {
		if v := HeaderLookup(h, k); v != "" {
			return v
		}
	}
	return ""
}

// CompareRFC3339 compares two RFC3339/RFC3339Nano timestamps (falling back to
// lexical comparison if either cannot be parsed).
func CompareRFC3339(left, right string) int {
	lt, lOK := parseTimestamp(left)
	rt, rOK := parseTimestamp(right)
	if lOK && rOK {
		if lt.Before(rt) {
			return -1
		}
		if lt.After(rt) {
			return 1
		}
		return 0
	}
	return strings.Compare(strings.TrimSpace(left), strings.TrimSpace(right))
}

type httpClient struct {
	kind    domain.ForgeKind
	baseURL string
	token   secret.Secret
	client  *http.Client
	nowFn   func() time.Time
}

func newHTTPClient(kind domain.ForgeKind, baseURL, token string, client *http.Client) (httpClient, error) {
	cleanURL, parsed, err := validateBaseURL(kind, baseURL)
	if err != nil {
		return httpClient{}, err
	}
	client = wrapForgeHTTPClient(kind, client, parsed)
	return httpClient{
		kind:    kind,
		baseURL: cleanURL,
		token:   secret.New(strings.TrimSpace(token)),
		client:  client,
		nowFn:   time.Now,
	}, nil
}

func wrapForgeHTTPClient(kind domain.ForgeKind, client *http.Client, baseURL *url.URL) *http.Client {
	if client == nil {
		host := ""
		var allowedHosts []string
		if baseURL != nil {
			host = baseURL.Hostname()
			if baseURL.Host != "" {
				allowedHosts = []string{baseURL.Host}
			}
		}
		return httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout: DefaultHTTPTimeout,
			// Self-hosted Forgejo instances commonly live on operator-configured
			// private/LAN networks (e.g. RFC1918 seed hosts). AllowedHosts and
			// RedirectSameOrigin pin requests strictly to baseURL.Host, and
			// loopback/link-local/metadata remain blocked.
			AllowPrivateNetworks: kind == domain.ForgeKindForgejo || httpx.IsClusterInternalHost(host),
			AllowLoopback:        false,
			AllowedHosts:         allowedHosts,
			RedirectMode:         httpx.RedirectSameOrigin,
		})
	}
	cloned := *client
	if cloned.CheckRedirect == nil {
		cloned.CheckRedirect = httpx.SameOriginCheckRedirect(httpx.DefaultMaxRedirects)
	}
	return &cloned
}

func validateBaseURL(kind domain.ForgeKind, baseURL string) (string, *url.URL, error) {
	cleanURL := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if cleanURL == "" {
		if kind == domain.ForgeKindGitHub {
			cleanURL = "https://api.github.com"
		} else {
			return "", nil, domain.NewError(domain.ErrCodeValidation, "forgejo requires a base URL")
		}
	}
	parsed, err := httpx.ValidateOutboundURL(cleanURL, true)
	if err != nil {
		return "", nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid forge base URL: %v", err))
	}
	return cleanURL, parsed, nil
}

func splitRepository(kind domain.ForgeKind, repository string) (string, string, error) {
	owner, repo, ok := strings.Cut(strings.TrimSpace(repository), "/")
	if !ok || owner == "" || repo == "" {
		return "", "", &ports.ForgeError{Forge: kind, Message: fmt.Sprintf("invalid repository %q", repository)}
	}
	return owner, repo, nil
}

func (c *httpClient) doGet(ctx context.Context, endpoint string, setHeaders func(*http.Request)) ([]byte, http.Header, error) {
	return c.doRequest(ctx, http.MethodGet, endpoint, nil, setHeaders)
}

func (c *httpClient) doJSON(ctx context.Context, method, endpoint string, payload any, setHeaders func(*http.Request)) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, &ports.ForgeError{Forge: c.kind, Message: "encode request JSON failed", Cause: err}
	}
	body, _, err := c.doRequest(ctx, method, endpoint, raw, setHeaders)
	return body, err
}

func (c *httpClient) doRequest(ctx context.Context, method, endpoint string, reqBody []byte, setHeaders func(*http.Request)) ([]byte, http.Header, error) {
	if c.baseURL == "" {
		return nil, nil, &ports.ForgeError{Forge: c.kind, Message: "forge base URL is not configured"}
	}
	baseParsed, err := url.Parse(c.baseURL)
	if err != nil {
		return nil, nil, &ports.ForgeError{Forge: c.kind, Message: "invalid forge base URL", Cause: err}
	}
	targetParsed, err := url.Parse(endpoint)
	if err != nil || !strings.EqualFold(targetParsed.Scheme, baseParsed.Scheme) || !strings.EqualFold(targetParsed.Host, baseParsed.Host) {
		return nil, nil, &ports.ForgeError{Forge: c.kind, Message: "refused cross-origin forge endpoint"}
	}
	var bodyReader io.Reader = http.NoBody
	if reqBody != nil {
		bodyReader = bytes.NewReader(reqBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetParsed.String(), bodyReader) // #nosec G704 -- target validated same-origin with operator-configured forge baseURL
	if err != nil {
		return nil, nil, &ports.ForgeError{Forge: c.kind, Message: "build request failed", Cause: err}
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if setHeaders != nil {
		setHeaders(req)
	}
	client := c.client
	if client == nil {
		client = wrapForgeHTTPClient(c.kind, nil, baseParsed)
	}
	resp, err := client.Do(req) // #nosec G704 -- target validated same-origin with operator-configured forge baseURL
	if err != nil {
		return nil, nil, &ports.ForgeError{Forge: c.kind, Message: "request failed", Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := readBoundedBody(resp.Body, MaxResponseBytes)
	if err != nil {
		return nil, nil, &ports.ForgeError{Forge: c.kind, StatusCode: resp.StatusCode, Message: "read response failed", Cause: err}
	}
	if isRateLimitedResponse(resp.StatusCode, resp.Header, body) {
		nowFn := c.nowFn
		if nowFn == nil {
			nowFn = time.Now
		}
		retryAfter, resetAt := ParseRateLimitHeaders(resp.Header, nowFn().UTC())
		return nil, resp.Header, &ports.ForgeRateLimitError{
			ForgeError: ports.ForgeError{
				Forge:      c.kind,
				StatusCode: resp.StatusCode,
				Message:    fmt.Sprintf("HTTP %d rate limited", resp.StatusCode),
			},
			RetryAfter: retryAfter,
			ResetAt:    resetAt,
		}
	}
	if resp.StatusCode >= 400 {
		return nil, resp.Header, &ports.ForgeError{
			Forge:      c.kind,
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("HTTP %d from %s", resp.StatusCode, endpoint),
		}
	}
	return body, resp.Header, nil
}

func escapePathSegments(rel string) string {
	parts := strings.Split(rel, "/")
	escaped := make([]string, len(parts))
	for i, part := range parts {
		escaped[i] = url.PathEscape(part)
	}
	return strings.Join(escaped, "/")
}

func validateSafeBranchName(branch string) error {
	b := strings.TrimSpace(branch)
	if b == "" || strings.HasPrefix(b, "/") || strings.HasSuffix(b, "/") || strings.Contains(b, "..") || strings.Contains(b, "//") {
		return fmt.Errorf("invalid branch name %q", branch)
	}
	for _, r := range b {
		if r <= 0x20 || r == 0x7f || r == '~' || r == '^' || r == ':' || r == '?' || r == '*' || r == '[' || r == '\\' {
			return fmt.Errorf("invalid character in branch name %q", branch)
		}
	}
	return nil
}

func normalizeHygienePRRequest(kind domain.ForgeKind, req ports.HygienePRRequest) (ports.HygienePRRequest, error) {
	req.Owner = strings.TrimSpace(req.Owner)
	req.Repo = strings.TrimSpace(req.Repo)
	req.BaseBranch = strings.TrimSpace(req.BaseBranch)
	req.Branch = strings.TrimSpace(req.Branch)
	req.Title = strings.TrimSpace(req.Title)
	req.CommitMessage = strings.TrimSpace(req.CommitMessage)
	if req.Owner == "" || req.Repo == "" {
		return req, &ports.ForgeError{Forge: kind, Message: "owner and repo are required"}
	}
	if req.BaseBranch == "" {
		req.BaseBranch = "main"
	}
	if err := validateSafeBranchName(req.BaseBranch); err != nil {
		return req, &ports.ForgeError{Forge: kind, Message: err.Error()}
	}
	if err := validateSafeBranchName(req.Branch); err != nil {
		return req, &ports.ForgeError{Forge: kind, Message: err.Error()}
	}
	if req.Branch == req.BaseBranch {
		return req, &ports.ForgeError{Forge: kind, Message: "hygiene PR branch must differ from base branch"}
	}
	if req.Title == "" {
		return req, &ports.ForgeError{Forge: kind, Message: "PR title is required"}
	}
	if req.CommitMessage == "" {
		req.CommitMessage = req.Title
	}
	if len(req.Mutations) == 0 {
		return req, &ports.ForgeError{Forge: kind, Message: "at least one file mutation is required"}
	}
	cleaned := make([]ports.FileMutation, 0, len(req.Mutations))
	for _, m := range req.Mutations {
		kindStr := strings.ToLower(strings.TrimSpace(m.Kind))
		if kindStr != "write" && kindStr != "delete" {
			return req, &ports.ForgeError{Forge: kind, Message: fmt.Sprintf("unsupported mutation kind %q", m.Kind)}
		}
		p := strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(m.Path, "\\", "/")), "./")
		if p == "" || strings.HasPrefix(p, "/") || strings.Contains(p, "..") || strings.Contains(p, "//") {
			return req, &ports.ForgeError{Forge: kind, Message: fmt.Sprintf("invalid mutation path %q", m.Path)}
		}
		cleaned = append(cleaned, ports.FileMutation{
			Kind:    kindStr,
			Path:    p,
			Content: m.Content,
		})
	}
	req.Mutations = cleaned
	return req, nil
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r, limit))
}

func isRateLimitedResponse(statusCode int, hdr http.Header, body []byte) bool {
	if statusCode == http.StatusTooManyRequests {
		return true
	}
	if statusCode == http.StatusForbidden {
		if hdr.Get("X-RateLimit-Remaining") == "0" || strings.Contains(strings.ToLower(string(body)), "rate limit") {
			return true
		}
	}
	return false
}

func computeHMACSHA256(secret string, body []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return mac.Sum(nil)
}

func verifyHMACSHA256Hex(expectedBytes []byte, gotHex string) bool {
	gotBytes, err := hex.DecodeString(strings.TrimSpace(gotHex))
	if err != nil {
		return false
	}
	return hmac.Equal(gotBytes, expectedBytes)
}

func verifyHubSignature256(hubSig string, expectedBytes []byte) error {
	if len(hubSig) < 7 || !strings.EqualFold(hubSig[:7], "sha256=") {
		return &ports.WebhookAuthError{
			Code:    "invalid_signature",
			Message: "X-Hub-Signature-256 must start with sha256=",
		}
	}
	if !verifyHMACSHA256Hex(expectedBytes, hubSig[7:]) {
		return &ports.WebhookAuthError{
			Code:    "invalid_signature",
			Message: "X-Hub-Signature-256 verification failed",
		}
	}
	return nil
}

func parsePullRequestWebhook(
	kind domain.ForgeKind,
	headers http.Header,
	body []byte,
	eventHeaders []string,
	deliveryHeaders []string,
) (ports.WebhookPREvent, bool, error) {
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil || payload == nil {
		return ports.WebhookPREvent{}, false, &WebhookPayloadError{Message: "webhook payload must be a valid JSON object"}
	}

	bodySum := sha256.Sum256(body)
	deliveryID := FirstHeaderValue(headers, deliveryHeaders...)
	if deliveryID == "" {
		deliveryID = "sha256:" + hex.EncodeToString(bodySum[:])
	}

	ev := ports.WebhookPREvent{
		Forge:      kind,
		Repository: extractRepoFullName(payload),
		Action:     strings.ToLower(strings.TrimSpace(stringFromMap(payload, "action"))),
		DeliveryID: deliveryID,
	}

	eventType := strings.ToLower(strings.TrimSpace(FirstHeaderValue(headers, eventHeaders...)))
	if eventType != "" && eventType != "pull_request" {
		return ev, false, nil
	}

	prMap, ok := payload["pull_request"].(map[string]any)
	if !ok || prMap == nil {
		return ev, false, nil
	}

	ev.PR = ParsePRFromMap(prMap)
	if ev.Repository == "" {
		ev.Repository = extractBaseRepoFullName(prMap)
	}

	// Validate required fields on merged PRs.
	isMergedAction := ev.Action == "" || ev.Action == "closed" || ev.Action == "merged"
	if isMergedAction && ev.PR.IsMerged() {
		if !strings.Contains(ev.Repository, "/") {
			return ev, false, &WebhookPayloadError{Message: "merged pull_request payload is missing repository.full_name"}
		}
		if ev.PR.Number <= 0 {
			return ev, false, &WebhookPayloadError{Message: "merged pull_request payload has invalid pull_request.number"}
		}
	}
	return ev, true, nil
}

func decodeCommitMessage(kind domain.ForgeKind, raw []byte) (string, error) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", &ports.ForgeError{Forge: kind, Message: "invalid commit JSON", Cause: err}
	}
	if commitObj, ok := doc["commit"].(map[string]any); ok {
		return stringFromMap(commitObj, "message"), nil
	}
	return stringFromMap(doc, "message"), nil
}

func decodeOpenPullRequests(kind domain.ForgeKind, raw []byte) ([]ports.OpenPullRequest, error) {
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, &ports.ForgeError{Forge: kind, Message: "invalid open pull list JSON", Cause: err}
	}
	out := make([]ports.OpenPullRequest, 0, len(items))
	for _, m := range items {
		pr := ports.OpenPullRequest{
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

func decodePullFiles(kind domain.ForgeKind, raw []byte) ([]string, error) {
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, &ports.ForgeError{Forge: kind, Message: "invalid pull files JSON", Cause: err}
	}
	out := make([]string, 0, len(items))
	for _, m := range items {
		if fn := stringFromMap(m, "filename"); fn != "" {
			out = append(out, fn)
		}
	}
	return out, nil
}

func extractRepoFullName(payload map[string]any) string {
	if repoObj, ok := payload["repository"].(map[string]any); ok {
		return strings.TrimSpace(stringFromMap(repoObj, "full_name"))
	}
	return ""
}

func extractBaseRepoFullName(prMap map[string]any) string {
	base, ok := prMap["base"].(map[string]any)
	if !ok {
		return ""
	}
	repoObj, ok := base["repo"].(map[string]any)
	if !ok {
		return ""
	}
	return strings.TrimSpace(stringFromMap(repoObj, "full_name"))
}

func stringFromMap(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}

func intFromMap(m map[string]any, key string) int {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	default:
		return 0
	}
}

func parseTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

package cirehearsal

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultGitHubAPIBaseURL is the default GitHub REST API base URL.
	DefaultGitHubAPIBaseURL = "https://api.github.com"

	githubAPIVersion      = "2022-11-28"
	minRSAPrivateKeyBits  = 2048
	maxGitHubResponseSize = 2 << 20
	maxGitHubPages        = 50
)

// GitHubClient is the outbound GitHub REST interface required by the PR poller
// and Check Run reporter.
type GitHubClient interface {
	ListOpenPullRequests(ctx context.Context, repo string) ([]PullRequest, error)
	ListPullRequestFiles(ctx context.Context, repo string, prNumber int) ([]ChangedFile, error)
	CreateCheckRun(ctx context.Context, repo string, req CheckRunRequest) (CheckRun, error)
	UpdateCheckRun(ctx context.Context, repo string, checkRunID int64, req CheckRunRequest) (CheckRun, error)
}

// CheckRunLister is optionally implemented by GitHubClient backends that can
// inspect existing Check Runs for a commit before creating a new one,
// preventing duplicate warm-vm Check Runs across HA control-plane replicas or
// pod restarts.
type CheckRunLister interface {
	ListCheckRuns(ctx context.Context, repo, headSHA, checkName string) ([]CheckRun, error)
}

// FileContentFetcher is optionally implemented by GitHubClient backends to
// fetch a single file's content from a GitHub repository via the Contents API
// with If-None-Match ETag caching (for deployment-configured target OS hash
// tracking without hardcoding any repository layout).
type FileContentFetcher interface {
	GetFileContent(ctx context.Context, repo, ref, filePath, etag string) (content string, newETag string, notModified bool, err error)
}

// GitHubAppConfig configures outbound GitHub App authentication and Check Runs.
type GitHubAppConfig struct {
	// AppID is the GitHub App numeric ID or client ID placed in the JWT iss claim.
	AppID string
	// InstallationID is the GitHub App installation ID targeted by access_tokens.
	InstallationID int64
	// PrivateKeyPEM optionally supplies the PEM-encoded RSA private key directly.
	PrivateKeyPEM string
	// PrivateKeyFile optionally reads the PEM-encoded RSA private key from disk
	// when PrivateKeyPEM is empty.
	PrivateKeyFile string
	// BaseURL overrides DefaultGitHubAPIBaseURL (for tests or GitHub Enterprise).
	BaseURL string
	// HTTPClient optionally overrides the HTTP client used for GitHub API calls.
	HTTPClient *http.Client
	// TokenRefreshLeeway refreshes cached installation tokens this far before expiry.
	TokenRefreshLeeway time.Duration
	// Now optionally overrides the clock for deterministic JWT & expiry tests.
	Now func() time.Time
}

type cachedInstallationToken struct {
	token     string
	expiresAt time.Time
}

// GitHubAppClient authenticates as a GitHub App using pure Go stdlib RS256 JWT
// signing, caches per-repository least-privilege installation tokens, polls
// open PRs and changed files, and creates/updates warm-vm GitHub Check Runs.
type GitHubAppClient struct {
	appID          string
	installationID int64
	privateKey     *rsa.PrivateKey
	baseURL        *url.URL
	client         *http.Client
	refreshLeeway  time.Duration
	nowFn          func() time.Time

	tokenMu    sync.Mutex
	tokenCache map[string]cachedInstallationToken
}

// NewGitHubAppClient validates cfg and returns a ready GitHubAppClient.
func NewGitHubAppClient(cfg GitHubAppConfig) (*GitHubAppClient, error) {
	appID := strings.TrimSpace(cfg.AppID)
	if appID == "" {
		return nil, fmt.Errorf("%w: github app_id is required", ErrInvalidConfig)
	}
	if cfg.InstallationID <= 0 {
		return nil, fmt.Errorf("%w: github installation_id must be positive", ErrInvalidConfig)
	}

	pemRaw := strings.TrimSpace(cfg.PrivateKeyPEM)
	if pemRaw == "" {
		path := strings.TrimSpace(cfg.PrivateKeyFile)
		if path == "" {
			return nil, fmt.Errorf("%w: github private_key or private_key_file is required", ErrInvalidConfig)
		}
		b, err := os.ReadFile(path) // #nosec G304 -- operator-configured GitHub App private key path
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: read github private key: %w", err)
		}
		pemRaw = strings.TrimSpace(string(b))
	}
	key, err := parseRSAPrivateKeyPEM([]byte(pemRaw))
	if err != nil {
		return nil, fmt.Errorf("%w: github private key: %w", ErrInvalidConfig, err)
	}

	rawBase := strings.TrimSpace(cfg.BaseURL)
	if rawBase == "" {
		rawBase = DefaultGitHubAPIBaseURL
	}
	baseURL, err := url.Parse(rawBase)
	if err != nil || (baseURL.Scheme != "http" && baseURL.Scheme != "https") || baseURL.Host == "" || baseURL.User != nil {
		return nil, fmt.Errorf("%w: invalid github base_url %q", ErrInvalidConfig, rawBase)
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	leeway := cfg.TokenRefreshLeeway
	if leeway <= 0 {
		leeway = DefaultTokenRefreshLeeway
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &GitHubAppClient{
		appID:          appID,
		installationID: cfg.InstallationID,
		privateKey:     key,
		baseURL:        baseURL,
		client:         client,
		refreshLeeway:  leeway,
		nowFn:          nowFn,
		tokenCache:     map[string]cachedInstallationToken{},
	}, nil
}

func parseRSAPrivateKeyPEM(pemBytes []byte) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("no PEM block found")
	}
	var rsaKey *rsa.PrivateKey
	switch block.Type {
	case "RSA PRIVATE KEY":
		k, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse PKCS#1 RSA key: %w", err)
		}
		rsaKey = k
	case "PRIVATE KEY":
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse PKCS#8 key: %w", err)
		}
		k, ok := parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("expected RSA private key, got %T", parsed)
		}
		rsaKey = k
	default:
		return nil, fmt.Errorf("unsupported PEM block type %q", block.Type)
	}
	if rsaKey.N.BitLen() < minRSAPrivateKeyBits {
		return nil, fmt.Errorf("RSA key size %d bits is below minimum %d bits", rsaKey.N.BitLen(), minRSAPrivateKeyBits)
	}
	if err := rsaKey.Validate(); err != nil {
		return nil, fmt.Errorf("invalid RSA key: %w", err)
	}
	return rsaKey, nil
}

// SignJWT constructs and signs an RS256 GitHub App JWT valid for 9 minutes
// (backdated 60s for clock skew, per GitHub App JWT requirements).
func (c *GitHubAppClient) SignJWT(now time.Time) (string, error) {
	if now.IsZero() {
		now = c.nowFn()
	}
	utc := now.UTC()
	headerJSON, err := json.Marshal(struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}{
		Alg: "RS256",
		Typ: "JWT",
	})
	if err != nil {
		return "", err
	}
	payloadJSON, err := json.Marshal(struct {
		IAT int64  `json:"iat"`
		EXP int64  `json:"exp"`
		ISS string `json:"iss"`
	}{
		IAT: utc.Add(-60 * time.Second).Unix(),
		EXP: utc.Add(9 * time.Minute).Unix(),
		ISS: c.appID,
	})
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, c.privateKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("cirehearsal: sign github app jwt: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (c *GitHubAppClient) installationToken(ctx context.Context, owner, repo string) (string, error) {
	cacheKey := owner + "/" + repo
	now := c.nowFn().UTC()

	c.tokenMu.Lock()
	if cached, ok := c.tokenCache[cacheKey]; ok && cached.expiresAt.Sub(now) > c.refreshLeeway {
		tok := cached.token
		c.tokenMu.Unlock()
		return tok, nil
	}
	c.tokenMu.Unlock()

	jwtTok, err := c.SignJWT(now)
	if err != nil {
		return "", err
	}
	reqBody, err := json.Marshal(struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}{
		Repositories: []string{repo},
		Permissions: map[string]string{
			"checks":        "write",
			"pull_requests": "read",
			"contents":      "read",
			"metadata":      "read",
		},
	})
	if err != nil {
		return "", err
	}

	endpoint := c.baseURL.JoinPath("/app/installations", url.PathEscape(strconv.FormatInt(c.installationID, 10)), "access_tokens").String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody)) // #nosec G704 -- operator-configured GitHub API URL
	if err != nil {
		return "", fmt.Errorf("cirehearsal: build github access_tokens request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+jwtTok)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req) // #nosec G704 -- operator-configured GitHub API URL
	if err != nil {
		return "", fmt.Errorf("cirehearsal: github access_tokens request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubResponseSize))
	if err != nil {
		return "", fmt.Errorf("cirehearsal: read github access_tokens response: %w", err)
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("cirehearsal: github access_tokens answered HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return "", fmt.Errorf("cirehearsal: decode github access_tokens response: %w", err)
	}
	tok := strings.TrimSpace(parsed.Token)
	if tok == "" || !tokenTextRe.MatchString(tok) {
		return "", errors.New("cirehearsal: github access_tokens returned empty or malformed token")
	}

	expiresAt := now.Add(time.Hour)
	if rawExp := strings.TrimSpace(parsed.ExpiresAt); rawExp != "" {
		t, err := time.Parse(time.RFC3339, rawExp)
		if err != nil {
			return "", fmt.Errorf("cirehearsal: parse github token expires_at: %w", err)
		}
		expiresAt = t.UTC()
	}
	if !expiresAt.After(now) {
		return "", errors.New("cirehearsal: github access_tokens returned already-expired token")
	}

	c.tokenMu.Lock()
	c.tokenCache[cacheKey] = cachedInstallationToken{
		token:     tok,
		expiresAt: expiresAt,
	}
	c.tokenMu.Unlock()
	return tok, nil
}

// ListOpenPullRequests lists all open pull requests for owner/repo, following
// GitHub Link pagination cleanly up to maxGitHubPages.
func (c *GitHubAppClient) ListOpenPullRequests(ctx context.Context, fullRepo string) ([]PullRequest, error) {
	owner, repo, err := SplitGitHubRepo(fullRepo)
	if err != nil {
		return nil, err
	}
	tok, err := c.installationToken(ctx, owner, repo)
	if err != nil {
		return nil, err
	}

	nextURL := c.baseURL.JoinPath("/repos", url.PathEscape(owner), url.PathEscape(repo), "pulls")
	q := nextURL.Query()
	q.Set("state", "open")
	q.Set("per_page", "100")
	q.Set("page", "1")
	nextURL.RawQuery = q.Encode()

	var out []PullRequest
	curURL := nextURL.String()
	for page := 0; page < maxGitHubPages && curURL != ""; page++ {
		raw, linkHdr, status, err := c.doJSON(ctx, http.MethodGet, curURL, tok, nil)
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: list open PRs for %s/%s: %w", owner, repo, err)
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("cirehearsal: list open PRs for %s/%s answered HTTP %d", owner, repo, status)
		}
		var pageItems []struct {
			Number  int    `json:"number"`
			Title   string `json:"title"`
			State   string `json:"state"`
			Draft   bool   `json:"draft"`
			HTMLURL string `json:"html_url"`
			Labels  []struct {
				Name string `json:"name"`
			} `json:"labels"`
			Head struct {
				SHA string `json:"sha"`
				Ref string `json:"ref"`
			} `json:"head"`
			Base struct {
				Ref string `json:"ref"`
			} `json:"base"`
		}
		if err := json.Unmarshal(raw, &pageItems); err != nil {
			return nil, fmt.Errorf("cirehearsal: decode open PRs for %s/%s: %w", owner, repo, err)
		}
		for _, item := range pageItems {
			var labels []string
			for _, lbl := range item.Labels {
				if name := strings.TrimSpace(lbl.Name); name != "" {
					labels = append(labels, name)
				}
			}
			out = append(out, PullRequest{
				Number:  item.Number,
				Title:   item.Title,
				HeadSHA: strings.ToLower(strings.TrimSpace(item.Head.SHA)),
				HeadRef: item.Head.Ref,
				BaseRef: item.Base.Ref,
				HTMLURL: item.HTMLURL,
				Draft:   item.Draft,
				State:   item.State,
				Labels:  labels,
			})
		}
		curURL, err = c.nextPageURL(linkHdr)
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: invalid pagination link for %s/%s: %w", owner, repo, err)
		}
	}
	return out, nil
}

// ListPullRequestFiles lists all changed files for a pull request, following
// GitHub Link pagination cleanly.
func (c *GitHubAppClient) ListPullRequestFiles(ctx context.Context, fullRepo string, prNumber int) ([]ChangedFile, error) {
	owner, repo, err := SplitGitHubRepo(fullRepo)
	if err != nil {
		return nil, err
	}
	if prNumber <= 0 {
		return nil, fmt.Errorf("%w: pr_number must be positive", ErrInvalidRequest)
	}
	tok, err := c.installationToken(ctx, owner, repo)
	if err != nil {
		return nil, err
	}

	nextURL := c.baseURL.JoinPath("/repos", url.PathEscape(owner), url.PathEscape(repo), "pulls", url.PathEscape(strconv.Itoa(prNumber)), "files")
	q := nextURL.Query()
	q.Set("per_page", "100")
	q.Set("page", "1")
	nextURL.RawQuery = q.Encode()

	var out []ChangedFile
	curURL := nextURL.String()
	for page := 0; page < maxGitHubPages && curURL != ""; page++ {
		raw, linkHdr, status, err := c.doJSON(ctx, http.MethodGet, curURL, tok, nil)
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: list PR #%d files for %s/%s: %w", prNumber, owner, repo, err)
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("cirehearsal: list PR #%d files for %s/%s answered HTTP %d", prNumber, owner, repo, status)
		}
		var pageFiles []ChangedFile
		if err := json.Unmarshal(raw, &pageFiles); err != nil {
			return nil, fmt.Errorf("cirehearsal: decode PR #%d files for %s/%s: %w", prNumber, owner, repo, err)
		}
		out = append(out, pageFiles...)
		curURL, err = c.nextPageURL(linkHdr)
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: invalid PR files pagination link for %s/%s#%d: %w", owner, repo, prNumber, err)
		}
	}
	return out, nil
}

// ListCheckRuns lists existing GitHub Check Runs for a commit matching checkName
// (defaulting to "warm-vm") and scoped to this GitHub App when appID is numeric.
// Filtering by app_id ensures Check Runs emitted by unrelated apps (such as
// legacy GitHub Actions workflows sharing the same check name) never suppress
// this GitHub App's Check Runs.
func (c *GitHubAppClient) ListCheckRuns(ctx context.Context, fullRepo, headSHA, checkName string) ([]CheckRun, error) {
	owner, repo, err := SplitGitHubRepo(fullRepo)
	if err != nil {
		return nil, err
	}
	sha, err := ValidateCommitSHA(headSHA)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(checkName)
	if name == "" {
		name = CheckRunName
	}
	tok, err := c.installationToken(ctx, owner, repo)
	if err != nil {
		return nil, err
	}

	wantAppID, appIDParseErr := strconv.ParseInt(strings.TrimSpace(c.appID), 10, 64)
	if appIDParseErr != nil || wantAppID <= 0 {
		wantAppID = 0
	}

	nextURL := c.baseURL.JoinPath("/repos", url.PathEscape(owner), url.PathEscape(repo), "commits", url.PathEscape(sha), "check-runs")
	q := nextURL.Query()
	q.Set("check_name", name)
	if wantAppID > 0 {
		q.Set("app_id", strconv.FormatInt(wantAppID, 10))
	}
	q.Set("per_page", "100")
	q.Set("page", "1")
	nextURL.RawQuery = q.Encode()

	var out []CheckRun
	curURL := nextURL.String()
	for page := 0; page < maxGitHubPages && curURL != ""; page++ {
		raw, linkHdr, status, err := c.doJSON(ctx, http.MethodGet, curURL, tok, nil)
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: list check runs for %s/%s@%s: %w", owner, repo, shortSHA(sha), err)
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("cirehearsal: list check runs for %s/%s@%s answered HTTP %d", owner, repo, shortSHA(sha), status)
		}
		var resp struct {
			CheckRuns []struct {
				ID         int64           `json:"id"`
				Name       string          `json:"name"`
				HeadSHA    string          `json:"head_sha"`
				Status     string          `json:"status"`
				Conclusion string          `json:"conclusion"`
				HTMLURL    string          `json:"html_url"`
				DetailsURL string          `json:"details_url"`
				ExternalID string          `json:"external_id"`
				Output     *CheckRunOutput `json:"output"`
				App        *struct {
					ID   int64  `json:"id"`
					Slug string `json:"slug"`
				} `json:"app"`
			} `json:"check_runs"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			return nil, fmt.Errorf("cirehearsal: decode check runs for %s/%s@%s: %w", owner, repo, shortSHA(sha), err)
		}
		for _, item := range resp.CheckRuns {
			if item.Name != "" && item.Name != name {
				continue
			}
			if wantAppID > 0 && item.App != nil && item.App.ID > 0 && item.App.ID != wantAppID {
				continue
			}
			crSHA := strings.ToLower(strings.TrimSpace(item.HeadSHA))
			if crSHA == "" {
				crSHA = sha
			}
			out = append(out, CheckRun{
				ID:         item.ID,
				Name:       firstNonEmpty(item.Name, name),
				HeadSHA:    crSHA,
				Status:     item.Status,
				Conclusion: item.Conclusion,
				HTMLURL:    item.HTMLURL,
				DetailsURL: item.DetailsURL,
				ExternalID: item.ExternalID,
				Output:     item.Output,
			})
		}
		curURL, err = c.nextPageURL(linkHdr)
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: invalid check runs pagination link for %s/%s@%s: %w", owner, repo, shortSHA(sha), err)
		}
	}
	return out, nil
}

// GetFileContent reads a text file from owner/repo at ref via the GitHub
// Contents API using If-None-Match ETag caching. When GitHub answers 304 Not
// Modified, returns ("", etag, true, nil) so polling incurs minimal rate limit.
func (c *GitHubAppClient) GetFileContent(ctx context.Context, fullRepo, ref, filePath, etag string) (string, string, bool, error) {
	owner, repo, err := SplitGitHubRepo(fullRepo)
	if err != nil {
		return "", "", false, err
	}
	cleanPath, ok := cleanRepoRelPath(filePath)
	if !ok {
		return "", "", false, fmt.Errorf("%w: invalid file path %q", ErrInvalidRequest, filePath)
	}
	tok, err := c.installationToken(ctx, owner, repo)
	if err != nil {
		return "", "", false, err
	}

	u := c.baseURL.JoinPath("/repos", url.PathEscape(owner), url.PathEscape(repo), "contents")
	for seg := range strings.SplitSeq(cleanPath, "/") {
		u = u.JoinPath(url.PathEscape(seg))
	}
	if r := strings.TrimSpace(ref); r != "" {
		q := u.Query()
		q.Set("ref", r)
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil) // #nosec G704 -- validated GitHub API URL
	if err != nil {
		return "", "", false, fmt.Errorf("cirehearsal: build github contents request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	if trimmedETag := strings.TrimSpace(etag); trimmedETag != "" {
		req.Header.Set("If-None-Match", trimmedETag)
	}

	resp, err := c.client.Do(req) // #nosec G704 -- validated GitHub API URL
	if err != nil {
		return "", "", false, fmt.Errorf("cirehearsal: fetch %s/%s:%s: %w", owner, repo, cleanPath, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotModified {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		nextETag := firstNonEmpty(resp.Header.Get("ETag"), etag)
		return "", nextETag, true, nil
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubResponseSize))
	if err != nil {
		return "", "", false, fmt.Errorf("cirehearsal: read %s/%s:%s response: %w", owner, repo, cleanPath, err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", false, fmt.Errorf("cirehearsal: fetch %s/%s:%s answered HTTP %d", owner, repo, cleanPath, resp.StatusCode)
	}

	var parsed struct {
		Content  string `json:"content"`
		Encoding string `json:"encoding"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", "", false, fmt.Errorf("cirehearsal: decode %s/%s:%s response: %w", owner, repo, cleanPath, err)
	}
	var decoded string
	if strings.EqualFold(strings.TrimSpace(parsed.Encoding), "base64") {
		compact := strings.ReplaceAll(strings.ReplaceAll(parsed.Content, "\n", ""), "\r", "")
		b, derr := base64.StdEncoding.DecodeString(compact)
		if derr != nil {
			return "", "", false, fmt.Errorf("cirehearsal: decode base64 content for %s/%s:%s: %w", owner, repo, cleanPath, derr)
		}
		decoded = string(b)
	} else {
		decoded = parsed.Content
	}
	return decoded, strings.TrimSpace(resp.Header.Get("ETag")), false, nil
}

// CreateCheckRun creates a GitHub Check Run (defaulting Name to "warm-vm") on
// the PR head SHA via POST /repos/{owner}/{repo}/check-runs.
func (c *GitHubAppClient) CreateCheckRun(ctx context.Context, fullRepo string, req CheckRunRequest) (CheckRun, error) {
	owner, repo, err := SplitGitHubRepo(fullRepo)
	if err != nil {
		return CheckRun{}, err
	}
	sha, err := ValidateCommitSHA(req.HeadSHA)
	if err != nil {
		return CheckRun{}, err
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = CheckRunName
	}
	status := strings.TrimSpace(req.Status)
	if status == "" {
		status = CheckStatusQueued
	}
	if err := validateCheckStatusAndConclusion(status, req.Conclusion); err != nil {
		return CheckRun{}, err
	}

	tok, err := c.installationToken(ctx, owner, repo)
	if err != nil {
		return CheckRun{}, err
	}

	payload := CheckRunRequest{
		Name:        name,
		HeadSHA:     sha,
		Status:      status,
		Conclusion:  strings.TrimSpace(req.Conclusion),
		DetailsURL:  strings.TrimSpace(req.DetailsURL),
		ExternalID:  strings.TrimSpace(req.ExternalID),
		StartedAt:   req.StartedAt,
		CompletedAt: req.CompletedAt,
		Output:      req.Output,
	}

	endpoint := c.baseURL.JoinPath("/repos", url.PathEscape(owner), url.PathEscape(repo), "check-runs").String()
	raw, _, httpStatus, err := c.doJSON(ctx, http.MethodPost, endpoint, tok, payload)
	if err != nil {
		return CheckRun{}, fmt.Errorf("cirehearsal: create check run on %s/%s: %w", owner, repo, err)
	}
	if httpStatus != http.StatusCreated && httpStatus != http.StatusOK {
		return CheckRun{}, fmt.Errorf("cirehearsal: create check run on %s/%s answered HTTP %d", owner, repo, httpStatus)
	}

	var out CheckRun
	if err := json.Unmarshal(raw, &out); err != nil {
		return CheckRun{}, fmt.Errorf("cirehearsal: decode create check run response: %w", err)
	}
	if out.Name == "" {
		out.Name = name
	}
	if out.HeadSHA == "" {
		out.HeadSHA = sha
	}
	return out, nil
}

// UpdateCheckRun updates an existing GitHub Check Run via
// PATCH /repos/{owner}/{repo}/check-runs/{check_run_id}.
func (c *GitHubAppClient) UpdateCheckRun(ctx context.Context, fullRepo string, checkRunID int64, req CheckRunRequest) (CheckRun, error) {
	owner, repo, err := SplitGitHubRepo(fullRepo)
	if err != nil {
		return CheckRun{}, err
	}
	if checkRunID <= 0 {
		return CheckRun{}, fmt.Errorf("%w: check_run_id must be positive", ErrInvalidRequest)
	}
	status := strings.TrimSpace(req.Status)
	if status != "" {
		if err := validateCheckStatusAndConclusion(status, req.Conclusion); err != nil {
			return CheckRun{}, err
		}
	}

	tok, err := c.installationToken(ctx, owner, repo)
	if err != nil {
		return CheckRun{}, err
	}

	payload := CheckRunRequest{
		Name:        strings.TrimSpace(req.Name),
		Status:      status,
		Conclusion:  strings.TrimSpace(req.Conclusion),
		DetailsURL:  strings.TrimSpace(req.DetailsURL),
		ExternalID:  strings.TrimSpace(req.ExternalID),
		StartedAt:   req.StartedAt,
		CompletedAt: req.CompletedAt,
		Output:      req.Output,
	}

	endpoint := c.baseURL.JoinPath("/repos", url.PathEscape(owner), url.PathEscape(repo), "check-runs", url.PathEscape(strconv.FormatInt(checkRunID, 10))).String()
	raw, _, httpStatus, err := c.doJSON(ctx, http.MethodPatch, endpoint, tok, payload)
	if err != nil {
		return CheckRun{}, fmt.Errorf("cirehearsal: update check run %d on %s/%s: %w", checkRunID, owner, repo, err)
	}
	if httpStatus != http.StatusOK {
		return CheckRun{}, fmt.Errorf("cirehearsal: update check run %d on %s/%s answered HTTP %d", checkRunID, owner, repo, httpStatus)
	}

	var out CheckRun
	if err := json.Unmarshal(raw, &out); err != nil {
		return CheckRun{}, fmt.Errorf("cirehearsal: decode update check run response: %w", err)
	}
	return out, nil
}

func validateCheckStatusAndConclusion(status, conclusion string) error {
	switch status {
	case CheckStatusQueued, CheckStatusInProgress:
		if strings.TrimSpace(conclusion) != "" {
			return fmt.Errorf("%w: conclusion %q is only allowed when status=%q", ErrInvalidRequest, conclusion, CheckStatusCompleted)
		}
		return nil
	case CheckStatusCompleted:
		switch strings.TrimSpace(conclusion) {
		case ConclusionSuccess, ConclusionFailure:
			return nil
		default:
			return fmt.Errorf("%w: completed check run requires conclusion %q or %q, got %q", ErrInvalidRequest, ConclusionSuccess, ConclusionFailure, conclusion)
		}
	default:
		return fmt.Errorf("%w: unsupported check run status %q", ErrInvalidRequest, status)
	}
}

func (c *GitHubAppClient) doJSON(ctx context.Context, method, endpoint, token string, body any) ([]byte, string, int, error) {
	var bodyReader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, "", 0, err
		}
		bodyReader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader) // #nosec G704 -- validated GitHub API URL
	if err != nil {
		return nil, "", 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.client.Do(req) // #nosec G704 -- validated GitHub API URL
	if err != nil {
		return nil, "", 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubResponseSize))
	if err != nil {
		return nil, "", resp.StatusCode, err
	}
	return raw, resp.Header.Get("Link"), resp.StatusCode, nil
}

// nextPageURL extracts rel="next" from an RFC 5988 Link header and validates
// that it stays on the configured GitHub API origin (preventing token leakage
// via hostile redirects or Link headers).
func (c *GitHubAppClient) nextPageURL(linkHeader string) (string, error) {
	if strings.TrimSpace(linkHeader) == "" {
		return "", nil
	}
	for part := range strings.SplitSeq(linkHeader, ",") {
		segs := strings.Split(strings.TrimSpace(part), ";")
		if len(segs) < 2 {
			continue
		}
		rawLink := strings.TrimSpace(segs[0])
		if !strings.HasPrefix(rawLink, "<") || !strings.HasSuffix(rawLink, ">") {
			continue
		}
		isNext := false
		for _, param := range segs[1:] {
			if strings.EqualFold(strings.TrimSpace(param), `rel="next"`) {
				isNext = true
				break
			}
		}
		if !isNext {
			continue
		}
		target := strings.TrimSuffix(strings.TrimPrefix(rawLink, "<"), ">")
		u, err := url.Parse(target)
		if err != nil {
			return "", err
		}
		if !u.IsAbs() {
			u = c.baseURL.ResolveReference(u)
		}
		if u.Scheme != c.baseURL.Scheme || !strings.EqualFold(u.Host, c.baseURL.Host) {
			return "", fmt.Errorf("pagination link host %q does not match configured GitHub API host %q", u.Host, c.baseURL.Host)
		}
		return u.String(), nil
	}
	return "", nil
}

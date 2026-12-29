package tokens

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
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// DefaultGitHubAPIBaseURL is the default GitHub REST API base URL.
	DefaultGitHubAPIBaseURL = "https://api.github.com"

	githubAPIVersion      = "2022-11-28"
	minRSAPrivateKeyBits  = 2048
	maxGitHubResponseSize = 128 << 10
)

// MintedForgeToken is a single short-lived repository-scoped GitHub App
// installation access token.
type MintedForgeToken struct {
	Token     string
	ExpiresAt time.Time
}

// ForgeMinter mints repository-scoped forge installation access tokens for an
// active attempt.
type ForgeMinter interface {
	MintRepositoryToken(ctx context.Context, grant ForgeRepoGrant) (MintedForgeToken, error)
}

// GitHubAppConfig configures GitHub App installation access token minting.
type GitHubAppConfig struct {
	// AppID is the GitHub App numeric ID or client ID placed in the JWT iss claim.
	AppID string
	// InstallationID is the GitHub App installation ID targeted by access_tokens.
	InstallationID int64
	// PrivateKeyPEM optionally supplies the PEM-encoded RSA private key directly.
	PrivateKeyPEM secret.Secret
	// PrivateKeyFile optionally points to a PEM-encoded RSA private key file on
	// disk (read when PrivateKeyPEM is empty).
	PrivateKeyFile string
	// BaseURL overrides DefaultGitHubAPIBaseURL (for tests or GitHub Enterprise).
	BaseURL string
	// HTTPClient optionally overrides the HTTP client used to call GitHub.
	HTTPClient *http.Client
	// Now optionally overrides the clock for deterministic JWT & expiry tests.
	Now func() time.Time
}

// GitHubAppMinter mints repository-scoped GitHub App installation access
// tokens using pure Go stdlib RS256 JWT signing.
type GitHubAppMinter struct {
	appID          string
	installationID int64
	privateKey     *rsa.PrivateKey
	baseURL        *url.URL
	client         *http.Client
	nowFn          func() time.Time
}

// NewGitHubAppMinter validates cfg and returns a ready GitHubAppMinter.
// Missing or invalid app_id, installation_id, or RSA private key fails closed.
func NewGitHubAppMinter(cfg GitHubAppConfig) (*GitHubAppMinter, error) {
	appID := strings.TrimSpace(cfg.AppID)
	if appID == "" {
		return nil, errors.New("tokens: github app_id is required")
	}
	if cfg.InstallationID <= 0 {
		return nil, errors.New("tokens: github installation_id must be positive")
	}

	pemRaw := strings.TrimSpace(cfg.PrivateKeyPEM.Expose())
	if pemRaw == "" {
		if strings.TrimSpace(cfg.PrivateKeyFile) == "" {
			return nil, errors.New("tokens: github private_key or private_key_file is required")
		}
		b, err := os.ReadFile(strings.TrimSpace(cfg.PrivateKeyFile)) // #nosec G304 -- operator-configured GitHub App private key path
		if err != nil {
			return nil, fmt.Errorf("tokens: read github private key: %w", err)
		}
		pemRaw = strings.TrimSpace(string(b))
	}
	key, err := parseRSAPrivateKeyPEM([]byte(pemRaw))
	if err != nil {
		return nil, fmt.Errorf("tokens: github private key: %w", err)
	}

	rawBase := strings.TrimSpace(cfg.BaseURL)
	if rawBase == "" {
		rawBase = DefaultGitHubAPIBaseURL
	}
	baseURL, err := httpx.ValidateOutboundURL(rawBase, true)
	if err != nil {
		return nil, fmt.Errorf("tokens: invalid github base_url %q: %w", rawBase, err)
	}

	client := cfg.HTTPClient
	if client == nil {
		client = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              15 * time.Second,
			AllowPrivateNetworks: httpx.IsClusterInternalHost(baseURL.Hostname()),
			AllowLoopback:        false,
			RedirectMode:         httpx.RedirectReject,
		})
	} else {
		cloned := *client
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		client = &cloned
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &GitHubAppMinter{
		appID:          appID,
		installationID: cfg.InstallationID,
		privateKey:     key,
		baseURL:        baseURL,
		client:         client,
		nowFn:          nowFn,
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
		return nil, fmt.Errorf("unsupported PEM block type %q (want RSA PRIVATE KEY or PRIVATE KEY)", block.Type)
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
func (m *GitHubAppMinter) SignJWT(now time.Time) (string, error) {
	if now.IsZero() {
		now = m.nowFn()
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
		ISS: m.appID,
	})
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." +
		base64.RawURLEncoding.EncodeToString(payloadJSON)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, m.privateKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("tokens: sign github app jwt: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// MintRepositoryToken mints a repository-scoped GitHub App installation access
// token strictly bounded to grant.Repository and grant's least-privilege
// permissions.
func (m *GitHubAppMinter) MintRepositoryToken(ctx context.Context, grant ForgeRepoGrant) (MintedForgeToken, error) {
	_, repoName, err := SplitGitHubRepo(grant.Repository)
	if err != nil {
		return MintedForgeToken{}, err
	}
	perms := effectiveGitHubPermissions(grant)
	now := m.nowFn().UTC()

	jwtTok, err := m.SignJWT(now)
	if err != nil {
		return MintedForgeToken{}, err
	}

	reqBody, err := json.Marshal(struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}{
		Repositories: []string{repoName},
		Permissions:  perms,
	})
	if err != nil {
		return MintedForgeToken{}, err
	}

	endpoint := m.baseURL.JoinPath("/app/installations", url.PathEscape(strconv.FormatInt(m.installationID, 10)), "access_tokens").String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody)) // #nosec G704 -- operator-configured GitHub API URL
	if err != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: build github access_tokens request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+jwtTok)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	req.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(req) // #nosec G704 -- operator-configured GitHub API URL
	if err != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: github access_tokens request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubResponseSize))
	if err != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: read github access_tokens response: %w", err)
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return MintedForgeToken{}, fmt.Errorf("tokens: github access_tokens answered HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: decode github access_tokens response: %w", err)
	}
	tok := strings.TrimSpace(parsed.Token)
	if tok == "" || !tokenTextRe.MatchString(tok) {
		return MintedForgeToken{}, errors.New("tokens: github access_tokens returned empty or malformed token")
	}

	expiresAt := now.Add(time.Hour)
	if rawExp := strings.TrimSpace(parsed.ExpiresAt); rawExp != "" {
		t, err := time.Parse(time.RFC3339, rawExp)
		if err != nil {
			return MintedForgeToken{}, fmt.Errorf("tokens: parse github token expires_at: %w", err)
		}
		expiresAt = t.UTC()
	}
	if !expiresAt.After(now) {
		return MintedForgeToken{}, errors.New("tokens: github access_tokens returned already-expired token")
	}
	return MintedForgeToken{
		Token:     tok,
		ExpiresAt: expiresAt,
	}, nil
}

func effectiveGitHubPermissions(grant ForgeRepoGrant) map[string]string {
	if len(grant.Permissions) > 0 {
		out := make(map[string]string, len(grant.Permissions))
		for k, v := range grant.Permissions {
			if v == "none" {
				continue
			}
			out[k] = v
		}
		if len(out) > 0 {
			return out
		}
	}
	if strings.EqualFold(strings.TrimSpace(grant.Access), ForgeAccessWrite) {
		return maps.Clone(map[string]string{
			"contents":      "write",
			"pull_requests": "write",
			"metadata":      "read",
		})
	}
	return maps.Clone(map[string]string{
		"contents": "read",
		"metadata": "read",
	})
}

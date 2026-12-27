package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	defaultOAuthHeaderName   = "Authorization"
	defaultOAuthHeaderPrefix = "Bearer "
	defaultOAuthTokenTTL     = time.Hour
)

// GatewayOAuthConfig configures the OpenBao-backed OAuth 2.0 token-refresh
// injector for HTTP OAuth subscription backends. No access token, refresh
// token, or client secret is ever declared in llm-gateway.json or exposed to
// sandboxes; all OAuth secrets stay in OpenBao and cp-egress memory.
type GatewayOAuthConfig struct {
	OpenBaoAddr       string
	OpenBaoTokenFile  string
	OpenBaoSecretPath string
	OpenBaoNamespace  string
	OpenBaoCAFile     string
	AllowHTTPOpenBao  bool
	TokenURL          string
	AllowHTTPTokenURL bool
	ClientID          string
	Scopes            []string
	HeaderName        string
	HeaderPrefix      string
	RefreshLeeway     time.Duration
}

type gatewayOAuthFileEntry struct {
	OpenBaoAddr       string   `json:"openbao_addr"`
	OpenBaoTokenFile  string   `json:"openbao_token_file"`
	OpenBaoSecretPath string   `json:"openbao_secret_path"`
	OpenBaoNamespace  string   `json:"openbao_namespace,omitempty"`
	OpenBaoCAFile     string   `json:"openbao_ca_file,omitempty"`
	AllowHTTPOpenBao  bool     `json:"allow_http_openbao,omitempty"`
	TokenURL          string   `json:"token_url,omitempty"`
	AllowHTTPTokenURL bool     `json:"allow_http_token_url,omitempty"`
	ClientID          string   `json:"client_id,omitempty"`
	Scopes            []string `json:"scopes,omitempty"`
	HeaderName        string   `json:"header_name,omitempty"`
	HeaderPrefix      string   `json:"header_prefix,omitempty"`
	RefreshLeeway     string   `json:"refresh_leeway,omitempty"`
}

type oauthTokenState struct {
	mu           sync.Mutex
	accessToken  secret.Secret
	refreshToken secret.Secret
	expiresAt    time.Time
	tokenURL     string
	clientID     string
	clientSecret secret.Secret
	kvV2         bool
	rawFields    map[string]any
}

type oauthRefreshManager struct {
	nowFn   func() time.Time
	rootCAs *x509.CertPool
	log     *slog.Logger

	mu      sync.Mutex
	states  map[string]*oauthTokenState
	clients map[string]*http.Client
}

func newOAuthRefreshManager(nowFn func() time.Time, rootCAs *x509.CertPool, log *slog.Logger) *oauthRefreshManager {
	if nowFn == nil {
		nowFn = time.Now
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &oauthRefreshManager{
		nowFn:   nowFn,
		rootCAs: rootCAs,
		log:     log,
		states:  map[string]*oauthTokenState{},
		clients: map[string]*http.Client{},
	}
}

func (m *oauthRefreshManager) close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.clients {
		c.CloseIdleConnections()
	}
}

func (m *oauthRefreshManager) stateFor(tenantID, backend string) *oauthTokenState {
	key := gatewayBreakerKey(tenantID, backend)
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[key]
	if !ok {
		st = &oauthTokenState{}
		m.states[key] = st
	}
	return st
}

func (m *oauthRefreshManager) httpClientFor(caFile string, allowPrivate, allowLoopback bool) (*http.Client, error) {
	key := fmt.Sprintf("%s|%t|%t", strings.TrimSpace(caFile), allowPrivate, allowLoopback)
	m.mu.Lock()
	if c, ok := m.clients[key]; ok {
		m.mu.Unlock()
		return c, nil
	}
	m.mu.Unlock()

	pool, err := buildCertPool(m.rootCAs, strings.TrimSpace(caFile))
	if err != nil {
		return nil, err
	}
	c := httpx.NewOutboundClient(httpx.OutboundPolicy{
		Timeout:              15 * time.Second,
		AllowPrivateNetworks: allowPrivate,
		AllowLoopback:        allowLoopback,
		RedirectMode:         httpx.RedirectReject,
		TLSHandshakeTimeout:  10 * time.Second,
		IdleConnTimeout:      60 * time.Second,
		TLSConfig:            &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool},
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.clients[key]; ok {
		c.CloseIdleConnections()
		return existing, nil
	}
	m.clients[key] = c
	return c, nil
}

// accessToken returns a live OAuth access token for be, refreshing via the
// OAuth 2.0 token endpoint and persisting updated tokens back to OpenBao when
// expired, within RefreshLeeway, or when forceRefresh is true (e.g. after 401).
func (m *oauthRefreshManager) accessToken(ctx context.Context, be GatewayBackend, forceRefresh bool) (secret.Secret, error) {
	if be.OAuth == nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: "oauth configuration is missing"}
	}
	cfg := be.OAuth
	leeway := cfg.RefreshLeeway
	if leeway <= 0 {
		leeway = DefaultCredentialRefreshLeeway
	}

	st := m.stateFor(gatewayTenantIDFromContext(ctx), be.Name)
	st.mu.Lock()
	defer st.mu.Unlock()

	now := m.nowFn().UTC()
	if !forceRefresh && !st.accessToken.IsEmpty() && tokenIsFresh(st.expiresAt, now, leeway) {
		return st.accessToken, nil
	}

	// Reload from OpenBao so multi-replica refreshes or externally rotated
	// tokens are observed before calling the OAuth token endpoint.
	baoToken, err := ReadSecret(cfg.OpenBaoTokenFile)
	if err != nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: fmt.Sprintf("openbao token file: %v", err)}
	}
	baoClient, err := m.httpClientFor(cfg.OpenBaoCAFile, true, cfg.AllowHTTPOpenBao)
	if err != nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: fmt.Sprintf("openbao tls config: %v", err)}
	}

	loaded, err := m.readOpenBaoSecret(ctx, baoClient, baoToken, cfg)
	if err != nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: err.Error()}
	}
	prevToken := st.accessToken
	st.kvV2 = loaded.kvV2
	st.rawFields = loaded.rawFields
	if !loaded.refreshToken.IsEmpty() {
		st.refreshToken = loaded.refreshToken
	}
	st.tokenURL = firstNonEmpty(cfg.TokenURL, loaded.tokenURL)
	st.clientID = firstNonEmpty(cfg.ClientID, loaded.clientID)
	st.clientSecret = loaded.clientSecret

	// If OpenBao already holds a fresh access token (and we are not forcing a
	// refresh of the same rejected token), reuse it directly.
	if !loaded.accessToken.IsEmpty() && tokenIsFresh(loaded.expiresAt, now, leeway) {
		if !forceRefresh || !loaded.accessToken.Equal(prevToken) {
			st.accessToken = loaded.accessToken
			st.expiresAt = loaded.expiresAt
			return st.accessToken, nil
		}
	}

	// Perform OAuth 2.0 refresh_token grant.
	if st.refreshToken.IsEmpty() {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: "openbao oauth secret holds no refresh_token"}
	}
	if st.tokenURL == "" {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: "oauth token_url is not configured"}
	}
	if err := validateOAuthTokenURL(st.tokenURL, cfg.AllowHTTPTokenURL); err != nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: err.Error()}
	}

	tokenClient, err := m.httpClientFor("", cfg.AllowHTTPTokenURL, cfg.AllowHTTPTokenURL)
	if err != nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: fmt.Sprintf("oauth tls config: %v", err)}
	}
	refreshed, err := m.exchangeRefreshToken(ctx, tokenClient, st, cfg.Scopes)
	if err != nil {
		return secret.Secret{}, &AuthConfigError{Backend: be.Name, Detail: err.Error()}
	}

	st.accessToken = refreshed.accessToken
	if !refreshed.refreshToken.IsEmpty() {
		st.refreshToken = refreshed.refreshToken
	}
	ttl := refreshed.expiresIn
	if ttl <= 0 {
		ttl = defaultOAuthTokenTTL
	}
	st.expiresAt = now.Add(ttl)

	// Persist the updated token set back into OpenBao so restarts and sibling
	// instances keep rotated refresh tokens and fresh access tokens.
	if err := m.writeOpenBaoSecret(ctx, baoClient, baoToken, cfg, st, now); err != nil {
		m.log.Warn("oauth openbao writeback failed",
			slog.String("backend", be.Name),
			slog.String("error", err.Error()))
	}
	m.log.Info("oauth access token refreshed",
		slog.String("backend", be.Name),
		slog.Bool("forced", forceRefresh),
		slog.Bool("rotated_refresh_token", !refreshed.refreshToken.IsEmpty()))
	return st.accessToken, nil
}

func tokenIsFresh(expiresAt, now time.Time, leeway time.Duration) bool {
	if expiresAt.IsZero() {
		return false
	}
	return now.Add(leeway).Before(expiresAt)
}

type openBaoOAuthSecret struct {
	accessToken  secret.Secret
	refreshToken secret.Secret
	expiresAt    time.Time
	tokenURL     string
	clientID     string
	clientSecret secret.Secret
	kvV2         bool
	rawFields    map[string]any
}

func (m *oauthRefreshManager) readOpenBaoSecret(ctx context.Context, client *http.Client, baoToken string, cfg *GatewayOAuthConfig) (*openBaoOAuthSecret, error) {
	endpoint := strings.TrimRight(cfg.OpenBaoAddr, "/") + "/v1/" + strings.TrimLeft(cfg.OpenBaoSecretPath, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return nil, fmt.Errorf("openbao read request: %w", err)
	}
	req.Header.Set("X-Vault-Token", baoToken)
	if cfg.OpenBaoNamespace != "" {
		req.Header.Set("X-Vault-Namespace", cfg.OpenBaoNamespace)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("openbao read failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return nil, fmt.Errorf("openbao read body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("openbao read answered HTTP %d", resp.StatusCode)
	}

	var envelope struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, fmt.Errorf("openbao read decode: %w", err)
	}
	fields := envelope.Data
	kvV2 := false
	if nested, ok := fields["data"].(map[string]any); ok {
		fields = nested
		kvV2 = true
	}
	if fields == nil {
		fields = map[string]any{}
	}
	cloned := make(map[string]any, len(fields))
	maps.Copy(cloned, fields)

	return &openBaoOAuthSecret{
		accessToken:  secret.New(strField(fields, "access_token")),
		refreshToken: secret.New(strField(fields, "refresh_token")),
		expiresAt:    parseFlexibleTimestamp(fields["expires_at"]),
		tokenURL:     strField(fields, "token_url"),
		clientID:     strField(fields, "client_id"),
		clientSecret: secret.New(strField(fields, "client_secret")),
		kvV2:         kvV2,
		rawFields:    cloned,
	}, nil
}

func (m *oauthRefreshManager) writeOpenBaoSecret(ctx context.Context, client *http.Client, baoToken string, cfg *GatewayOAuthConfig, st *oauthTokenState, now time.Time) error {
	updated := make(map[string]any, len(st.rawFields)+4)
	maps.Copy(updated, st.rawFields)
	updated["access_token"] = st.accessToken.Expose()
	updated["refresh_token"] = st.refreshToken.Expose()
	updated["expires_at"] = st.expiresAt.UTC().Format(time.RFC3339)
	updated["updated_at"] = now.UTC().Format(time.RFC3339)

	var payload any = updated
	if st.kvV2 || strings.Contains(cfg.OpenBaoSecretPath, "/data/") {
		payload = map[string]any{"data": updated}
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode openbao writeback: %w", err)
	}
	endpoint := strings.TrimRight(cfg.OpenBaoAddr, "/") + "/v1/" + strings.TrimLeft(cfg.OpenBaoSecretPath, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes)) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return fmt.Errorf("openbao write request: %w", err)
	}
	req.Header.Set("X-Vault-Token", baoToken)
	req.Header.Set("Content-Type", "application/json")
	if cfg.OpenBaoNamespace != "" {
		req.Header.Set("X-Vault-Namespace", cfg.OpenBaoNamespace)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("openbao write failed: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("openbao write answered HTTP %d", resp.StatusCode)
	}
	st.rawFields = updated
	return nil
}

type oauthRefreshResult struct {
	accessToken  secret.Secret
	refreshToken secret.Secret
	expiresIn    time.Duration
}

func (m *oauthRefreshManager) exchangeRefreshToken(ctx context.Context, client *http.Client, st *oauthTokenState, scopes []string) (oauthRefreshResult, error) {
	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", st.refreshToken.Expose())
	if st.clientID != "" {
		form.Set("client_id", st.clientID)
	}
	if !st.clientSecret.IsEmpty() {
		form.Set("client_secret", st.clientSecret.Expose())
	}
	if len(scopes) > 0 {
		form.Set("scope", strings.Join(scopes, " "))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, st.tokenURL, strings.NewReader(form.Encode())) // #nosec G704 -- operator-configured OAuth token endpoint
	if err != nil {
		return oauthRefreshResult{}, fmt.Errorf("oauth refresh request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return oauthRefreshResult{}, fmt.Errorf("oauth refresh failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return oauthRefreshResult{}, fmt.Errorf("oauth refresh body read: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return oauthRefreshResult{}, fmt.Errorf("oauth token endpoint answered HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return oauthRefreshResult{}, fmt.Errorf("oauth token response decode: %w", err)
	}
	if strings.TrimSpace(parsed.AccessToken) == "" {
		return oauthRefreshResult{}, errors.New("oauth token endpoint returned empty access_token")
	}
	return oauthRefreshResult{
		accessToken:  secret.New(strings.TrimSpace(parsed.AccessToken)),
		refreshToken: secret.New(strings.TrimSpace(parsed.RefreshToken)),
		expiresIn:    time.Duration(parsed.ExpiresIn) * time.Second,
	}, nil
}

func validateOAuthTokenURL(rawURL string, allowHTTP bool) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fmt.Errorf("oauth token_url %q is not a valid http(s) URL", rawURL)
	}
	if u.Scheme == "http" && !allowHTTP {
		return fmt.Errorf("oauth token_url %q must be https", rawURL)
	}
	return nil
}

func parseFlexibleTimestamp(v any) time.Time {
	switch tv := v.(type) {
	case string:
		s := strings.TrimSpace(tv)
		if s == "" {
			return time.Time{}
		}
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return t.UTC()
		}
		if sec, err := strconv.ParseInt(s, 10, 64); err == nil && sec > 0 {
			return time.Unix(sec, 0).UTC()
		}
	case float64:
		if tv > 0 {
			return time.Unix(int64(tv), 0).UTC()
		}
	case json.Number:
		if sec, err := tv.Int64(); err == nil && sec > 0 {
			return time.Unix(sec, 0).UTC()
		}
	}
	return time.Time{}
}

// oauthRefreshTransport injects a live OAuth access token managed by OpenBao
// into each upstream request, transparently refreshing on expiry or once on an
// upstream HTTP 401 response.
type oauthRefreshTransport struct{}

func (oauthRefreshTransport) Kind() GatewayTransportKind { return GatewayTransportKindOAuthRefresh }

func (oauthRefreshTransport) RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error) {
	if be.OAuth == nil {
		return nil, &AuthConfigError{Backend: be.Name, Detail: "oauth configuration is missing"}
	}
	if g.oauth == nil {
		return nil, &AuthConfigError{Backend: be.Name, Detail: "oauth refresh manager is not initialized"}
	}
	token, err := g.oauth.accessToken(ctx, be, false)
	if err != nil {
		return nil, err
	}
	headerName := be.OAuth.HeaderName
	if headerName == "" {
		headerName = defaultOAuthHeaderName
	}
	headerPrefix := be.OAuth.HeaderPrefix
	if headerPrefix == "" && strings.EqualFold(headerName, defaultOAuthHeaderName) {
		headerPrefix = defaultOAuthHeaderPrefix
	}
	out.Header.Set(headerName, headerPrefix+token.Expose())

	resp, err := g.directTransportFor(be).RoundTrip(out)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		return resp, err
	}

	// Upstream rejected the cached access token with 401: drain, force a single
	// OAuth refresh + OpenBao update, rewind the request body, and retry once.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()

	freshToken, refreshErr := g.oauth.accessToken(ctx, be, true)
	if refreshErr != nil {
		return nil, refreshErr
	}
	if out.GetBody != nil {
		rc, bodyErr := out.GetBody()
		if bodyErr != nil {
			return nil, fmt.Errorf("oauth retry body rewind: %w", bodyErr)
		}
		out.Body = rc
	}
	out.Header.Set(headerName, headerPrefix+freshToken.Expose())
	return g.directTransportFor(be).RoundTrip(out)
}

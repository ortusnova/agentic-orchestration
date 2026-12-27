package egress

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// DefaultSigV4Service is the default AWS SigV4 service name for Bedrock backends.
	DefaultSigV4Service = "bedrock"
	// DefaultCredentialRefreshLeeway is how early before expiration STS/OAuth
	// credentials are proactively refreshed.
	DefaultCredentialRefreshLeeway = 2 * time.Minute
	// defaultSTSSessionName is the default RoleSessionName for AssumeRoleWithWebIdentity.
	defaultSTSSessionName = "cp-egress"
)

// GatewaySigV4Config configures Go-stdlib AWS SigV4 signing for a backend
// (such as Amazon Bedrock Runtime using IAM/STS credentials). It holds only
// non-secret locations and parameters; real AWS keys and STS tokens never
// appear in llm-gateway.json or leave cp-egress.
type GatewaySigV4Config struct {
	Region               string
	Service              string
	CredentialsFile      string
	OpenBaoAddr          string
	OpenBaoTokenFile     string
	OpenBaoPath          string
	OpenBaoNamespace     string
	OpenBaoCAFile        string
	AllowHTTPOpenBao     bool
	RoleARN              string
	WebIdentityTokenFile string
	RoleSessionName      string
	STSEndpoint          string
	AllowHTTPSTS         bool
	UseEnv               bool
	RefreshLeeway        time.Duration
}

type gatewaySigV4FileEntry struct {
	Region               string `json:"region,omitempty"`
	Service              string `json:"service,omitempty"`
	CredentialsFile      string `json:"credentials_file,omitempty"`
	OpenBaoAddr          string `json:"openbao_addr,omitempty"`
	OpenBaoTokenFile     string `json:"openbao_token_file,omitempty"`
	OpenBaoPath          string `json:"openbao_path,omitempty"`
	OpenBaoNamespace     string `json:"openbao_namespace,omitempty"`
	OpenBaoCAFile        string `json:"openbao_ca_file,omitempty"`
	AllowHTTPOpenBao     bool   `json:"allow_http_openbao,omitempty"`
	RoleARN              string `json:"role_arn,omitempty"`
	WebIdentityTokenFile string `json:"web_identity_token_file,omitempty"`
	RoleSessionName      string `json:"role_session_name,omitempty"`
	STSEndpoint          string `json:"sts_endpoint,omitempty"`
	AllowHTTPSTS         bool   `json:"allow_http_sts,omitempty"`
	UseEnv               bool   `json:"use_env,omitempty"`
	RefreshLeeway        string `json:"refresh_leeway,omitempty"`
}

// AWSCredentials holds temporary STS or IAM credentials in memory inside cp-egress.
type AWSCredentials struct {
	AccessKeyID     string
	SecretAccessKey secret.Secret
	SessionToken    secret.Secret
	Expiration      time.Time
}

// SignAWSV4 signs req in place using AWS Signature Version 4 (AWS4-HMAC-SHA256)
// over the exact request URL, query string, headers, and body bytes.
func SignAWSV4(req *http.Request, body []byte, creds AWSCredentials, region, service string, now time.Time) error {
	return signAWSV4(req, body, creds, region, service, now, true)
}

func signAWSV4(req *http.Request, body []byte, creds AWSCredentials, region, service string, now time.Time, setContentSHA256 bool) error {
	if req == nil || req.URL == nil {
		return errors.New("sigv4: request and URL are required")
	}
	if strings.TrimSpace(creds.AccessKeyID) == "" || strings.TrimSpace(creds.SecretAccessKey.Expose()) == "" {
		return errors.New("sigv4: access key id and secret access key are required")
	}
	if strings.TrimSpace(region) == "" {
		return errors.New("sigv4: region is required")
	}
	if strings.TrimSpace(service) == "" {
		return errors.New("sigv4: service is required")
	}

	utcNow := now.UTC()
	amzDate := utcNow.Format("20060102T150405Z")
	dateStamp := utcNow.Format("20060102")
	payloadHash := sha256Hex(body)

	req.Header.Del("Authorization")
	req.Header.Set("X-Amz-Date", amzDate)
	if setContentSHA256 {
		req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	}
	if !creds.SessionToken.IsEmpty() {
		req.Header.Set("X-Amz-Security-Token", creds.SessionToken.Expose())
	} else {
		req.Header.Del("X-Amz-Security-Token")
	}

	canonicalURI := sigV4CanonicalURI(req.URL)
	canonicalQuery := sigV4CanonicalQuery(req.URL.RawQuery)
	canonicalHeaders, signedHeaders := sigV4CanonicalHeaders(req)

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := dateStamp + "/" + region + "/" + service + "/aws4_request"
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := sigV4SigningKey(creds.SecretAccessKey.Expose(), dateStamp, region, service)
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		creds.AccessKeyID, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
	return nil
}

func sigV4CanonicalURI(u *url.URL) string {
	uri := u.EscapedPath()
	if uri == "" {
		return "/"
	}
	// Normalize dot segments while preserving a trailing slash when present.
	trailing := strings.HasSuffix(uri, "/") && uri != "/"
	cleaned := path.Clean(uri)
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + cleaned
	}
	if trailing && !strings.HasSuffix(cleaned, "/") {
		cleaned += "/"
	}
	return sigV4EncodePath(cleaned)
}

func sigV4EncodePath(p string) string {
	var b strings.Builder
	b.Grow(len(p) + 16)
	for i := range len(p) {
		c := p[i]
		if c == '/' || isSigV4Unreserved(c) {
			b.WriteByte(c)
		} else {
			writePercentHex(&b, c)
		}
	}
	return b.String()
}

func sigV4EncodeComponent(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 8)
	for i := range len(s) {
		c := s[i]
		if isSigV4Unreserved(c) {
			b.WriteByte(c)
		} else {
			writePercentHex(&b, c)
		}
	}
	return b.String()
}

func isSigV4Unreserved(c byte) bool {
	return ('A' <= c && c <= 'Z') ||
		('a' <= c && c <= 'z') ||
		('0' <= c && c <= '9') ||
		c == '-' || c == '_' || c == '.' || c == '~'
}

func writePercentHex(b *strings.Builder, c byte) {
	const upperHex = "0123456789ABCDEF"
	b.WriteByte('%')
	b.WriteByte(upperHex[c>>4])
	b.WriteByte(upperHex[c&0x0f])
}

func sigV4CanonicalQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	type kv struct {
		k, v string
	}
	var pairs []kv
	for part := range strings.SplitSeq(rawQuery, "&") {
		if part == "" {
			continue
		}
		rawK, rawV, _ := strings.Cut(part, "=")
		k, err := url.QueryUnescape(rawK)
		if err != nil {
			k = rawK
		}
		v, err := url.QueryUnescape(rawV)
		if err != nil {
			v = rawV
		}
		pairs = append(pairs, kv{k: sigV4EncodeComponent(k), v: sigV4EncodeComponent(v)})
	}
	slices.SortFunc(pairs, func(a, b kv) int {
		if a.k != b.k {
			return strings.Compare(a.k, b.k)
		}
		return strings.Compare(a.v, b.v)
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func sigV4CanonicalHost(req *http.Request) string {
	host := strings.TrimSpace(req.Host)
	if host == "" {
		host = strings.TrimSpace(req.URL.Host)
	}
	h, port, err := net.SplitHostPort(host)
	if err == nil {
		if (req.URL.Scheme == "https" && port == "443") || (req.URL.Scheme == "http" && port == "80") {
			if strings.Contains(h, ":") {
				return "[" + h + "]"
			}
			return h
		}
	}
	return host
}

func sigV4ShouldIgnoreHeader(lowerKey string) bool {
	switch lowerKey {
	case "authorization", "connection", "content-length", "keep-alive",
		"proxy-authenticate", "proxy-authorization", "proxy-connection",
		"te", "trailer", "transfer-encoding", "upgrade", "expect",
		"user-agent", "accept-encoding", "x-amzn-trace-id":
		return true
	}
	return false
}

func sigV4TrimCollapseSpaces(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	inSpace := false
	for i := range len(trimmed) {
		c := trimmed[i]
		if c == ' ' || c == '\t' {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
			continue
		}
		inSpace = false
		b.WriteByte(c)
	}
	return b.String()
}

func sigV4CanonicalHeaders(req *http.Request) (canonicalHeaders, signedHeaders string) {
	headers := map[string][]string{
		"host": {sigV4CanonicalHost(req)},
	}
	for k, vals := range req.Header {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || lk == "host" || sigV4ShouldIgnoreHeader(lk) {
			continue
		}
		for _, v := range vals {
			headers[lk] = append(headers[lk], sigV4TrimCollapseSpaces(v))
		}
	}
	keys := make([]string, 0, len(headers))
	for k := range headers {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var ch strings.Builder
	for _, k := range keys {
		ch.WriteString(k)
		ch.WriteByte(':')
		ch.WriteString(strings.Join(headers[k], ","))
		ch.WriteByte('\n')
	}
	return ch.String(), strings.Join(keys, ";")
}

func sigV4SigningKey(secretAccessKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	return hmacSHA256(kService, "aws4_request")
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, data)
	return mac.Sum(nil)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// inferAWSRegionFromBaseURL extracts the AWS region from standard Bedrock/AWS
// hostnames such as "bedrock-runtime.us-east-1.amazonaws.com".
func inferAWSRegionFromBaseURL(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.ToLower(u.Hostname()), ".")
	if len(parts) >= 4 && parts[len(parts)-2] == "amazonaws" && parts[len(parts)-1] == "com" {
		if region := parts[len(parts)-3]; region != "" && region != "bedrock-runtime" {
			return region
		}
	}
	return ""
}

// sigv4CacheEntry caches IAM/STS credentials for one backend with singleflight
// refresh protection.
type sigv4CacheEntry struct {
	mu      sync.Mutex
	creds   AWSCredentials
	loaded  bool
	modTime time.Time
}

type sigv4Manager struct {
	nowFn   func() time.Time
	rootCAs *x509.CertPool
	log     *slog.Logger

	mu      sync.Mutex
	entries map[string]*sigv4CacheEntry
	clients map[string]*http.Client
}

func newSigV4Manager(nowFn func() time.Time, rootCAs *x509.CertPool, log *slog.Logger) *sigv4Manager {
	if nowFn == nil {
		nowFn = time.Now
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &sigv4Manager{
		nowFn:   nowFn,
		rootCAs: rootCAs,
		log:     log,
		entries: map[string]*sigv4CacheEntry{},
		clients: map[string]*http.Client{},
	}
}

func (m *sigv4Manager) close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.clients {
		c.CloseIdleConnections()
	}
}

func (m *sigv4Manager) entryFor(tenantID, backend string) *sigv4CacheEntry {
	key := gatewayBreakerKey(tenantID, backend)
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[key]
	if !ok {
		e = &sigv4CacheEntry{}
		m.entries[key] = e
	}
	return e
}

func (m *sigv4Manager) httpClientFor(caFile string, allowPrivate, allowLoopback bool) (*http.Client, error) {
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

func (m *sigv4Manager) credentials(ctx context.Context, be GatewayBackend) (AWSCredentials, error) {
	if be.SigV4 == nil {
		return AWSCredentials{}, &AuthConfigError{Backend: be.Name, Detail: "sigv4 configuration is missing"}
	}
	cfg := be.SigV4
	leeway := cfg.RefreshLeeway
	if leeway <= 0 {
		leeway = DefaultCredentialRefreshLeeway
	}

	entry := m.entryFor(gatewayTenantIDFromContext(ctx), be.Name)
	entry.mu.Lock()
	defer entry.mu.Unlock()

	now := m.nowFn().UTC()
	if entry.loaded && !credsNeedRefresh(entry.creds, now, leeway) {
		if cfg.CredentialsFile == "" {
			return entry.creds, nil
		}
		if fi, err := os.Stat(cfg.CredentialsFile); err == nil && fi.ModTime().Equal(entry.modTime) {
			return entry.creds, nil
		}
	}

	var (
		creds   AWSCredentials
		modTime time.Time
		err     error
	)
	switch {
	case cfg.CredentialsFile != "":
		creds, modTime, err = loadAWSCredentialsFile(cfg.CredentialsFile)
	case cfg.OpenBaoAddr != "":
		creds, err = m.fetchOpenBaoAWSCredentials(ctx, be.Name, cfg)
	case cfg.RoleARN != "" && cfg.WebIdentityTokenFile != "":
		creds, err = m.assumeRoleWithWebIdentity(ctx, be.Name, cfg)
	case cfg.UseEnv:
		creds, err = loadAWSCredentialsEnv()
	default:
		return AWSCredentials{}, &AuthConfigError{Backend: be.Name, Detail: "no sigv4 credential source configured"}
	}
	if err != nil {
		return AWSCredentials{}, &AuthConfigError{Backend: be.Name, Detail: err.Error()}
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey.IsEmpty() {
		return AWSCredentials{}, &AuthConfigError{Backend: be.Name, Detail: "loaded AWS credentials are incomplete"}
	}
	if !creds.Expiration.IsZero() && !now.Before(creds.Expiration) {
		return AWSCredentials{}, &AuthConfigError{Backend: be.Name, Detail: "AWS STS credentials are already expired"}
	}
	entry.creds = creds
	entry.modTime = modTime
	entry.loaded = true
	return creds, nil
}

func credsNeedRefresh(creds AWSCredentials, now time.Time, leeway time.Duration) bool {
	if creds.AccessKeyID == "" || creds.SecretAccessKey.IsEmpty() {
		return true
	}
	if creds.Expiration.IsZero() {
		return false
	}
	return !now.Add(leeway).Before(creds.Expiration)
}

func loadAWSCredentialsFile(file string) (AWSCredentials, time.Time, error) {
	fi, err := os.Stat(file)
	if err != nil {
		return AWSCredentials{}, time.Time{}, fmt.Errorf("stat aws credentials file: %w", err)
	}
	b, err := os.ReadFile(file) // #nosec G304 -- operator-configured credential file path
	if err != nil {
		return AWSCredentials{}, time.Time{}, fmt.Errorf("read aws credentials file: %w", err)
	}
	var raw struct {
		AccessKeyID       string `json:"access_key_id"`
		SecretAccessKey   string `json:"secret_access_key"`
		SessionToken      string `json:"session_token"`
		Expiration        string `json:"expiration"`
		AWSAccessKeyID    string `json:"AccessKeyId"`
		AWSSecretKey      string `json:"SecretAccessKey"`
		AWSSessionToken   string `json:"SessionToken"`
		AWSExpirationTime string `json:"Expiration"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return AWSCredentials{}, time.Time{}, fmt.Errorf("decode aws credentials file: %w", err)
	}
	creds := AWSCredentials{
		AccessKeyID:     firstNonEmpty(raw.AccessKeyID, raw.AWSAccessKeyID),
		SecretAccessKey: secret.New(firstNonEmpty(raw.SecretAccessKey, raw.AWSSecretKey)),
		SessionToken:    secret.New(firstNonEmpty(raw.SessionToken, raw.AWSSessionToken)),
	}
	if expStr := firstNonEmpty(raw.Expiration, raw.AWSExpirationTime); expStr != "" {
		t, err := time.Parse(time.RFC3339, expStr)
		if err != nil {
			return AWSCredentials{}, time.Time{}, fmt.Errorf("parse aws credentials expiration: %w", err)
		}
		creds.Expiration = t.UTC()
	}
	return creds, fi.ModTime(), nil
}

func loadAWSCredentialsEnv() (AWSCredentials, error) {
	ak := strings.TrimSpace(os.Getenv("AWS_ACCESS_KEY_ID"))
	sk := strings.TrimSpace(os.Getenv("AWS_SECRET_ACCESS_KEY"))
	st := strings.TrimSpace(os.Getenv("AWS_SESSION_TOKEN"))
	if ak == "" || sk == "" {
		return AWSCredentials{}, errors.New("AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY is unset")
	}
	return AWSCredentials{AccessKeyID: ak, SecretAccessKey: secret.New(sk), SessionToken: secret.New(st)}, nil
}

func (m *sigv4Manager) fetchOpenBaoAWSCredentials(ctx context.Context, backend string, cfg *GatewaySigV4Config) (AWSCredentials, error) {
	token, err := ReadSecret(cfg.OpenBaoTokenFile)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("openbao token file: %w", err)
	}
	client, err := m.httpClientFor(cfg.OpenBaoCAFile, true, cfg.AllowHTTPOpenBao)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("openbao tls config: %w", err)
	}
	endpoint := strings.TrimRight(cfg.OpenBaoAddr, "/") + "/v1/" + strings.TrimLeft(cfg.OpenBaoPath, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("openbao request: %w", err)
	}
	req.Header.Set("X-Vault-Token", token)
	if cfg.OpenBaoNamespace != "" {
		req.Header.Set("X-Vault-Namespace", cfg.OpenBaoNamespace)
	}
	resp, err := client.Do(req)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("openbao request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("openbao response read: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return AWSCredentials{}, fmt.Errorf("openbao answered HTTP %d", resp.StatusCode)
	}

	var envelope struct {
		LeaseDuration int64          `json:"lease_duration"`
		Data          map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return AWSCredentials{}, fmt.Errorf("openbao response decode: %w", err)
	}
	fields := envelope.Data
	if nested, ok := fields["data"].(map[string]any); ok {
		fields = nested
	}
	creds := AWSCredentials{
		AccessKeyID:     firstNonEmpty(strField(fields, "access_key"), strField(fields, "access_key_id"), strField(fields, "AccessKeyId")),
		SecretAccessKey: secret.New(firstNonEmpty(strField(fields, "secret_key"), strField(fields, "secret_access_key"), strField(fields, "SecretAccessKey"))),
		SessionToken:    secret.New(firstNonEmpty(strField(fields, "security_token"), strField(fields, "session_token"), strField(fields, "SessionToken"))),
	}
	if expStr := firstNonEmpty(strField(fields, "expiration"), strField(fields, "Expiration")); expStr != "" {
		if t, err := time.Parse(time.RFC3339, expStr); err == nil {
			creds.Expiration = t.UTC()
		}
	} else if envelope.LeaseDuration > 0 {
		creds.Expiration = m.nowFn().UTC().Add(time.Duration(envelope.LeaseDuration) * time.Second)
	}
	m.log.Info("sigv4 credentials refreshed from openbao",
		slog.String("backend", backend),
		slog.Bool("has_session_token", !creds.SessionToken.IsEmpty()))
	return creds, nil
}

type stsAssumeRoleWithWebIdentityResponse struct {
	Result struct {
		Credentials struct {
			AccessKeyID     string `xml:"AccessKeyId"`
			SecretAccessKey string `xml:"SecretAccessKey"`
			SessionToken    string `xml:"SessionToken"`
			Expiration      string `xml:"Expiration"`
		} `xml:"Credentials"`
	} `xml:"AssumeRoleWithWebIdentityResult"`
}

func (m *sigv4Manager) assumeRoleWithWebIdentity(ctx context.Context, backend string, cfg *GatewaySigV4Config) (AWSCredentials, error) {
	webToken, err := ReadSecret(cfg.WebIdentityTokenFile)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("web identity token file: %w", err)
	}
	client, err := m.httpClientFor("", cfg.AllowHTTPSTS, cfg.AllowHTTPSTS)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("sts tls config: %w", err)
	}
	endpoint := cfg.STSEndpoint
	if endpoint == "" {
		endpoint = fmt.Sprintf("https://sts.%s.amazonaws.com/", cfg.Region)
	}
	sessionName := cfg.RoleSessionName
	if sessionName == "" {
		sessionName = defaultSTSSessionName
	}
	form := url.Values{}
	form.Set("Action", "AssumeRoleWithWebIdentity")
	form.Set("Version", "2011-06-15")
	form.Set("RoleArn", cfg.RoleARN)
	form.Set("RoleSessionName", sessionName)
	form.Set("WebIdentityToken", webToken)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode())) // #nosec G704 -- operator-configured STS endpoint
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("sts request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/xml")

	resp, err := client.Do(req)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("sts request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("sts response read: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return AWSCredentials{}, fmt.Errorf("sts answered HTTP %d", resp.StatusCode)
	}

	var parsed stsAssumeRoleWithWebIdentityResponse
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return AWSCredentials{}, fmt.Errorf("sts response decode: %w", err)
	}
	c := parsed.Result.Credentials
	creds := AWSCredentials{
		AccessKeyID:     strings.TrimSpace(c.AccessKeyID),
		SecretAccessKey: secret.New(strings.TrimSpace(c.SecretAccessKey)),
		SessionToken:    secret.New(strings.TrimSpace(c.SessionToken)),
	}
	if exp := strings.TrimSpace(c.Expiration); exp != "" {
		t, err := time.Parse(time.RFC3339, exp)
		if err != nil {
			return AWSCredentials{}, fmt.Errorf("sts expiration parse: %w", err)
		}
		creds.Expiration = t.UTC()
	}
	m.log.Info("sigv4 credentials refreshed via sts web identity", slog.String("backend", backend))
	return creds, nil
}

// awsSigV4Transport signs each upstream request using Go-stdlib AWS SigV4 with
// IAM/STS credentials managed strictly inside cp-egress.
type awsSigV4Transport struct{}

func (awsSigV4Transport) Kind() GatewayTransportKind { return GatewayTransportKindAWSSigV4 }

func (awsSigV4Transport) RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error) {
	if be.SigV4 == nil {
		return nil, &AuthConfigError{Backend: be.Name, Detail: "sigv4 configuration is missing"}
	}
	if g.sigv4 == nil {
		return nil, &AuthConfigError{Backend: be.Name, Detail: "sigv4 credential manager is not initialized"}
	}
	creds, err := g.sigv4.credentials(ctx, be)
	if err != nil {
		return nil, err
	}
	bodyBytes, err := cloneRequestBodyBytes(out)
	if err != nil {
		return nil, fmt.Errorf("sigv4 body read: %w", err)
	}
	service := be.SigV4.Service
	if service == "" {
		service = DefaultSigV4Service
	}
	if err := SignAWSV4(out, bodyBytes, creds, be.SigV4.Region, service, g.sigv4.nowFn()); err != nil {
		return nil, &AuthConfigError{Backend: be.Name, Detail: err.Error()}
	}
	return g.directTransportFor(be).RoundTrip(out)
}

const maxSigV4BodyBytes int64 = 16 << 20

func cloneRequestBodyBytes(req *http.Request) ([]byte, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return nil, nil
	}
	if req.GetBody != nil {
		rc, err := req.GetBody()
		if err == nil {
			b, rerr := io.ReadAll(io.LimitReader(rc, maxSigV4BodyBytes+1))
			_ = rc.Close()
			if rerr == nil {
				if int64(len(b)) > maxSigV4BodyBytes {
					return nil, fmt.Errorf("request body exceeds sigv4 signing limit (%d bytes)", maxSigV4BodyBytes)
				}
				return b, nil
			}
		}
	}
	b, err := io.ReadAll(io.LimitReader(req.Body, maxSigV4BodyBytes+1))
	_ = req.Body.Close()
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maxSigV4BodyBytes {
		return nil, fmt.Errorf("request body exceeds sigv4 signing limit (%d bytes)", maxSigV4BodyBytes)
	}
	req.Body = io.NopCloser(bytes.NewReader(b))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(b)), nil
	}
	req.ContentLength = int64(len(b))
	return b, nil
}

func buildCertPool(base *x509.CertPool, extraCAFile string) (*x509.CertPool, error) {
	var pool *x509.CertPool
	if base != nil {
		pool = base.Clone()
	} else {
		var err error
		pool, err = x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
	}
	if strings.TrimSpace(extraCAFile) != "" {
		pemBytes, err := os.ReadFile(extraCAFile) // #nosec G304 -- operator-configured CA bundle path
		if err != nil {
			return nil, fmt.Errorf("read CA bundle %s: %w", extraCAFile, err)
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no PEM certificates found in %s", extraCAFile)
		}
	}
	return pool, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

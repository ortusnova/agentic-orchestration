package aocli

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const oidcClockLeeway = 60.0

// OIDCError represents a safe-to-display OIDC authentication failure.
type OIDCError struct {
	Message string
}

func (e *OIDCError) Error() string {
	return e.Message
}

// OIDCDiscovery holds the relevant fields from /.well-known/openid-configuration.
type OIDCDiscovery struct {
	Issuer                      string `json:"issuer"`
	AuthorizationEndpoint       string `json:"authorization_endpoint"`
	TokenEndpoint               string `json:"token_endpoint"`
	DeviceAuthorizationEndpoint string `json:"device_authorization_endpoint"`
	JWKSURI                     string `json:"jwks_uri"`
}

// DeviceAuthResponse holds an RFC 8628 device authorization response.
type DeviceAuthResponse struct {
	DeviceCode              string  `json:"device_code"`
	UserCode                string  `json:"user_code"`
	VerificationURI         string  `json:"verification_uri"`
	VerificationURIComplete string  `json:"verification_uri_complete"`
	ExpiresIn               float64 `json:"expires_in"`
	Interval                float64 `json:"interval"`
}

// LoginOptions configures an OIDC device or PKCE login flow.
type LoginOptions struct {
	Issuer            string
	ClientID          string
	ClientSecret      secret.Secret
	Scopes            string
	RolesClaim        string
	OrgIDClaim        string
	RedirectURI       string
	CredentialsPath   string
	ControlPlaneURL   string
	ManualCode        string
	ManualState       string
	HTTPClient        *http.Client
	Now               func() time.Time
	Sleep             func(context.Context, time.Duration) error
	AuthorizeCallback func(ctx context.Context, authURL string) (code, state string, err error)
	Stderr            io.Writer
}

func ensureOpenIDScope(scopes string) string {
	scopes = strings.TrimSpace(scopes)
	if scopes == "" {
		return "openid profile email groups"
	}
	for f := range strings.FieldsSeq(scopes) {
		if f == "openid" {
			return scopes
		}
	}
	return "openid " + scopes
}

func randomURLSafe(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func pkcePair() (verifier, challenge string, err error) {
	verifier, err = randomURLSafe(48)
	if err != nil {
		return "", "", err
	}
	sum := sha256.Sum256([]byte(verifier))
	challenge = base64.RawURLEncoding.EncodeToString(sum[:])
	return verifier, challenge, nil
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func fetchDiscovery(ctx context.Context, hc *http.Client, issuer string) (OIDCDiscovery, error) {
	cleanIssuer := strings.TrimRight(strings.TrimSpace(issuer), "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cleanIssuer+"/.well-known/openid-configuration", nil)
	if err != nil {
		return OIDCDiscovery{}, &OIDCError{Message: fmt.Sprintf("invalid issuer URL: %v", err)}
	}
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return OIDCDiscovery{}, &OIDCError{Message: fmt.Sprintf("OIDC discovery failed: %v", err)}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return OIDCDiscovery{}, &OIDCError{Message: fmt.Sprintf("OIDC discovery returned HTTP %d", resp.StatusCode)}
	}
	var doc OIDCDiscovery
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&doc); err != nil {
		return OIDCDiscovery{}, &OIDCError{Message: "OIDC discovery returned invalid JSON"}
	}
	if strings.TrimRight(strings.TrimSpace(doc.Issuer), "/") != cleanIssuer {
		return OIDCDiscovery{}, &OIDCError{Message: "the provider's discovery document names another issuer"}
	}
	return doc, nil
}

// RunOIDCDeviceLogin executes RFC 8628 OAuth 2.0 Device Authorization Grant and
// saves the resulting credentials with 0600 permissions.
func RunOIDCDeviceLogin(ctx context.Context, opts LoginOptions) (Credentials, error) {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: DefaultTimeout}
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := opts.Sleep
	if sleepFn == nil {
		sleepFn = defaultSleep
	}
	scopes := ensureOpenIDScope(opts.Scopes)
	cleanIssuer := strings.TrimRight(strings.TrimSpace(opts.Issuer), "/")

	doc, err := fetchDiscovery(ctx, hc, cleanIssuer)
	if err != nil {
		return Credentials{}, err
	}
	if strings.TrimSpace(doc.DeviceAuthorizationEndpoint) == "" {
		return Credentials{}, &OIDCError{Message: "identity provider does not advertise device_authorization_endpoint"}
	}
	if strings.TrimSpace(doc.TokenEndpoint) == "" {
		return Credentials{}, &OIDCError{Message: "identity provider does not advertise token_endpoint"}
	}

	form := url.Values{
		"client_id": {opts.ClientID},
		"scope":     {scopes},
	}
	if cs := opts.ClientSecret.Expose(); cs != "" {
		form.Set("client_secret", cs)
	}
	devReq, err := http.NewRequestWithContext(ctx, http.MethodPost, doc.DeviceAuthorizationEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("build device auth request: %v", err)}
	}
	devReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	devReq.Header.Set("Accept", "application/json")
	devResp, err := hc.Do(devReq)
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("device authorization request failed: %v", err)}
	}
	defer func() { _ = devResp.Body.Close() }()
	if devResp.StatusCode != http.StatusOK {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("device authorization request failed (%d)", devResp.StatusCode)}
	}
	var dev DeviceAuthResponse
	if err := json.NewDecoder(io.LimitReader(devResp.Body, 1<<20)).Decode(&dev); err != nil {
		return Credentials{}, &OIDCError{Message: "device authorization response was invalid JSON"}
	}
	if strings.TrimSpace(dev.DeviceCode) == "" {
		return Credentials{}, &OIDCError{Message: "device authorization response missing device_code"}
	}

	verifyURI := strings.TrimSpace(dev.VerificationURIComplete)
	if verifyURI == "" {
		verifyURI = strings.TrimSpace(dev.VerificationURI)
	}
	interval := dev.Interval
	if interval <= 0 {
		interval = 5
	}
	if interval < 0.01 {
		interval = 0.01
	}
	expiresIn := dev.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = 600
	}
	deadline := nowFn().Add(time.Duration(expiresIn * float64(time.Second)))

	if opts.Stderr != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "Authorize this device at: %s\n", verifyURI)
		if strings.TrimSpace(dev.UserCode) != "" {
			_, _ = fmt.Fprintf(opts.Stderr, "Enter user code:          %s\n", dev.UserCode)
		}
	}

	var tokBody map[string]any
	for {
		status, body, pollErr := pollDeviceToken(ctx, hc, doc.TokenEndpoint, opts.ClientID, opts.ClientSecret.Expose(), dev.DeviceCode)
		if pollErr != nil {
			return Credentials{}, pollErr
		}
		if status == "ok" {
			tokBody = body
			break
		}
		if status == "slow_down" {
			interval += 5.0
		}
		if !nowFn().Before(deadline) {
			return Credentials{}, &OIDCError{Message: "device authorization code expired before approval"}
		}
		if err := sleepFn(ctx, time.Duration(interval*float64(time.Second))); err != nil {
			return Credentials{}, err
		}
	}

	return finalizeLoginTokens(ctx, hc, doc, "device", cleanIssuer, opts.ClientID, "", opts.RolesClaim, opts.OrgIDClaim, opts.ControlPlaneURL, opts.CredentialsPath, tokBody, nowFn)
}

func pollDeviceToken(
	ctx context.Context,
	hc *http.Client,
	tokenEndpoint string,
	clientID string,
	clientSecret string,
	deviceCode string,
) (string, map[string]any, error) {
	form := url.Values{
		"grant_type":  {"urn:ietf:params:oauth:grant-type:device_code"},
		"device_code": {deviceCode},
		"client_id":   {clientID},
	}
	if clientSecret != "" {
		form.Set("client_secret", clientSecret)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", nil, &OIDCError{Message: fmt.Sprintf("build device token poll request: %v", err)}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return "", nil, &OIDCError{Message: fmt.Sprintf("device token poll failed: %v", err)}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var body map[string]any
	_ = json.Unmarshal(raw, &body)
	if resp.StatusCode == http.StatusOK && body != nil {
		return "ok", body, nil
	}
	errCode := stringField(body, "error", "")
	if errCode == "authorization_pending" || errCode == "slow_down" {
		return errCode, body, nil
	}
	if errCode == "" {
		errCode = fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	errDesc := strings.TrimSpace(stringField(body, "error_description", ""))
	if errDesc != "" {
		return "", nil, &OIDCError{Message: fmt.Sprintf("device login failed: %s (%s)", errCode, errDesc)}
	}
	return "", nil, &OIDCError{Message: "device login failed: " + errCode}
}

// RunOIDCPKCELogin executes OAuth 2.0 Authorization Code + PKCE login and saves
// the resulting credentials with 0600 permissions.
func RunOIDCPKCELogin(ctx context.Context, opts LoginOptions) (Credentials, error) {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: DefaultTimeout}
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	scopes := ensureOpenIDScope(opts.Scopes)
	cleanIssuer := strings.TrimRight(strings.TrimSpace(opts.Issuer), "/")

	state, err := randomURLSafe(24)
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("generate OIDC state: %v", err)}
	}
	nonce, err := randomURLSafe(24)
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("generate OIDC nonce: %v", err)}
	}
	verifier, challenge, err := pkcePair()
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("generate PKCE pair: %v", err)}
	}

	doc, err := fetchDiscovery(ctx, hc, cleanIssuer)
	if err != nil {
		return Credentials{}, err
	}
	if strings.TrimSpace(doc.AuthorizationEndpoint) == "" || strings.TrimSpace(doc.TokenEndpoint) == "" {
		return Credentials{}, &OIDCError{Message: "identity provider discovery missing authorization_endpoint or token_endpoint"}
	}

	redirectURI := strings.TrimSpace(opts.RedirectURI)
	var ln net.Listener
	type cbResult struct {
		code  string
		state string
		err   string
	}
	cbCh := make(chan cbResult, 1)
	var srv *http.Server

	if redirectURI == "" && opts.AuthorizeCallback == nil && strings.TrimSpace(opts.ManualCode) == "" {
		var lc net.ListenConfig
		ln, err = lc.Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			return Credentials{}, &OIDCError{Message: fmt.Sprintf("start loopback callback server: %v", err)}
		}
		redirectURI = fmt.Sprintf("http://%s/callback", ln.Addr().String())
		mux := http.NewServeMux()
		mux.HandleFunc("/callback", func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			select {
			case cbCh <- cbResult{code: q.Get("code"), state: q.Get("state"), err: q.Get("error")}:
			default:
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ao login complete. You may close this window.\n")
		})
		srv = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			_ = srv.Serve(ln)
		}()
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutCtx)
		}()
	} else if redirectURI == "" {
		redirectURI = "http://127.0.0.1:8799/callback"
	}

	q := url.Values{
		"response_type":         {"code"},
		"client_id":             {opts.ClientID},
		"redirect_uri":          {redirectURI},
		"scope":                 {scopes},
		"state":                 {state},
		"nonce":                 {nonce},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
	}
	authURL := doc.AuthorizationEndpoint + "?" + q.Encode()
	if opts.Stderr != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "Open this URL to sign in:\n  %s\n", authURL)
	}

	var code, gotState string
	switch {
	case opts.AuthorizeCallback != nil:
		code, gotState, err = opts.AuthorizeCallback(ctx, authURL)
		if err != nil {
			return Credentials{}, &OIDCError{Message: fmt.Sprintf("authorization callback failed: %v", err)}
		}
	case strings.TrimSpace(opts.ManualCode) != "":
		code = strings.TrimSpace(opts.ManualCode)
		gotState = strings.TrimSpace(opts.ManualState)
		if gotState == "" {
			return Credentials{}, &OIDCError{Message: "OIDC PKCE manual --code requires matching --state"}
		}
	default:
		timer := time.NewTimer(180 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return Credentials{}, ctx.Err()
		case <-timer.C:
			return Credentials{}, &OIDCError{Message: "timed out waiting for OIDC callback"}
		case res := <-cbCh:
			if res.err != "" {
				return Credentials{}, &OIDCError{Message: "identity provider refused login: " + res.err}
			}
			code = res.code
			gotState = res.state
		}
	}

	if code == "" || subtle.ConstantTimeCompare([]byte(gotState), []byte(state)) != 1 {
		return Credentials{}, &OIDCError{Message: "OIDC PKCE state mismatch or missing authorization code"}
	}

	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"client_id":     {opts.ClientID},
		"code_verifier": {verifier},
	}
	if cs := opts.ClientSecret.Expose(); cs != "" {
		form.Set("client_secret", cs)
	}
	tokReq, err := http.NewRequestWithContext(ctx, http.MethodPost, doc.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("build token exchange request: %v", err)}
	}
	tokReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokReq.Header.Set("Accept", "application/json")
	tokResp, err := hc.Do(tokReq)
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("token exchange failed: %v", err)}
	}
	defer func() { _ = tokResp.Body.Close() }()
	if tokResp.StatusCode != http.StatusOK {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("token exchange failed (%d)", tokResp.StatusCode)}
	}
	var tokBody map[string]any
	if err := json.NewDecoder(io.LimitReader(tokResp.Body, 1<<20)).Decode(&tokBody); err != nil {
		return Credentials{}, &OIDCError{Message: "token exchange returned invalid JSON"}
	}

	return finalizeLoginTokens(ctx, hc, doc, "pkce", cleanIssuer, opts.ClientID, nonce, opts.RolesClaim, opts.OrgIDClaim, opts.ControlPlaneURL, opts.CredentialsPath, tokBody, nowFn)
}

func finalizeLoginTokens(
	ctx context.Context,
	hc *http.Client,
	doc OIDCDiscovery,
	flow string,
	cleanIssuer string,
	clientID string,
	expectedNonce string,
	rolesClaim string,
	orgIDClaim string,
	controlPlaneURL string,
	credentialsPath string,
	tokBody map[string]any,
	nowFn func() time.Time,
) (Credentials, error) {
	idToken := strings.TrimSpace(stringField(tokBody, "id_token", ""))
	accessToken := strings.TrimSpace(stringField(tokBody, "access_token", ""))
	if idToken == "" && accessToken == "" {
		return Credentials{}, &OIDCError{Message: "identity provider returned neither id_token nor access_token"}
	}

	var claims map[string]any
	if idToken != "" {
		var err error
		claims, err = verifyAndParseIDToken(ctx, hc, doc.JWKSURI, idToken, cleanIssuer, clientID, expectedNonce, nowFn)
		if err != nil {
			return Credentials{}, err
		}
	}

	nowSec := float64(nowFn().Unix())
	expiresIn := float64(3600)
	if rawExpIn, ok := asOptFloat(tokBody["expires_in"]); ok && rawExpIn > 0 {
		expiresIn = rawExpIn
	}
	expiresAt := nowSec + expiresIn
	if expClaim, ok := asOptFloat(claims["exp"]); ok && expClaim > 0 {
		expiresAt = expClaim
	}

	sub := stringField(claims, "sub", "")
	email := stringField(claims, "email", "")
	username := firstNonEmpty(
		stringField(claims, "preferred_username", ""),
		stringField(claims, "name", ""),
		email,
		sub,
	)
	groups := extractCLIRoleClaims(claims, rolesClaim)
	if groups == nil {
		groups = []string{}
	}
	orgID := extractCLIOrgIDClaim(claims, orgIDClaim)

	creds := Credentials{
		Flow:            flow,
		Issuer:          cleanIssuer,
		ClientID:        clientID,
		TokenEndpoint:   strings.TrimSpace(doc.TokenEndpoint),
		JWKSURI:         strings.TrimSpace(doc.JWKSURI),
		IDToken:         idToken,
		AccessToken:     accessToken,
		RefreshToken:    stringField(tokBody, "refresh_token", ""),
		TokenType:       stringField(tokBody, "token_type", "Bearer"),
		Sub:             sub,
		Username:        username,
		Email:           email,
		OrgID:           orgID,
		Groups:          groups,
		ExpiresAt:       expiresAt,
		SavedAt:         nowSec,
		ControlPlaneURL: strings.TrimRight(strings.TrimSpace(controlPlaneURL), "/"),
	}
	if err := SaveCredentials(credentialsPath, creds); err != nil {
		return Credentials{}, fmt.Errorf("save credentials: %w", err)
	}
	return creds, nil
}

// RefreshStoredCredentials exchanges a stored OAuth2 refresh_token at the
// provider's token_endpoint, verifies any returned ID token fail-closed via
// JWKS, and atomically persists the updated credentials to credsPath.
func RefreshStoredCredentials(ctx context.Context, hc *http.Client, credsPath string, creds Credentials, nowFn func() time.Time) (Credentials, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if hc == nil {
		hc = &http.Client{Timeout: DefaultTimeout}
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	refreshTok := strings.TrimSpace(creds.RefreshToken)
	if refreshTok == "" {
		return Credentials{}, &OIDCError{Message: "no refresh_token available"}
	}
	tokenEndpoint := strings.TrimSpace(creds.TokenEndpoint)
	jwksURI := strings.TrimSpace(creds.JWKSURI)
	cleanIssuer := strings.TrimRight(strings.TrimSpace(creds.Issuer), "/")
	if (tokenEndpoint == "" || jwksURI == "") && cleanIssuer != "" {
		if doc, err := fetchDiscovery(ctx, hc, cleanIssuer); err == nil {
			if tokenEndpoint == "" {
				tokenEndpoint = strings.TrimSpace(doc.TokenEndpoint)
			}
			if jwksURI == "" {
				jwksURI = strings.TrimSpace(doc.JWKSURI)
			}
		}
	}
	if tokenEndpoint == "" {
		return Credentials{}, &OIDCError{Message: "token_endpoint is required for OAuth2 refresh"}
	}
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshTok},
	}
	if strings.TrimSpace(creds.ClientID) != "" {
		form.Set("client_id", strings.TrimSpace(creds.ClientID))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("build refresh request: %v", err)}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("refresh token exchange failed: %v", err)}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return Credentials{}, &OIDCError{Message: fmt.Sprintf("refresh token exchange failed (%d)", resp.StatusCode)}
	}
	var tokBody map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&tokBody); err != nil {
		return Credentials{}, &OIDCError{Message: "refresh token exchange returned invalid JSON"}
	}
	newIDToken := strings.TrimSpace(stringField(tokBody, "id_token", ""))
	newAccessToken := strings.TrimSpace(stringField(tokBody, "access_token", ""))
	if newIDToken == "" && newAccessToken == "" {
		return Credentials{}, &OIDCError{Message: "refresh token response returned neither id_token nor access_token"}
	}

	var claims map[string]any
	if newIDToken != "" {
		claims, err = verifyAndParseIDToken(ctx, hc, jwksURI, newIDToken, cleanIssuer, creds.ClientID, "", nowFn)
		if err != nil {
			return Credentials{}, err
		}
	}

	nowSec := float64(nowFn().Unix())
	expiresIn := float64(3600)
	if rawExpIn, ok := asOptFloat(tokBody["expires_in"]); ok && rawExpIn > 0 {
		expiresIn = rawExpIn
	}
	expiresAt := nowSec + expiresIn
	if expClaim, ok := asOptFloat(claims["exp"]); ok && expClaim > 0 {
		expiresAt = expClaim
	}

	updated := creds
	updated.TokenEndpoint = tokenEndpoint
	updated.JWKSURI = jwksURI
	updated.IDToken = newIDToken
	if newAccessToken != "" {
		updated.AccessToken = newAccessToken
	}
	if newRefresh := strings.TrimSpace(stringField(tokBody, "refresh_token", "")); newRefresh != "" {
		updated.RefreshToken = newRefresh
	}
	if tt := strings.TrimSpace(stringField(tokBody, "token_type", "")); tt != "" {
		updated.TokenType = tt
	}
	updated.ExpiresAt = expiresAt
	updated.SavedAt = nowSec

	if strings.TrimSpace(credsPath) != "" {
		if err := SaveCredentials(credsPath, updated); err != nil {
			return Credentials{}, fmt.Errorf("save refreshed credentials: %w", err)
		}
	}
	return updated, nil
}

func verifyAndParseIDToken(
	ctx context.Context,
	hc *http.Client,
	jwksURI string,
	rawJWT string,
	issuer string,
	clientID string,
	expectedNonce string,
	nowFn func() time.Time,
) (map[string]any, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return nil, &OIDCError{Message: "ID token is not a valid JWT"}
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, &OIDCError{Message: "ID token header is invalid base64url"}
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, &OIDCError{Message: "ID token payload is invalid base64url"}
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, &OIDCError{Message: "ID token signature is invalid base64url"}
	}

	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return nil, &OIDCError{Message: "ID token header is invalid JSON"}
	}
	alg := strings.TrimSpace(header.Alg)
	if alg == "" || strings.EqualFold(alg, "none") {
		return nil, &OIDCError{Message: fmt.Sprintf("unsupported JWT signing algorithm %q", header.Alg)}
	}
	if strings.TrimSpace(jwksURI) == "" {
		return nil, &OIDCError{Message: "identity provider discovery missing jwks_uri; refusing unverified ID token"}
	}
	if err := verifyJWTSignature(ctx, hc, jwksURI, alg, header.Kid, parts[0]+"."+parts[1], sigBytes); err != nil {
		return nil, err
	}

	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, &OIDCError{Message: "ID token claims are invalid JSON"}
	}

	nowSec := float64(nowFn().Unix())
	if strings.TrimRight(stringField(claims, "iss", ""), "/") != issuer {
		return nil, &OIDCError{Message: "the ID token is from another issuer"}
	}
	if !audienceMatches(claims["aud"], clientID) {
		return nil, &OIDCError{Message: "the ID token is for another client"}
	}
	exp, hasExp := asOptFloat(claims["exp"])
	if !hasExp || exp < nowSec-oidcClockLeeway {
		return nil, &OIDCError{Message: "the ID token has expired"}
	}
	if nbf, hasNbf := asOptFloat(claims["nbf"]); hasNbf && nbf > nowSec+oidcClockLeeway {
		return nil, &OIDCError{Message: "the ID token is not valid yet"}
	}
	if iat, hasIat := asOptFloat(claims["iat"]); hasIat && iat > nowSec+oidcClockLeeway {
		return nil, &OIDCError{Message: "the ID token was issued in the future"}
	}
	if expectedNonce != "" && stringField(claims, "nonce", "") != expectedNonce {
		return nil, &OIDCError{Message: "the ID token does not answer this sign-in"}
	}
	if stringField(claims, "sub", "") == "" {
		return nil, &OIDCError{Message: "the ID token names no subject"}
	}
	return claims, nil
}

func audienceMatches(aud any, clientID string) bool {
	if clientID == "" {
		return true
	}
	switch v := aud.(type) {
	case string:
		return v == clientID
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == clientID {
				return true
			}
		}
		return false
	default:
		return false
	}
}

type jwkKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Use string `json:"use"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func verifyJWTSignature(ctx context.Context, hc *http.Client, jwksURI, alg, kid, signingInput string, sig []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURI, nil)
	if err != nil {
		return &OIDCError{Message: fmt.Sprintf("invalid jwks_uri: %v", err)}
	}
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return &OIDCError{Message: fmt.Sprintf("fetch JWKS failed: %v", err)}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return &OIDCError{Message: fmt.Sprintf("JWKS endpoint returned HTTP %d", resp.StatusCode)}
	}
	var set struct {
		Keys []jwkKey `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&set); err != nil {
		return &OIDCError{Message: "JWKS endpoint returned invalid JSON"}
	}

	var matched bool
	for _, k := range set.Keys {
		if kid != "" && k.Kid != "" && k.Kid != kid {
			continue
		}
		if k.Alg != "" && k.Alg != alg {
			continue
		}
		switch alg {
		case "RS256", "RS384", "RS512":
			if k.Kty != "RSA" {
				continue
			}
			pub, err := parseRSAPublicJWK(k)
			if err != nil {
				continue
			}
			matched = true
			if verifyRSASig(pub, alg, []byte(signingInput), sig) {
				return nil
			}
		case "ES256", "ES384", "ES512":
			if k.Kty != "EC" {
				continue
			}
			pub, crv, err := parseECPublicJWK(k)
			if err != nil {
				continue
			}
			matched = true
			if verifyECDSARawSig(pub, crv, alg, []byte(signingInput), sig) {
				return nil
			}
		default:
			return &OIDCError{Message: fmt.Sprintf("unsupported JWT signing algorithm %q", alg)}
		}
	}
	if !matched {
		return &OIDCError{Message: "no matching signing key found in JWKS"}
	}
	return &OIDCError{Message: "the ID token's signature could not be verified"}
}

func parseRSAPublicJWK(k jwkKey) (*rsa.PublicKey, error) {
	nb, err := base64.RawURLEncoding.DecodeString(k.N)
	if err != nil {
		return nil, err
	}
	eb, err := base64.RawURLEncoding.DecodeString(k.E)
	if err != nil {
		return nil, err
	}
	e := 0
	for _, b := range eb {
		e = (e << 8) | int(b)
	}
	if e <= 1 {
		return nil, errors.New("invalid RSA exponent")
	}
	return &rsa.PublicKey{
		N: new(big.Int).SetBytes(nb),
		E: e,
	}, nil
}

func verifyRSASig(pub *rsa.PublicKey, alg string, signingInput, sig []byte) bool {
	switch alg {
	case "RS256":
		sum := sha256.Sum256(signingInput)
		return rsa.VerifyPKCS1v15(pub, crypto.SHA256, sum[:], sig) == nil
	case "RS384":
		sum := sha512.Sum384(signingInput)
		return rsa.VerifyPKCS1v15(pub, crypto.SHA384, sum[:], sig) == nil
	case "RS512":
		sum := sha512.Sum512(signingInput)
		return rsa.VerifyPKCS1v15(pub, crypto.SHA512, sum[:], sig) == nil
	default:
		return false
	}
}

func parseECPublicJWK(k jwkKey) (*ecdsa.PublicKey, string, error) {
	var (
		curve     elliptic.Curve
		coordSize int
		crv       = k.Crv
	)
	if crv == "" {
		crv = "P-256"
	}
	switch crv {
	case "P-256":
		curve = elliptic.P256()
		coordSize = 32
	case "P-384":
		curve = elliptic.P384()
		coordSize = 48
	case "P-521":
		curve = elliptic.P521()
		coordSize = 66
	default:
		return nil, "", fmt.Errorf("unsupported EC curve %q", k.Crv)
	}
	xb, err := base64.RawURLEncoding.DecodeString(k.X)
	if err != nil {
		return nil, "", err
	}
	yb, err := base64.RawURLEncoding.DecodeString(k.Y)
	if err != nil {
		return nil, "", err
	}
	if len(xb) > coordSize || len(yb) > coordSize {
		return nil, "", fmt.Errorf("invalid %s coordinate length", crv)
	}
	uncompressed := make([]byte, 1+2*coordSize)
	uncompressed[0] = 0x04
	copy(uncompressed[1+(coordSize-len(xb)):1+coordSize], xb)
	copy(uncompressed[1+coordSize+(coordSize-len(yb)):], yb)
	pub, err := ecdsa.ParseUncompressedPublicKey(curve, uncompressed)
	if err != nil {
		return nil, "", err
	}
	return pub, crv, nil
}

func verifyECDSARawSig(pub *ecdsa.PublicKey, crv, alg string, signingInput, sig []byte) bool {
	switch alg {
	case "ES256":
		if crv != "P-256" || len(sig) != 64 {
			return false
		}
		sum := sha256.Sum256(signingInput)
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		return ecdsa.Verify(pub, sum[:], r, s)
	case "ES384":
		if crv != "P-384" || len(sig) != 96 {
			return false
		}
		sum := sha512.Sum384(signingInput)
		r := new(big.Int).SetBytes(sig[:48])
		s := new(big.Int).SetBytes(sig[48:])
		return ecdsa.Verify(pub, sum[:], r, s)
	case "ES512":
		if crv != "P-521" || len(sig) != 132 {
			return false
		}
		sum := sha512.Sum512(signingInput)
		r := new(big.Int).SetBytes(sig[:66])
		s := new(big.Int).SetBytes(sig[66:])
		return ecdsa.Verify(pub, sum[:], r, s)
	default:
		return false
	}
}

func extractCLIRoleClaims(claims map[string]any, rolesClaim string) []string {
	if len(claims) == 0 {
		return nil
	}
	var names []string
	for part := range strings.SplitSeq(rolesClaim, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" && !slices.Contains(names, trimmed) {
			names = append(names, trimmed)
		}
	}
	if len(names) == 0 {
		names = []string{"groups", "urn:zitadel:iam:org:project:roles"}
	}
	var out []string
	for _, name := range names {
		raw, ok := claims[name]
		if !ok || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case string:
			replaced := strings.ReplaceAll(v, "|", ",")
			for part := range strings.SplitSeq(replaced, ",") {
				if trimmed := strings.TrimSpace(part); trimmed != "" && !slices.Contains(out, trimmed) {
					out = append(out, trimmed)
				}
			}
		case []any:
			for _, item := range v {
				if gs, ok := item.(string); ok {
					if trimmed := strings.TrimSpace(gs); trimmed != "" && !slices.Contains(out, trimmed) {
						out = append(out, trimmed)
					}
				}
			}
		case map[string]any:
			keys := make([]string, 0, len(v))
			for k := range v {
				if trimmed := strings.TrimSpace(k); trimmed != "" {
					keys = append(keys, trimmed)
				}
			}
			slices.Sort(keys)
			for _, k := range keys {
				if !slices.Contains(out, k) {
					out = append(out, k)
				}
			}
		}
	}
	return out
}

func extractCLIOrgIDClaim(claims map[string]any, orgIDClaim string) string {
	if len(claims) == 0 {
		return ""
	}
	var names []string
	for part := range strings.SplitSeq(orgIDClaim, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" && !slices.Contains(names, trimmed) {
			names = append(names, trimmed)
		}
	}
	if len(names) == 0 {
		names = []string{"org_id", "urn:zitadel:iam:user:resourceowner:id"}
	}
	for _, name := range names {
		if val := strings.TrimSpace(stringField(claims, name, "")); val != "" {
			return val
		}
	}
	return ""
}

func asOptFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

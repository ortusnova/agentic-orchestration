package apihttp

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const (
	maxOIDCResponseBytes = 1 << 20 // 1 MiB cap on IdP discovery / JWKS / token responses
	deviceGrantType      = "urn:ietf:params:oauth:grant-type:device_code"
)

// OIDCDiscovery holds the OpenID Provider metadata from
// /.well-known/openid-configuration.
type OIDCDiscovery struct {
	Issuer                      string `json:"issuer"`
	AuthorizationEndpoint       string `json:"authorization_endpoint"`
	TokenEndpoint               string `json:"token_endpoint"`
	JWKSURI                     string `json:"jwks_uri"`
	EndSessionEndpoint          string `json:"end_session_endpoint,omitempty"`
	DeviceAuthorizationEndpoint string `json:"device_authorization_endpoint,omitempty"`
}

type jwksDocument struct {
	Keys []jwkKey `json:"keys"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type parsedJWK struct {
	kid string
	alg string
	kty string
	rsa *rsa.PublicKey
	ec  *ecdsa.PublicKey
	crv string
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

type oidcClient struct {
	cfg *normalizedOIDCConfig
	now func() time.Time

	mu          sync.RWMutex
	discovery   *OIDCDiscovery
	discoveryAt time.Time
	jwks        []parsedJWK
	jwksAt      time.Time
	jwksGen     uint64
}

func newOIDCClient(cfg *normalizedOIDCConfig, now func() time.Time) *oidcClient {
	if now == nil {
		now = time.Now
	}
	return &oidcClient{
		cfg: cfg,
		now: now,
	}
}

// PKCEPair generates a cryptographically random PKCE verifier and its S256 challenge.
func PKCEPair() (verifier, challenge string, err error) {
	verifier, err = randomBase64URL(48)
	if err != nil {
		return "", "", fmt.Errorf("generate pkce verifier: %w", err)
	}
	sum := sha256.Sum256([]byte(verifier))
	challenge = base64.RawURLEncoding.EncodeToString(sum[:])
	return verifier, challenge, nil
}

func (c *oidcClient) Discovery(ctx context.Context) (*OIDCDiscovery, error) {
	c.mu.RLock()
	if c.discovery != nil && c.now().Sub(c.discoveryAt) < c.cfg.discoveryCacheTTL {
		doc := *c.discovery
		c.mu.RUnlock()
		return &doc, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.discovery != nil && c.now().Sub(c.discoveryAt) < c.cfg.discoveryCacheTTL {
		doc := *c.discovery
		return &doc, nil
	}

	discURL := c.cfg.issuer + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, discURL, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("build discovery request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.cfg.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch oidc discovery: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("oidc discovery returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOIDCResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("read oidc discovery: %w", err)
	}

	var doc OIDCDiscovery
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("decode oidc discovery: %w", err)
	}
	if strings.TrimRight(strings.TrimSpace(doc.Issuer), "/") != c.cfg.issuer {
		return nil, errors.New("oidc discovery issuer mismatch")
	}
	if err := validateOIDCDiscoveryEndpoint("jwks_uri", doc.JWKSURI, c.cfg.issuer); err != nil {
		return nil, err
	}
	if strings.TrimSpace(doc.TokenEndpoint) != "" {
		if err := validateOIDCDiscoveryEndpoint("token_endpoint", doc.TokenEndpoint, c.cfg.issuer); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(doc.DeviceAuthorizationEndpoint) != "" {
		if err := validateOIDCDiscoveryEndpoint("device_authorization_endpoint", doc.DeviceAuthorizationEndpoint, c.cfg.issuer); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(doc.AuthorizationEndpoint) != "" {
		if err := validateOIDCDiscoveryEndpoint("authorization_endpoint", doc.AuthorizationEndpoint, c.cfg.issuer); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(doc.EndSessionEndpoint) != "" {
		if err := validateOIDCDiscoveryEndpoint("end_session_endpoint", doc.EndSessionEndpoint, c.cfg.issuer); err != nil {
			return nil, err
		}
	}

	c.discovery = &doc
	c.discoveryAt = c.now()
	copied := doc
	return &copied, nil
}

func (c *oidcClient) AuthorizeURL(ctx context.Context, state, nonce, codeChallenge string) (string, error) {
	doc, err := c.Discovery(ctx)
	if err != nil {
		return "", err
	}
	if err := validateOIDCDiscoveryEndpoint("authorization_endpoint", doc.AuthorizationEndpoint, c.cfg.issuer); err != nil {
		return "", err
	}
	endpoint, err := url.Parse(doc.AuthorizationEndpoint)
	if err != nil {
		return "", fmt.Errorf("invalid authorization_endpoint: %w", err)
	}
	q := endpoint.Query()
	q.Set("response_type", "code")
	q.Set("client_id", c.cfg.clientID)
	q.Set("redirect_uri", c.cfg.redirectURL)
	q.Set("scope", strings.Join(c.cfg.scopes, " "))
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("code_challenge", codeChallenge)
	q.Set("code_challenge_method", "S256")
	endpoint.RawQuery = q.Encode()
	return endpoint.String(), nil
}

func (c *oidcClient) EndSessionURL(ctx context.Context) string {
	doc, err := c.Discovery(ctx)
	if err != nil {
		return ""
	}
	endSession := strings.TrimSpace(doc.EndSessionEndpoint)
	if endSession == "" {
		return ""
	}
	if err := validateOIDCDiscoveryEndpoint("end_session_endpoint", endSession, c.cfg.issuer); err != nil {
		return ""
	}
	return endSession
}

func (c *oidcClient) ExchangeCode(ctx context.Context, code, codeVerifier, expectedNonce string) (map[string]any, error) {
	doc, err := c.Discovery(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateOIDCDiscoveryEndpoint("token_endpoint", doc.TokenEndpoint, c.cfg.issuer); err != nil {
		return nil, err
	}

	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", c.cfg.redirectURL)
	form.Set("client_id", c.cfg.clientID)
	if c.cfg.clientSecret != "" {
		form.Set("client_secret", c.cfg.clientSecret)
	}
	form.Set("code_verifier", codeVerifier)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, doc.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("build token exchange request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := c.cfg.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("exchange authorization code: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("provider refused authorization code (HTTP %d)", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOIDCResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("read token response: %w", err)
	}

	var tokenResp struct {
		IDToken string `json:"id_token"`
	}
	if err := json.Unmarshal(body, &tokenResp); err != nil {
		return nil, fmt.Errorf("decode token response: %w", err)
	}
	if strings.TrimSpace(tokenResp.IDToken) == "" {
		return nil, errors.New("provider returned no id_token")
	}
	return c.ValidateIDToken(ctx, tokenResp.IDToken, expectedNonce)
}

func (c *oidcClient) ValidateIDToken(ctx context.Context, rawJWT, expectedNonce string) (map[string]any, error) {
	if expectedNonce == "" {
		return nil, errors.New("missing expected nonce")
	}
	claims, err := c.verifyJWT(ctx, rawJWT, true)
	if err != nil {
		return nil, err
	}
	gotNonce, _ := claims["nonce"].(string)
	if gotNonce == "" || subtle.ConstantTimeCompare([]byte(gotNonce), []byte(expectedNonce)) != 1 {
		return nil, errors.New("id_token nonce mismatch")
	}
	return claims, nil
}

func (c *oidcClient) ValidateBearerToken(ctx context.Context, rawJWT string) (map[string]any, error) {
	return c.verifyJWT(ctx, rawJWT, false)
}

func (c *oidcClient) principalFromClaims(claims map[string]any, isBrowserLogin bool) domain.Principal {
	iss := strings.TrimRight(strings.TrimSpace(stringClaim(claims, "iss")), "/")
	sub := strings.TrimSpace(stringClaim(claims, "sub"))
	username := strings.TrimSpace(stringClaim(claims, "preferred_username"))
	if username == "" {
		username = sub
	}
	email := strings.TrimSpace(stringClaim(claims, "email"))
	name := strings.TrimSpace(stringClaim(claims, "name"))
	if name == "" {
		name = username
	}
	if name == "" {
		name = email
	}
	if name == "" {
		name = sub
	}

	groups := extractRoleClaims(claims, c.cfg.rolesClaims)
	roles := mapGroupsToRoles(groups, c.cfg.approverGroups, c.cfg.plannerGroups, c.cfg.operatorGroups, "")
	orgID := extractFirstStringClaim(claims, c.cfg.orgIDClaims)
	tenantID := domain.TenantID(extractFirstStringClaim(claims, c.cfg.tenantIDClaims)).Normalized()
	amr := extractStringSliceClaim(claims["amr"])

	method := domain.AuthMethodOIDC
	if !isBrowserLogin && c.isDeviceFlowClaims(claims, amr) {
		method = domain.AuthMethodOIDCDevice
	}

	p, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     iss,
		Subject:    sub,
		Username:   username,
		Email:      email,
		Name:       name,
		UID:        sub,
		OrgID:      orgID,
		Roles:      roles,
		Groups:     groups,
		AuthMethod: method,
		AMR:        amr,
	})
	if err != nil {
		return domain.Principal{}
	}
	return p
}

func (c *oidcClient) isDeviceFlowClaims(claims map[string]any, amr []string) bool {
	grant := strings.ToLower(strings.TrimSpace(stringClaim(claims, "grant_type")))
	if grant == deviceGrantType || grant == "device_code" {
		return true
	}
	for _, a := range amr {
		low := strings.ToLower(strings.TrimSpace(a))
		if low == "device" || low == deviceGrantType || low == "device_code" {
			return true
		}
	}
	if c.cfg.deviceClientID != "" && c.cfg.deviceClientID != c.cfg.clientID {
		if azp := strings.TrimSpace(stringClaim(claims, "azp")); azp == c.cfg.deviceClientID {
			return true
		}
		if cid := strings.TrimSpace(stringClaim(claims, "client_id")); cid == c.cfg.deviceClientID {
			return true
		}
		auds := extractAudiences(claims["aud"])
		if len(auds) == 1 && auds[0] == c.cfg.deviceClientID {
			return true
		}
	}
	return false
}

func (c *oidcClient) verifyJWT(ctx context.Context, rawJWT string, requireClientIDAud bool) (map[string]any, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed jwt")
	}
	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, errors.New("invalid jwt header encoding")
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerRaw, &hdr); err != nil {
		return nil, errors.New("invalid jwt header json")
	}
	if !isSupportedJWTAlg(hdr.Alg) {
		return nil, fmt.Errorf("unsupported jwt algorithm %q", hdr.Alg)
	}

	payloadRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("invalid jwt payload encoding")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sig) == 0 {
		return nil, errors.New("invalid jwt signature encoding")
	}

	signingInput := []byte(parts[0] + "." + parts[1])

	keys, gen, err := c.getJWKS(ctx, false, 0)
	if err != nil {
		return nil, err
	}
	if !verifyWithKeySet(keys, hdr, signingInput, sig) {
		// Key rotation fallback: refresh JWKS once and retry.
		refreshed, _, rerr := c.getJWKS(ctx, true, gen)
		if rerr != nil {
			return nil, fmt.Errorf("jwt signature verification failed (jwks refresh failed: %w)", rerr)
		}
		if !verifyWithKeySet(refreshed, hdr, signingInput, sig) {
			return nil, errors.New("jwt signature verification failed")
		}
	}

	var claims map[string]any
	if err := json.Unmarshal(payloadRaw, &claims); err != nil {
		return nil, errors.New("invalid jwt claims json")
	}

	if err := c.validateClaims(claims, requireClientIDAud); err != nil {
		return nil, err
	}
	return claims, nil
}

func (c *oidcClient) validateClaims(claims map[string]any, requireClientIDAud bool) error {
	now := c.now().UTC()
	skew := c.cfg.clockSkew

	iss := strings.TrimRight(strings.TrimSpace(stringClaim(claims, "iss")), "/")
	if iss != c.cfg.issuer {
		return errors.New("jwt issuer mismatch")
	}

	sub := strings.TrimSpace(stringClaim(claims, "sub"))
	if sub == "" {
		return errors.New("jwt missing sub claim")
	}

	exp, ok := numericClaim(claims["exp"])
	if !ok {
		return errors.New("jwt missing exp claim")
	}
	if float64(now.Unix()) > exp+skew.Seconds() {
		return errors.New("jwt expired")
	}

	if rawNBF, exists := claims["nbf"]; exists && rawNBF != nil {
		nbf, ok := numericClaim(rawNBF)
		if !ok {
			return errors.New("jwt invalid nbf claim")
		}
		if float64(now.Unix())+skew.Seconds() < nbf {
			return errors.New("jwt not valid yet")
		}
	}

	if rawIAT, exists := claims["iat"]; exists && rawIAT != nil {
		iat, ok := numericClaim(rawIAT)
		if !ok {
			return errors.New("jwt invalid iat claim")
		}
		if float64(now.Unix())+skew.Seconds() < iat {
			return errors.New("jwt issued in the future")
		}
	}

	auds := extractAudiences(claims["aud"])
	if requireClientIDAud {
		if !slices.Contains(auds, c.cfg.clientID) {
			return errors.New("id_token audience mismatch")
		}
		if len(auds) > 1 {
			if azp := strings.TrimSpace(stringClaim(claims, "azp")); azp != "" && azp != c.cfg.clientID {
				return errors.New("id_token azp mismatch")
			}
		}
		return nil
	}

	// Bearer JWT audience validation (fail-closed).
	if len(auds) > 0 {
		matched := false
		for _, aud := range auds {
			if _, ok := c.cfg.allowedAudiences[aud]; ok {
				matched = true
				break
			}
		}
		if !matched {
			return errors.New("bearer jwt audience mismatch")
		}
		if len(auds) > 1 {
			if azp := strings.TrimSpace(stringClaim(claims, "azp")); azp != "" {
				if _, ok := c.cfg.allowedAudiences[azp]; !ok {
					return errors.New("bearer jwt azp mismatch")
				}
			}
		}
		return nil
	}

	// Some IdPs issue JWT access tokens with client_id / azp instead of aud.
	if azp := strings.TrimSpace(stringClaim(claims, "azp")); azp != "" {
		if _, ok := c.cfg.allowedAudiences[azp]; ok {
			return nil
		}
	}
	if cid := strings.TrimSpace(stringClaim(claims, "client_id")); cid != "" {
		if _, ok := c.cfg.allowedAudiences[cid]; ok {
			return nil
		}
	}
	return errors.New("bearer jwt missing allowed audience")
}

func (c *oidcClient) getJWKS(ctx context.Context, forceRefresh bool, seenGen uint64) ([]parsedJWK, uint64, error) {
	if !forceRefresh {
		c.mu.RLock()
		if len(c.jwks) > 0 && c.now().Sub(c.jwksAt) < c.cfg.jwksCacheTTL {
			keys := c.jwks
			gen := c.jwksGen
			c.mu.RUnlock()
			return keys, gen, nil
		}
		c.mu.RUnlock()
	}

	doc, err := c.Discovery(ctx)
	if err != nil {
		return nil, 0, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if !forceRefresh && len(c.jwks) > 0 && c.now().Sub(c.jwksAt) < c.cfg.jwksCacheTTL {
		return c.jwks, c.jwksGen, nil
	}
	if forceRefresh && seenGen > 0 && c.jwksGen != seenGen && len(c.jwks) > 0 {
		// Another goroutine already refreshed JWKS since our failed verification.
		return c.jwks, c.jwksGen, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, doc.JWKSURI, http.NoBody)
	if err != nil {
		return nil, 0, fmt.Errorf("build jwks request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.cfg.httpClient.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("fetch jwks: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, 0, fmt.Errorf("jwks endpoint returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOIDCResponseBytes))
	if err != nil {
		return nil, 0, fmt.Errorf("read jwks: %w", err)
	}

	var jwksDoc jwksDocument
	if err := json.Unmarshal(body, &jwksDoc); err != nil {
		return nil, 0, fmt.Errorf("decode jwks: %w", err)
	}

	parsed := make([]parsedJWK, 0, len(jwksDoc.Keys))
	for _, k := range jwksDoc.Keys {
		pk, ok := parseJWK(k)
		if ok {
			parsed = append(parsed, pk)
		}
	}
	if len(parsed) == 0 {
		return nil, 0, errors.New("jwks contains no supported signing keys")
	}

	c.jwks = parsed
	c.jwksAt = c.now()
	c.jwksGen++
	return c.jwks, c.jwksGen, nil
}

func parseJWK(k jwkKey) (parsedJWK, bool) {
	if k.Use != "" && k.Use != "sig" {
		return parsedJWK{}, false
	}
	switch k.Kty {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(nBytes) == 0 {
			return parsedJWK{}, false
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 4 {
			return parsedJWK{}, false
		}
		n := new(big.Int).SetBytes(nBytes)
		if n.BitLen() < 2048 {
			return parsedJWK{}, false
		}
		var e uint64
		for _, b := range eBytes {
			e = (e << 8) | uint64(b)
		}
		if e < 3 || e > math.MaxInt32 {
			return parsedJWK{}, false
		}
		return parsedJWK{
			kid: k.Kid,
			alg: k.Alg,
			kty: "RSA",
			rsa: &rsa.PublicKey{N: n, E: int(e)},
		}, true

	case "EC":
		var (
			curve     elliptic.Curve
			coordSize int
		)
		switch k.Crv {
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
			return parsedJWK{}, false
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(xBytes) == 0 || len(xBytes) > coordSize {
			return parsedJWK{}, false
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil || len(yBytes) == 0 || len(yBytes) > coordSize {
			return parsedJWK{}, false
		}
		uncompressed := make([]byte, 1+2*coordSize)
		uncompressed[0] = 0x04
		copy(uncompressed[1+coordSize-len(xBytes):1+coordSize], xBytes)
		copy(uncompressed[1+2*coordSize-len(yBytes):], yBytes)
		ecPub, err := ecdsa.ParseUncompressedPublicKey(curve, uncompressed)
		if err != nil {
			return parsedJWK{}, false
		}
		return parsedJWK{
			kid: k.Kid,
			alg: k.Alg,
			kty: "EC",
			crv: k.Crv,
			ec:  ecPub,
		}, true

	default:
		return parsedJWK{}, false
	}
}

func isSupportedJWTAlg(alg string) bool {
	switch alg {
	case "RS256", "RS384", "RS512", "ES256", "ES384", "ES512":
		return true
	default:
		return false
	}
}

func verifyWithKeySet(keys []parsedJWK, hdr jwtHeader, signingInput, sig []byte) bool {
	for _, k := range keys {
		if hdr.Kid != "" && k.kid != "" && k.kid != hdr.Kid {
			continue
		}
		if hdr.Kid != "" && k.kid == "" {
			continue
		}
		if k.alg != "" && k.alg != hdr.Alg {
			continue
		}
		if verifySignature(k, hdr.Alg, signingInput, sig) {
			return true
		}
	}
	return false
}

func verifySignature(k parsedJWK, alg string, signingInput, sig []byte) bool {
	switch alg {
	case "RS256":
		if k.rsa == nil {
			return false
		}
		sum := sha256.Sum256(signingInput)
		return rsa.VerifyPKCS1v15(k.rsa, crypto.SHA256, sum[:], sig) == nil
	case "RS384":
		if k.rsa == nil {
			return false
		}
		sum := sha512.Sum384(signingInput)
		return rsa.VerifyPKCS1v15(k.rsa, crypto.SHA384, sum[:], sig) == nil
	case "RS512":
		if k.rsa == nil {
			return false
		}
		sum := sha512.Sum512(signingInput)
		return rsa.VerifyPKCS1v15(k.rsa, crypto.SHA512, sum[:], sig) == nil
	case "ES256":
		if k.ec == nil || k.crv != "P-256" || len(sig) != 64 {
			return false
		}
		sum := sha256.Sum256(signingInput)
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		return ecdsa.Verify(k.ec, sum[:], r, s)
	case "ES384":
		if k.ec == nil || k.crv != "P-384" || len(sig) != 96 {
			return false
		}
		sum := sha512.Sum384(signingInput)
		r := new(big.Int).SetBytes(sig[:48])
		s := new(big.Int).SetBytes(sig[48:])
		return ecdsa.Verify(k.ec, sum[:], r, s)
	case "ES512":
		if k.ec == nil || k.crv != "P-521" || len(sig) != 132 {
			return false
		}
		sum := sha512.Sum512(signingInput)
		r := new(big.Int).SetBytes(sig[:66])
		s := new(big.Int).SetBytes(sig[66:])
		return ecdsa.Verify(k.ec, sum[:], r, s)
	default:
		return false
	}
}

func stringClaim(claims map[string]any, key string) string {
	v, ok := claims[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func numericClaim(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, false
		}
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func extractAudiences(raw any) []string {
	switch v := raw.(type) {
	case string:
		if s := strings.TrimSpace(v); s != "" {
			return []string{s}
		}
		return nil
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, trimmed)
				}
			}
		}
		return out
	case []string:
		out := make([]string, 0, len(v))
		for _, s := range v {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	default:
		return nil
	}
}

func extractStringSliceClaim(raw any) []string {
	switch v := raw.(type) {
	case string:
		return ParseGroupList(v)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" && !slices.Contains(out, trimmed) {
					out = append(out, trimmed)
				}
			}
		}
		return out
	case []string:
		out := make([]string, 0, len(v))
		for _, s := range v {
			if trimmed := strings.TrimSpace(s); trimmed != "" && !slices.Contains(out, trimmed) {
				out = append(out, trimmed)
			}
		}
		return out
	default:
		return nil
	}
}

// extractRoleClaimValues extracts role/group names from either flat string-list
// claims (string, []any, []string) or map-keyed claims such as Zitadel's
// `urn:zitadel:iam:org:project:roles` (`{"role-name": {"org-id": "domain"}}`).
func extractRoleClaimValues(raw any) []string {
	if vals := extractStringSliceClaim(raw); len(vals) > 0 {
		return vals
	}
	m, ok := raw.(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		if trimmed := strings.TrimSpace(k); trimmed != "" && !slices.Contains(out, trimmed) {
			out = append(out, trimmed)
		}
	}
	slices.Sort(out)
	return out
}

func extractRoleClaims(claims map[string]any, claimNames []string) []string {
	var out []string
	for _, name := range claimNames {
		for _, role := range extractRoleClaimValues(claims[name]) {
			if !slices.Contains(out, role) {
				out = append(out, role)
			}
		}
	}
	return out
}

func extractFirstStringClaim(claims map[string]any, claimNames []string) string {
	for _, name := range claimNames {
		if val := strings.TrimSpace(stringClaim(claims, name)); val != "" {
			return val
		}
	}
	return ""
}

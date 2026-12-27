package apihttp

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const (
	sessionHMACDomain = "ao-control-session-v1"
	loginHMACDomain   = "ao-control-oidc-login-v1"
)

type sessionCookiePayload struct {
	TenantID   domain.TenantID   `json:"tenant_id,omitempty"`
	Issuer     string            `json:"iss"`
	Subject    string            `json:"sub"`
	Username   string            `json:"username,omitempty"`
	Email      string            `json:"email,omitempty"`
	Name       string            `json:"name,omitempty"`
	UID        string            `json:"uid,omitempty"`
	OrgID      string            `json:"org_id,omitempty"`
	Roles      []domain.Role     `json:"roles"`
	Groups     []string          `json:"groups,omitempty"`
	AuthMethod domain.AuthMethod `json:"auth_method"`
	AMR        []string          `json:"amr,omitempty"`
	IssuedAt   int64             `json:"iat"`
	ExpiresAt  int64             `json:"exp"`
	Nonce      string            `json:"nonce"`
}

type loginAttemptPayload struct {
	State     string `json:"state"`
	Nonce     string `json:"nonce"`
	Verifier  string `json:"verifier"`
	Next      string `json:"next"`
	IssuedAt  int64  `json:"iat"`
	ExpiresAt int64  `json:"exp"`
}

type cookieSigner struct {
	sessionKey []byte
	loginKey   []byte
	maxAge     time.Duration
	loginAge   time.Duration
	now        func() time.Time
}

func newCookieSigner(secret string, maxAge, loginAge time.Duration, now func() time.Time) *cookieSigner {
	if secret == "" {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	return &cookieSigner{
		sessionKey: deriveSubkey(secret, sessionHMACDomain),
		loginKey:   deriveSubkey(secret, loginHMACDomain),
		maxAge:     maxAge,
		loginAge:   loginAge,
		now:        now,
	}
}

func deriveSubkey(secret, purpose string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(purpose))
	return mac.Sum(nil)
}

func (s *cookieSigner) issueSession(p domain.Principal) (string, error) {
	if s == nil {
		return "", errors.New("session signer not configured")
	}
	if !p.IsAuthenticated() {
		return "", errors.New("cannot issue session for unauthenticated principal")
	}
	nonce, err := randomHex(8)
	if err != nil {
		return "", err
	}
	now := s.now().UTC()
	payload := sessionCookiePayload{
		TenantID:   p.TenantID.Normalized(),
		Issuer:     p.Issuer,
		Subject:    p.Subject,
		Username:   p.Username,
		Email:      p.Email,
		Name:       p.Name,
		UID:        p.UID,
		OrgID:      p.OrgID,
		Roles:      domain.NormalizeRoles(p.Roles),
		Groups:     p.Groups,
		AuthMethod: p.AuthMethod,
		AMR:        p.NormalizedAMR(),
		IssuedAt:   now.Unix(),
		ExpiresAt:  now.Add(s.maxAge).Unix(),
		Nonce:      nonce,
	}
	return signPayload(s.sessionKey, payload)
}

func (s *cookieSigner) verifySession(token string) (domain.Principal, bool) {
	if s == nil || strings.TrimSpace(token) == "" {
		return domain.Principal{}, false
	}
	var payload sessionCookiePayload
	if !verifySignedPayload(s.sessionKey, token, &payload) {
		return domain.Principal{}, false
	}
	now := s.now().UTC().Unix()
	if payload.ExpiresAt <= now {
		return domain.Principal{}, false
	}
	if payload.IssuedAt > now+60 {
		return domain.Principal{}, false
	}
	if payload.AuthMethod != domain.AuthMethodLocalScrypt && payload.AuthMethod != domain.AuthMethodOIDC {
		return domain.Principal{}, false
	}
	p, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   payload.TenantID.Normalized(),
		Issuer:     strings.TrimSpace(payload.Issuer),
		Subject:    strings.TrimSpace(payload.Subject),
		Username:   strings.TrimSpace(payload.Username),
		Email:      strings.TrimSpace(payload.Email),
		Name:       strings.TrimSpace(payload.Name),
		UID:        strings.TrimSpace(payload.UID),
		OrgID:      strings.TrimSpace(payload.OrgID),
		Roles:      domain.NormalizeRoles(payload.Roles),
		Groups:     payload.Groups,
		AuthMethod: payload.AuthMethod,
		AMR:        payload.AMR,
	})
	if err != nil || !p.IsAuthenticated() {
		return domain.Principal{}, false
	}
	return p, true
}

func (s *cookieSigner) issueLogin(attempt loginAttemptPayload) (string, error) {
	if s == nil {
		return "", errors.New("session signer not configured")
	}
	now := s.now().UTC()
	attempt.Next = SafeNext(attempt.Next)
	attempt.IssuedAt = now.Unix()
	attempt.ExpiresAt = now.Add(s.loginAge).Unix()
	return signPayload(s.loginKey, attempt)
}

func (s *cookieSigner) verifyLogin(token string) (loginAttemptPayload, bool) {
	if s == nil || strings.TrimSpace(token) == "" {
		return loginAttemptPayload{}, false
	}
	var payload loginAttemptPayload
	if !verifySignedPayload(s.loginKey, token, &payload) {
		return loginAttemptPayload{}, false
	}
	now := s.now().UTC().Unix()
	if payload.ExpiresAt <= now || payload.IssuedAt > now+60 {
		return loginAttemptPayload{}, false
	}
	if payload.State == "" || payload.Nonce == "" || payload.Verifier == "" {
		return loginAttemptPayload{}, false
	}
	payload.Next = SafeNext(payload.Next)
	return payload, true
}

func signPayload(key []byte, v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(encoded))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return encoded + "." + sig, nil
}

func verifySignedPayload(key []byte, token string, out any) bool {
	encoded, sigB64, ok := strings.Cut(token, ".")
	if !ok || encoded == "" || sigB64 == "" || strings.Contains(sigB64, ".") {
		return false
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(encoded))
	wantSig := mac.Sum(nil)
	if !hmac.Equal(gotSig, wantSig) {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return false
	}
	return json.Unmarshal(raw, out) == nil
}

func randomHex(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func randomBase64URL(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// SafeNext sanitizes a post-login redirect target so it can only point to a
// relative path on this origin, preventing open redirects.
func SafeNext(path string) string {
	if path == "" || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") {
		return "/"
	}
	if strings.ContainsAny(path, "\\\r\n\t") {
		return "/"
	}
	for i := range len(path) {
		if path[i] < 0x20 || path[i] == 0x7f {
			return "/"
		}
	}
	parsed, err := url.Parse(path)
	if err != nil || parsed.Scheme != "" || parsed.Host != "" || parsed.Opaque != "" {
		return "/"
	}
	return path
}

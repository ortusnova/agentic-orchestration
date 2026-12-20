package aocli

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func signTestRS256JWT(t *testing.T, priv *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdrBytes, err := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid})
	if err != nil {
		t.Fatalf("marshal header: %v", err)
	}
	payBytes, err := json.Marshal(claims)
	if err != nil {
		t.Fatalf("marshal claims: %v", err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func rsaPublicJWK(pub *rsa.PublicKey, kid string) map[string]any {
	eBytes := big.NewInt(int64(pub.E)).Bytes()
	return map[string]any{
		"kty": "RSA",
		"kid": kid,
		"alg": "RS256",
		"use": "sig",
		"n":   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(eBytes),
	}
}

func TestRunOIDCDeviceLoginFlowWithJWKSAndSlowDown(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	fixedNow := time.Unix(1_750_000_000, 0)
	var polls atomic.Int32
	var srvURL string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                        srvURL,
				"authorization_endpoint":        srvURL + "/authorize",
				"token_endpoint":                srvURL + "/token",
				"device_authorization_endpoint": srvURL + "/device",
				"jwks_uri":                      srvURL + "/jwks",
			})
		case "/jwks":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []any{rsaPublicJWK(&priv.PublicKey, "key-1")},
			})
		case "/device":
			if err := r.ParseForm(); err != nil {
				t.Fatalf("parse device form: %v", err)
			}
			if r.Form.Get("client_id") != "ao-cli" {
				t.Fatalf("unexpected client_id: %q", r.Form.Get("client_id"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"device_code":               "dev-code-123",
				"user_code":                 "ABCD-EFGH",
				"verification_uri":          srvURL + "/verify",
				"verification_uri_complete": srvURL + "/verify?user_code=ABCD-EFGH",
				"expires_in":                300,
				"interval":                  1,
			})
		case "/token":
			n := polls.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "authorization_pending"})
				return
			}
			if n == 2 {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "slow_down"})
				return
			}
			idTok := signTestRS256JWT(t, priv, "key-1", map[string]any{
				"iss":                srvURL,
				"aud":                "ao-cli",
				"sub":                "sub-42",
				"preferred_username": "operator-alice",
				"email":              "alice@example.com",
				"groups":             []string{"operators", "approvers"},
				"iat":                fixedNow.Unix(),
				"exp":                fixedNow.Add(1 * time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id_token":     idTok,
				"access_token": "acc-42",
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	credsPath := filepath.Join(t.TempDir(), "ao", "credentials.json")
	var stderr bytes.Buffer
	var sleepDurations []time.Duration

	creds, err := RunOIDCDeviceLogin(context.Background(), LoginOptions{
		Issuer:          srv.URL,
		ClientID:        "ao-cli",
		Scopes:          "openid profile email groups",
		CredentialsPath: credsPath,
		HTTPClient:      srv.Client(),
		Now:             func() time.Time { return fixedNow },
		Sleep: func(_ context.Context, d time.Duration) error {
			sleepDurations = append(sleepDurations, d)
			return nil
		},
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatalf("RunOIDCDeviceLogin: %v", err)
	}
	if creds.Flow != "device" || creds.Username != "operator-alice" || len(creds.Groups) != 2 {
		t.Fatalf("unexpected credentials: %+v", creds)
	}
	if len(sleepDurations) != 2 || sleepDurations[0] != 1*time.Second || sleepDurations[1] != 6*time.Second {
		t.Fatalf("expected backoff sleeps [1s, 6s] after slow_down, got %v", sleepDurations)
	}
	if !strings.Contains(stderr.String(), "ABCD-EFGH") {
		t.Fatalf("expected user code printed to stderr, got %q", stderr.String())
	}

	info, err := os.Stat(credsPath)
	if err != nil {
		t.Fatalf("stat creds: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 perms, got %o", info.Mode().Perm())
	}
}

func TestRunOIDCPKCELoginFlow(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	fixedNow := time.Unix(1_750_000_000, 0)
	var srvURL string
	var capturedNonce string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                 srvURL,
				"authorization_endpoint": srvURL + "/authorize",
				"token_endpoint":         srvURL + "/token",
				"jwks_uri":               srvURL + "/jwks",
			})
		case "/jwks":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []any{rsaPublicJWK(&priv.PublicKey, "pkce-key")},
			})
		case "/token":
			if err := r.ParseForm(); err != nil {
				t.Fatalf("parse form: %v", err)
			}
			if r.Form.Get("grant_type") != "authorization_code" || r.Form.Get("code") != "auth-code-99" {
				t.Fatalf("unexpected token exchange form: %v", r.Form)
			}
			idTok := signTestRS256JWT(t, priv, "pkce-key", map[string]any{
				"iss":                srvURL,
				"aud":                "ao-cli",
				"sub":                "sub-pkce",
				"preferred_username": "pkce-user",
				"nonce":              capturedNonce,
				"iat":                fixedNow.Unix(),
				"exp":                fixedNow.Add(1 * time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id_token":   idTok,
				"token_type": "Bearer",
				"expires_in": 3600,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	credsPath := filepath.Join(t.TempDir(), "credentials.json")
	var stderr bytes.Buffer

	creds, err := RunOIDCPKCELogin(context.Background(), LoginOptions{
		Issuer:          srv.URL,
		ClientID:        "ao-cli",
		CredentialsPath: credsPath,
		HTTPClient:      srv.Client(),
		Now:             func() time.Time { return fixedNow },
		Stderr:          &stderr,
		AuthorizeCallback: func(_ context.Context, authURL string) (string, string, error) {
			u, err := url.Parse(authURL)
			if err != nil {
				return "", "", err
			}
			capturedNonce = u.Query().Get("nonce")
			return "auth-code-99", u.Query().Get("state"), nil
		},
	})
	if err != nil {
		t.Fatalf("RunOIDCPKCELogin: %v", err)
	}
	if creds.Flow != "pkce" || creds.Username != "pkce-user" {
		t.Fatalf("unexpected pkce creds: %+v", creds)
	}
}

func TestRunOIDCDeviceLoginZitadelRolesOrgIDAndConsentDenial(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	fixedNow := time.Unix(1_750_000_000, 0)

	var gotScope string
	polls := 0
	var srvURL string
	denyMode := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                        srvURL,
				"token_endpoint":                srvURL + "/oauth/v2/token",
				"device_authorization_endpoint": srvURL + "/oauth/v2/device_authorization",
				"jwks_uri":                      srvURL + "/oauth/v2/keys",
			})
		case "/oauth/v2/keys":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []map[string]any{{
					"kty": "RSA",
					"kid": "zitadel-k1",
					"alg": "RS256",
					"use": "sig",
					"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
					"e":   base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 0x01}),
				}},
			})
		case "/oauth/v2/device_authorization":
			_ = r.ParseForm()
			gotScope = r.FormValue("scope")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"device_code":               "zitadel-dev-code",
				"user_code":                 "ABCD-EFGH",
				"verification_uri":          srvURL + "/ui/v2/login/device",
				"verification_uri_complete": srvURL + "/ui/v2/login/device?user_code=ABCD-EFGH",
				"expires_in":                300,
				"interval":                  0.01,
			})
		case "/oauth/v2/token":
			polls++
			if denyMode {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error":             "access_denied",
					"error_description": "user denied device consent",
				})
				return
			}
			if polls == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "authorization_pending"})
				return
			}
			idTok := signTestRS256JWT(t, priv, "zitadel-k1", map[string]any{
				"iss":                srvURL,
				"sub":                "301293847102938471",
				"aud":                []string{"zitadel-cli", "zitadel-proj-1"},
				"azp":                "zitadel-cli",
				"preferred_username": "maya@acme.example",
				"email":              "maya@acme.example",
				"urn:zitadel:iam:org:project:roles": map[string]any{
					"ao-operators": map[string]any{"org-acme": "acme.example"},
					"ao-approvers": map[string]any{"org-acme": "acme.example"},
				},
				"urn:zitadel:iam:user:resourceowner:id": "org-acme",
				"exp":                                   fixedNow.Add(time.Hour).Unix(),
				"iat":                                   fixedNow.Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "opaque-zitadel-access-token",
				"id_token":     idTok,
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	credsPath := filepath.Join(t.TempDir(), "credentials.json")
	var stderr bytes.Buffer
	creds, err := RunOIDCDeviceLogin(context.Background(), LoginOptions{
		Issuer:          srvURL,
		ClientID:        "zitadel-cli",
		Scopes:          "openid profile email urn:zitadel:iam:org:project:roles urn:zitadel:iam:user:resourceowner",
		RolesClaim:      "urn:zitadel:iam:org:project:roles",
		OrgIDClaim:      "urn:zitadel:iam:user:resourceowner:id",
		CredentialsPath: credsPath,
		HTTPClient:      srv.Client(),
		Now:             func() time.Time { return fixedNow },
		Sleep:           func(context.Context, time.Duration) error { return nil },
		Stderr:          &stderr,
	})
	if err != nil {
		t.Fatalf("RunOIDCDeviceLogin (Zitadel): %v", err)
	}
	if !strings.Contains(gotScope, "urn:zitadel:iam:org:project:roles") {
		t.Fatalf("expected Zitadel role scope sent, got %q", gotScope)
	}
	if creds.OrgID != "org-acme" {
		t.Fatalf("expected org_id=org-acme, got %+v", creds)
	}
	if len(creds.Groups) != 2 || creds.Groups[0] != "ao-approvers" || creds.Groups[1] != "ao-operators" {
		t.Fatalf("expected sorted Zitadel role keys [ao-approvers ao-operators], got %v", creds.Groups)
	}
	summary := creds.SafeSummary(credsPath)
	if summary["org_id"] != "org-acme" {
		t.Fatalf("expected SafeSummary org_id=org-acme, got %+v", summary)
	}
	// LoadStoredToken prefers id_token (JWT) over opaque access_token.
	tok := LoadStoredToken(func(string) string { return "" }, credsPath, fixedNow)
	if tok != creds.IDToken {
		t.Fatalf("expected LoadStoredToken to prefer id_token over opaque access_token")
	}

	// Explicit consent denial (Zitadel v4.19.5+) surfaces error_description without saving.
	denyMode = true
	denyPath := filepath.Join(t.TempDir(), "denied.json")
	_, err = RunOIDCDeviceLogin(context.Background(), LoginOptions{
		Issuer:          srvURL,
		ClientID:        "zitadel-cli",
		CredentialsPath: denyPath,
		HTTPClient:      srv.Client(),
		Now:             func() time.Time { return fixedNow },
		Sleep:           func(context.Context, time.Duration) error { return nil },
	})
	if err == nil || !strings.Contains(err.Error(), "access_denied") || !strings.Contains(err.Error(), "user denied device consent") {
		t.Fatalf("expected access_denied with description, got %v", err)
	}
	if _, statErr := os.Stat(denyPath); !os.IsNotExist(statErr) {
		t.Fatalf("denied login must not persist credentials file")
	}
}

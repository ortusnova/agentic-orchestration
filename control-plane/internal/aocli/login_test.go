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

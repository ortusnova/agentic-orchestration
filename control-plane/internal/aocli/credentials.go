package aocli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Credentials represents persisted OIDC or bearer credentials stored at
// ~/.config/ao/credentials.json with owner-only (0600) permissions.
type Credentials struct {
	Flow            string   `json:"flow"`
	Issuer          string   `json:"issuer"`
	ClientID        string   `json:"client_id"`
	TokenEndpoint   string   `json:"token_endpoint,omitempty"`
	JWKSURI         string   `json:"jwks_uri,omitempty"`
	IDToken         string   `json:"id_token"`
	AccessToken     string   `json:"access_token"`
	RefreshToken    string   `json:"refresh_token"`
	TokenType       string   `json:"token_type"`
	Sub             string   `json:"sub"`
	Username        string   `json:"username"`
	Email           string   `json:"email"`
	OrgID           string   `json:"org_id,omitempty"`
	Groups          []string `json:"groups"`
	ExpiresAt       float64  `json:"expires_at"`
	SavedAt         float64  `json:"saved_at"`
	ControlPlaneURL string   `json:"url,omitempty"`
}

// credentialsWire is the explicit on-disk JSON representation used strictly by
// SaveCredentials and LoadCredentials so accidental json.Marshal/fmt/slog on
// Credentials never leaks raw OIDC tokens.
type credentialsWire struct {
	Flow            string   `json:"flow"`
	Issuer          string   `json:"issuer"`
	ClientID        string   `json:"client_id"`
	TokenEndpoint   string   `json:"token_endpoint,omitempty"`
	JWKSURI         string   `json:"jwks_uri,omitempty"`
	IDToken         string   `json:"id_token"`
	AccessToken     string   `json:"access_token"`
	RefreshToken    string   `json:"refresh_token"`
	TokenType       string   `json:"token_type"`
	Sub             string   `json:"sub"`
	Username        string   `json:"username"`
	Email           string   `json:"email"`
	OrgID           string   `json:"org_id,omitempty"`
	Groups          []string `json:"groups"`
	ExpiresAt       float64  `json:"expires_at"`
	SavedAt         float64  `json:"saved_at"`
	ControlPlaneURL string   `json:"url,omitempty"`
}

func (c Credentials) toWire() credentialsWire {
	w := credentialsWire(c)
	if w.Groups == nil {
		w.Groups = []string{}
	}
	return w
}

func (w credentialsWire) toCredentials() Credentials {
	return Credentials(w)
}

func redactTokenPresence(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return secret.Redacted
}

// String implements fmt.Stringer returning a redacted summary that never leaks
// ID, access, or refresh tokens.
func (c Credentials) String() string {
	return fmt.Sprintf(
		"Credentials{flow:%q issuer:%q username:%q sub:%q org_id:%q id_token:%s access_token:%s refresh_token:%s}",
		c.Flow,
		c.Issuer,
		c.Username,
		c.Sub,
		c.OrgID,
		redactTokenPresence(c.IDToken),
		redactTokenPresence(c.AccessToken),
		redactTokenPresence(c.RefreshToken),
	)
}

// GoString implements fmt.GoStringer returning the same redacted summary so
// %#v formatting never leaks raw tokens.
func (c Credentials) GoString() string {
	return c.String()
}

// LogValue implements slog.LogValuer returning structured non-secret metadata
// with all token fields redacted.
func (c Credentials) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("flow", c.Flow),
		slog.String("issuer", c.Issuer),
		slog.String("username", c.Username),
		slog.String("sub", c.Sub),
		slog.String("org_id", c.OrgID),
		slog.String("id_token", redactTokenPresence(c.IDToken)),
		slog.String("access_token", redactTokenPresence(c.AccessToken)),
		slog.String("refresh_token", redactTokenPresence(c.RefreshToken)),
	)
}

// MarshalJSON redacts token fields if Credentials is accidentally marshaled
// directly; SaveCredentials uses an explicit disk wire DTO.
func (c Credentials) MarshalJSON() ([]byte, error) {
	redacted := c.toWire()
	redacted.IDToken = redactTokenPresence(redacted.IDToken)
	redacted.AccessToken = redactTokenPresence(redacted.AccessToken)
	redacted.RefreshToken = redactTokenPresence(redacted.RefreshToken)
	// #nosec G117 -- all token fields are explicitly replaced with [REDACTED] above
	return json.Marshal(redacted)
}

// IsExpired reports whether the stored credential has an explicit expiry at or
// before now.
func (c Credentials) IsExpired(now time.Time) bool {
	return c.ExpiresAt > 0 && c.ExpiresAt <= float64(now.Unix())
}

// SafeSummary returns a credential summary with all token secrets stripped.
// Callers with a clock (such as `ao login --status`) should use SafeSummaryAt
// to evaluate token expiry accurately.
func (c Credentials) SafeSummary(credsPath string) map[string]any {
	return c.SafeSummaryAt(credsPath, time.Time{})
}

// SafeSummaryAt returns a credential summary evaluated at now with all token
// secrets stripped. When now is non-zero, expired credentials are reported
// with authenticated=false and expired=true.
func (c Credentials) SafeSummaryAt(credsPath string, now time.Time) map[string]any {
	hasToken := strings.TrimSpace(c.IDToken) != "" || strings.TrimSpace(c.AccessToken) != ""
	expired := !now.IsZero() && c.IsExpired(now)
	authenticated := hasToken && !expired
	groups := c.Groups
	if groups == nil {
		groups = []string{}
	}
	out := map[string]any{
		"authenticated":    authenticated,
		"expired":          expired,
		"flow":             c.Flow,
		"issuer":           c.Issuer,
		"client_id":        c.ClientID,
		"token_type":       c.TokenType,
		"sub":              c.Sub,
		"username":         c.Username,
		"email":            c.Email,
		"groups":           groups,
		"expires_at":       c.ExpiresAt,
		"saved_at":         c.SavedAt,
		"credentials_file": credsPath,
	}
	if c.OrgID != "" {
		out["org_id"] = c.OrgID
	}
	if c.ControlPlaneURL != "" {
		out["url"] = c.ControlPlaneURL
	}
	return out
}

// ExpandHome expands a leading "~" or "~/" path prefix using the provided env
// lookup (falling back to os.UserHomeDir).
func ExpandHome(p string, getenv func(string) string) string {
	p = strings.TrimSpace(p)
	if p == "" || p[0] != '~' {
		return p
	}
	if p != "~" && !strings.HasPrefix(p, "~/") {
		return p
	}
	home := ""
	if getenv != nil {
		home = strings.TrimSpace(getenv("HOME"))
	}
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	if home == "" {
		return p
	}
	if p == "~" {
		return home
	}
	return filepath.Join(home, p[2:])
}

// DefaultCredentialsPath resolves the default credentials file path using
// AO_CREDENTIALS_FILE, XDG_CONFIG_HOME, or ~/.config/ao/credentials.json.
func DefaultCredentialsPath(getenv func(string) string) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	if override := strings.TrimSpace(getenv("AO_CREDENTIALS_FILE")); override != "" {
		return ExpandHome(override, getenv)
	}
	if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(ExpandHome(xdg, getenv), "ao", "credentials.json")
	}
	home := strings.TrimSpace(getenv("HOME"))
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	return filepath.Join(home, ".config", "ao", "credentials.json")
}

// SaveCredentials atomically writes credentials to path with 0700 parent
// directory and 0600 file permissions.
func SaveCredentials(path string, creds Credentials) error {
	cleanPath := filepath.Clean(path)
	dir := filepath.Dir(cleanPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create credentials directory: %w", err)
	}
	// #nosec G302 -- directory requires execute bit (0700) for owner traversal
	_ = os.Chmod(dir, 0o700)

	// #nosec G117 -- persisting operator OIDC credentials to an owner-only 0600 file via dedicated wire DTO
	raw, err := json.MarshalIndent(creds.toWire(), "", "  ")
	if err != nil {
		return fmt.Errorf("marshal credentials: %w", err)
	}
	raw = append(raw, '\n')

	tmpFile, err := os.CreateTemp(dir, ".credentials-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp credentials file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("chmod temp credentials file: %w", err)
	}
	if _, err := tmpFile.Write(raw); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp credentials file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("sync temp credentials file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp credentials file: %w", err)
	}
	if err := os.Rename(tmpPath, cleanPath); err != nil {
		return fmt.Errorf("replace credentials file: %w", err)
	}
	cleanup = false
	_ = os.Chmod(cleanPath, 0o600)
	return nil
}

// LoadCredentials reads credentials from path, returning zero value and false if
// the file is missing or unreadable.
func LoadCredentials(path string) (Credentials, bool) {
	if strings.TrimSpace(path) == "" {
		return Credentials{}, false
	}
	// #nosec G304 -- credentials path is explicitly configured by the operator
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return Credentials{}, false
	}
	var wire credentialsWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return Credentials{}, false
	}
	return wire.toCredentials(), true
}

// RemoveCredentials deletes stored credentials at path (idempotent if missing).
func RemoveCredentials(path string) (bool, error) {
	if strings.TrimSpace(path) == "" {
		return false, nil
	}
	err := os.Remove(filepath.Clean(path))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// LoadStoredToken returns a non-expired bearer token from ao credentials
// storage, preferring id_token over access_token.
func LoadStoredToken(getenv func(string) string, credentialsFile string, now time.Time) string {
	path := resolveCredentialsPath(getenv, credentialsFile)
	creds, ok := LoadCredentials(path)
	if !ok {
		return ""
	}
	if creds.IsExpired(now) {
		return ""
	}
	return preferredToken(creds)
}

// LoadOrRefreshStoredToken returns a valid bearer token from ao credentials
// storage, automatically exchanging refresh_token at token_endpoint and
// persisting refreshed credentials when the stored access/ID token has expired.
func LoadOrRefreshStoredToken(ctx context.Context, hc *http.Client, getenv func(string) string, credentialsFile string, nowFn func() time.Time) string {
	if nowFn == nil {
		nowFn = time.Now
	}
	path := resolveCredentialsPath(getenv, credentialsFile)
	creds, ok := LoadCredentials(path)
	if !ok {
		return ""
	}
	now := nowFn()
	if !creds.IsExpired(now) {
		return preferredToken(creds)
	}
	if strings.TrimSpace(creds.RefreshToken) == "" {
		return ""
	}
	if strings.TrimSpace(creds.TokenEndpoint) == "" && strings.TrimSpace(creds.Issuer) == "" {
		return ""
	}
	refreshed, err := RefreshStoredCredentials(ctx, hc, path, creds, nowFn)
	if err != nil {
		return ""
	}
	return preferredToken(refreshed)
}

func resolveCredentialsPath(getenv func(string) string, credentialsFile string) string {
	if strings.TrimSpace(credentialsFile) != "" {
		return ExpandHome(credentialsFile, getenv)
	}
	return DefaultCredentialsPath(getenv)
}

func preferredToken(creds Credentials) string {
	if tok := strings.TrimSpace(creds.IDToken); tok != "" {
		return tok
	}
	return strings.TrimSpace(creds.AccessToken)
}

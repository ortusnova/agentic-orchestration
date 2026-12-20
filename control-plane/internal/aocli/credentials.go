package aocli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Credentials represents persisted OIDC or bearer credentials stored at
// ~/.config/ao/credentials.json with owner-only (0600) permissions.
type Credentials struct {
	Flow            string   `json:"flow"`
	Issuer          string   `json:"issuer"`
	ClientID        string   `json:"client_id"`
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

// SafeSummary returns a credential summary with all token secrets stripped.
func (c Credentials) SafeSummary(credsPath string) map[string]any {
	authenticated := strings.TrimSpace(c.IDToken) != "" || strings.TrimSpace(c.AccessToken) != ""
	groups := c.Groups
	if groups == nil {
		groups = []string{}
	}
	out := map[string]any{
		"authenticated":    authenticated,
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

	if creds.Groups == nil {
		creds.Groups = []string{}
	}
	// #nosec G117 -- persisting operator OIDC credentials to an owner-only 0600 file
	raw, err := json.MarshalIndent(creds, "", "  ")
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
	var creds Credentials
	if err := json.Unmarshal(data, &creds); err != nil {
		return Credentials{}, false
	}
	return creds, true
}

// LoadStoredToken returns a non-expired bearer token from ao credentials
// storage, preferring id_token over access_token.
func LoadStoredToken(getenv func(string) string, credentialsFile string, now time.Time) string {
	path := DefaultCredentialsPath(getenv)
	if strings.TrimSpace(credentialsFile) != "" {
		path = ExpandHome(credentialsFile, getenv)
	}
	creds, ok := LoadCredentials(path)
	if !ok {
		return ""
	}
	if creds.ExpiresAt > 0 && creds.ExpiresAt <= float64(now.Unix()) {
		return ""
	}
	if tok := strings.TrimSpace(creds.IDToken); tok != "" {
		return tok
	}
	return strings.TrimSpace(creds.AccessToken)
}

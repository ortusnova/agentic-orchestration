package acpgateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// DefaultOpenBaoMount is the default OpenBao KV v2 mount name.
	DefaultOpenBaoMount = "secret"

	// DefaultOpenBaoPathPrefix is the default KV path prefix under Mount:
	// users/<uid>/<provider>.
	DefaultOpenBaoPathPrefix = "users"

	maxOpenBaoBodyBytes      = 1 << 20
	maxHydratedFileBytes     = 2 << 20
	maxHydratedFilesPerCred  = 64
	base64FileEncodingPrefix = "base64:"
)

var (
	// ErrOpenBaoNotConfigured is returned when personal credential hydration is
	// requested without OpenBao configured.
	ErrOpenBaoNotConfigured = errors.New("acp-gateway openbao: credential store not configured")
	// ErrOpenBaoNotFound is returned when users/<uid>/<provider> does not exist.
	ErrOpenBaoNotFound = errors.New("acp-gateway openbao: user credential not found")
	// ErrOpenBaoCASConflict is returned when a versioned write-back fails CAS
	// because another replica updated the credential concurrently.
	ErrOpenBaoCASConflict = errors.New("acp-gateway openbao: versioned write-back CAS conflict")
	// ErrInvalidCredentialInput is returned when a credential custody payload
	// fails validation (bad path, reserved env var, empty payload, or size cap).
	ErrInvalidCredentialInput = errors.New("acp-gateway openbao: invalid credential input")
)

// OpenBaoConfig configures OpenBao KV v2 per-user credential hydration into
// pod-local emptyDir storage (eliminating single-pod RWO PVC bottlenecks).
type OpenBaoConfig struct {
	Addr             string
	TokenFile        string
	Token            secret.Secret // tests only; never parsed from JSON config
	Mount            string
	PathPrefix       string
	Namespace        string
	CAFile           string
	AllowHTTP        bool
	HydrationBaseDir string
	HTTPClient       *http.Client
}

// Validate validates OpenBaoConfig fail-closed. An empty Addr returns nil
// (OpenBao disabled).
func (c OpenBaoConfig) Validate() error {
	addr := strings.TrimSpace(c.Addr)
	if addr == "" {
		return nil
	}
	u, err := url.Parse(addr)
	if err != nil || u.Host == "" || u.User != nil {
		return fmt.Errorf("acp-gateway openbao: invalid addr %q", c.Addr)
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !c.AllowHTTP {
			return fmt.Errorf("acp-gateway openbao: plain http:// addr %q requires allow_http_openbao", c.Addr)
		}
	default:
		return fmt.Errorf("acp-gateway openbao: unsupported scheme %q in %q", u.Scheme, c.Addr)
	}
	if strings.TrimSpace(c.Token.Expose()) == "" && strings.TrimSpace(c.TokenFile) == "" {
		return errors.New("acp-gateway openbao: openbao_token_file is required when openbao_addr is set")
	}
	return nil
}

// Enabled reports whether OpenBao per-user credential hydration is configured.
func (c OpenBaoConfig) Enabled() bool {
	return strings.TrimSpace(c.Addr) != ""
}

// ProviderCredentialRecord describes a user's personal provider credential
// submission for per-user custody in OpenBao KV v2.
type ProviderCredentialRecord struct {
	TenantID        string
	UID             string
	Provider        string
	Credential      secret.Secret     // raw API key, OAuth token, or JSON credential blob (never logged or echoed)
	Account         string            // optional non-secret account label
	OptInAutonomous bool              // whether autonomous delegation is permitted
	Scopes          []string          // optional non-secret OAuth/provider scopes
	Files           map[string]string // optional relative credential files
	Env             map[string]string // optional non-reserved env vars
}

// ProviderCredentialReceipt is the non-secret custody receipt returned after
// storing a user's provider credential. It never contains credential bytes.
type ProviderCredentialReceipt struct {
	Status          string   `json:"status"`
	TenantID        string   `json:"tenant_id,omitempty"`
	Principal       string   `json:"principal"`
	UID             string   `json:"uid"`
	Provider        string   `json:"provider"`
	Account         string   `json:"account,omitempty"`
	OptInAutonomous bool     `json:"opt_in_autonomous"`
	Scopes          []string `json:"scopes,omitempty"`
	Version         int      `json:"version,omitempty"`
}

// ProviderSecretCustodian stores and revokes per-user personal provider
// credentials in an isolated secret store (OpenBao KV v2 in production).
type ProviderSecretCustodian interface {
	StoreProviderCredential(ctx context.Context, rec ProviderCredentialRecord) (ProviderCredentialReceipt, error)
	RevokeProviderCredential(ctx context.Context, uid, provider string) error
}

// TenantProviderSecretCustodian extends ProviderSecretCustodian with explicit
// tenant-scoped revocation so distinct tenants sharing a UID never collide.
type TenantProviderSecretCustodian interface {
	ProviderSecretCustodian
	RevokeProviderCredentialForTenant(ctx context.Context, tenantID, uid, provider string) error
}

// OpenBaoCredentialMetadata is the non-secret summary returned when checking
// whether a user has a credential and whether autonomous delegation is opted in.
type OpenBaoCredentialMetadata struct {
	TenantID string
	UID      string
	Provider string
	Version  int
	OptIn    DelegationOptIn
}

// HydratedCredential holds the pod-local emptyDir directory and OpenBao KV v2
// version state for one active (tenant, user, provider) acp-sub process.
type HydratedCredential struct {
	TenantID   string
	UID        string
	Provider   string
	Dir        string
	HomeDir    string
	AppDataDir string
	GeminiDir  string
	Env        map[string]string
	OptIn      DelegationOptIn

	mu         sync.Mutex
	version    int
	fileHashes map[string][sha256.Size]byte
	rawFields  map[string]any
	cleaned    bool
}

// Version returns the latest synced OpenBao KV v2 version for this credential.
func (h *HydratedCredential) Version() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.version
}

// Cleanup deletes the pod-local emptyDir credential directory and zeros
// in-memory env secrets. Safe to call multiple times.
func (h *HydratedCredential) Cleanup() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.cleaned {
		h.mu.Unlock()
		return nil
	}
	h.cleaned = true
	dir := h.Dir
	clear(h.Env)
	clear(h.rawFields)
	clear(h.fileHashes)
	h.mu.Unlock()
	if dir != "" {
		return os.RemoveAll(dir)
	}
	return nil
}

// OpenBaoCredentialStore hydrates per-user credentials from OpenBao KV v2
// (users/<uid>/<provider>) into isolated pod-local emptyDir directories and
// performs versioned (CAS) refresh write-back.
type OpenBaoCredentialStore struct {
	cfg    OpenBaoConfig
	client *http.Client
	log    *slog.Logger
}

// NewOpenBaoCredentialStore validates cfg and initializes an OpenBao client.
// If cfg.Addr is empty, returns (nil, nil).
func NewOpenBaoCredentialStore(cfg OpenBaoConfig, log *slog.Logger) (*OpenBaoCredentialStore, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	cfg.Addr = strings.TrimRight(strings.TrimSpace(cfg.Addr), "/")
	cfg.Mount = strings.Trim(cmp.Or(strings.TrimSpace(cfg.Mount), DefaultOpenBaoMount), "/")
	cfg.PathPrefix = strings.Trim(cmp.Or(strings.TrimSpace(cfg.PathPrefix), DefaultOpenBaoPathPrefix), "/")
	cfg.Namespace = strings.TrimSpace(cfg.Namespace)
	cfg.HydrationBaseDir = strings.TrimSpace(cfg.HydrationBaseDir)
	if cfg.HydrationBaseDir == "" {
		cfg.HydrationBaseDir = filepath.Join(os.TempDir(), "acp-gateway-creds")
	}

	client := cfg.HTTPClient
	if client == nil {
		tr := &http.Transport{
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
		}
		if caFile := strings.TrimSpace(cfg.CAFile); caFile != "" {
			pemBytes, err := os.ReadFile(caFile) // #nosec G304 -- trusted operator CA file
			if err != nil {
				return nil, fmt.Errorf("acp-gateway openbao: read ca file: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("acp-gateway openbao: parse ca file %s: no valid PEM certificates", caFile)
			}
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
		}
		client = &http.Client{Transport: tr, Timeout: 20 * time.Second}
	}

	return &OpenBaoCredentialStore{
		cfg:    cfg,
		client: client,
		log:    log,
	}, nil
}

func validTenantSegment(seg string) bool {
	if seg == "" || strings.Contains(seg, "..") || strings.ContainsAny(seg, `/\`) {
		return false
	}
	return tenantIDRe.MatchString(seg)
}

func (s *OpenBaoCredentialStore) scopedPath(tenantID, uid, provider string) (string, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return "", ErrMissingTenantID
	}
	if !validTenantSegment(tenantID) {
		return "", fmt.Errorf("acp-gateway openbao: invalid tenant_id %q", tenantID)
	}
	if !validUserSegment(uid) {
		return "", fmt.Errorf("acp-gateway openbao: invalid uid %q", uid)
	}
	if provider != "" && !validCredentialSegment(provider) {
		return "", fmt.Errorf("acp-gateway openbao: invalid provider %q", provider)
	}
	prefix := "tenants/" + tenantID + "/" + s.cfg.PathPrefix
	if provider == "" {
		return prefix + "/" + uid, nil
	}
	return prefix + "/" + uid + "/" + provider, nil
}

func (s *OpenBaoCredentialStore) dataEndpointForTenant(tenantID, uid, provider string) (string, error) {
	if !validCredentialSegment(provider) {
		return "", fmt.Errorf("acp-gateway openbao: invalid provider %q", provider)
	}
	rel, err := s.scopedPath(tenantID, uid, provider)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/v1/%s/data/%s", s.cfg.Addr, s.cfg.Mount, rel), nil
}

func (s *OpenBaoCredentialStore) metadataEndpointForTenant(tenantID, uid, provider string) (string, error) {
	if !validCredentialSegment(provider) {
		return "", fmt.Errorf("acp-gateway openbao: invalid provider %q", provider)
	}
	rel, err := s.scopedPath(tenantID, uid, provider)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/v1/%s/metadata/%s", s.cfg.Addr, s.cfg.Mount, rel), nil
}

func (s *OpenBaoCredentialStore) listMetadataEndpointForTenant(tenantID, uid string) (string, error) {
	rel, err := s.scopedPath(tenantID, uid, "")
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/v1/%s/metadata/%s?list=true", s.cfg.Addr, s.cfg.Mount, rel), nil
}

func (s *OpenBaoCredentialStore) token() (secret.Secret, error) {
	if tok := strings.TrimSpace(s.cfg.Token.Expose()); tok != "" {
		return secret.New(tok), nil
	}
	raw, err := ReadSecret(s.cfg.TokenFile)
	if err != nil {
		return secret.Secret{}, err
	}
	return secret.New(raw), nil
}

type openBaoSecretRecord struct {
	fields  map[string]any
	version int
	optIn   DelegationOptIn
	files   map[string][]byte
	env     map[string]string
}

func (s *OpenBaoCredentialStore) readSecret(ctx context.Context, tenantID, uid, provider string) (*openBaoSecretRecord, error) {
	endpoint, err := s.dataEndpointForTenant(tenantID, uid, provider)
	if err != nil {
		return nil, err
	}
	tok, err := s.token()
	if err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: read token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: build request: %w", err)
	}
	req.Header.Set("X-Vault-Token", tok.Expose())
	if s.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", s.cfg.Namespace)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: read %s/%s: %w", uid, provider, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOpenBaoBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: read body: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrOpenBaoNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("acp-gateway openbao: read answered HTTP %d", resp.StatusCode)
	}

	var env struct {
		Data struct {
			Data     map[string]any `json:"data"`
			Metadata struct {
				Version   int  `json:"version"`
				Destroyed bool `json:"destroyed"`
			} `json:"metadata"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: decode secret: %w", err)
	}
	if env.Data.Metadata.Destroyed || env.Data.Data == nil {
		return nil, ErrOpenBaoNotFound
	}
	fields := make(map[string]any, len(env.Data.Data))
	maps.Copy(fields, env.Data.Data)

	optIn := parseDelegationOptIn(fields)
	files, err := extractSecretFiles(fields)
	if err != nil {
		return nil, err
	}
	envMap, err := extractSecretEnv(fields)
	if err != nil {
		return nil, err
	}
	return &openBaoSecretRecord{
		fields:  fields,
		version: env.Data.Metadata.Version,
		optIn:   optIn,
		files:   files,
		env:     envMap,
	}, nil
}

// InspectMetadata reads non-secret metadata (existence, version, delegation
// opt-in) for users/<uid>/<provider> without materializing secrets to disk.
func (s *OpenBaoCredentialStore) InspectMetadata(ctx context.Context, uid, provider string) (*OpenBaoCredentialMetadata, error) {
	return s.InspectMetadataForTenant(ctx, "", uid, provider)
}

// InspectMetadataForTenant reads non-secret metadata for
// tenants/<tenant>/users/<uid>/<provider>.
func (s *OpenBaoCredentialStore) InspectMetadataForTenant(ctx context.Context, tenantID, uid, provider string) (*OpenBaoCredentialMetadata, error) {
	if s == nil {
		return nil, ErrOpenBaoNotConfigured
	}
	tenantID = strings.TrimSpace(tenantID)
	rec, err := s.readSecret(ctx, tenantID, uid, provider)
	if err != nil {
		return nil, err
	}
	return &OpenBaoCredentialMetadata{
		TenantID: tenantID,
		UID:      uid,
		Provider: provider,
		Version:  rec.version,
		OptIn:    rec.optIn,
	}, nil
}

// ListUserProviders lists provider keys stored under users/<uid>/ in OpenBao.
func (s *OpenBaoCredentialStore) ListUserProviders(ctx context.Context, uid string) ([]string, error) {
	return s.ListUserProvidersForTenant(ctx, "", uid)
}

// ListUserProvidersForTenant lists provider keys stored under
// tenants/<tenant>/users/<uid>/ in OpenBao.
func (s *OpenBaoCredentialStore) ListUserProvidersForTenant(ctx context.Context, tenantID, uid string) ([]string, error) {
	if s == nil {
		return nil, ErrOpenBaoNotConfigured
	}
	endpoint, err := s.listMetadataEndpointForTenant(tenantID, uid)
	if err != nil {
		return nil, err
	}
	tok, err := s.token()
	if err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: read token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Vault-Token", tok.Expose())
	if s.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", s.cfg.Namespace)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("acp-gateway openbao: list answered HTTP %d", resp.StatusCode)
	}
	var res struct {
		Data struct {
			Keys []string `json:"keys"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, err
	}
	var out []string
	for _, k := range res.Data.Keys {
		clean := strings.TrimSuffix(strings.TrimSpace(k), "/")
		if validCredentialSegment(clean) {
			out = append(out, clean)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Hydrate reads users/<uid>/<provider> from OpenBao KV v2 and materializes it
// into a fresh 0700 pod-local emptyDir directory with 0600 files.
func (s *OpenBaoCredentialStore) Hydrate(ctx context.Context, uid, provider string) (*HydratedCredential, error) {
	return s.HydrateForTenant(ctx, "", uid, provider)
}

// HydrateForTenant reads tenants/<tenant>/users/<uid>/<provider> (or legacy
// users/<uid>/<provider> when tenantID is empty in single-tenant mode) from
// OpenBao KV v2 and materializes it into a tenant-isolated 0700 pod-local
// emptyDir directory with 0600 files.
func (s *OpenBaoCredentialStore) HydrateForTenant(ctx context.Context, tenantID, uid, provider string) (*HydratedCredential, error) {
	if s == nil {
		return nil, ErrOpenBaoNotConfigured
	}
	tenantID = strings.TrimSpace(tenantID)
	rec, err := s.readSecret(ctx, tenantID, uid, provider)
	if err != nil {
		return nil, err
	}

	userBase := filepath.Join(s.cfg.HydrationBaseDir, uid)
	if tenantID != "" {
		userBase = filepath.Join(s.cfg.HydrationBaseDir, "tenants", tenantID, uid)
	}
	if err := os.MkdirAll(userBase, 0o700); err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: mkdir user cred base: %w", err)
	}
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	dir := filepath.Join(userBase, provider+"-"+hex.EncodeToString(rnd[:]))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("acp-gateway openbao: mkdir cred dir: %w", err)
	}

	hashes := make(map[string][sha256.Size]byte, len(rec.files))
	for relPath, data := range rec.files {
		full := filepath.Join(dir, filepath.FromSlash(relPath))
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			_ = os.RemoveAll(dir)
			return nil, fmt.Errorf("acp-gateway openbao: mkdir for %s: %w", relPath, err)
		}
		if err := os.WriteFile(full, data, 0o600); err != nil {
			_ = os.RemoveAll(dir)
			return nil, fmt.Errorf("acp-gateway openbao: write %s: %w", relPath, err)
		}
		hashes[relPath] = sha256.Sum256(data)
	}

	// Standard layout inside the hydrated pod-local emptyDir:
	// HOME=<dir>, GeminiDir=<dir>/.gemini, AppDataDir=<dir>/.gemini/antigravity.
	geminiDir := filepath.Join(dir, ".gemini")
	appDataDir := filepath.Join(geminiDir, "antigravity")
	_ = os.MkdirAll(appDataDir, 0o700)

	return &HydratedCredential{
		TenantID:   tenantID,
		UID:        uid,
		Provider:   provider,
		Dir:        dir,
		HomeDir:    dir,
		AppDataDir: appDataDir,
		GeminiDir:  geminiDir,
		Env:        rec.env,
		OptIn:      rec.optIn,
		version:    rec.version,
		fileHashes: hashes,
		rawFields:  rec.fields,
	}, nil
}

// SyncWriteBack checks whether any credential file inside cred.Dir has changed
// since hydration (for example due to an in-process OAuth token refresh) and
// writes the updated state back to OpenBao KV v2 using optimistic CAS
// versioning (options.cas = cred.Version()). Returns (true, nil) if a writeback
// was persisted, (false, nil) if nothing changed.
func (s *OpenBaoCredentialStore) SyncWriteBack(ctx context.Context, cred *HydratedCredential) (bool, error) {
	if s == nil || cred == nil {
		return false, nil
	}
	cred.mu.Lock()
	if cred.cleaned || cred.Dir == "" {
		cred.mu.Unlock()
		return false, nil
	}
	dir := cred.Dir
	prevHashes := maps.Clone(cred.fileHashes)
	baseFields := maps.Clone(cred.rawFields)
	casVersion := cred.version
	cred.mu.Unlock()

	currentFiles, currentHashes, err := scanHydratedFiles(dir, prevHashes)
	if err != nil {
		return false, err
	}
	if hashesEqual(prevHashes, currentHashes) {
		return false, nil
	}

	encodedFiles := make(map[string]string, len(currentFiles))
	for rel, raw := range currentFiles {
		encodedFiles[rel] = encodeSecretFileValue(raw)
	}

	updatedFields := make(map[string]any, len(baseFields)+2)
	maps.Copy(updatedFields, baseFields)
	updatedFields["files"] = encodedFiles
	updatedFields["updated_at"] = time.Now().UTC().Format(time.RFC3339)

	// If oauth_creds.json or oauth.json is JSON with access_token/refresh_token,
	// also mirror refreshed top-level OAuth metadata fields when present.
	mirrorOAuthFields(updatedFields, currentFiles)

	endpoint, err := s.dataEndpointForTenant(cred.TenantID, cred.UID, cred.Provider)
	if err != nil {
		return false, err
	}
	tok, err := s.token()
	if err != nil {
		return false, fmt.Errorf("acp-gateway openbao: read token: %w", err)
	}

	payload := map[string]any{
		"options": map[string]any{"cas": casVersion},
		"data":    updatedFields,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return false, fmt.Errorf("acp-gateway openbao: encode writeback: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes)) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return false, fmt.Errorf("acp-gateway openbao: build writeback request: %w", err)
	}
	req.Header.Set("X-Vault-Token", tok.Expose())
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", s.cfg.Namespace)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("acp-gateway openbao: writeback %s/%s: %w", cred.UID, cred.Provider, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusConflict {
		return false, fmt.Errorf("%w: cas=%d status=%d", ErrOpenBaoCASConflict, casVersion, resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("acp-gateway openbao: writeback answered HTTP %d", resp.StatusCode)
	}

	newVersion := casVersion + 1
	var writeResp struct {
		Data struct {
			Version int `json:"version"`
		} `json:"data"`
	}
	if json.Unmarshal(respBody, &writeResp) == nil && writeResp.Data.Version > 0 {
		newVersion = writeResp.Data.Version
	}

	cred.mu.Lock()
	if !cred.cleaned {
		cred.version = newVersion
		cred.fileHashes = currentHashes
		cred.rawFields = updatedFields
	}
	cred.mu.Unlock()

	s.log.Info("acp-gateway openbao: persisted versioned credential refresh",
		slog.String("uid", cred.UID),
		slog.String("provider", cred.Provider),
		slog.Int("version", newVersion),
	)
	return true, nil
}

// StoreProviderCredential writes a user's personal provider credential into
// OpenBao KV v2 at users/<uid>/<provider> without ever logging or echoing the
// secret material in receipts or errors.
func (s *OpenBaoCredentialStore) StoreProviderCredential(ctx context.Context, rec ProviderCredentialRecord) (ProviderCredentialReceipt, error) {
	if s == nil {
		return ProviderCredentialReceipt{}, ErrOpenBaoNotConfigured
	}
	tenantID := strings.TrimSpace(rec.TenantID)
	uid := strings.TrimSpace(rec.UID)
	provider := strings.TrimSpace(rec.Provider)
	endpoint, err := s.dataEndpointForTenant(tenantID, uid, provider)
	if err != nil {
		if errors.Is(err, ErrMissingTenantID) {
			return ProviderCredentialReceipt{}, err
		}
		return ProviderCredentialReceipt{}, fmt.Errorf("%w: %w", ErrInvalidCredentialInput, err)
	}
	cred := strings.TrimSpace(rec.Credential.Expose())
	if cred == "" && len(rec.Files) == 0 && len(rec.Env) == 0 {
		return ProviderCredentialReceipt{}, fmt.Errorf("%w: credential, files, or env is required", ErrInvalidCredentialInput)
	}

	fields := map[string]any{
		"allow_delegation": rec.OptInAutonomous,
		"updated_at":       time.Now().UTC().Format(time.RFC3339),
	}
	account := strings.TrimSpace(rec.Account)
	if account != "" {
		fields["account"] = account
	}
	var cleanScopes []string
	for _, sc := range rec.Scopes {
		if trimmed := strings.TrimSpace(sc); trimmed != "" && !slices.Contains(cleanScopes, trimmed) {
			cleanScopes = append(cleanScopes, trimmed)
		}
	}
	if len(cleanScopes) > 0 {
		fields["scopes"] = cleanScopes
	}

	if len(rec.Files) > 0 {
		if len(rec.Files) > maxHydratedFilesPerCred {
			return ProviderCredentialReceipt{}, fmt.Errorf("%w: credential exceeds %d files", ErrInvalidCredentialInput, maxHydratedFilesPerCred)
		}
		encodedFiles := make(map[string]string, len(rec.Files))
		for rel, rawVal := range rec.Files {
			cleanRel, pathErr := sanitizeRelativeCredPath(rel)
			if pathErr != nil {
				return ProviderCredentialReceipt{}, fmt.Errorf("%w: %w", ErrInvalidCredentialInput, pathErr)
			}
			rawBytes, decErr := decodeSecretFileValue(rawVal)
			if decErr != nil {
				return ProviderCredentialReceipt{}, fmt.Errorf("%w: decode file %q: invalid encoding", ErrInvalidCredentialInput, cleanRel)
			}
			if len(rawBytes) > maxHydratedFileBytes {
				return ProviderCredentialReceipt{}, fmt.Errorf("%w: file %q exceeds %d bytes", ErrInvalidCredentialInput, cleanRel, maxHydratedFileBytes)
			}
			encodedFiles[cleanRel] = encodeSecretFileValue(rawBytes)
		}
		fields["files"] = encodedFiles
	}

	if len(rec.Env) > 0 {
		rawEnv := make(map[string]any, len(rec.Env))
		for k, v := range rec.Env {
			rawEnv[k] = v
		}
		validatedEnv, envErr := extractSecretEnv(map[string]any{"env": rawEnv})
		if envErr != nil {
			return ProviderCredentialReceipt{}, fmt.Errorf("%w: invalid env configuration", ErrInvalidCredentialInput)
		}
		fields["env"] = validatedEnv
	}

	if cred != "" {
		if len(cred) > maxHydratedFileBytes {
			return ProviderCredentialReceipt{}, fmt.Errorf("%w: credential exceeds %d bytes", ErrInvalidCredentialInput, maxHydratedFileBytes)
		}
		fields["credential"] = cred
		if len(rec.Files) == 0 {
			var parsedObj map[string]any
			if json.Unmarshal([]byte(cred), &parsedObj) == nil && parsedObj != nil {
				hasOAuth := false
				for _, k := range []string{"access_token", "refresh_token", "expires_at", "token_type", "scope"} {
					if v, ok := parsedObj[k]; ok {
						fields[k] = v
						hasOAuth = true
					}
				}
				if hasOAuth {
					fields["files"] = map[string]string{
						"oauth_creds.json": encodeSecretFileValue([]byte(cred)),
					}
				} else {
					fields["access_token"] = cred
				}
			} else {
				fields["access_token"] = cred
			}
		}
	}

	tok, err := s.token()
	if err != nil {
		return ProviderCredentialReceipt{}, fmt.Errorf("acp-gateway openbao: read token: %w", err)
	}
	payload := map[string]any{"data": fields}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return ProviderCredentialReceipt{}, errors.New("acp-gateway openbao: encode credential payload failed")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes)) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return ProviderCredentialReceipt{}, errors.New("acp-gateway openbao: build store request failed")
	}
	req.Header.Set("X-Vault-Token", tok.Expose())
	req.Header.Set("Content-Type", "application/json")
	if s.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", s.cfg.Namespace)
	}

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return ProviderCredentialReceipt{}, fmt.Errorf("acp-gateway openbao: store %s/%s failed: transport error", uid, provider)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ProviderCredentialReceipt{}, fmt.Errorf("acp-gateway openbao: store answered HTTP %d", resp.StatusCode)
	}

	version := 1
	var writeResp struct {
		Data struct {
			Version int `json:"version"`
		} `json:"data"`
	}
	if json.Unmarshal(respBody, &writeResp) == nil && writeResp.Data.Version > 0 {
		version = writeResp.Data.Version
	}

	s.log.Info("acp-gateway openbao: stored user provider credential",
		slog.String("uid", uid),
		slog.String("provider", provider),
		slog.Bool("opt_in_autonomous", rec.OptInAutonomous),
		slog.Int("version", version),
	)
	return ProviderCredentialReceipt{
		Status:          "connected",
		TenantID:        tenantID,
		Principal:       "user:" + uid,
		UID:             uid,
		Provider:        provider,
		Account:         account,
		OptInAutonomous: rec.OptInAutonomous,
		Scopes:          cleanScopes,
		Version:         version,
	}, nil
}

// RevokeProviderCredential permanently deletes all KV v2 versions and metadata
// for users/<uid>/<provider> in OpenBao. A 404 response is treated as already
// revoked (idempotent).
func (s *OpenBaoCredentialStore) RevokeProviderCredential(ctx context.Context, uid, provider string) error {
	return s.RevokeProviderCredentialForTenant(ctx, "", uid, provider)
}

// RevokeProviderCredentialForTenant permanently deletes all KV v2 versions and
// metadata for tenants/<tenant>/users/<uid>/<provider> (or legacy path when
// tenantID is empty in single-tenant mode).
func (s *OpenBaoCredentialStore) RevokeProviderCredentialForTenant(ctx context.Context, tenantID, uid, provider string) error {
	if s == nil {
		return ErrOpenBaoNotConfigured
	}
	tenantID = strings.TrimSpace(tenantID)
	uid = strings.TrimSpace(uid)
	provider = strings.TrimSpace(provider)
	endpoint, err := s.metadataEndpointForTenant(tenantID, uid, provider)
	if err != nil {
		return err
	}
	tok, err := s.token()
	if err != nil {
		return fmt.Errorf("acp-gateway openbao: read token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return errors.New("acp-gateway openbao: build revoke request failed")
	}
	req.Header.Set("X-Vault-Token", tok.Expose())
	if s.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", s.cfg.Namespace)
	}

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return fmt.Errorf("acp-gateway openbao: revoke %s/%s failed: transport error", uid, provider)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		s.log.Info("acp-gateway openbao: revoked user provider credential",
			slog.String("uid", uid),
			slog.String("provider", provider),
		)
		return nil
	}
	return fmt.Errorf("acp-gateway openbao: revoke answered HTTP %d", resp.StatusCode)
}

func parseDelegationOptIn(fields map[string]any) DelegationOptIn {
	var opt DelegationOptIn
	if v, ok := fields["allow_delegation"].(bool); ok {
		opt.AllowDelegation = v
	}
	if rawList, ok := fields["delegated_principals"].([]any); ok {
		for _, item := range rawList {
			if s, ok := item.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					opt.AllowedPrincipals = append(opt.AllowedPrincipals, trimmed)
				}
			}
		}
	}
	return opt
}

func extractSecretFiles(fields map[string]any) (map[string][]byte, error) {
	out := make(map[string][]byte)
	if rawFiles, ok := fields["files"].(map[string]any); ok {
		if len(rawFiles) > maxHydratedFilesPerCred {
			return nil, fmt.Errorf("acp-gateway openbao: credential exceeds %d files", maxHydratedFilesPerCred)
		}
		for rel, v := range rawFiles {
			cleanRel, err := sanitizeRelativeCredPath(rel)
			if err != nil {
				return nil, err
			}
			strVal, ok := v.(string)
			if !ok {
				return nil, fmt.Errorf("acp-gateway openbao: file %q must be a string", rel)
			}
			rawBytes, err := decodeSecretFileValue(strVal)
			if err != nil {
				return nil, fmt.Errorf("acp-gateway openbao: decode file %q: %w", rel, err)
			}
			if len(rawBytes) > maxHydratedFileBytes {
				return nil, fmt.Errorf("acp-gateway openbao: file %q exceeds %d bytes", rel, maxHydratedFileBytes)
			}
			out[cleanRel] = rawBytes
		}
	}
	// If no explicit files map was supplied but top-level OAuth token fields
	// exist, materialize a standard oauth_creds.json file.
	if len(out) == 0 {
		oauth := map[string]any{}
		for _, k := range []string{"access_token", "refresh_token", "expires_at", "token_type", "scope"} {
			if v, ok := fields[k]; ok {
				oauth[k] = v
			}
		}
		if len(oauth) > 0 {
			b, err := json.Marshal(oauth)
			if err != nil {
				return nil, err
			}
			out["oauth_creds.json"] = b
		}
	}
	return out, nil
}

func extractSecretEnv(fields map[string]any) (map[string]string, error) {
	rawEnv, ok := fields["env"].(map[string]any)
	if !ok || len(rawEnv) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(rawEnv))
	for k, v := range rawEnv {
		if strings.TrimSpace(k) == "" || strings.ContainsAny(k, "=\r\n\x00") {
			return nil, fmt.Errorf("acp-gateway openbao: invalid env key %q", k)
		}
		if reservedEnv[strings.ToUpper(k)] {
			return nil, fmt.Errorf("acp-gateway openbao: secret env may not override proxy var %q", k)
		}
		sv, ok := v.(string)
		if !ok || strings.ContainsAny(sv, "\r\n\x00") {
			return nil, fmt.Errorf("acp-gateway openbao: invalid env value for %q", k)
		}
		out[k] = sv
	}
	return out, nil
}

func sanitizeRelativeCredPath(raw string) (string, error) {
	if raw == "" || strings.ContainsAny(raw, "\x00\\") {
		return "", fmt.Errorf("acp-gateway openbao: invalid credential file path %q", raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("acp-gateway openbao: credential file path %q must be relative", raw)
	}
	cleaned := filepath.ToSlash(filepath.Clean(raw))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") {
		return "", fmt.Errorf("acp-gateway openbao: credential file path %q escapes directory", raw)
	}
	return cleaned, nil
}

func decodeSecretFileValue(v string) ([]byte, error) {
	if b64, ok := strings.CutPrefix(v, base64FileEncodingPrefix); ok {
		return base64.StdEncoding.DecodeString(b64)
	}
	return []byte(v), nil
}

func encodeSecretFileValue(b []byte) string {
	return base64FileEncodingPrefix + base64.StdEncoding.EncodeToString(b)
}

func scanHydratedFiles(dir string, prev map[string][sha256.Size]byte) (map[string][]byte, map[string][sha256.Size]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = root.Close() }()

	files := make(map[string][]byte, len(prev))
	hashes := make(map[string][sha256.Size]byte, len(prev))
	err = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() {
			return nil
		}
		// Never follow symlinks during write-back to prevent host file exfiltration.
		if d.Type()&fs.ModeSymlink != 0 || !d.Type().IsRegular() {
			return nil
		}
		base := d.Name()
		if strings.HasSuffix(base, ".tmp") || strings.HasSuffix(base, ".lock") {
			return nil
		}
		if relSlash, sanitizeErr := sanitizeRelativeCredPath(filepath.ToSlash(rel)); sanitizeErr == nil {
			if len(files) >= maxHydratedFilesPerCred {
				return fmt.Errorf("acp-gateway openbao: hydrated directory exceeds %d files", maxHydratedFilesPerCred)
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			if info.Size() > maxHydratedFileBytes {
				return fmt.Errorf("acp-gateway openbao: credential file %q exceeds %d bytes", relSlash, maxHydratedFileBytes)
			}
			data, err := root.ReadFile(relSlash)
			if err != nil {
				return err
			}
			files[relSlash] = data
			hashes[relSlash] = sha256.Sum256(data)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return files, hashes, nil
}

func hashesEqual(a, b map[string][sha256.Size]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, ha := range a {
		if hb, ok := b[k]; !ok || ha != hb {
			return false
		}
	}
	return true
}

func mirrorOAuthFields(dst map[string]any, files map[string][]byte) {
	for _, candidate := range []string{"oauth_creds.json", ".gemini/oauth_creds.json", "oauth.json"} {
		raw, ok := files[candidate]
		if !ok {
			continue
		}
		var parsed map[string]any
		if json.Unmarshal(raw, &parsed) != nil {
			continue
		}
		for _, k := range []string{"access_token", "refresh_token", "expires_at"} {
			if v, ok := parsed[k].(string); ok && strings.TrimSpace(v) != "" {
				dst[k] = v
			}
		}
		return
	}
}

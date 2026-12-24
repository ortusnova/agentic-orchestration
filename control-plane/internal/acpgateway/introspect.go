package acpgateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	// DefaultIdentityHeader is Pomerium's worker identity header.
	DefaultIdentityHeader = "X-Sortie-Worker-Identity"
	// DefaultTenantID is the fallback tenant identifier used in single-tenant
	// compatibility mode (MultiTenant == false).
	DefaultTenantID = "default"

	tokenIntrospectPath = "/api/v1/tokens/introspect" // #nosec G101 -- HTTP route path, not a credential
)

// ErrMissingTenantID is returned by TokenIntrospector.Introspect in
// multi-tenant mode when control-plane returns a grant with an empty TenantID.
var ErrMissingTenantID = errors.New("acp-gateway auth: token grant missing required tenant_id")

type tenantContextKey struct{}

// ContextWithTenantID attaches a verified tenant identifier to ctx.
func ContextWithTenantID(ctx context.Context, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantContextKey{}, strings.TrimSpace(tenantID))
}

// TenantIDFromContext retrieves the verified tenant identifier attached to ctx.
func TenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if tid, ok := ctx.Value(tenantContextKey{}).(string); ok {
		return strings.TrimSpace(tid)
	}
	return ""
}

func effectiveDefaultTenantID(defaultTenantID string) string {
	if clean := strings.TrimSpace(defaultTenantID); clean != "" {
		return clean
	}
	return DefaultTenantID
}

func resolveTenantID(candidate string, multiTenant bool, defaultTenantID string) (string, bool) {
	if clean := strings.TrimSpace(candidate); clean != "" {
		return clean, true
	}
	if multiTenant {
		return "", false
	}
	return effectiveDefaultTenantID(defaultTenantID), true
}

// DefaultTunnelFlows lists the attempt-token flows admitted for outbound
// worker sandbox reverse tunnels.
var DefaultTunnelFlows = []string{
	"sandbox",
	"sandbox-tunnel",
	"acp",
	"egress",
}

// TokenGrant is the response from control-plane POST /api/v1/tokens/introspect.
type TokenGrant struct {
	TenantID           string   `json:"tenant_id,omitempty"`
	Job                string   `json:"job"`
	Attempt            uint64   `json:"attempt"`
	Flow               string   `json:"flow"`
	WorkstreamID       string   `json:"workstream_id,omitempty"`
	WorkClass          string   `json:"workclass,omitempty"`
	SpawnDepth         int      `json:"spawn_depth,omitempty"`
	AllowedMCP         []string `json:"allowed_mcp,omitempty"`
	Principal          string   `json:"principal,omitempty"`
	DelegatedBy        string   `json:"delegated_by,omitempty"`
	SessionID          string   `json:"session_id,omitempty"`
	SessionMode        string   `json:"session_mode,omitempty"`
	SessionMaxUSD      float64  `json:"session_max_usd,omitempty"`
	SessionMaxTokens   int64    `json:"session_max_tokens,omitempty"`
	PrincipalMaxUSD    float64  `json:"principal_max_usd,omitempty"`
	PrincipalMaxTokens int64    `json:"principal_max_tokens,omitempty"`
}

// Workstream returns the authoritative workstream ID, falling back to Job.
func (g TokenGrant) Workstream() string {
	if ws := strings.TrimSpace(g.WorkstreamID); ws != "" {
		return ws
	}
	return g.Job
}

// TokenIntrospector validates worker attempt tokens against control-plane's
// /api/v1/tokens/introspect endpoint using the control token.
type TokenIntrospector struct {
	baseURL         *url.URL
	controlToken    string
	client          *http.Client
	allowedFlows    []string
	multiTenant     bool
	defaultTenantID string
}

// SetTenantConfig configures multi-tenant fail-closed enforcement and the
// single-tenant fallback default on s.
func (s *TokenIntrospector) SetTenantConfig(multiTenant bool, defaultTenantID string) {
	if s == nil {
		return
	}
	s.multiTenant = multiTenant
	s.defaultTenantID = strings.TrimSpace(defaultTenantID)
}

// NewTokenIntrospector builds a control-plane token introspection client.
func NewTokenIntrospector(controlPlaneURL, controlToken string, allowedFlows []string, client *http.Client) (*TokenIntrospector, error) {
	u, err := url.Parse(strings.TrimSpace(controlPlaneURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("acp-gateway: invalid control-plane URL %q", controlPlaneURL)
	}
	if strings.TrimSpace(controlToken) == "" {
		return nil, errors.New("acp-gateway: control token is required")
	}
	if len(allowedFlows) == 0 {
		allowedFlows = DefaultTunnelFlows
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &TokenIntrospector{
		baseURL:      u,
		controlToken: controlToken,
		client:       client,
		allowedFlows: slices.Clone(allowedFlows),
	}, nil
}

// Introspect queries control-plane /api/v1/tokens/introspect for token. A 404
// returns (nil, nil); network or 5xx failures return an error so callers can
// answer 503.
func (s *TokenIntrospector) Introspect(ctx context.Context, token string) (*TokenGrant, error) {
	if strings.TrimSpace(token) == "" {
		return nil, nil
	}
	body, err := json.Marshal(map[string]string{"token": token})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL.JoinPath(tokenIntrospectPath).String(), bytes.NewReader(body)) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.controlToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		var grant TokenGrant
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&grant); err != nil {
			return nil, fmt.Errorf("decode introspect response: %w", err)
		}
		tenantID, ok := resolveTenantID(grant.TenantID, s.multiTenant, s.defaultTenantID)
		if !ok {
			return nil, ErrMissingTenantID
		}
		grant.TenantID = tenantID
		return &grant, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("introspect answered %s", resp.Status)
	}
}

// FlowAllowed reports whether flow is permitted to open a sandbox reverse tunnel.
func (s *TokenIntrospector) FlowAllowed(flow string) bool {
	return slices.Contains(s.allowedFlows, flow)
}

func bearerToken(h string) string {
	const prefix = "Bearer "
	if len(h) > len(prefix) && strings.EqualFold(h[:len(prefix)], prefix) {
		return strings.TrimSpace(h[len(prefix):])
	}
	return ""
}

func matchesTokenDigest(r *http.Request, digest [sha256.Size]byte) bool {
	tok := bearerToken(r.Header.Get("Authorization"))
	if tok == "" {
		return false
	}
	got := sha256.Sum256([]byte(tok))
	return subtle.ConstantTimeCompare(got[:], digest[:]) == 1
}

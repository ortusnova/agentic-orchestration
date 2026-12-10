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

	sortieIntrospectPath = "/api/v1/tokens/introspect"
)

// DefaultTunnelFlows lists the Sortie job-token flows admitted for outbound
// worker sandbox reverse tunnels.
var DefaultTunnelFlows = []string{
	"sandbox",
	"sandbox-tunnel",
	"acp",
	"egress",
}

// SortieGrant is the response from Sortie POST /api/v1/tokens/introspect.
type SortieGrant struct {
	Job          string `json:"job"`
	Attempt      uint64 `json:"attempt"`
	Flow         string `json:"flow"`
	WorkstreamID string `json:"workstream_id,omitempty"`
}

// Workstream returns the authoritative workstream ID, falling back to Job.
func (g SortieGrant) Workstream() string {
	if ws := strings.TrimSpace(g.WorkstreamID); ws != "" {
		return ws
	}
	return g.Job
}

// SortieIntrospector validates worker job tokens against Sortie's
// /api/v1/tokens/introspect endpoint using the control token.
type SortieIntrospector struct {
	baseURL      *url.URL
	controlToken string
	client       *http.Client
	allowedFlows []string
}

// NewSortieIntrospector builds a Sortie token introspection client.
func NewSortieIntrospector(sortieURL, controlToken string, allowedFlows []string, client *http.Client) (*SortieIntrospector, error) {
	u, err := url.Parse(strings.TrimSpace(sortieURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("acp-gateway: invalid sortie URL %q", sortieURL)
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
	return &SortieIntrospector{
		baseURL:      u,
		controlToken: controlToken,
		client:       client,
		allowedFlows: slices.Clone(allowedFlows),
	}, nil
}

// Introspect queries Sortie /api/v1/tokens/introspect for token. A 404 returns
// (nil, nil); network or 5xx failures return an error so callers can answer 503.
func (s *SortieIntrospector) Introspect(ctx context.Context, token string) (*SortieGrant, error) {
	if strings.TrimSpace(token) == "" {
		return nil, nil
	}
	body, err := json.Marshal(map[string]string{"token": token})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL.JoinPath(sortieIntrospectPath).String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.controlToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		var grant SortieGrant
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&grant); err != nil {
			return nil, fmt.Errorf("decode introspect response: %w", err)
		}
		return &grant, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("introspect answered %s", resp.Status)
	}
}

// FlowAllowed reports whether flow is permitted to open a sandbox reverse tunnel.
func (s *SortieIntrospector) FlowAllowed(flow string) bool {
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

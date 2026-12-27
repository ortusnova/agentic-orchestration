package orgctx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func isExplicitLoopbackURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	h := strings.ToLower(strings.TrimRight(strings.TrimSpace(u.Hostname()), "."))
	if h == "localhost" {
		return true
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		return ip.Zone() == "" && ip.Unmap().IsLoopback()
	}
	return false
}

func pinnedOutboundHosts(rawURL string) []string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return nil
	}
	if port := httpx.EffectivePort(u); port != "" {
		return []string{net.JoinHostPort(host, port)}
	}
	return []string{host}
}

const (
	DefaultIdentityHeader       = "X-AO-Worker-Identity"
	LegacyIdentityHeader        = "X-Sortie-Worker-Identity"
	DefaultOperatorUserHeader   = "X-Forwarded-User"
	LegacyOperatorUserHeader    = "X-authentik-username"
	DefaultOperatorGroupsHeader = "X-Forwarded-Groups"
	LegacyOperatorGroupsHeader  = "X-authentik-groups"
	DefaultTenantHeader         = "X-Tenant-ID"
	// #nosec G101 -- HTTP header name, not a credential value
	DefaultProxySecretHeader = "X-Org-Context-Proxy-Secret"
	WorkstreamsHeader        = "X-Org-Context-Workstreams"
)

// AuthError represents a fail-closed HTTP authentication or authorization error.
type AuthError struct {
	HTTPStatus int
	RPCCode    int
	Message    string
	RetryAfter string
}

func (e *AuthError) Error() string { return e.Message }

// AuthenticatedCaller carries the verified identity, tenant, and ACL of an MCP caller.
type AuthenticatedCaller struct {
	TenantID     string
	Subject      string
	AuthKind     string // "worker_token" | "operator_token" | "operator_proxy" | "user_proxy"
	IsOperator   bool
	WorkstreamID string
	JobID        string
	ACL          CallerACL
}

// AuthConfig configures the org-context Authenticator.
type AuthConfig struct {
	ControlPlaneURL    string
	ControlPlaneToken  secret.Secret
	SortieURL          string        // Deprecated alias for ControlPlaneURL
	SortieControlToken secret.Secret // Deprecated alias for ControlPlaneToken
	IdentityHeader     string
	AllowedFlows       []string
	// OperatorTokens accepts tenant-pinned operator bearer token specs in
	// "<tenant_id>:<token>" format. Bare tokens without a tenant binding are
	// rejected fail-closed so an operator token can never spoof another tenant.
	OperatorTokens []secret.Secret
	// OperatorTokenTenants maps raw operator bearer tokens to their pinned
	// tenant_id. Every entry must specify a valid non-empty tenant_id.
	OperatorTokenTenants map[secret.Secret]string
	TrustOperatorProxy   bool
	TrustUserProxy       bool
	OperatorUserHeader   string
	OperatorGroupsHeader string
	OperatorProxyGroups  []string
	OperatorProxySecret  secret.Secret
	TenantHeader         string
	HTTPClient           *http.Client
}

type pinnedOperatorToken struct {
	digest   [32]byte
	tenantID string
}

func parseOperatorTokenBindings(cfg AuthConfig) ([]pinnedOperatorToken, []secret.Secret, error) {
	var (
		bindings []pinnedOperatorToken
		secrets  []secret.Secret
	)
	seenDigests := make(map[[32]byte]string)
	for _, entry := range cfg.OperatorTokens {
		raw := strings.TrimSpace(entry.Expose())
		if raw == "" {
			continue
		}
		tenantRaw, tok, ok := strings.Cut(raw, ":")
		tok = strings.TrimSpace(tok)
		if !ok || tok == "" {
			return nil, nil, &ACLError{Message: "operator token must be bound to an explicit tenant (expected <tenant_id>:<token> or OperatorTokenTenants)"}
		}
		tid, err := ValidateTenantID(tenantRaw)
		if err != nil {
			return nil, nil, &ACLError{Message: "operator token tenant binding has invalid tenant_id"}
		}
		digest := sha256.Sum256([]byte(tok))
		if _, exists := seenDigests[digest]; exists {
			return nil, nil, &ACLError{Message: "duplicate operator token tenant binding"}
		}
		seenDigests[digest] = tid
		bindings = append(bindings, pinnedOperatorToken{
			digest:   digest,
			tenantID: tid,
		})
		secrets = append(secrets, secret.New(tok), secret.New(raw))
	}
	for tokSec, tenantRaw := range cfg.OperatorTokenTenants {
		tok := strings.TrimSpace(tokSec.Expose())
		if tok == "" {
			return nil, nil, &ACLError{Message: "operator token map contains empty token"}
		}
		tid, err := ValidateTenantID(tenantRaw)
		if err != nil {
			return nil, nil, &ACLError{Message: "operator token tenant binding has invalid tenant_id"}
		}
		digest := sha256.Sum256([]byte(tok))
		if _, exists := seenDigests[digest]; exists {
			return nil, nil, &ACLError{Message: "duplicate operator token tenant binding"}
		}
		seenDigests[digest] = tid
		bindings = append(bindings, pinnedOperatorToken{
			digest:   digest,
			tenantID: tid,
		})
		secrets = append(secrets, secret.New(tok))
	}
	return bindings, secrets, nil
}

// Validate enforces fail-closed security invariants on AuthConfig at startup.
func (cfg AuthConfig) Validate() error {
	if (cfg.TrustOperatorProxy || cfg.TrustUserProxy) && strings.TrimSpace(cfg.OperatorProxySecret.Expose()) == "" {
		return &ACLError{Message: "proxy authentication enabled without operator-proxy-secret: refusing to trust unverified forward-auth headers"}
	}
	if _, _, err := parseOperatorTokenBindings(cfg); err != nil {
		return err
	}
	return nil
}

// Authenticator enforces fail-closed authentication and tenant binding for all
// MCP requests.
type Authenticator struct {
	controlPlaneURL      string
	controlPlaneToken    secret.Secret
	identityHeader       string
	allowedFlows         []string
	operatorTokens       []pinnedOperatorToken
	trustOperatorProxy   bool
	trustUserProxy       bool
	operatorUserHeader   string
	operatorGroupsHeader string
	operatorProxyGroups  []string
	proxySecretDigest    [32]byte
	hasProxySecret       bool
	tenantHeader         string
	httpClient           *http.Client
	secrets              []secret.Secret
}

// NewAuthenticator constructs an Authenticator from cfg. Callers should also
// invoke cfg.Validate() at startup; runtime Authenticate() additionally fails
// closed on misconfigured proxy or operator token tenant bindings.
func NewAuthenticator(cfg AuthConfig) *Authenticator {
	cpURL := defaultStr(cfg.ControlPlaneURL, cfg.SortieURL)
	cpTok := defaultStr(cfg.ControlPlaneToken.Expose(), cfg.SortieControlToken.Expose())
	idHdr := defaultStr(cfg.IdentityHeader, DefaultIdentityHeader)
	userHdr := defaultStr(cfg.OperatorUserHeader, DefaultOperatorUserHeader)
	grpHdr := defaultStr(cfg.OperatorGroupsHeader, DefaultOperatorGroupsHeader)
	tenantHdr := defaultStr(cfg.TenantHeader, DefaultTenantHeader)

	flows := cfg.AllowedFlows
	if len(flows) == 0 {
		flows = []string{"mcp", "egress"}
	}

	var opBindings []pinnedOperatorToken
	var secrets []secret.Secret
	if parsed, parsedSecrets, err := parseOperatorTokenBindings(cfg); err == nil {
		opBindings = parsed
		secrets = append(secrets, parsedSecrets...)
	} else {
		// Fail closed if constructed directly without Validate(): still register
		// raw tokens for redaction, but accept zero operator tokens.
		for _, tok := range cfg.OperatorTokens {
			if t := strings.TrimSpace(tok.Expose()); t != "" {
				secrets = append(secrets, secret.New(t))
			}
		}
		for tok := range cfg.OperatorTokenTenants {
			if t := strings.TrimSpace(tok.Expose()); t != "" {
				secrets = append(secrets, secret.New(t))
			}
		}
	}
	ctrlTok := secret.New(strings.TrimSpace(cpTok))
	if !ctrlTok.IsEmpty() {
		secrets = append(secrets, ctrlTok)
	}

	var proxyDigest [32]byte
	hasProxySecret := false
	if ps := strings.TrimSpace(cfg.OperatorProxySecret.Expose()); ps != "" {
		proxyDigest = sha256.Sum256([]byte(ps))
		hasProxySecret = true
		secrets = append(secrets, secret.New(ps))
	}

	var opGroups []string
	for _, g := range cfg.OperatorProxyGroups {
		if trimmed := strings.TrimSpace(g); trimmed != "" && !slices.Contains(opGroups, trimmed) {
			opGroups = append(opGroups, trimmed)
		}
	}

	hc := cfg.HTTPClient
	if hc == nil {
		hc = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              10 * time.Second,
			AllowPrivateNetworks: true,
			AllowLoopback:        isExplicitLoopbackURL(cpURL),
			AllowedHosts:         pinnedOutboundHosts(cpURL),
			RedirectMode:         httpx.RedirectReject,
		})
	} else {
		cloned := *hc
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		hc = &cloned
	}
	return &Authenticator{
		controlPlaneURL:      strings.TrimRight(strings.TrimSpace(cpURL), "/"),
		controlPlaneToken:    ctrlTok,
		identityHeader:       idHdr,
		allowedFlows:         flows,
		operatorTokens:       opBindings,
		trustOperatorProxy:   cfg.TrustOperatorProxy,
		trustUserProxy:       cfg.TrustUserProxy,
		operatorUserHeader:   userHdr,
		operatorGroupsHeader: grpHdr,
		operatorProxyGroups:  opGroups,
		proxySecretDigest:    proxyDigest,
		hasProxySecret:       hasProxySecret,
		tenantHeader:         tenantHdr,
		httpClient:           hc,
		secrets:              secrets,
	}
}

// Secrets returns configured secret values for registration in SecretRedactor.
func (a *Authenticator) Secrets() []secret.Secret {
	if a == nil {
		return nil
	}
	return a.secrets
}

func (a *Authenticator) resolveTenantID(candidate string) (string, error) {
	raw := strings.TrimSpace(candidate)
	if raw == "" {
		return "", &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "missing tenant_id"}
	}
	tid, err := ValidateTenantID(raw)
	if err != nil {
		return "", &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}
	return tid, nil
}

func (a *Authenticator) readHeaderWithFallback(r *http.Request, primary, defaultName, legacyName string) string {
	if v := strings.TrimSpace(r.Header.Get(primary)); v != "" {
		return v
	}
	if strings.EqualFold(primary, defaultName) {
		return strings.TrimSpace(r.Header.Get(legacyName))
	}
	return ""
}

// Authenticate validates the incoming request fail-closed across worker token,
// operator bearer token, and verified forward-auth proxy modes.
func (a *Authenticator) Authenticate(ctx context.Context, r *http.Request) (AuthenticatedCaller, error) {
	if a == nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "authentication required"}
	}

	// Path 1: Worker token introspection when worker identity header is present.
	if workerID := a.readHeaderWithFallback(r, a.identityHeader, DefaultIdentityHeader, LegacyIdentityHeader); workerID != "" {
		tok, err := parseSingleBearer(r)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		claimedTenant, err := parseSingleTenantHeader(r, a.tenantHeader)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		return a.authenticateWorkerToken(ctx, workerID, tok, claimedTenant)
	}

	// Path 2: Tenant-pinned Operator Bearer token (when Authorization header is present).
	if len(r.Header.Values("Authorization")) > 0 {
		tok, err := parseSingleBearer(r)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		boundTenantID, ok := a.matchOperatorToken(tok)
		if !ok || boundTenantID == "" {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "invalid operator bearer token"}
		}
		// Never allow duplicate or mismatched tenant headers to override or spoof
		// the operator token's pinned tenant binding.
		claimed, err := parseSingleTenantHeader(r, a.tenantHeader)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		if claimed != "" {
			claimedTID, cerr := ValidateTenantID(claimed)
			if cerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: cerr.Error()}
			}
			if claimedTID != boundTenantID {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: "tenant header does not match operator token tenant binding"}
			}
		}
		tenantID := boundTenantID
		wsIDs, err := parseWorkstreamsHeader(r.Header.Get(WorkstreamsHeader))
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: err.Error()}
		}
		acl, err := CallerACLForOperator(wsIDs, true, "", nil)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: err.Error()}
		}
		acl, err = acl.WithTenant(tenantID)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
		}
		var wsID string
		if len(wsIDs) == 1 {
			wsID = wsIDs[0]
		}
		return AuthenticatedCaller{
			TenantID:     tenantID,
			Subject:      "operator",
			AuthKind:     "operator_token",
			IsOperator:   true,
			WorkstreamID: wsID,
			ACL:          acl,
		}, nil
	}

	// Path 3: Verified forward-auth proxy headers (operator or user).
	if a.trustOperatorProxy || a.trustUserProxy {
		// Fail closed: never trust raw proxy headers without a verified shared secret.
		if !a.hasProxySecret {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "proxy authentication disabled: missing operator_proxy_secret"}
		}
		got := strings.TrimSpace(r.Header.Get(DefaultProxySecretHeader))
		gotSum := sha256.Sum256([]byte(got))
		if got == "" || subtle.ConstantTimeCompare(gotSum[:], a.proxySecretDigest[:]) != 1 {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "missing or invalid proxy secret"}
		}

		user := strings.TrimSpace(r.Header.Get(a.operatorUserHeader))
		usedLegacyUserHeader := false
		if user == "" && strings.EqualFold(a.operatorUserHeader, DefaultOperatorUserHeader) {
			user = strings.TrimSpace(r.Header.Get(LegacyOperatorUserHeader))
			usedLegacyUserHeader = user != ""
		}
		if user == "" {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "authentication required"}
		}
		rawTenant, err := parseSingleTenantHeader(r, a.tenantHeader)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		tenantID, err := a.resolveTenantID(rawTenant)
		if err != nil {
			return AuthenticatedCaller{}, err
		}

		// Pair header families strictly so an attacker cannot inject legacy
		// Authentik group headers when the proxy authenticates via neutral
		// X-Forwarded-User/X-Forwarded-Groups (or vice versa).
		var rawGroups string
		if usedLegacyUserHeader && strings.EqualFold(a.operatorGroupsHeader, DefaultOperatorGroupsHeader) {
			rawGroups = strings.TrimSpace(r.Header.Get(LegacyOperatorGroupsHeader))
		} else {
			rawGroups = strings.TrimSpace(r.Header.Get(a.operatorGroupsHeader))
		}
		groups := splitGroupHeader(rawGroups)
		normPrincipal, err := NormalizePrincipal(user)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: err.Error()}
		}
		normGroups, err := NormalizeGroups(groups)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: err.Error()}
		}

		// Fail closed: empty OperatorProxyGroups never promotes arbitrary users to operator_proxy.
		isOpGroup := len(a.operatorProxyGroups) > 0 && hasGroupIntersection(normGroups, a.operatorProxyGroups)
		if a.trustOperatorProxy && isOpGroup {
			wsIDs, werr := parseWorkstreamsHeader(r.Header.Get(WorkstreamsHeader))
			if werr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: werr.Error()}
			}
			acl, aerr := CallerACLForOperator(wsIDs, true, normPrincipal, normGroups)
			if aerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: aerr.Error()}
			}
			acl, aerr = acl.WithTenant(tenantID)
			if aerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: aerr.Error()}
			}
			var wsID string
			if len(wsIDs) == 1 {
				wsID = wsIDs[0]
			}
			return AuthenticatedCaller{
				TenantID:     tenantID,
				Subject:      user,
				AuthKind:     "operator_proxy",
				IsOperator:   true,
				WorkstreamID: wsID,
				ACL:          acl,
			}, nil
		}
		if a.trustUserProxy {
			acl, aerr := CallerACLForUser(normPrincipal, normGroups, true)
			if aerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: aerr.Error()}
			}
			acl, aerr = acl.WithTenant(tenantID)
			if aerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: aerr.Error()}
			}
			return AuthenticatedCaller{
				TenantID:   tenantID,
				Subject:    user,
				AuthKind:   "user_proxy",
				IsOperator: false,
				ACL:        acl,
			}, nil
		}
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: "caller is not in an authorized operator group"}
	}

	return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "authentication required"}
}

func (a *Authenticator) authenticateWorkerToken(ctx context.Context, workerID, tok, claimedTenant string) (AuthenticatedCaller, error) {
	if a.controlPlaneURL == "" || a.controlPlaneToken.IsEmpty() {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "token introspection backend not configured", RetryAfter: "1"}
	}
	payload, _ := json.Marshal(map[string]string{"token": tok})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.controlPlaneURL+"/api/v1/tokens/introspect", bytes.NewReader(payload))
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "token introspection unavailable", RetryAfter: "1"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.controlPlaneToken.Expose())
	InjectTraceContext(ctx, req.Header)

	resp, err := a.httpClient.Do(req) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "token introspection unavailable", RetryAfter: "1"}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "unknown or expired worker token"}
	}
	if resp.StatusCode != http.StatusOK {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: fmt.Sprintf("token introspection returned HTTP %d", resp.StatusCode), RetryAfter: "1"}
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "read token introspection response failed", RetryAfter: "1"}
	}
	var grant struct {
		TenantID     string   `json:"tenant_id"`
		Flow         string   `json:"flow"`
		WorkstreamID string   `json:"workstream_id"`
		Job          string   `json:"job"`
		AllowedMCP   []string `json:"allowed_mcp"`
		Principal    string   `json:"principal"`
		Groups       []string `json:"groups"`
	}
	if err := json.Unmarshal(raw, &grant); err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "invalid token introspection JSON", RetryAfter: "1"}
	}

	if !slices.Contains(a.allowedFlows, strings.TrimSpace(grant.Flow)) {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: fmt.Sprintf("token flow %q is not allowed", grant.Flow)}
	}
	if len(grant.AllowedMCP) > 0 && !slices.Contains(grant.AllowedMCP, "org-context") {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: "token grant does not allow org-context MCP"}
	}

	tenantID, err := a.resolveTenantID(grant.TenantID)
	if err != nil {
		return AuthenticatedCaller{}, err
	}
	// Never allow a caller-supplied tenant header to disagree with the verified token grant.
	if claimedTenant != "" && claimedTenant != tenantID {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: "tenant header does not match verified token grant"}
	}

	normPrincipal, err := NormalizePrincipal(grant.Principal)
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}
	normGroups, err := NormalizeGroups(grant.Groups)
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}

	wsID := strings.TrimSpace(grant.WorkstreamID)
	jobID := strings.TrimSpace(grant.Job)
	if wsID == "" {
		wsID = jobID
	}
	var acl CallerACL
	if wsID != "" {
		acl, err = CallerACLForWorkstream(wsID, true, normPrincipal, normGroups)
	} else {
		acl, err = CallerACLForPublic(normPrincipal, normGroups)
	}
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}
	acl, err = acl.WithTenant(tenantID)
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}
	return AuthenticatedCaller{
		TenantID:     tenantID,
		Subject:      workerID,
		AuthKind:     "worker_token",
		IsOperator:   false,
		WorkstreamID: wsID,
		JobID:        jobID,
		ACL:          acl,
	}, nil
}

func (a *Authenticator) matchOperatorToken(tok string) (string, bool) {
	if len(a.operatorTokens) == 0 || tok == "" {
		return "", false
	}
	cand := sha256.Sum256([]byte(tok))
	matches := 0
	var tenantID string
	for _, entry := range a.operatorTokens {
		if subtle.ConstantTimeCompare(cand[:], entry.digest[:]) == 1 {
			matches++
			tenantID = entry.tenantID
		}
	}
	if matches != 1 || tenantID == "" {
		return "", false
	}
	return tenantID, true
}

func parseSingleTenantHeader(r *http.Request, headerName string) (string, error) {
	vals := r.Header.Values(headerName)
	if len(vals) > 1 {
		return "", &AuthError{
			HTTPStatus: http.StatusForbidden,
			RPCCode:    -32003,
			Message:    "multiple tenant headers are not allowed",
		}
	}
	if len(vals) == 0 {
		return "", nil
	}
	return strings.TrimSpace(vals[0]), nil
}

func parseSingleBearer(r *http.Request) (string, error) {
	vals := r.Header.Values("Authorization")
	if len(vals) != 1 {
		return "", &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "single Authorization Bearer header required"}
	}
	scheme, tok, ok := strings.Cut(strings.TrimSpace(vals[0]), " ")
	tok = strings.TrimSpace(tok)
	if !ok || !strings.EqualFold(scheme, "bearer") || tok == "" {
		return "", &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "malformed Authorization Bearer header"}
	}
	return tok, nil
}

func parseWorkstreamsHeader(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		ws := strings.TrimSpace(part)
		if ws == "" {
			continue
		}
		valid, err := ValidateWorkstreamID(ws)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, valid) {
			out = append(out, valid)
		}
	}
	return out, nil
}

func splitGroupHeader(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	replaced := strings.ReplaceAll(raw, "|", ",")
	var out []string
	for part := range strings.SplitSeq(replaced, ",") {
		if g := strings.TrimSpace(part); g != "" && !slices.Contains(out, g) {
			out = append(out, g)
		}
	}
	return out
}

func hasGroupIntersection(a, b []string) bool {
	for _, x := range a {
		if slices.Contains(b, x) {
			return true
		}
	}
	return false
}

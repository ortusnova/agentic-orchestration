package orgctx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	DefaultIdentityHeader       = "X-Sortie-Worker-Identity"
	DefaultOperatorUserHeader   = "X-authentik-username"
	DefaultOperatorGroupsHeader = "X-authentik-groups"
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

// AuthenticatedCaller carries the verified identity and ACL of an MCP caller.
type AuthenticatedCaller struct {
	Subject    string
	AuthKind   string // "worker_token" | "operator_token" | "operator_proxy" | "user_proxy"
	IsOperator bool
	ACL        CallerACL
}

// AuthConfig configures OrgContextAuthenticator.
type AuthConfig struct {
	SortieURL            string
	SortieControlToken   string
	IdentityHeader       string
	AllowedFlows         []string
	OperatorTokens       []string
	TrustOperatorProxy   bool
	TrustUserProxy       bool
	OperatorUserHeader   string
	OperatorGroupsHeader string
	OperatorProxyGroups  []string
	OperatorProxySecret  string
	HTTPClient           *http.Client
}

// Authenticator enforces fail-closed authentication for all MCP requests.
type Authenticator struct {
	sortieURL            string
	sortieControlToken   string
	identityHeader       string
	allowedFlows         []string
	operatorTokenDigests [][32]byte
	trustOperatorProxy   bool
	trustUserProxy       bool
	operatorUserHeader   string
	operatorGroupsHeader string
	operatorProxyGroups  []string
	proxySecretDigest    [32]byte
	hasProxySecret       bool
	httpClient           *http.Client
	secrets              []string
}

// NewAuthenticator validates cfg and constructs an Authenticator.
func NewAuthenticator(cfg AuthConfig) *Authenticator {
	idHdr := defaultStr(cfg.IdentityHeader, DefaultIdentityHeader)
	userHdr := defaultStr(cfg.OperatorUserHeader, DefaultOperatorUserHeader)
	grpHdr := defaultStr(cfg.OperatorGroupsHeader, DefaultOperatorGroupsHeader)
	flows := cfg.AllowedFlows
	if len(flows) == 0 {
		flows = []string{"mcp", "egress"}
	}
	var opDigests [][32]byte
	var secrets []string
	for _, tok := range cfg.OperatorTokens {
		t := strings.TrimSpace(tok)
		if t == "" {
			continue
		}
		opDigests = append(opDigests, sha256.Sum256([]byte(t)))
		secrets = append(secrets, t)
	}
	ctrlTok := strings.TrimSpace(cfg.SortieControlToken)
	if ctrlTok != "" {
		secrets = append(secrets, ctrlTok)
	}
	var proxyDigest [32]byte
	hasProxySecret := false
	if ps := strings.TrimSpace(cfg.OperatorProxySecret); ps != "" {
		proxyDigest = sha256.Sum256([]byte(ps))
		hasProxySecret = true
		secrets = append(secrets, ps)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &Authenticator{
		sortieURL:            strings.TrimRight(strings.TrimSpace(cfg.SortieURL), "/"),
		sortieControlToken:   ctrlTok,
		identityHeader:       idHdr,
		allowedFlows:         flows,
		operatorTokenDigests: opDigests,
		trustOperatorProxy:   cfg.TrustOperatorProxy,
		trustUserProxy:       cfg.TrustUserProxy,
		operatorUserHeader:   userHdr,
		operatorGroupsHeader: grpHdr,
		operatorProxyGroups:  cfg.OperatorProxyGroups,
		proxySecretDigest:    proxyDigest,
		hasProxySecret:       hasProxySecret,
		httpClient:           hc,
		secrets:              secrets,
	}
}

// Secrets returns configured secret values for registration in SecretRedactor.
func (a *Authenticator) Secrets() []string {
	if a == nil {
		return nil
	}
	return a.secrets
}

// Authenticate validates the incoming request fail-closed across worker token,
// operator bearer token, and forward-auth proxy modes.
func (a *Authenticator) Authenticate(ctx context.Context, r *http.Request) (AuthenticatedCaller, error) {
	if a == nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "authentication required"}
	}

	// Path 1: Worker token introspection when identity header is present.
	if workerID := strings.TrimSpace(r.Header.Get(a.identityHeader)); workerID != "" {
		tok, err := parseSingleBearer(r)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		return a.authenticateWorkerToken(ctx, workerID, tok)
	}

	// Path 2: Operator Bearer token (when Authorization header is present).
	if len(r.Header.Values("Authorization")) > 0 {
		tok, err := parseSingleBearer(r)
		if err != nil {
			return AuthenticatedCaller{}, err
		}
		if !a.matchOperatorToken(tok) {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "invalid operator bearer token"}
		}
		wsIDs, err := parseWorkstreamsHeader(r.Header.Get(WorkstreamsHeader))
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: err.Error()}
		}
		acl, err := CallerACLForOperator(wsIDs, true, "", nil)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: err.Error()}
		}
		return AuthenticatedCaller{
			Subject:    "operator",
			AuthKind:   "operator_token",
			IsOperator: true,
			ACL:        acl,
		}, nil
	}

	// Path 3: Trusted forward-auth proxy headers (operator or user).
	if a.trustOperatorProxy || a.trustUserProxy {
		if a.hasProxySecret {
			got := strings.TrimSpace(r.Header.Get(DefaultProxySecretHeader))
			gotSum := sha256.Sum256([]byte(got))
			if got == "" || subtle.ConstantTimeCompare(gotSum[:], a.proxySecretDigest[:]) != 1 {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "missing or invalid proxy secret"}
			}
		}
		user := strings.TrimSpace(r.Header.Get(a.operatorUserHeader))
		if user == "" {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: "authentication required"}
		}
		rawGroups := r.Header.Get(a.operatorGroupsHeader)
		groups := splitGroupHeader(rawGroups)
		normPrincipal, err := NormalizePrincipal(user)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: err.Error()}
		}
		normGroups, err := NormalizeGroups(groups)
		if err != nil {
			return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: err.Error()}
		}
		isOpGroup := len(a.operatorProxyGroups) == 0 || hasGroupIntersection(normGroups, a.operatorProxyGroups)
		if a.trustOperatorProxy && isOpGroup {
			wsIDs, werr := parseWorkstreamsHeader(r.Header.Get(WorkstreamsHeader))
			if werr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: werr.Error()}
			}
			acl, aerr := CallerACLForOperator(wsIDs, true, normPrincipal, normGroups)
			if aerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusBadRequest, RPCCode: -32602, Message: aerr.Error()}
			}
			return AuthenticatedCaller{
				Subject:    user,
				AuthKind:   "operator_proxy",
				IsOperator: true,
				ACL:        acl,
			}, nil
		}
		if a.trustUserProxy {
			acl, aerr := CallerACLForUser(normPrincipal, normGroups, true)
			if aerr != nil {
				return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusUnauthorized, RPCCode: -32001, Message: aerr.Error()}
			}
			return AuthenticatedCaller{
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

func (a *Authenticator) authenticateWorkerToken(ctx context.Context, workerID, tok string) (AuthenticatedCaller, error) {
	if a.sortieURL == "" || a.sortieControlToken == "" {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "token introspection backend not configured", RetryAfter: "1"}
	}
	payload, _ := json.Marshal(map[string]string{"token": tok})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.sortieURL+"/api/v1/tokens/introspect", bytes.NewReader(payload))
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusServiceUnavailable, RPCCode: -32001, Message: "token introspection unavailable", RetryAfter: "1"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.sortieControlToken)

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

	normPrincipal, err := NormalizePrincipal(grant.Principal)
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}
	normGroups, err := NormalizeGroups(grant.Groups)
	if err != nil {
		return AuthenticatedCaller{}, &AuthError{HTTPStatus: http.StatusForbidden, RPCCode: -32003, Message: err.Error()}
	}

	wsID := strings.TrimSpace(grant.WorkstreamID)
	if wsID == "" {
		wsID = strings.TrimSpace(grant.Job)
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
	return AuthenticatedCaller{
		Subject:    workerID,
		AuthKind:   "worker_token",
		IsOperator: false,
		ACL:        acl,
	}, nil
}

func (a *Authenticator) matchOperatorToken(tok string) bool {
	if len(a.operatorTokenDigests) == 0 || tok == "" {
		return false
	}
	cand := sha256.Sum256([]byte(tok))
	matched := 0
	for _, exp := range a.operatorTokenDigests {
		matched |= subtle.ConstantTimeCompare(cand[:], exp[:])
	}
	return matched == 1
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

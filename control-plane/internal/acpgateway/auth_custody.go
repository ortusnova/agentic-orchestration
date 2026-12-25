package acpgateway

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
)

const (
	maxAuthCustodyBodyBytes = 1 << 20
	maxAccountNameLen       = 128
	maxScopeCount           = 32
	maxScopeLen             = 128
)

type connectProviderRequest struct {
	TenantID        string            `json:"tenant_id,omitempty"`
	Principal       string            `json:"principal"`
	UserID          string            `json:"user_id"`
	Provider        string            `json:"provider"`
	Credential      string            `json:"credential"`
	Account         string            `json:"account"`
	OptInAutonomous bool              `json:"opt_in_autonomous"`
	Scopes          []string          `json:"scopes"`
	Files           map[string]string `json:"files"`
	Env             map[string]string `json:"env"`
}

type revokeProviderRequest struct {
	TenantID  string `json:"tenant_id,omitempty"`
	Principal string `json:"principal"`
	UserID    string `json:"user_id"`
	Provider  string `json:"provider"`
}

func (g *Gateway) providerCustodian() ProviderSecretCustodian {
	g.openBaoMu.RLock()
	defer g.openBaoMu.RUnlock()
	if g.custodian != nil {
		return g.custodian
	}
	if g.openBao != nil {
		return g.openBao
	}
	return nil
}

func (g *Gateway) resolveCredentialProvider(provider string) string {
	if pol := g.policy.Current(); pol != nil {
		if agentName, ok := pol.Providers[provider]; ok {
			if agentCfg, ok := pol.Agents[agentName]; ok && agentCfg.EffectiveScope() == ScopePersonal {
				return agentCfg.EffectiveCredentialProvider()
			}
		}
	}
	return provider
}

func (g *Gateway) serveAuthProvider(w http.ResponseWriter, r *http.Request) {
	if !matchesTokenDigest(r, g.controlDigest) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "POST only")
		return
	}

	provider, action, err := parseAuthProviderRoute(r)
	if err != nil {
		if errors.Is(err, errAuthRouteNotFound) {
			http.NotFound(w, r)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	switch action {
	case "connect":
		g.serveAuthProviderConnect(w, r, provider)
	case "revoke":
		g.serveAuthProviderRevoke(w, r, provider)
	default:
		http.NotFound(w, r)
	}
}

var errAuthRouteNotFound = errors.New("not found")

func parseAuthProviderRoute(r *http.Request) (provider, action string, err error) {
	// Reject encoded traversal/slashes in the raw escaped path before decoding.
	rawPath := r.URL.EscapedPath()
	lowerRaw := strings.ToLower(rawPath)
	for _, bad := range []string{"%2e", "%2f", "%5c", "%00", "%25", "..", `\`} {
		if strings.Contains(lowerRaw, bad) {
			return "", "", errors.New("invalid provider path")
		}
	}
	rest, ok := strings.CutPrefix(r.URL.Path, PathAuthProvidersPrefix)
	if !ok || rest == "" {
		return "", "", errAuthRouteNotFound
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		return "", "", errAuthRouteNotFound
	}
	provider = parts[0]
	action = parts[1]
	if action != "connect" && action != "revoke" {
		return "", "", errAuthRouteNotFound
	}
	if !validCredentialSegment(provider) {
		return "", "", errors.New("invalid provider slug")
	}
	return provider, action, nil
}

func resolveCustodyUserUID(r *http.Request, bodyPrincipal, bodyUserID string) (string, int, string) {
	headerPrincipal := strings.TrimSpace(r.Header.Get(HeaderPrincipal))
	bodyPrincipal = strings.TrimSpace(bodyPrincipal)
	bodyUserID = strings.TrimSpace(bodyUserID)

	var headerUID string
	if headerPrincipal != "" {
		uid, ok := parseUserIdentifier(headerPrincipal)
		if !ok {
			return "", http.StatusBadRequest, "invalid principal header"
		}
		headerUID = uid
	}

	var bodyUID string
	if bodyPrincipal != "" {
		uid, ok := parseUserIdentifier(bodyPrincipal)
		if !ok {
			return "", http.StatusBadRequest, "invalid principal"
		}
		bodyUID = uid
	}
	if bodyUserID != "" {
		uid, ok := parseUserIdentifier(bodyUserID)
		if !ok {
			return "", http.StatusBadRequest, "invalid user_id"
		}
		if bodyUID != "" && bodyUID != uid {
			return "", http.StatusBadRequest, "conflicting principal and user_id"
		}
		bodyUID = uid
	}

	if headerUID != "" && bodyUID != "" && headerUID != bodyUID {
		return "", http.StatusForbidden, "cross-user credential custody denied"
	}
	if headerUID != "" {
		return headerUID, 0, ""
	}
	if bodyUID != "" {
		return bodyUID, 0, ""
	}
	return "", http.StatusBadRequest, "principal or user_id is required"
}

func parseUserIdentifier(raw string) (string, bool) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return "", false
	}
	if strings.HasPrefix(cleaned, "user:") {
		return ParseUserPrincipal(cleaned)
	}
	if strings.Contains(cleaned, ":") {
		// Reject non-user principals (e.g. service:autonomous) for personal custody.
		return "", false
	}
	if !validUserSegment(cleaned) {
		return "", false
	}
	return cleaned, true
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func (g *Gateway) resolveCustodyTenant(r *http.Request, bodyTenant string) (string, int, string) {
	ctxTenant := TenantIDFromContext(r.Context())
	hdrTenant := strings.TrimSpace(r.Header.Get(HeaderTenantID))
	if hdrTenant == "" {
		hdrTenant = strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
	}
	bodyTenant = strings.TrimSpace(bodyTenant)

	trusted := ctxTenant
	if trusted == "" {
		trusted = hdrTenant
	}
	if trusted != "" && bodyTenant != "" && trusted != bodyTenant {
		return "", http.StatusForbidden, "cross-tenant credential custody denied"
	}
	tenantID := trusted
	if tenantID == "" {
		tenantID = bodyTenant
	}
	if tenantID != "" && !validTenantSegment(tenantID) {
		return "", http.StatusBadRequest, "invalid tenant_id"
	}
	if g.multiTenant && tenantID == "" {
		return "", http.StatusForbidden, "tenant_id is required for credential custody in multi-tenant mode"
	}
	return tenantID, 0, ""
}

func (g *Gateway) serveAuthProviderConnect(w http.ResponseWriter, r *http.Request, provider string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxAuthCustodyBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req connectProviderRequest
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid connect request body")
		return
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, "trailing data in connect request body")
		return
	}

	if bodyProv := strings.TrimSpace(req.Provider); bodyProv != "" && bodyProv != provider {
		writeJSONError(w, http.StatusBadRequest, "provider mismatch between URL and request body")
		return
	}

	uid, errStatus, errMsg := resolveCustodyUserUID(r, req.Principal, req.UserID)
	if errStatus != 0 {
		writeJSONError(w, errStatus, errMsg)
		return
	}
	tenantID, tStatus, tMsg := g.resolveCustodyTenant(r, req.TenantID)
	if tStatus != 0 {
		writeJSONError(w, tStatus, tMsg)
		return
	}

	if strings.TrimSpace(req.Credential) == "" && len(req.Files) == 0 && len(req.Env) == 0 {
		writeJSONError(w, http.StatusBadRequest, "credential, files, or env is required")
		return
	}
	if len(req.Account) > maxAccountNameLen || hasControlChars(req.Account) {
		writeJSONError(w, http.StatusBadRequest, "invalid account value")
		return
	}
	if len(req.Scopes) > maxScopeCount {
		writeJSONError(w, http.StatusBadRequest, "too many scopes")
		return
	}
	for _, sc := range req.Scopes {
		if len(sc) > maxScopeLen || hasControlChars(sc) {
			writeJSONError(w, http.StatusBadRequest, "invalid scope value")
			return
		}
	}

	custodian := g.providerCustodian()
	if custodian == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "openbao credential custody is not configured")
		return
	}

	credProvider := g.resolveCredentialProvider(provider)
	receipt, err := custodian.StoreProviderCredential(r.Context(), ProviderCredentialRecord{
		TenantID:        tenantID,
		UID:             uid,
		Provider:        credProvider,
		Credential:      req.Credential,
		Account:         strings.TrimSpace(req.Account),
		OptInAutonomous: req.OptInAutonomous,
		Scopes:          req.Scopes,
		Files:           req.Files,
		Env:             req.Env,
	})
	if err != nil {
		if errors.Is(err, ErrOpenBaoNotConfigured) {
			writeJSONError(w, http.StatusServiceUnavailable, "openbao credential custody is not configured")
			return
		}
		if errors.Is(err, ErrMissingTenantID) {
			writeJSONError(w, http.StatusForbidden, "tenant_id is required for credential custody")
			return
		}
		if errors.Is(err, ErrInvalidCredentialInput) {
			writeJSONError(w, http.StatusBadRequest, "invalid credential payload")
			return
		}
		g.log.Warn("acp-gateway auth custody: failed to store provider credential",
			slog.String("tenant_id", tenantID),
			slog.String("uid", uid),
			slog.String("provider", provider),
		)
		writeJSONError(w, http.StatusBadGateway, "failed to store provider credential")
		return
	}

	if g.acpSubPool != nil {
		g.acpSubPool.EvictUserProviderForTenant(tenantID, uid, provider)
		if credProvider != provider {
			g.acpSubPool.EvictUserProviderForTenant(tenantID, uid, credProvider)
		}
	}

	receipt.Status = "connected"
	receipt.TenantID = tenantID
	receipt.UID = uid
	receipt.Principal = "user:" + uid
	receipt.Provider = provider
	if receipt.Account == "" {
		receipt.Account = strings.TrimSpace(req.Account)
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (g *Gateway) serveAuthProviderRevoke(w http.ResponseWriter, r *http.Request, provider string) {
	var req revokeProviderRequest
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			writeJSONError(w, http.StatusBadRequest, "invalid revoke request body")
			return
		}
		if err := dec.Decode(&struct{}{}); err != nil && !errors.Is(err, io.EOF) {
			writeJSONError(w, http.StatusBadRequest, "trailing data in revoke request body")
			return
		}
	}

	if bodyProv := strings.TrimSpace(req.Provider); bodyProv != "" && bodyProv != provider {
		writeJSONError(w, http.StatusBadRequest, "provider mismatch between URL and request body")
		return
	}

	uid, errStatus, errMsg := resolveCustodyUserUID(r, req.Principal, req.UserID)
	if errStatus != 0 {
		writeJSONError(w, errStatus, errMsg)
		return
	}
	tenantID, tStatus, tMsg := g.resolveCustodyTenant(r, req.TenantID)
	if tStatus != 0 {
		writeJSONError(w, tStatus, tMsg)
		return
	}

	custodian := g.providerCustodian()
	if custodian == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "openbao credential custody is not configured")
		return
	}

	credProvider := g.resolveCredentialProvider(provider)
	var revokeErr error
	if tc, ok := custodian.(TenantProviderSecretCustodian); ok {
		revokeErr = tc.RevokeProviderCredentialForTenant(r.Context(), tenantID, uid, credProvider)
	} else {
		revokeErr = custodian.RevokeProviderCredential(r.Context(), uid, credProvider)
	}
	if revokeErr != nil {
		if errors.Is(revokeErr, ErrOpenBaoNotConfigured) {
			writeJSONError(w, http.StatusServiceUnavailable, "openbao credential custody is not configured")
			return
		}
		if errors.Is(revokeErr, ErrMissingTenantID) {
			writeJSONError(w, http.StatusForbidden, "tenant_id is required for credential custody")
			return
		}
		g.log.Warn("acp-gateway auth custody: failed to revoke provider credential",
			slog.String("tenant_id", tenantID),
			slog.String("uid", uid),
			slog.String("provider", provider),
		)
		writeJSONError(w, http.StatusBadGateway, "failed to revoke provider credential")
		return
	}

	if g.acpSubPool != nil {
		g.acpSubPool.EvictUserProviderForTenant(tenantID, uid, provider)
		if credProvider != provider {
			g.acpSubPool.EvictUserProviderForTenant(tenantID, uid, credProvider)
		}
	}

	resp := map[string]any{
		"status":    "revoked",
		"revoked":   true,
		"principal": "user:" + uid,
		"uid":       uid,
		"provider":  provider,
	}
	if tenantID != "" {
		resp["tenant_id"] = tenantID
	}
	writeJSON(w, http.StatusOK, resp)
}

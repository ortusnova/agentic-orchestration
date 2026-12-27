package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
)

// Grant records a time-bounded runtime grant on sessionID and optionally issues
// a group-scoped HMAC-signed filespolicy capability grant (fg1.*).
func (m *InteractiveSessionManager) Grant(ctx context.Context, principal domain.Principal, sessionID string, req GrantSessionRequest) (GrantSessionResponse, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return GrantSessionResponse{}, err
	}

	kindRaw := strings.ToLower(strings.TrimSpace(req.GrantKind))
	if kindRaw == "" {
		kindRaw = string(domain.SessionGrantScope)
	}

	var issuedCapGrant *filespolicy.CapabilityGrant
	storeKind := domain.SessionGrantKind(kindRaw)

	// Support issuing a fresh group-scoped HMAC files:// capability grant.
	if kindRaw == "files" || len(req.Bindings) > 0 || req.IssueCapabilityGrant {
		if m.filesPolicy == nil {
			return GrantSessionResponse{}, newSessionError(http.StatusForbidden, "files_policy_unconfigured", "files policy engine is not configured")
		}
		bindings := req.Bindings
		if len(bindings) == 0 && strings.TrimSpace(req.Target) != "" {
			bindings = []filespolicy.BindingRequest{{URI: strings.TrimSpace(req.Target), Mode: filespolicy.ModeReadOnly}}
		}
		cg, cerr := m.filesPolicy.MintCapabilityGrant(filespolicy.MintGrantRequest{
			Caller:    callerFromPrincipal(principal),
			Profile:   sess.Profile,
			SessionID: sess.ID.String(),
			Bindings:  bindings,
			FilesOnly: len(bindings) > 0 && strings.HasPrefix(strings.ToLower(strings.TrimSpace(bindings[0].URI)), "files://"),
		})
		if cerr != nil {
			return GrantSessionResponse{}, mapPolicyOrStoreErr(cerr)
		}
		issuedCapGrant = cg
		if kindRaw == "files" {
			storeKind = domain.SessionGrantPermission
			if strings.TrimSpace(req.Target) == "" && len(cg.Bindings) > 0 {
				req.Target = cg.Bindings[0].URI
			}
		}
	}

	// Protected path overrides and extra external scopes require APPROVER role fail-closed.
	if storeKind == domain.SessionGrantPath && !principal.CanApprove() {
		return GrantSessionResponse{}, newSessionError(http.StatusForbidden, "approver_required", "granting protected path exceptions requires the approver role")
	}
	if storeKind == domain.SessionGrantScope && !principal.CanApprove() {
		return GrantSessionResponse{}, newSessionError(http.StatusForbidden, "approver_required", "granting additional external scopes requires the approver role")
	}

	ttl := req.TTLSeconds
	if ttl == 0 {
		ttl = defaultGrantTTLSeconds
	}
	if ttl <= 0 {
		return GrantSessionResponse{}, newSessionError(http.StatusBadRequest, "invalid_ttl", "ttl_seconds must be positive")
	}

	now := m.clock().UTC()
	var (
		rec     domain.SessionGrant
		active  []domain.SessionGrant
		grantEv domain.SessionEvent
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		rec, txErr = repos.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
			SessionID: sess.ID,
			GrantKind: storeKind,
			Target:    strings.TrimSpace(req.Target),
			GrantedBy: principal.Key(),
			Reason:    strings.TrimSpace(req.Reason),
			ExpiresAt: now.Add(time.Duration(ttl) * time.Second),
		})
		if txErr != nil {
			return txErr
		}
		active, txErr = repos.Sessions.ListSessionGrants(ctx, sess.ID.String(), true, now)
		if txErr != nil {
			return txErr
		}
		grantEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "grant", map[string]any{
			"type":      "grant",
			"sessionId": sess.ACPSessionID,
			"grant":     grantToDTO(rec),
		})
		return nil
	})
	if err != nil {
		return GrantSessionResponse{}, mapPolicyOrStoreErr(err)
	}
	grantDTO := grantToDTO(rec)
	activeDTOs := grantsToDTOs(active)
	if grantEv.Seq > 0 {
		m.broadcastEvent(sess.ID.String(), grantEv)
	}
	return GrantSessionResponse{
		Grant:           grantDTO,
		ActiveGrants:    activeDTOs,
		SessionID:       sess.ID.String(),
		CapabilityGrant: issuedCapGrant,
	}, nil
}

// CheckCapability evaluates a tool/path/external_scope request against the
// session's capability grant and active runtime grants fail-closed.
func (m *InteractiveSessionManager) CheckCapability(ctx context.Context, sess domain.Session, tool, targetPath, externalScope string) (bool, string) {
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return false, "tenant context is required"
	}
	now := m.clock().UTC()
	var grants []domain.SessionGrant
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		grants, listErr = repos.Sessions.ListSessionGrants(ctx, sess.ID.String(), true, now)
		return listErr
	})
	if err != nil {
		return false, "failed to load active session grants"
	}
	explicit := make([]filespolicy.ExplicitGrant, 0, len(grants))
	for _, g := range grants {
		eg := filespolicy.ExplicitGrant{
			GrantKind: string(g.GrantKind),
			Target:    g.Target,
			ExpiresAt: g.ExpiresAt.UTC().Unix(),
		}
		if g.RevokedAt != nil {
			rv := g.RevokedAt.UTC().Unix()
			eg.RevokedAt = &rv
		}
		explicit = append(explicit, eg)
	}
	claims := capabilityClaimsFromSummary(sess.CapabilityGrant, sess)
	return filespolicy.EvaluateCapabilityAction(claims, tool, targetPath, externalScope, explicit, now)
}

// SetConfigOption updates a session's mutable ACP config option (model or
// idle_timeout_seconds) and emits a config_option_update event.
func (m *InteractiveSessionManager) SetConfigOption(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	configID string,
	value any,
) ([]ConfigOptionDTO, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	cid := strings.TrimSpace(configID)
	switch cid {
	case "model":
		modelVal := strings.TrimSpace(asString(value))
		if modelVal == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_model", "model value must not be empty")
		}
		if m.filesPolicy != nil {
			if prof, ok := m.filesPolicy.Policy().SessionProfiles[sess.Profile]; ok {
				if len(prof.AllowedModels) > 0 && !slices.Contains(prof.AllowedModels, modelVal) {
					return nil, newSessionError(http.StatusForbidden, "model_forbidden", fmt.Sprintf("model %q is not allowed by profile %q", modelVal, prof.Name))
				}
			}
		}
		var catalogModels []string
		if m.allowedModelsFn != nil {
			var cerr error
			catalogModels, cerr = m.allowedModelsFn(ctx, principal, sess.Profile)
			if cerr != nil {
				return nil, mapPolicyOrStoreErr(cerr)
			}
			if !slices.Contains(catalogModels, modelVal) {
				return nil, newSessionError(http.StatusForbidden, "model_not_entitled", fmt.Sprintf("model %q is not entitled for %s", modelVal, principal.CanonicalID()))
			}
		}
		prov := sess.Provider
		if p, _, ok := strings.Cut(modelVal, "/"); ok {
			prov = p
		}
		var updated domain.Session
		err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			var txErr error
			updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{
				Model:         &modelVal,
				Provider:      &prov,
				TouchActivity: true,
			})
			return txErr
		})
		if err != nil {
			return nil, mapPolicyOrStoreErr(err)
		}
		opts := m.ConfigOptions(updated, catalogModels)
		m.emitEvent(ctx, tenantID, sess.ID.String(), "update", map[string]any{
			"sessionId": updated.ACPSessionID,
			"update": map[string]any{
				"sessionUpdate": "config_option_update",
				"configOptions": opts,
			},
		})
		return opts, nil

	case "idle_timeout_seconds":
		secs, ok := parseIntAny(value)
		if !ok || secs <= 0 {
			return nil, newSessionError(http.StatusBadRequest, "invalid_idle_timeout", "idle_timeout_seconds must be a positive integer")
		}
		var updated domain.Session
		err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			var txErr error
			updated, txErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{
				IdleTimeoutSeconds: &secs,
				TouchActivity:      true,
			})
			return txErr
		})
		if err != nil {
			return nil, mapPolicyOrStoreErr(err)
		}
		return m.ConfigOptions(updated, nil), nil

	default:
		return nil, newSessionError(http.StatusBadRequest, "unknown_config_option", fmt.Sprintf("unsupported config option %q", cid))
	}
}

// ConfigOptions renders ACP configOptions for sess.
func (m *InteractiveSessionManager) ConfigOptions(sess domain.Session, availableModels []string) []ConfigOptionDTO {
	currentModel := firstNonEmpty(sess.Model, m.defaultModel)
	seen := make(map[string]struct{}, len(availableModels)+1)
	modelOpts := make([]ConfigOptionItem, 0, len(availableModels)+1)
	for _, mod := range availableModels {
		mod = strings.TrimSpace(mod)
		if mod == "" {
			continue
		}
		if _, dup := seen[mod]; dup {
			continue
		}
		seen[mod] = struct{}{}
		modelOpts = append(modelOpts, ConfigOptionItem{Value: mod, Name: mod})
	}
	if currentModel != "" {
		if _, dup := seen[currentModel]; !dup {
			modelOpts = append(modelOpts, ConfigOptionItem{Value: currentModel, Name: currentModel})
		}
	}

	var profileOpts []ConfigOptionItem
	if m.filesPolicy != nil {
		profs := m.filesPolicy.Policy().SessionProfiles
		names := make([]string, 0, len(profs))
		for name := range profs {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			profileOpts = append(profileOpts, ConfigOptionItem{Value: name, Name: name})
		}
	}

	idle := sess.IdleTimeoutSeconds
	if idle <= 0 {
		idle = defaultSessionIdleTimeoutSecs
	}
	return []ConfigOptionDTO{
		{
			ID:           "model",
			Name:         "Model",
			Category:     "model",
			Type:         "select",
			CurrentValue: currentModel,
			Options:      modelOpts,
		},
		{
			ID:           "idle_timeout_seconds",
			Name:         "Idle hibernation timeout (seconds)",
			Category:     "session",
			Type:         "number",
			CurrentValue: strconv.Itoa(idle),
		},
		{
			ID:           "profile",
			Name:         "Session Profile",
			Category:     "policy",
			Type:         "select",
			CurrentValue: firstNonEmpty(sess.Profile, "standard"),
			Options:      profileOpts,
		},
	}
}

func callerFromPrincipal(p domain.Principal) filespolicy.Caller {
	return filespolicy.Caller{
		Principal:  p.CanonicalID(),
		Username:   p.Username,
		Groups:     slices.Clone(p.Groups),
		IsApprover: p.CanApprove(),
		AuthMode:   uiModeForAuthMethod(p.AuthMethod),
	}
}

func buildCapabilityGrantSummary(cg *filespolicy.CapabilityGrant, res *filespolicy.ValidateBindingsResult) map[string]any {
	return map[string]any{
		"grant_id":                   cg.GrantID,
		"session_id":                 cg.SessionID,
		"profile":                    cg.Profile,
		"workclass":                  res.WorkClass,
		"principal":                  cg.Principal,
		"groups":                     nonEmptyStringSlice(cg.Groups),
		"bindings":                   validatedBindingsToMaps(cg.Bindings),
		"auto_allow_workspace_tools": res.AutoAllowWorkspaceTools,
		"auto_allow_paths":           nonEmptyStringSlice(res.AutoAllowPaths),
		"protected_paths":            nonEmptyStringSlice(res.ProtectedPaths),
		"external_scopes":            nonEmptyStringSlice(res.ExternalScopes),
		"backend":                    res.Backend,
		"nested":                     res.Nested,
		"issued_at":                  cg.IssuedAt,
		"expires_at":                 cg.ExpiresAt,
	}
}

func capabilityClaimsFromSummary(summary map[string]any, sess domain.Session) *filespolicy.CapabilityGrantClaims {
	if summary == nil {
		return nil
	}
	autoAllow := true
	if b, ok := summary["auto_allow_workspace_tools"].(bool); ok {
		autoAllow = b
	}
	return &filespolicy.CapabilityGrantClaims{
		GrantID:                 asString(summary["grant_id"]),
		SessionID:               firstNonEmpty(asString(summary["session_id"]), sess.ID.String()),
		Profile:                 firstNonEmpty(asString(summary["profile"]), sess.Profile),
		WorkClass:               firstNonEmpty(asString(summary["workclass"]), sess.WorkClass),
		Principal:               firstNonEmpty(asString(summary["principal"]), sess.OwnerPrincipal),
		Groups:                  extractStringSlice(summary, "groups"),
		AutoAllowWorkspaceTools: &autoAllow,
		AutoAllowPaths:          extractStringSlice(summary, "auto_allow_paths"),
		ProtectedPaths:          extractStringSlice(summary, "protected_paths"),
		ExternalScopes:          extractStringSlice(summary, "external_scopes"),
		Backend:                 firstNonEmpty(asString(summary["backend"]), sess.Backend),
		Nested:                  sess.Nested,
	}
}

func validatedBindingsToMaps(bindings []filespolicy.ValidatedBinding) []map[string]any {
	out := make([]map[string]any, 0, len(bindings))
	for _, b := range bindings {
		entry := map[string]any{
			"uri":              b.URI,
			"space":            b.Space,
			"subpath":          b.Subpath,
			"mode":             b.Mode,
			"mount_path":       b.MountPath,
			"max_workspace_mb": b.MaxWorkspaceMB,
		}
		if b.Scheme != "" {
			entry["scheme"] = b.Scheme
		}
		out = append(out, entry)
	}
	return out
}

func mapsToValidatedBindings(raw []map[string]any) []filespolicy.ValidatedBinding {
	out := make([]filespolicy.ValidatedBinding, 0, len(raw))
	for _, m := range raw {
		maxMB, _ := parseIntAny(m["max_workspace_mb"])
		out = append(out, filespolicy.ValidatedBinding{
			Scheme:         asString(m["scheme"]),
			URI:            asString(m["uri"]),
			Space:          asString(m["space"]),
			Subpath:        asString(m["subpath"]),
			Mode:           asString(m["mode"]),
			MountPath:      asString(m["mount_path"]),
			MaxWorkspaceMB: maxMB,
		})
	}
	return out
}

func sessionToDTO(s domain.Session, activeGrants []domain.SessionGrant) SessionDTO {
	groups := s.OwnerGroups
	if groups == nil {
		groups = []string{}
	}
	bindings := s.WorkspaceBindings
	if bindings == nil {
		bindings = []map[string]any{}
	}
	capGrant := s.CapabilityGrant
	if capGrant == nil {
		capGrant = map[string]any{}
	}
	meta := s.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	mode := s.Mode
	if mode == "" {
		mode = domain.SessionModeInteractive
	}
	dto := SessionDTO{
		ID:                 s.ID.String(),
		Mode:               mode,
		WorkstreamID:       s.WorkstreamID.String(),
		OwnerPrincipal:     s.OwnerPrincipal,
		OwnerKey:           s.OwnerKey,
		OwnerGroups:        groups,
		Profile:            s.Profile,
		WorkClass:          s.WorkClass,
		Status:             string(s.Status),
		WorkspaceURI:       s.WorkspaceURI,
		WorkspaceBindings:  bindings,
		Model:              s.Model,
		Provider:           s.Provider,
		Nested:             s.Nested,
		Backend:            s.Backend,
		WorkerID:           s.WorkerID,
		HatchetRunID:       s.HatchetRunID,
		SandboxID:          s.SandboxID,
		BrokerURL:          s.BrokerURL,
		ACPSessionID:       s.ACPSessionID,
		CheckpointRef:      s.CheckpointRef,
		CapabilityGrant:    capGrant,
		IdleTimeoutSeconds: s.IdleTimeoutSeconds,
		LastActivityAt:     timeToEpochSeconds(s.LastActivityAt),
		HibernatedAt:       timePtrToEpochSeconds(s.HibernatedAt),
		CreatedAt:          timeToEpochSeconds(s.CreatedAt),
		UpdatedAt:          timeToEpochSeconds(s.UpdatedAt),
		StoppedAt:          timePtrToEpochSeconds(s.StoppedAt),
		Metadata:           meta,
	}
	if activeGrants != nil {
		dto.ActiveGrants = grantsToDTOs(activeGrants)
	}
	return dto
}

func grantToDTO(g domain.SessionGrant) GrantDTO {
	return GrantDTO{
		ID:        g.ID,
		SessionID: g.SessionID.String(),
		GrantKind: string(g.GrantKind),
		Target:    g.Target,
		GrantedBy: g.GrantedBy,
		Reason:    g.Reason,
		ExpiresAt: timeToEpochSeconds(g.ExpiresAt),
		CreatedAt: timeToEpochSeconds(g.CreatedAt),
		RevokedAt: timePtrToEpochSeconds(g.RevokedAt),
	}
}

func grantsToDTOs(in []domain.SessionGrant) []GrantDTO {
	out := make([]GrantDTO, 0, len(in))
	for _, g := range in {
		out = append(out, grantToDTO(g))
	}
	return out
}

func timeToEpochSeconds(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}

func timePtrToEpochSeconds(t *time.Time) *float64 {
	if t == nil || t.IsZero() {
		return nil
	}
	v := timeToEpochSeconds(*t)
	return &v
}

func mapPolicyOrStoreErr(err error) error {
	if err == nil {
		return nil
	}
	if se, ok := errors.AsType[*InteractiveSessionError](err); ok {
		status := se.Status
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		if status >= http.StatusInternalServerError {
			slog.Error("api_http session 5xx error",
				slog.Int("status", status),
				slog.String("code", se.Code),
				slog.String("error", defaultErrorRedactor.Scrub(se.Message)),
			)
			code := se.Code
			if code == "" {
				code = "internal_error"
			}
			return newSessionError(status, code, clientSafe5xxMessage(status))
		}
		return se
	}
	if pe, ok := errors.AsType[*filespolicy.PolicyError](err); ok {
		status := pe.Status
		if status == 0 {
			status = http.StatusForbidden
		}
		return newSessionError(status, pe.Code, defaultErrorRedactor.Scrub(pe.Message))
	}
	if de, ok := errors.AsType[*domain.Error](err); ok {
		status := mapDomainErrorStatus(de.Code)
		if status == http.StatusInternalServerError {
			slog.Error("api_http internal session domain error",
				slog.String("code", string(de.Code)),
				slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
			)
			return newSessionError(http.StatusInternalServerError, "internal_error", "internal server error")
		}
		code := string(de.Code)
		if de.Code == domain.ErrCodeNotFound {
			code = "session_not_found"
		}
		msg := de.Message
		if msg == "" {
			msg = code
		}
		return newSessionError(status, code, defaultErrorRedactor.Scrub(msg))
	}
	slog.Error("api_http internal session error",
		slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
	)
	return newSessionError(http.StatusInternalServerError, "internal_error", "internal server error")
}

func nonEmptyStringSlice(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func extractStringSlice(m map[string]any, key string) []string {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	switch typed := v.(type) {
	case []string:
		return slices.Clone(typed)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	default:
		return nil
	}
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	default:
		return fmt.Sprint(v)
	}
}

func parseIntAny(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), float64(int(n)) == n
	case json.Number:
		iv, err := n.Int64()
		return int(iv), err == nil
	case string:
		iv, err := strconv.Atoi(strings.TrimSpace(n))
		return iv, err == nil
	default:
		return 0, false
	}
}

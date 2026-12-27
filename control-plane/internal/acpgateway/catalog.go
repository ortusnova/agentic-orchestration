package acpgateway

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
)

// TenantProviderRoute is a transport-level projection of a tenant-scoped
// `provider_routes` catalog entry surfaced in BuildCatalog without coupling
// acp_gateway to SQL persistence (PRODUCT.md Invariant 11).
type TenantProviderRoute struct {
	Alias         string `json:"alias"`
	Provider      string `json:"provider"`
	Model         string `json:"model"`
	BillingMode   string `json:"billing_mode,omitempty"`
	Priority      int    `json:"priority"`
	Enabled       bool   `json:"enabled"`
	FallbackAlias string `json:"fallback_alias,omitempty"`
}

// CatalogProvider describes one provider entry in the unified provider router
// catalog (spanning acp-sub CLI subscriptions and multiplexed pi-http HTTP
// providers).
type CatalogProvider struct {
	ID              string        `json:"id"`
	Adapter         string        `json:"adapter"` // "acp-sub" or "pi-http"
	Driver          string        `json:"driver"`
	Scope           ProviderScope `json:"scope"` // "org" or "personal"
	BillingMode     BillingMode   `json:"billing_mode"`
	Models          []string      `json:"models"`
	AllowedGroups   []string      `json:"allowed_groups,omitempty"`
	FallbackTarget  string        `json:"fallback_provider,omitempty"`
	Available       bool          `json:"available"`
	CredentialOwner string        `json:"credential_owner,omitempty"`
	Delegated       bool          `json:"delegated,omitempty"`
}

// CatalogResponse is the payload of GET /v1/providers (and GET /v1/acp/catalog).
// Providers provides the canonical `provider -> [models]` lookup map while
// Entries provides sorted metadata per provider filtered strictly to the
// caller's entitlements and credential isolation scope.
type CatalogResponse struct {
	Principal   string              `json:"principal,omitempty"`
	DelegatedBy string              `json:"delegated_by,omitempty"`
	SessionMode string              `json:"session_mode,omitempty"`
	Providers   map[string][]string `json:"providers"`
	Entries     []CatalogProvider   `json:"entries"`
}

// BuildCatalog constructs the unified `provider -> [models]` catalog visible
// to pc, enforcing hard cross-user isolation, org group entitlements, and
// OpenBao personal subscription availability / delegation opt-in.
func (g *Gateway) BuildCatalog(ctx context.Context, pc PrincipalContext) (CatalogResponse, error) {
	if err := pc.Validate(); err != nil {
		return CatalogResponse{}, err
	}
	pol := g.policy.Current()
	if pol == nil {
		return CatalogResponse{}, errors.New("acp-gateway: no policy loaded")
	}

	providerNames := make([]string, 0, len(pol.Providers))
	for name := range pol.Providers {
		providerNames = append(providerNames, name)
	}
	slices.Sort(providerNames)

	resp := CatalogResponse{
		Principal:   pc.Principal,
		DelegatedBy: pc.DelegatedBy,
		SessionMode: pc.EffectiveSessionMode(),
		Providers:   make(map[string][]string, len(providerNames)),
		Entries:     make([]CatalogProvider, 0, len(providerNames)),
	}

	for _, provName := range providerNames {
		agentCfg := pol.Agents[pol.Providers[provName]]
		models := slices.Clone(agentCfg.Models)
		slices.Sort(models)

		scope := agentCfg.EffectiveScope()
		if scope == ScopeOrg {
			if _, err := AuthorizeProviderAccess(pc, agentCfg, nil); err != nil {
				continue
			}
			entry := CatalogProvider{
				ID:             provName,
				Adapter:        agentCfg.EffectiveAdapter(),
				Driver:         agentCfg.Driver,
				Scope:          ScopeOrg,
				BillingMode:    agentCfg.BillingMode,
				Models:         models,
				AllowedGroups:  slices.Clone(agentCfg.AllowedGroups),
				FallbackTarget: agentCfg.FallbackProvider,
				Available:      true,
			}
			resp.Providers[provName] = models
			resp.Entries = append(resp.Entries, entry)
			continue
		}

		// Personal provider: inspect OpenBao strictly for the authorized owner.
		var targetUID string
		var delegated bool
		if uid, ok := ParseUserPrincipal(pc.Principal); ok {
			targetUID = uid
		} else if delUID, ok := ParseUserPrincipal(pc.DelegatedBy); ok {
			targetUID = delUID
			delegated = true
		} else {
			// Autonomous caller without delegated_by cannot see personal subscriptions.
			continue
		}

		store := g.openBaoStore()
		if store == nil {
			continue
		}
		meta, err := store.InspectMetadataForTenant(ctx, g.openBaoTenant(pc.TenantID), targetUID, agentCfg.EffectiveCredentialProvider())
		if err != nil {
			continue
		}
		if _, err := AuthorizeProviderAccess(pc, agentCfg, &meta.OptIn); err != nil {
			continue
		}
		entry := CatalogProvider{
			ID:              provName,
			Adapter:         agentCfg.EffectiveAdapter(),
			Driver:          agentCfg.Driver,
			Scope:           ScopePersonal,
			BillingMode:     agentCfg.BillingMode,
			Models:          models,
			FallbackTarget:  agentCfg.FallbackProvider,
			Available:       true,
			CredentialOwner: "user:" + targetUID,
			Delegated:       delegated,
		}
		resp.Providers[provName] = models
		resp.Entries = append(resp.Entries, entry)
	}

	// Overlay tenant-scoped DB provider_routes strictly for pc.TenantID.
	if g.providerRouteLookup != nil && strings.TrimSpace(pc.TenantID) != "" {
		if routes, err := g.providerRouteLookup(ctx, strings.TrimSpace(pc.TenantID)); err == nil {
			byProv := make(map[string][]string)
			metaByProv := make(map[string]TenantProviderRoute)
			for _, rt := range routes {
				if !rt.Enabled {
					continue
				}
				prov := strings.TrimSpace(rt.Provider)
				mdl := strings.TrimSpace(rt.Model)
				if prov == "" || mdl == "" {
					continue
				}
				if !slices.Contains(byProv[prov], mdl) {
					byProv[prov] = append(byProv[prov], mdl)
				}
				if _, exists := metaByProv[prov]; !exists {
					metaByProv[prov] = rt
				}
			}
			for prov, models := range byProv {
				slices.Sort(models)
				if existing, ok := resp.Providers[prov]; ok {
					for _, m := range models {
						if !slices.Contains(existing, m) {
							existing = append(existing, m)
						}
					}
					slices.Sort(existing)
					resp.Providers[prov] = existing
					continue
				}
				rt := metaByProv[prov]
				resp.Providers[prov] = models
				resp.Entries = append(resp.Entries, CatalogProvider{
					ID:             prov,
					Adapter:        "pi-http",
					Scope:          ScopeOrg,
					BillingMode:    BillingMode(strings.TrimSpace(rt.BillingMode)),
					Models:         models,
					FallbackTarget: rt.FallbackAlias,
					Available:      true,
				})
			}
		}
	}

	return resp, nil
}

func (g *Gateway) serveProviders(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	if !matchesTokenDigest(r, g.controlDigest) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	pc := parsePrincipalContextFromRequest(r)
	if err := pc.Validate(); err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrCrossUserAccess) || errors.Is(err, ErrDelegationDenied) || errors.Is(err, ErrGroupNotEntitled) {
			status = http.StatusForbidden
		}
		writeJSONError(w, status, err.Error())
		return
	}
	cat, err := g.BuildCatalog(r.Context(), pc)
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "authz:") {
			status = http.StatusForbidden
		}
		writeJSONError(w, status, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, cat)
}

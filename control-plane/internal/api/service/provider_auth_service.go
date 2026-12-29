package service

import (
	"context"
	"regexp"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

var providerSlugRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// IsValidProviderSlug validates a normalized provider identifier.
func IsValidProviderSlug(prov string) bool {
	return prov != "" && !strings.Contains(prov, "..") && providerSlugRe.MatchString(prov)
}

// ProviderAuthService is the transport-agnostic, DI-injectable core domain
// service governing per-user, tenant-scoped provider custody metadata
// (user_provider_connections — never raw credentials).
type ProviderAuthService struct {
	store store.TenantTxRunner
}

// NewProviderAuthService constructs a ProviderAuthService backed by st.
func NewProviderAuthService(st store.TenantTxRunner) *ProviderAuthService {
	return &ProviderAuthService{store: st}
}

func (s *ProviderAuthService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "provider connection store not configured")
	}
	return nil
}

// RecordProviderConnectionInput describes metadata persisted after a provider
// connection is established in acp-gateway/vault custody.
type RecordProviderConnectionInput struct {
	Principal       string
	Provider        string
	Account         string
	OptInAutonomous bool
	Scopes          []string
	GatewaySynced   bool
}

// ListConnections lists provider connections owned by principalID within tid.
func (s *ProviderAuthService) ListConnections(
	ctx context.Context,
	tid domain.TenantID,
	principalID string,
	includeRevoked bool,
) ([]domain.UserProviderConnection, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	principalID = strings.TrimSpace(principalID)
	if principalID == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "principal is required")
	}
	var conns []domain.UserProviderConnection
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		conns, err = repos.Connections.ListProviderConnections(ctx, principalID, includeRevoked)
		return err
	}); err != nil {
		return nil, err
	}
	return conns, nil
}

// ListSupportedProviders returns the canonical list of implemented providers
// annotated with tenant/principal readiness (enabled route + connected
// credential when required by the provider's auth kind).
func (s *ProviderAuthService) ListSupportedProviders(
	ctx context.Context,
	tid domain.TenantID,
	principalID string,
) ([]domain.SupportedProvider, error) {
	providers := domain.SupportedProviders()
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	principalID = strings.TrimSpace(principalID)
	if principalID == "" {
		return nil, domain.NewError(domain.ErrCodeValidation, "principal is required")
	}

	var (
		routes []domain.ProviderRoute
		conns  []domain.UserProviderConnection
	)
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		routes, err = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{})
		if err != nil {
			return err
		}
		conns, err = repos.Connections.ListProviderConnections(ctx, principalID, false)
		return err
	}); err != nil {
		return nil, err
	}

	hasRoute := make(map[string]bool, len(routes))
	for _, r := range routes {
		if r.Enabled {
			hasRoute[strings.ToLower(strings.TrimSpace(r.Provider))] = true
		}
	}
	hasConn := make(map[string]bool, len(conns))
	for _, c := range conns {
		if c.Status == domain.ProviderConnectionConnected {
			hasConn[strings.ToLower(strings.TrimSpace(c.Provider))] = true
		}
	}

	for i := range providers {
		id := strings.ToLower(strings.TrimSpace(providers[i].ID))
		switch providers[i].AuthKind {
		case domain.ProviderAuthAPIKeyOptional:
			providers[i].Ready = hasRoute[id]
		default:
			providers[i].Ready = hasRoute[id] && hasConn[id]
		}
	}
	return providers, nil
}

// RecordConnection upserts a connected provider custody metadata record
// (never persisting raw secrets, files, or env credentials).
func (s *ProviderAuthService) RecordConnection(
	ctx context.Context,
	tid domain.TenantID,
	in RecordProviderConnectionInput,
) (domain.UserProviderConnection, error) {
	if err := s.checkStore(); err != nil {
		return domain.UserProviderConnection{}, err
	}
	prov := strings.ToLower(strings.TrimSpace(in.Provider))
	if !IsValidProviderSlug(prov) {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeValidation, "valid provider slug is required")
	}
	principalID := strings.TrimSpace(in.Principal)
	if principalID == "" {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeValidation, "principal is required")
	}
	var rec domain.UserProviderConnection
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var err error
		rec, err = repos.Connections.UpsertProviderConnection(ctx, domain.UserProviderConnection{
			Principal:       principalID,
			Provider:        prov,
			Account:         strings.TrimSpace(in.Account),
			Status:          domain.ProviderConnectionConnected,
			OptInAutonomous: in.OptInAutonomous,
			Scopes:          slices.Clone(in.Scopes),
			Metadata: map[string]any{
				"gateway_synced": in.GatewaySynced,
			},
		})
		return err
	}); err != nil {
		return domain.UserProviderConnection{}, err
	}
	return rec, nil
}

// RevokeConnection marks a principal's provider connection as revoked.
// Returns (rec, true, nil) if a record existed and was revoked, (zero, false, nil)
// if no matching record existed, or an error on failure.
func (s *ProviderAuthService) RevokeConnection(
	ctx context.Context,
	tid domain.TenantID,
	principalID string,
	provider string,
) (domain.UserProviderConnection, bool, error) {
	if err := s.checkStore(); err != nil {
		return domain.UserProviderConnection{}, false, err
	}
	prov := strings.ToLower(strings.TrimSpace(provider))
	if !IsValidProviderSlug(prov) {
		return domain.UserProviderConnection{}, false, domain.NewError(domain.ErrCodeValidation, "valid provider slug is required")
	}
	principalID = strings.TrimSpace(principalID)
	if principalID == "" {
		return domain.UserProviderConnection{}, false, domain.NewError(domain.ErrCodeValidation, "principal is required")
	}
	var rec domain.UserProviderConnection
	err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var txErr error
		rec, txErr = repos.Connections.RevokeProviderConnection(ctx, principalID, prov)
		return txErr
	})
	if err != nil {
		if domain.IsCode(err, domain.ErrCodeNotFound) {
			return domain.UserProviderConnection{}, false, nil
		}
		return domain.UserProviderConnection{}, false, err
	}
	return rec, true, nil
}

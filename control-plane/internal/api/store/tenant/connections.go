package tenant

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// ConnectionRepo is the tenant-scoped repository for per-user external
// provider credential connections (`user_provider_connections`).
type ConnectionRepo struct {
	repoBase
}

// UpsertProviderConnection records or reconnects a user's external provider
// connection within the bound tenant.
func (r *ConnectionRepo) UpsertProviderConnection(ctx context.Context, conn domain.UserProviderConnection) (domain.UserProviderConnection, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.UserProviderConnection{}, err
	}
	p := strings.TrimSpace(conn.Principal)
	prov := strings.ToLower(strings.TrimSpace(conn.Provider))
	if p == "" || prov == "" {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeValidation, "principal and provider are required")
	}

	var cleanScopes []string
	for _, sc := range conn.Scopes {
		if trimmed := strings.TrimSpace(sc); trimmed != "" {
			cleanScopes = append(cleanScopes, trimmed)
		}
	}
	nowEpoch := timeToEpoch(r.now())

	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
				connected_at, revoked_at, updated_at, metadata_json
			FROM user_provider_connections WHERE tenant_id = ? AND principal = ? AND provider = ?
		`),
		tid, p, prov,
	)
	existing, err := scanProviderConnection(row)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		scopesJSON, mErr := marshalJSONSlice(cleanScopes)
		if mErr != nil {
			return domain.UserProviderConnection{}, mErr
		}
		metaJSON, mErr := marshalJSONObj(conn.Metadata)
		if mErr != nil {
			return domain.UserProviderConnection{}, mErr
		}
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				INSERT INTO user_provider_connections
					(tenant_id, principal, provider, account, status, opt_in_autonomous, scopes_json, connected_at, revoked_at, updated_at, metadata_json)
				VALUES (?, ?, ?, ?, 'connected', ?, ?, ?, NULL, ?, ?)
			`),
			tid, p, prov, strings.TrimSpace(conn.Account), boolToInt(conn.OptInAutonomous),
			scopesJSON, nowEpoch, nowEpoch, metaJSON,
		); execErr != nil {
			return domain.UserProviderConnection{}, fmt.Errorf("insert provider connection: %w", execErr)
		}
	case err != nil:
		return domain.UserProviderConnection{}, fmt.Errorf("lookup provider connection: %w", err)
	default:
		merged := maps.Clone(existing.Metadata)
		if merged == nil {
			merged = map[string]any{}
		}
		maps.Copy(merged, conn.Metadata)
		acct := firstNonEmptyStr(strings.TrimSpace(conn.Account), existing.Account)
		scopesJSON, mErr := marshalJSONSlice(cleanScopes)
		if mErr != nil {
			return domain.UserProviderConnection{}, mErr
		}
		metaJSON, mErr := marshalJSONObj(merged)
		if mErr != nil {
			return domain.UserProviderConnection{}, mErr
		}
		if _, execErr := r.dbtx.ExecContext(
			ctx,
			r.rebind(`
				UPDATE user_provider_connections
				SET account = ?, status = 'connected', opt_in_autonomous = ?, scopes_json = ?,
					connected_at = ?, revoked_at = NULL, updated_at = ?, metadata_json = ?
				WHERE tenant_id = ? AND principal = ? AND provider = ?
			`),
			acct, boolToInt(conn.OptInAutonomous), scopesJSON,
			nowEpoch, nowEpoch, metaJSON, tid, p, prov,
		); execErr != nil {
			return domain.UserProviderConnection{}, fmt.Errorf("update provider connection: %w", execErr)
		}
	}

	return r.GetProviderConnection(ctx, p, prov)
}

// GetProviderConnection retrieves a user's provider connection within the
// bound tenant.
func (r *ConnectionRepo) GetProviderConnection(ctx context.Context, principal, provider string) (domain.UserProviderConnection, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.UserProviderConnection{}, err
	}
	p := strings.TrimSpace(principal)
	prov := strings.ToLower(strings.TrimSpace(provider))
	row := r.dbtx.QueryRowContext(
		ctx,
		r.rebind(`
			SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
				connected_at, revoked_at, updated_at, metadata_json
			FROM user_provider_connections WHERE tenant_id = ? AND principal = ? AND provider = ?
		`),
		tid, p, prov,
	)
	pc, err := scanProviderConnection(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("provider connection %s/%s not found", p, prov))
	}
	return pc, err
}

// RevokeProviderConnection marks a user's provider connection as revoked
// within the bound tenant.
func (r *ConnectionRepo) RevokeProviderConnection(ctx context.Context, principal, provider string) (domain.UserProviderConnection, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return domain.UserProviderConnection{}, err
	}
	p := strings.TrimSpace(principal)
	prov := strings.ToLower(strings.TrimSpace(provider))
	nowEpoch := timeToEpoch(r.now())

	res, err := r.dbtx.ExecContext(
		ctx,
		r.rebind(`
			UPDATE user_provider_connections
			SET status = 'revoked', opt_in_autonomous = 0, revoked_at = ?, updated_at = ?
			WHERE tenant_id = ? AND principal = ? AND provider = ?
		`),
		nowEpoch, nowEpoch, tid, p, prov,
	)
	if err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("revoke provider connection: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return domain.UserProviderConnection{}, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("provider connection %s/%s not found", p, prov))
	}
	return r.GetProviderConnection(ctx, p, prov)
}

// ListProviderConnections lists tenant-scoped provider connections for
// principal ordered by provider ASC.
func (r *ConnectionRepo) ListProviderConnections(ctx context.Context, principal string, includeRevoked bool) ([]domain.UserProviderConnection, error) {
	tid, err := r.requireTenant()
	if err != nil {
		return nil, err
	}
	query := `
		SELECT principal, provider, account, status, opt_in_autonomous, scopes_json,
			connected_at, revoked_at, updated_at, metadata_json
		FROM user_provider_connections
		WHERE tenant_id = ? AND principal = ?
	`
	if !includeRevoked {
		query += " AND status = 'connected'"
	}
	query += " ORDER BY provider ASC"

	rows, err := r.dbtx.QueryContext(ctx, r.rebind(query), tid, strings.TrimSpace(principal))
	if err != nil {
		return nil, fmt.Errorf("list provider connections: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.UserProviderConnection
	for rows.Next() {
		pc, scanErr := scanProviderConnection(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan provider connection: %w", scanErr)
		}
		out = append(out, pc)
	}
	return out, rows.Err()
}

func scanProviderConnection(sc scanner) (domain.UserProviderConnection, error) {
	var pc domain.UserProviderConnection
	var status, scopesRaw, metaRaw string
	var optIn int
	var connEpoch, updatedEpoch float64
	var revEpoch sql.NullFloat64
	err := sc.Scan(
		&pc.Principal, &pc.Provider, &pc.Account, &status, &optIn, &scopesRaw,
		&connEpoch, &revEpoch, &updatedEpoch, &metaRaw,
	)
	if err != nil {
		return domain.UserProviderConnection{}, err
	}
	scopes, err := unmarshalJSONStringSlice(scopesRaw)
	if err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("decode provider_connection scopes: %w", err)
	}
	meta, err := unmarshalJSONObj(metaRaw)
	if err != nil {
		return domain.UserProviderConnection{}, fmt.Errorf("decode provider_connection metadata: %w", err)
	}
	pc.Status = domain.ProviderConnectionStatus(status)
	pc.OptInAutonomous = optIn != 0
	pc.Scopes = scopes
	pc.ConnectedAt = epochToTime(connEpoch)
	pc.RevokedAt = nullFloatToTimePtr(revEpoch)
	pc.UpdatedAt = epochToTime(updatedEpoch)
	pc.Metadata = meta
	return pc, nil
}

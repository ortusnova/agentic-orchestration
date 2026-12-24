package tokens

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

// Compile-time check that *SQLStore satisfies TokenStore.
var _ TokenStore = (*SQLStore)(nil)

// SystemTxRunner executes a unit-of-work transaction against the global system
// registry repositories (satisfied by *store.Store).
type SystemTxRunner interface {
	System(ctx context.Context, fn func(system.Repos) error) error
}

// SQLStore persists active attempt and interactive session tokens in the
// `control_tokens` system table via SystemTxRunner so multi-replica `ao-control`
// deployments share mint/introspect/revoke state across replicas and restarts
// without coupling to SQL drivers directly.
type SQLStore struct {
	runner SystemTxRunner
}

// NewSQLStore constructs a SQL-backed TokenStore backed by runner.
func NewSQLStore(runner SystemTxRunner) *SQLStore {
	return &SQLStore{runner: runner}
}

func (s *SQLStore) checkRunner() error {
	if s == nil || s.runner == nil {
		return errors.New("tokens sql store: system runner is nil")
	}
	return nil
}

func timeToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func unixNanoToTime(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

// Put persists an active attempt or session token record keyed by its SHA-256 hash.
func (s *SQLStore) Put(ctx context.Context, rec TokenRecord) error {
	if err := s.checkRunner(); err != nil {
		return err
	}
	cleanTenant := domain.TenantID(rec.Grant.TenantID).Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return err
	}
	grant := rec.Grant.Clone()
	grant.TenantID = string(cleanTenant)
	grantRaw, err := json.Marshal(grant)
	if err != nil {
		return fmt.Errorf("marshal token grant: %w", err)
	}
	hashHex := hex.EncodeToString(rec.Hash[:])
	// #nosec G115 -- attempt counters are small sequential integers well within int64 range
	attempt := int64(grant.Attempt)

	return s.runner.System(ctx, func(sys system.Repos) error {
		return sys.Tokens.Put(ctx, system.ControlTokenRecord{
			TokenHash:   hashHex,
			TenantID:    cleanTenant,
			Job:         grant.Job,
			Attempt:     attempt,
			SessionID:   grant.SessionID,
			GrantJSON:   string(grantRaw),
			CreatedAtNS: timeToUnixNano(rec.CreatedAt),
			ExpiresAtNS: timeToUnixNano(rec.ExpiresAt),
		})
	})
}

// Lookup returns the active, unexpired TokenRecord matching hash, or nil when
// missing or expired.
func (s *SQLStore) Lookup(ctx context.Context, hash [sha256.Size]byte, now time.Time) (*TokenRecord, error) {
	if err := s.checkRunner(); err != nil {
		return nil, err
	}
	hashHex := hex.EncodeToString(hash[:])
	nowNS := timeToUnixNano(now)

	var sysRec *system.ControlTokenRecord
	if err := s.runner.System(ctx, func(sys system.Repos) error {
		var err error
		sysRec, err = sys.Tokens.Lookup(ctx, hashHex, nowNS)
		return err
	}); err != nil {
		return nil, err
	}
	if sysRec == nil {
		return nil, nil
	}
	var grant Grant
	if err := json.Unmarshal([]byte(sysRec.GrantJSON), &grant); err != nil {
		return nil, fmt.Errorf("unmarshal token grant: %w", err)
	}
	if sysRec.TenantID != "" {
		grant.TenantID = string(sysRec.TenantID)
	}
	return &TokenRecord{
		Hash:      hash,
		Grant:     grant.Clone(),
		CreatedAt: unixNanoToTime(sysRec.CreatedAtNS),
		ExpiresAt: unixNanoToTime(sysRec.ExpiresAtNS),
	}, nil
}

// RevokeByHash removes the token matching hash, returning 1 if removed or 0.
func (s *SQLStore) RevokeByHash(ctx context.Context, hash [sha256.Size]byte) (int, error) {
	if err := s.checkRunner(); err != nil {
		return 0, err
	}
	hashHex := hex.EncodeToString(hash[:])
	var removed int
	if err := s.runner.System(ctx, func(sys system.Repos) error {
		var err error
		removed, err = sys.Tokens.RevokeByHash(ctx, hashHex)
		return err
	}); err != nil {
		return 0, err
	}
	return removed, nil
}

// RevokeByJob removes all tokens matching tenantID and job (and attempt when attempt > 0).
func (s *SQLStore) RevokeByJob(ctx context.Context, tenantID, job string, attempt uint64) (int, error) {
	if err := s.checkRunner(); err != nil {
		return 0, err
	}
	// #nosec G115 -- attempt counters are small sequential integers well within int64 range
	att := int64(attempt)
	var removed int
	if err := s.runner.System(ctx, func(sys system.Repos) error {
		var err error
		removed, err = sys.Tokens.RevokeByJob(ctx, domain.TenantID(tenantID), job, att)
		return err
	}); err != nil {
		return 0, err
	}
	return removed, nil
}

// RevokeBySession removes all tokens matching tenantID and sessionID.
func (s *SQLStore) RevokeBySession(ctx context.Context, tenantID, sessionID string) (int, error) {
	if err := s.checkRunner(); err != nil {
		return 0, err
	}
	var removed int
	if err := s.runner.System(ctx, func(sys system.Repos) error {
		var err error
		removed, err = sys.Tokens.RevokeBySession(ctx, domain.TenantID(tenantID), sessionID)
		return err
	}); err != nil {
		return 0, err
	}
	return removed, nil
}

// SweepExpired removes all tokens whose expiry is at or before now.
func (s *SQLStore) SweepExpired(ctx context.Context, now time.Time) (int, error) {
	if err := s.checkRunner(); err != nil {
		return 0, err
	}
	nowNS := timeToUnixNano(now)
	var removed int
	if err := s.runner.System(ctx, func(sys system.Repos) error {
		var err error
		removed, err = sys.Tokens.SweepExpired(ctx, nowNS)
		return err
	}); err != nil {
		return 0, err
	}
	return removed, nil
}

package tokens

import (
	"context"
	"crypto/sha256"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// TokenRecord is the stored representation of a live attempt or session token.
// Only the SHA-256 hash of the raw opaque token is persisted.
type TokenRecord struct {
	Hash      [sha256.Size]byte
	Grant     Grant
	CreatedAt time.Time
	ExpiresAt time.Time
}

// TokenStore abstracts active token persistence so Step C1 ao-control can plug
// in CNPG PostgreSQL backing while keeping unit tests and single-node setups
// lightweight with MemoryStore.
type TokenStore interface {
	Put(ctx context.Context, rec TokenRecord) error
	Lookup(ctx context.Context, hash [sha256.Size]byte, now time.Time) (*TokenRecord, error)
	RevokeByHash(ctx context.Context, hash [sha256.Size]byte) (int, error)
	RevokeByJob(ctx context.Context, tenantID, job string, attempt uint64) (int, error)
	RevokeBySession(ctx context.Context, tenantID, sessionID string) (int, error)
	SweepExpired(ctx context.Context, now time.Time) (int, error)
}

// MemoryStore is a thread-safe in-memory TokenStore implementation.
type MemoryStore struct {
	mu      sync.RWMutex
	records map[[sha256.Size]byte]TokenRecord
}

// NewMemoryStore constructs an empty in-memory TokenStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		records: map[[sha256.Size]byte]TokenRecord{},
	}
}

// Put stores a token record keyed by its SHA-256 hash.
func (s *MemoryStore) Put(ctx context.Context, rec TokenRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanTenant := domain.TenantID(rec.Grant.TenantID).Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return err
	}
	rec.Grant = rec.Grant.Clone()
	rec.Grant.TenantID = string(cleanTenant)
	s.mu.Lock()
	s.records[rec.Hash] = rec
	s.mu.Unlock()
	return nil
}

// Lookup returns the active, unexpired TokenRecord matching hash, or nil when
// missing or expired.
func (s *MemoryStore) Lookup(ctx context.Context, hash [sha256.Size]byte, now time.Time) (*TokenRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	rec, ok := s.records[hash]
	s.mu.RUnlock()
	if !ok {
		return nil, nil
	}
	if !rec.ExpiresAt.IsZero() && !now.Before(rec.ExpiresAt) {
		s.mu.Lock()
		if cur, exists := s.records[hash]; exists && !cur.ExpiresAt.IsZero() && !now.Before(cur.ExpiresAt) {
			delete(s.records, hash)
		}
		s.mu.Unlock()
		return nil, nil
	}
	rec.Grant = rec.Grant.Clone()
	return &rec, nil
}

// RevokeByHash removes the token matching hash, returning 1 if removed or 0.
func (s *MemoryStore) RevokeByHash(ctx context.Context, hash [sha256.Size]byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[hash]; !ok {
		return 0, nil
	}
	delete(s.records, hash)
	return 1, nil
}

// RevokeByJob removes all tokens matching tenantID and job (and attempt when attempt > 0).
func (s *MemoryStore) RevokeByJob(ctx context.Context, tenantID, job string, attempt uint64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	cleanTenant := domain.TenantID(tenantID).Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return 0, err
	}
	cleanJob := strings.TrimSpace(job)
	if cleanJob == "" {
		return 0, domain.NewError(domain.ErrCodeValidation, "job is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for k, rec := range s.records {
		if rec.Grant.TenantID != string(cleanTenant) || rec.Grant.Job != cleanJob {
			continue
		}
		if attempt > 0 && rec.Grant.Attempt != attempt {
			continue
		}
		delete(s.records, k)
		removed++
	}
	return removed, nil
}

// RevokeBySession removes all tokens matching tenantID and sessionID.
func (s *MemoryStore) RevokeBySession(ctx context.Context, tenantID, sessionID string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	cleanTenant := domain.TenantID(tenantID).Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return 0, err
	}
	cleanSession := strings.TrimSpace(sessionID)
	if cleanSession == "" {
		return 0, domain.NewError(domain.ErrCodeValidation, "session_id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for k, rec := range s.records {
		if rec.Grant.TenantID != string(cleanTenant) || rec.Grant.SessionID != cleanSession {
			continue
		}
		delete(s.records, k)
		removed++
	}
	return removed, nil
}

// SweepExpired removes all tokens whose ExpiresAt <= now.
func (s *MemoryStore) SweepExpired(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for k, rec := range s.records {
		if !rec.ExpiresAt.IsZero() && !now.Before(rec.ExpiresAt) {
			delete(s.records, k)
			removed++
		}
	}
	return removed, nil
}

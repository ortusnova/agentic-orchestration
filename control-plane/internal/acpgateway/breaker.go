package acpgateway

import (
	"errors"
	"math"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
)

const (
	// StopQuotaExceeded classifies subscription quota / rate-limit failures
	// (ErrQuotaExceeded, 429, RESOURCE_EXHAUSTED).
	StopQuotaExceeded = "quota_exceeded"

	// StopAuthRequired classifies authentication expiry / missing login
	// failures (ErrAuth, 401).
	StopAuthRequired = "auth_required"

	// BreakerStateClosed indicates healthy operation.
	BreakerStateClosed = "closed"

	// BreakerStateOpen indicates the fleet-wide breaker is tripped and new
	// sessions fast-fail with fallback signaling.
	BreakerStateOpen = "open"
)

// ClassifyFallback maps an ACP error into a canonical fallback stop_cause.
func ClassifyFallback(err error) (string, bool) {
	switch {
	case errors.Is(err, acpclient.ErrQuotaExceeded):
		return StopQuotaExceeded, true
	case errors.Is(err, acpclient.ErrAuth):
		return StopAuthRequired, true
	default:
		return "", false
	}
}

// BreakerStatus is the JSON snapshot reported by GET /v1/acp/status and
// POST /v1/acp/breaker/reset.
type BreakerStatus struct {
	State             string     `json:"state"`
	StopCause         string     `json:"stop_cause,omitempty"`
	TrippedAt         *time.Time `json:"tripped_at,omitempty"`
	ResetAt           *time.Time `json:"reset_at,omitempty"`
	RetryAfterSeconds int64      `json:"retry_after_seconds,omitempty"`
	TripCount         int64      `json:"trip_count"`
	BlockedCount      int64      `json:"blocked_count"`
	LastDetail        string     `json:"last_detail,omitempty"`
}

// CircuitBreaker maintains the centralized, factory-wide quota and auth
// circuit-breaker across all workers.
type CircuitBreaker struct {
	mu  sync.Mutex
	now func() time.Time

	open         bool
	stopCause    string
	trippedAt    time.Time
	resetAt      time.Time
	tripCount    int64
	blockedCount int64
	lastDetail   string
}

// NewCircuitBreaker creates a closed central circuit breaker.
func NewCircuitBreaker(now func() time.Time) *CircuitBreaker {
	if now == nil {
		now = time.Now
	}
	return &CircuitBreaker{now: now}
}

// Check returns whether the breaker is currently open (auto-closing once
// cooldown has elapsed). When countBlocked is true and the breaker is open,
// BlockedCount is incremented.
func (b *CircuitBreaker) Check(countBlocked bool) (bool, BreakerStatus) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now().UTC()
	b.expireLocked(now)
	if b.open && countBlocked {
		b.blockedCount++
	}
	return b.open, b.snapshotLocked(now)
}

// Trip opens the breaker fleet-wide for cooldown with a redacted detail string.
// Returns true if this call transitioned the breaker from closed to open.
func (b *CircuitBreaker) Trip(cause, detail string, cooldown time.Duration) (bool, BreakerStatus) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now().UTC()
	b.expireLocked(now)

	if cooldown <= 0 {
		if cause == StopAuthRequired {
			cooldown = DefaultAuthCooldown
		} else {
			cooldown = DefaultQuotaCooldown
		}
	}
	wasClosed := !b.open
	b.open = true
	b.stopCause = cause
	b.lastDetail = acpclient.RedactSecrets(detail)
	if wasClosed {
		b.trippedAt = now
		b.tripCount++
	}
	if nextReset := now.Add(cooldown); nextReset.After(b.resetAt) {
		b.resetAt = nextReset
	}
	return wasClosed, b.snapshotLocked(now)
}

// Reset immediately closes the breaker (invoked by authenticated operators via
// POST /v1/acp/breaker/reset).
func (b *CircuitBreaker) Reset() BreakerStatus {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now().UTC()
	b.open = false
	b.stopCause = ""
	b.trippedAt = time.Time{}
	b.resetAt = time.Time{}
	b.lastDetail = ""
	return b.snapshotLocked(now)
}

// Status returns the current non-mutating breaker status snapshot.
func (b *CircuitBreaker) Status() BreakerStatus {
	_, snap := b.Check(false)
	return snap
}

func (b *CircuitBreaker) expireLocked(now time.Time) {
	if b.open && !b.resetAt.IsZero() && !now.Before(b.resetAt) {
		b.open = false
		b.stopCause = ""
		b.trippedAt = time.Time{}
		b.resetAt = time.Time{}
		b.lastDetail = ""
	}
}

func (b *CircuitBreaker) snapshotLocked(now time.Time) BreakerStatus {
	st := BreakerStatus{
		State:        BreakerStateClosed,
		TripCount:    b.tripCount,
		BlockedCount: b.blockedCount,
	}
	if b.open {
		st.State = BreakerStateOpen
		st.StopCause = b.stopCause
		st.LastDetail = b.lastDetail
		t := b.trippedAt
		st.TrippedAt = &t
		if !b.resetAt.IsZero() {
			r := b.resetAt
			st.ResetAt = &r
			if rem := r.Sub(now); rem > 0 {
				st.RetryAfterSeconds = int64(math.Ceil(rem.Seconds()))
			}
		}
	}
	return st
}

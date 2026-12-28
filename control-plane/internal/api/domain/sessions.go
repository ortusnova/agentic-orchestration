package domain

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// SessionMode distinguishes interactive, autonomous, and hybrid sandbox sessions.
type SessionMode string

const (
	SessionModeInteractive SessionMode = "interactive"
	SessionModeAutonomous  SessionMode = "autonomous"
	SessionModeHybrid      SessionMode = "hybrid"
)

// IsValidSessionMode reports whether m is a recognized SessionMode.
func IsValidSessionMode(m SessionMode) bool {
	switch m {
	case SessionModeInteractive, SessionModeAutonomous, SessionModeHybrid:
		return true
	default:
		return false
	}
}

// SessionStatus is the canonical lifecycle state of an interactive sandbox session.
type SessionStatus string

const (
	SessionStatusCreating   SessionStatus = "creating"
	SessionStatusRunning    SessionStatus = "running"
	SessionStatusHibernated SessionStatus = "hibernated"
	SessionStatusResuming   SessionStatus = "resuming"
	SessionStatusStopped    SessionStatus = "stopped"
	SessionStatusFailed     SessionStatus = "failed"
)

// IsValidSessionStatus reports whether s is a valid SessionStatus.
func IsValidSessionStatus(s SessionStatus) bool {
	switch s {
	case SessionStatusCreating,
		SessionStatusRunning,
		SessionStatusHibernated,
		SessionStatusResuming,
		SessionStatusStopped,
		SessionStatusFailed:
		return true
	default:
		return false
	}
}

var allowedSessionTransitions = map[SessionStatus][]SessionStatus{
	SessionStatusCreating:   {SessionStatusRunning, SessionStatusStopped, SessionStatusFailed},
	SessionStatusRunning:    {SessionStatusHibernated, SessionStatusStopped, SessionStatusFailed},
	SessionStatusHibernated: {SessionStatusResuming, SessionStatusRunning, SessionStatusStopped, SessionStatusFailed},
	SessionStatusResuming:   {SessionStatusRunning, SessionStatusHibernated, SessionStatusStopped, SessionStatusFailed},
	SessionStatusStopped:    {SessionStatusResuming},
	SessionStatusFailed:     {SessionStatusResuming, SessionStatusStopped},
}

// CanTransitionSessionStatus reports whether moving a session from `from` to
// `to` is allowed.
func CanTransitionSessionStatus(from, to SessionStatus) bool {
	if !IsValidSessionStatus(from) || !IsValidSessionStatus(to) {
		return false
	}
	if from == to {
		return true
	}
	return slices.Contains(allowedSessionTransitions[from], to)
}

// ValidateSessionTransition returns a typed domain error if moving a session
// from `from` to `to` is invalid.
func ValidateSessionTransition(from, to SessionStatus) error {
	if !IsValidSessionStatus(from) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid source session status %q", from))
	}
	if !IsValidSessionStatus(to) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid target session status %q", to))
	}
	if !CanTransitionSessionStatus(from, to) {
		return NewError(ErrCodeInvalidTransition, fmt.Sprintf("cannot transition session from %q to %q", from, to))
	}
	return nil
}

// Session represents a unified sandbox session (interactive, autonomous, or
// hybrid) persisted in interactive_sessions.
type Session struct {
	ID                 SessionID
	Mode               SessionMode
	WorkstreamID       WorkstreamID
	OwnerPrincipal     string
	OwnerKey           string
	OwnerGroups        []string
	Profile            string
	WorkClass          string
	Status             SessionStatus
	WorkspaceURI       string
	WorkspaceBindings  []map[string]any
	Model              string
	Provider           string
	Nested             bool
	Backend            string
	WorkerID           string
	HatchetRunID       string
	SandboxID          string
	BrokerURL          string
	ACPSessionID       string
	CheckpointRef      string
	CapabilityGrant    map[string]any
	IdleTimeoutSeconds int
	LastActivityAt     time.Time
	HibernatedAt       *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
	StoppedAt          *time.Time
	Metadata           map[string]any
}

// Validate enforces fail-closed invariants on a Session record.
func (s Session) Validate() error {
	if err := s.ID.Validate(); err != nil {
		return err
	}
	if s.Mode != "" && !IsValidSessionMode(s.Mode) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid session mode %q", s.Mode))
	}
	if s.Status != "" && !IsValidSessionStatus(s.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid session status %q", s.Status))
	}
	if s.IdleTimeoutSeconds < 0 {
		return NewError(ErrCodeValidation, "session idle_timeout_seconds must be non-negative")
	}
	return nil
}

// SessionGrantKind identifies the scope class of a time-bounded session grant.
type SessionGrantKind string

const (
	SessionGrantScope      SessionGrantKind = "scope"
	SessionGrantPath       SessionGrantKind = "path"
	SessionGrantPermission SessionGrantKind = "permission"
)

// IsValidSessionGrantKind reports whether k is a valid SessionGrantKind.
func IsValidSessionGrantKind(k SessionGrantKind) bool {
	return k == SessionGrantScope || k == SessionGrantPath || k == SessionGrantPermission
}

// SessionGrant is a time-bounded capability or path grant attached to a Session.
type SessionGrant struct {
	ID        string
	SessionID SessionID
	GrantKind SessionGrantKind
	Target    string
	GrantedBy string
	Reason    string
	ExpiresAt time.Time
	CreatedAt time.Time
	RevokedAt *time.Time
}

// IsActive reports whether the grant is unrevoked and unexpired at `now`.
func (g SessionGrant) IsActive(now time.Time) bool {
	if g.RevokedAt != nil {
		return false
	}
	return g.ExpiresAt.After(now)
}

// Validate enforces fail-closed invariants on a SessionGrant record.
func (g SessionGrant) Validate() error {
	if strings.TrimSpace(g.ID) == "" {
		return NewError(ErrCodeValidation, "session grant id is required")
	}
	if err := g.SessionID.Validate(); err != nil {
		return err
	}
	if !IsValidSessionGrantKind(g.GrantKind) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid session grant kind %q", g.GrantKind))
	}
	if strings.TrimSpace(g.Target) == "" {
		return NewError(ErrCodeValidation, "session grant target is required")
	}
	return nil
}

// SessionEvent is one ordered audit/lifecycle event emitted for a Session.
type SessionEvent struct {
	Seq       int64
	SessionID SessionID
	EventType string
	Payload   map[string]any
	CreatedAt time.Time
}

// Validate enforces fail-closed invariants on a SessionEvent record.
func (e SessionEvent) Validate() error {
	if err := e.SessionID.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(e.EventType) == "" {
		return NewError(ErrCodeValidation, "session event type is required")
	}
	return nil
}

// ProviderConnectionStatus tracks whether a user's external provider connection
// is currently connected or revoked.
type ProviderConnectionStatus string

const (
	ProviderConnectionConnected ProviderConnectionStatus = "connected"
	ProviderConnectionRevoked   ProviderConnectionStatus = "revoked"
)

// IsValidProviderConnectionStatus reports whether s is valid.
func IsValidProviderConnectionStatus(s ProviderConnectionStatus) bool {
	return s == ProviderConnectionConnected || s == ProviderConnectionRevoked
}

// UserProviderConnection records a user's connected or revoked external LLM/ACP
// provider custody entry.
type UserProviderConnection struct {
	Principal       string
	Provider        string
	Account         string
	Status          ProviderConnectionStatus
	OptInAutonomous bool
	Scopes          []string
	ConnectedAt     time.Time
	RevokedAt       *time.Time
	UpdatedAt       time.Time
	Metadata        map[string]any
}

// Validate enforces fail-closed invariants on a UserProviderConnection record.
func (c UserProviderConnection) Validate() error {
	if strings.TrimSpace(c.Principal) == "" {
		return NewError(ErrCodeValidation, "provider connection principal is required")
	}
	if strings.TrimSpace(c.Provider) == "" {
		return NewError(ErrCodeValidation, "provider connection provider is required")
	}
	if c.Status != "" && !IsValidProviderConnectionStatus(c.Status) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid provider connection status %q", c.Status))
	}
	return nil
}

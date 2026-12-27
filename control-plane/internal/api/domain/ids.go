package domain

import (
	"fmt"
	"strings"
)

const maxEntityIDLength = 256

// WorkstreamID uniquely identifies a Workstream within a Tenant.
type WorkstreamID string

// SessionID uniquely identifies an interactive or autonomous Session within a Tenant.
type SessionID string

// StoryID uniquely identifies a Story within a Tenant.
type StoryID string

// EpicID uniquely identifies an Epic within a Tenant.
type EpicID string

// ProjectID uniquely identifies a ProjectRecord within a Tenant.
type ProjectID string

// RepositoryID uniquely identifies a RepositoryRecord within a Tenant.
type RepositoryID string

// RouteID uniquely identifies a ProviderRoute within a Tenant.
type RouteID string

// FlowID uniquely identifies a WorkstreamFlow within a Tenant.
type FlowID string

func validateEntityID(field, raw string) error {
	clean := strings.TrimSpace(raw)
	if clean == "" {
		return NewError(ErrCodeValidation, field+" is required")
	}
	if len(clean) > maxEntityIDLength {
		return NewError(ErrCodeValidation, fmt.Sprintf("%s exceeds maximum length of %d characters", field, maxEntityIDLength))
	}
	if strings.Contains(clean, "..") {
		return NewError(ErrCodeValidation, fmt.Sprintf("%s %q contains disallowed path segment", field, clean))
	}
	for _, r := range clean {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '-' || r == '_' || r == '.' || r == ':' || r == '/' {
			continue
		}
		return NewError(ErrCodeValidation, fmt.Sprintf("%s %q contains invalid character %q", field, clean, r))
	}
	return nil
}

func scanEntityID(field string, src any) (string, error) {
	switch v := src.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	default:
		return "", NewError(ErrCodeValidation, fmt.Sprintf("cannot scan %T into %s", src, field))
	}
}

// Normalized returns the trimmed WorkstreamID.
func (id WorkstreamID) Normalized() WorkstreamID { return WorkstreamID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id WorkstreamID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id WorkstreamID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed WorkstreamID fail-closed.
func (id WorkstreamID) Validate() error { return validateEntityID("workstream_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *WorkstreamID) Scan(src any) error {
	s, err := scanEntityID("workstream_id", src)
	if err != nil {
		return err
	}
	*id = WorkstreamID(s)
	return nil
}

// Normalized returns the trimmed SessionID.
func (id SessionID) Normalized() SessionID { return SessionID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id SessionID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id SessionID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed SessionID fail-closed.
func (id SessionID) Validate() error { return validateEntityID("session_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *SessionID) Scan(src any) error {
	s, err := scanEntityID("session_id", src)
	if err != nil {
		return err
	}
	*id = SessionID(s)
	return nil
}

// Normalized returns the trimmed StoryID.
func (id StoryID) Normalized() StoryID { return StoryID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id StoryID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id StoryID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed StoryID fail-closed.
func (id StoryID) Validate() error { return validateEntityID("story_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *StoryID) Scan(src any) error {
	s, err := scanEntityID("story_id", src)
	if err != nil {
		return err
	}
	*id = StoryID(s)
	return nil
}

// Normalized returns the trimmed EpicID.
func (id EpicID) Normalized() EpicID { return EpicID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id EpicID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id EpicID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed EpicID fail-closed.
func (id EpicID) Validate() error { return validateEntityID("epic_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *EpicID) Scan(src any) error {
	s, err := scanEntityID("epic_id", src)
	if err != nil {
		return err
	}
	*id = EpicID(s)
	return nil
}

// Normalized returns the trimmed ProjectID.
func (id ProjectID) Normalized() ProjectID { return ProjectID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id ProjectID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id ProjectID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed ProjectID fail-closed.
func (id ProjectID) Validate() error { return validateEntityID("project_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *ProjectID) Scan(src any) error {
	s, err := scanEntityID("project_id", src)
	if err != nil {
		return err
	}
	*id = ProjectID(s)
	return nil
}

// Normalized returns the trimmed RepositoryID.
func (id RepositoryID) Normalized() RepositoryID { return RepositoryID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id RepositoryID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id RepositoryID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed RepositoryID fail-closed.
func (id RepositoryID) Validate() error { return validateEntityID("repository_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *RepositoryID) Scan(src any) error {
	s, err := scanEntityID("repository_id", src)
	if err != nil {
		return err
	}
	*id = RepositoryID(s)
	return nil
}

// Normalized returns the trimmed RouteID.
func (id RouteID) Normalized() RouteID { return RouteID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id RouteID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id RouteID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed RouteID fail-closed.
func (id RouteID) Validate() error { return validateEntityID("route_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *RouteID) Scan(src any) error {
	s, err := scanEntityID("route_id", src)
	if err != nil {
		return err
	}
	*id = RouteID(s)
	return nil
}

// Normalized returns the trimmed FlowID.
func (id FlowID) Normalized() FlowID { return FlowID(strings.TrimSpace(string(id))) }

// IsEmpty reports whether id is blank after trimming whitespace.
func (id FlowID) IsEmpty() bool { return id.Normalized() == "" }

// String returns the string representation of id.
func (id FlowID) String() string { return string(id) }

// Validate enforces a non-empty, well-formed FlowID fail-closed.
func (id FlowID) Validate() error { return validateEntityID("flow_id", string(id)) }

// Scan implements sql.Scanner without importing database/sql.
func (id *FlowID) Scan(src any) error {
	s, err := scanEntityID("flow_id", src)
	if err != nil {
		return err
	}
	*id = FlowID(s)
	return nil
}

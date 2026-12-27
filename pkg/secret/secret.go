// Package secret provides self-redacting credential wrappers and a unified
// secret redactor for logs, diagnostics, and telemetry across the platform.
package secret

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
)

// Redacted is the canonical replacement placeholder emitted whenever a Secret
// is formatted, logged, marshaled, or scrubbed by a Redactor.
const Redacted = "[REDACTED]"

// ErrRedactedSentinel is returned when UnmarshalText or UnmarshalJSON receives
// the Redacted placeholder so accidentally serialized secrets fail closed
// instead of persisting "[REDACTED]" as a live credential.
var ErrRedactedSentinel = errors.New("secret: refusing to unmarshal redacted sentinel")

// Secret wraps a sensitive string value so that formatting, logging, and
// encoding paths always emit Redacted instead of leaking raw bytes.
//
// Because Secret is a struct wrapping an unexported field, callers cannot
// accidentally convert it with string(s); reading the underlying value always
// requires an explicit call to Expose().
type Secret struct {
	value string
}

// New wraps raw in a self-redacting Secret.
func New(raw string) Secret {
	return Secret{value: raw}
}

// Expose returns the underlying raw credential value. Callers should limit
// Expose calls strictly to wire headers, auth handshakes, or redactor
// registration.
func (s Secret) Expose() string {
	return s.value
}

// IsEmpty reports whether the wrapped secret is empty.
func (s Secret) IsEmpty() bool {
	return s.value == ""
}

// IsZero reports whether s is empty, enabling encoding/json's omitzero tag.
func (s Secret) IsZero() bool {
	return s.value == ""
}

// Equal compares two secrets in constant time using SHA-256 digests so neither
// secret content nor secret length leaks via timing side channels.
func (s Secret) Equal(other Secret) bool {
	a := sha256.Sum256([]byte(s.value))
	b := sha256.Sum256([]byte(other.value))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

// String implements fmt.Stringer by returning Redacted.
func (s Secret) String() string {
	return Redacted
}

// GoString implements fmt.GoStringer by returning Redacted.
func (s Secret) GoString() string {
	return Redacted
}

// LogValue implements slog.LogValuer by returning Redacted.
func (s Secret) LogValue() slog.Value {
	return slog.StringValue(Redacted)
}

// MarshalText implements encoding.TextMarshaler by returning Redacted for
// non-empty secrets and an empty byte slice when the secret is empty.
func (s Secret) MarshalText() ([]byte, error) {
	if s.value == "" {
		return nil, nil
	}
	return []byte(Redacted), nil
}

// UnmarshalText implements encoding.TextUnmarshaler so text/env/config inputs
// decode directly into a Secret. The Redacted sentinel is rejected fail-closed.
func (s *Secret) UnmarshalText(b []byte) error {
	if string(b) == Redacted {
		return ErrRedactedSentinel
	}
	s.value = string(b)
	return nil
}

// MarshalJSON implements json.Marshaler by encoding Redacted for non-empty
// secrets and "" when the secret is empty (so unset optional secret fields
// round-trip cleanly while populated secrets fail closed on unmarshal).
func (s Secret) MarshalJSON() ([]byte, error) {
	if s.value == "" {
		return []byte(`""`), nil
	}
	return []byte(`"` + Redacted + `"`), nil
}

// UnmarshalJSON implements json.Unmarshaler so JSON configs or wire payloads
// decode directly into a Secret. JSON null or "" clears the secret; the
// Redacted sentinel is rejected fail-closed.
func (s *Secret) UnmarshalJSON(b []byte) error {
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		s.value = ""
		return nil
	}
	var raw string
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	if raw == Redacted {
		return ErrRedactedSentinel
	}
	s.value = raw
	return nil
}

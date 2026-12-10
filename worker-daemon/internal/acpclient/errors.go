package acpclient

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Typed sentinel errors classifying ACP client failures so callers
// (worker-daemon runner and agy-acp-bridge) can map auth, quota, and
// subprocess errors deterministically.
var (
	ErrAuth          = errors.New("acpclient: authentication error")
	ErrQuotaExceeded = errors.New("acpclient: quota exceeded")
	ErrProcess       = errors.New("acpclient: process error")
)

const maxErrorTextLen = 512

var (
	quotaRegex = regexp.MustCompile(`(?i)\b429\b|resource[_ ]exhausted|quota([_ -]?(exceeded|exhausted|limit))?|rate[_ -]?limit(ed|ing)?|too many requests|capacity[_ ]exhausted`)
	authRegex  = regexp.MustCompile(`(?i)\b401\b|unauthenticated|unauthorized|login[_ ]required|not logged in|please log in|auth[_ ]?(error|required|expired|failed)|authentication[_ ]?(required|failed|error)|invalid[_ ]credentials|invalid_grant|expired (token|session|oauth|credentials)|run .*--login`)

	bearerRegex = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[^\s"',;]+`)
	kvAuthRegex = regexp.MustCompile(`(?i)\b(authorization|x-api-key|api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|client_secret|password)\s*([:=])\s*("[^"]*"|'[^']*'|[^\s,;]+)`)
	tokenRegex  = regexp.MustCompile(`\b(ya29\.[A-Za-z0-9._-]+|AIza[A-Za-z0-9_-]{20,}|sk-[A-Za-z0-9_-]{16,}|gh[ps]_[A-Za-z0-9]{20,})\b`)
)

// RPCError is a JSON-RPC 2.0 error returned by the ACP agent. When the
// error represents an authentication or quota failure, Unwrap returns
// [ErrAuth] or [ErrQuotaExceeded].
type RPCError struct {
	Code    int
	Message string
	Data    json.RawMessage
	kind    error
}

func (e *RPCError) Error() string {
	msg := redactSecrets(e.Message)
	if msg == "" {
		msg = "rpc error"
	}
	if e.kind != nil {
		return fmt.Sprintf("%s (code %d): %s", e.kind.Error(), e.Code, msg)
	}
	return fmt.Sprintf("acpclient: rpc error (code %d): %s", e.Code, msg)
}

func (e *RPCError) Unwrap() error {
	return e.kind
}

type rpcWireError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func newRPCError(w *rpcWireError) *RPCError {
	if w == nil {
		return &RPCError{Message: "unknown rpc error"}
	}
	kind := classifyRPCFailure(w.Code, w.Message, string(w.Data))
	return &RPCError{
		Code:    w.Code,
		Message: w.Message,
		Data:    w.Data,
		kind:    kind,
	}
}

func classifyRPCFailure(code int, msg, data string) error {
	switch code {
	case 401:
		return ErrAuth
	case 429:
		return ErrQuotaExceeded
	}
	if k := classifyText(msg); k != nil {
		return k
	}
	return classifyText(data)
}

func classifyText(s string) error {
	if s == "" {
		return nil
	}
	// Check quota before auth in case a rate-limit wrapper mentions
	// generic phrases alongside 429/RESOURCE_EXHAUSTED.
	if quotaRegex.MatchString(s) {
		return ErrQuotaExceeded
	}
	if authRegex.MatchString(s) {
		return ErrAuth
	}
	return nil
}

func classifyProcessFailure(exitErr error, stderrTail string) error {
	if k := classifyText(stderrTail); k != nil {
		clean := redactSecrets(stderrTail)
		if clean != "" {
			return fmt.Errorf("%w: %s", k, clean)
		}
		return k
	}
	clean := redactSecrets(stderrTail)
	switch {
	case exitErr != nil && clean != "":
		return fmt.Errorf("%w: %w: %s", ErrProcess, exitErr, clean)
	case exitErr != nil:
		return fmt.Errorf("%w: %w", ErrProcess, exitErr)
	case clean != "":
		return fmt.Errorf("%w: %s", ErrProcess, clean)
	default:
		return fmt.Errorf("%w: unexpected EOF", ErrProcess)
	}
}

// redactSecrets strips bearer/basic auth headers, credential fields,
// and common token prefixes, normalizes newlines, and bounds output
// length so returned errors never leak credentials or long payloads.
func redactSecrets(s string) string {
	if s == "" {
		return ""
	}
	s = bearerRegex.ReplaceAllString(s, "$1 [REDACTED]")
	s = kvAuthRegex.ReplaceAllString(s, "$1$2[REDACTED]")
	s = tokenRegex.ReplaceAllString(s, "[REDACTED]")
	s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
	s = strings.TrimSpace(s)
	if len(s) > maxErrorTextLen {
		s = strings.TrimSpace(s[:maxErrorTextLen]) + "..."
	}
	return s
}

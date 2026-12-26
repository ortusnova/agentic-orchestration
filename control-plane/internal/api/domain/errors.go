package domain

import (
	"errors"
	"fmt"
)

// ErrorCode classifies domain and storage failures into stable machine-readable
// categories independent of HTTP status codes.
type ErrorCode string

const (
	ErrCodeValidation         ErrorCode = "validation_error"
	ErrCodeNotFound           ErrorCode = "not_found"
	ErrCodeConflict           ErrorCode = "conflict"
	ErrCodeUnauthorized       ErrorCode = "unauthorized"
	ErrCodeForbidden          ErrorCode = "forbidden"
	ErrCodeInvalidTransition  ErrorCode = "invalid_transition"
	ErrCodeImmutableAudit     ErrorCode = "immutable_audit"
	ErrCodeStoreClosed        ErrorCode = "store_closed"
	ErrCodeFailedPrecondition ErrorCode = "failed_precondition"
)

// Error is a structured domain error carrying a stable machine code.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
}

// Error implements the built-in error interface.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Cause)
	}
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return string(e.Code)
}

// Unwrap returns the wrapped underlying error, if any.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// NewError constructs a domain Error with the given code and message.
func NewError(code ErrorCode, message string) *Error {
	return &Error{Code: code, Message: message}
}

// WrapError constructs a domain Error wrapping cause.
func WrapError(code ErrorCode, message string, cause error) *Error {
	return &Error{Code: code, Message: message, Cause: cause}
}

// IsCode reports whether err (or any wrapped error in its chain) is a *domain.Error
// with the specified ErrorCode.
func IsCode(err error, code ErrorCode) bool {
	if de, ok := errors.AsType[*Error](err); ok {
		return de.Code == code
	}
	return false
}

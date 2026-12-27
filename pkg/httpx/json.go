package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

const (
	// DefaultMaxJSONBodyBytes is the default request body cap for DecodeJSON (1 MiB).
	DefaultMaxJSONBodyBytes int64 = 1 << 20
)

var (
	// ErrBodyTooLarge is returned by DecodeJSON when a request body exceeds maxBytes.
	// HTTP handlers should map this sentinel error to HTTP 413 Request Entity Too Large.
	ErrBodyTooLarge = errors.New("httpx: request body exceeds maximum size")
	// ErrMalformedJSON is returned by DecodeJSON when a request body is empty,
	// contains invalid JSON syntax, or contains trailing data after the first value.
	ErrMalformedJSON = errors.New("httpx: malformed JSON request body")
)

// DecodeJSON wraps r.Body in http.MaxBytesReader(w, r.Body, maxBytes), decodes
// a single JSON value of type T, rejects trailing tokens, and returns
// ErrBodyTooLarge when the body exceeds maxBytes.
func DecodeJSON[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (T, error) {
	return decodeJSON[T](w, r, maxBytes, false)
}

// DecodeJSONStrict behaves like DecodeJSON while also rejecting unknown JSON fields.
func DecodeJSONStrict[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (T, error) {
	return decodeJSON[T](w, r, maxBytes, true)
}

func decodeJSON[T any](w http.ResponseWriter, r *http.Request, maxBytes int64, disallowUnknown bool) (T, error) {
	var zero T
	if r == nil || r.Body == nil {
		return zero, fmt.Errorf("%w: empty request body", ErrMalformedJSON)
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxJSONBodyBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	if disallowUnknown {
		dec.DisallowUnknownFields()
	}

	var dst T
	if err := dec.Decode(&dst); err != nil {
		if maxErr, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return zero, fmt.Errorf("%w: %w", ErrBodyTooLarge, maxErr)
		}
		if errors.Is(err, io.EOF) {
			return zero, fmt.Errorf("%w: empty body", ErrMalformedJSON)
		}
		return zero, fmt.Errorf("%w: %w", ErrMalformedJSON, err)
	}

	// Ensure there is no trailing JSON value or garbage after the first value.
	var trailing any
	if err := dec.Decode(&trailing); err != nil {
		if errors.Is(err, io.EOF) {
			return dst, nil
		}
		if maxErr, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return zero, fmt.Errorf("%w: %w", ErrBodyTooLarge, maxErr)
		}
		return zero, fmt.Errorf("%w: trailing data: %w", ErrMalformedJSON, err)
	}
	return zero, fmt.Errorf("%w: trailing JSON value not allowed", ErrMalformedJSON)
}

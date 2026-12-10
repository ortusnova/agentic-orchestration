package hatchet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// ErrorKind is how the durable wrapper should treat a failed step.
type ErrorKind string

// The ways a step can end without an output.
const (
	// ErrorKindRetry asks Hatchet for another attempt: a transient failure.
	ErrorKindRetry ErrorKind = "retry"
	// ErrorKindFail ends the step: a failure another attempt cannot fix.
	ErrorKindFail ErrorKind = "fail"
	// ErrorKindCancel ends the step as cancelled by the worker.
	ErrorKindCancel ErrorKind = "cancel"
	// ErrorKindNotAuthorized is a step a worker may not run, or whose
	// workstream the signed plan no longer approves.
	ErrorKindNotAuthorized ErrorKind = "not_authorized"
	// ErrorKindQuota maps deliverable.ErrQuotaStopped: cp-egress's quota or
	// runaway breaker stopped the session. Another attempt would spend
	// again, so the task is not retried.
	ErrorKindQuota ErrorKind = "quota_stopped"
	// ErrorKindHumanWait maps deliverable.ErrHumanWait: a durable human
	// approval is outstanding. The task is not retried in place; a new run
	// starts once the approval lands.
	ErrorKindHumanWait ErrorKind = "human_wait"
	// ErrorKindRefused maps hatchet.ErrStepRefused: this worker's
	// deploy_env or capability labels do not match the step's.
	ErrorKindRefused ErrorKind = "refused"
)

// Classify returns how a step's error should be reported to Hatchet.
func Classify(err error) ErrorKind {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, deliverable.ErrNotAuthorized):
		return ErrorKindNotAuthorized
	case errors.Is(err, deliverable.ErrQuotaStopped):
		return ErrorKindQuota
	case errors.Is(err, deliverable.ErrHumanWait):
		return ErrorKindHumanWait
	case errors.Is(err, ErrStepRefused):
		return ErrorKindRefused
	case errors.Is(err, deliverable.ErrGateFailed):
		return ErrorKindFail
	case errors.Is(err, deliverable.ErrUnknownAdapter):
		return ErrorKindFail
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return ErrorKindCancel
	}
	return ErrorKindRetry
}

// ShouldNotRetry reports whether a failed step means Hatchet must not try
// it again: the work is refused, stopped by a quota, parked for a person,
// or broke in a way another attempt cannot fix.
func ShouldNotRetry(kind ErrorKind) bool { return kind != ErrorKindRetry }

// RetryAfter returns how long Hatchet should wait before another attempt,
// and false when it should start it at once.
func RetryAfter(err error) (time.Duration, bool) {
	var ra *deliverable.RetryAfterError
	if !errors.As(err, &ra) || ra == nil {
		return 0, false
	}
	return ra.After, true
}

// StepErrorEvent is the payload of a failed step's event. The engine stores
// it as the run's error and shows it to an operator, so it names what
// happened without ever holding a credential.
type StepErrorEvent struct {
	Error      string    `json:"error"`
	Kind       ErrorKind `json:"kind"`
	Step       string    `json:"step,omitempty"`
	Workstream string    `json:"workstream,omitempty"`
	Retryable  bool      `json:"retryable"`
}

var sensitive = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._+/-]+`)

// Redact removes anything that looks like a bearer token from a message
// bound for the engine, so a refused RPC's diagnostics carry no credential.
func Redact(s string) string {
	s = sensitive.ReplaceAllString(s, "${1}[redacted]")
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return ' '
		}
		return r
	}, s)
	if len(s) > 2000 {
		s = s[:2000] + "…"
	}
	return strings.TrimSpace(s)
}

func failurePayload(kind ErrorKind, step, workstream string, err error) string {
	ev := StepErrorEvent{
		Error:      Redact(err.Error()),
		Kind:       kind,
		Step:       step,
		Workstream: workstream,
		Retryable:  kind == ErrorKindRetry,
	}
	b, merr := json.Marshal(ev)
	if merr != nil {
		return fmt.Sprintf(`{"error":%q,"kind":%q}`, Redact(err.Error()), kind)
	}
	return string(b)
}

func completedPayload(v any) (string, error) {
	if v == nil {
		return "{}", nil
	}
	if b, ok := v.([]byte); ok {
		if len(b) == 0 {
			return "{}", nil
		}
		if json.Valid(b) {
			return string(b), nil
		}
		out, err := json.Marshal(string(b))
		return string(out), err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("hatchet: encode step output: %w", err)
	}
	return string(b), nil
}

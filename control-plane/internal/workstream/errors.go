// Package workstream implements the control-plane internal event intake
// endpoint (POST /v1/events/intake) and the policy-checked spawn_workstream
// MCP server for autonomous WorkClass execution.
package workstream

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ErrorCode is a stable machine-readable error identifier returned on
// fail-closed rejections from both event intake and spawn_workstream.
type ErrorCode string

const (
	ErrCodeUnauthorized         ErrorCode = "unauthorized"
	ErrCodeForbiddenFlow        ErrorCode = "forbidden_flow"
	ErrCodeForbiddenMCPScope    ErrorCode = "forbidden_mcp_scope"
	ErrCodeUnauthorizedCaller   ErrorCode = "unauthorized_caller"
	ErrCodePolicyUnavailable    ErrorCode = "policy_unavailable"
	ErrCodeInvalidRequest       ErrorCode = "invalid_request"
	ErrCodeUnknownWorkClass     ErrorCode = "unknown_workclass"
	ErrCodeTriggerNotAllowed    ErrorCode = "trigger_not_allowed"
	ErrCodePrivilegeEscalation  ErrorCode = "privilege_escalation"
	ErrCodeArchBoundaryApproval ErrorCode = "arch_boundary_approval_required"
	ErrCodeRepoOutOfScope       ErrorCode = "repo_out_of_scope"
	ErrCodePathViolation        ErrorCode = "protected_path_violation"
	ErrCodeSpawnDepthExceeded   ErrorCode = "spawn_depth_exceeded"
	ErrCodeOpenPRsExceeded      ErrorCode = "open_prs_limit_exceeded"
	ErrCodeConcurrencyExceeded  ErrorCode = "concurrency_limit_exceeded"
	ErrCodeBudgetExceeded       ErrorCode = "budget_usd_exceeded"
	ErrCodeStateUnavailable     ErrorCode = "state_unavailable"
	ErrCodeSubmitFailed         ErrorCode = "hatchet_submit_failed"
	ErrCodeEmitFailed           ErrorCode = "hatchet_emit_failed"
	ErrCodeMethodNotAllowed     ErrorCode = "method_not_allowed"
	ErrCodePayloadTooLarge      ErrorCode = "payload_too_large"
)

// PendingApprovalStatus is the lifecycle state of a deferred human approval item.
type PendingApprovalStatus string

const (
	ApprovalStatusPending PendingApprovalStatus = "pending_human_approval"
)

// PendingApproval records a spawn request that targeted arch-boundary or
// protected_paths without verified signed approval and was converted into a
// pending human approval item rather than executed.
type PendingApproval struct {
	ID                 string                    `json:"id"`
	TenantID           string                    `json:"tenant_id,omitempty"`
	Status             PendingApprovalStatus     `json:"status"`
	RequestedWorkClass string                    `json:"requested_workclass"`
	CallerWorkClass    string                    `json:"caller_workclass"`
	CallerWorker       string                    `json:"caller_worker,omitempty"`
	CallerJob          string                    `json:"caller_job,omitempty"`
	ParentWorkstreamID string                    `json:"parent_workstream_id"`
	ChildSpawnDepth    int                       `json:"child_spawn_depth"`
	Repo               string                    `json:"repo,omitempty"`
	Title              string                    `json:"title,omitempty"`
	Description        string                    `json:"description,omitempty"`
	TargetPaths        []string                  `json:"target_paths,omitempty"`
	Reason             workclass.DenialReason    `json:"reason"`
	Message            string                    `json:"message"`
	Violations         []workclass.PathViolation `json:"violations,omitempty"`
	Correlation        CorrelationMeta           `json:"correlation"`
	CreatedAt          time.Time                 `json:"created_at"`
}

// TypedError is a structured fail-closed error returned by intake and spawn
// handlers. It implements the error interface and serializes directly into
// HTTP JSON bodies and MCP JSON-RPC 2.0 error.data payloads.
type TypedError struct {
	Code              ErrorCode                  `json:"code"`
	HTTPStatus        int                        `json:"http_status"`
	Message           string                     `json:"message"`
	WorkClassID       string                     `json:"workclass_id,omitempty"`
	DenialReason      workclass.DenialReason     `json:"denial_reason,omitempty"`
	Escalation        workclass.EscalationAction `json:"escalation,omitempty"`
	Violations        []workclass.PathViolation  `json:"violations,omitempty"`
	PendingApprovalID string                     `json:"pending_approval_id,omitempty"`
	PendingApproval   *PendingApproval           `json:"pending_approval,omitempty"`
	Details           map[string]any             `json:"details,omitempty"`
}

// Error implements error.
func (e *TypedError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return string(e.Code)
}

func newTypedError(status int, code ErrorCode, msg string) *TypedError {
	return &TypedError{
		Code:       code,
		HTTPStatus: status,
		Message:    msg,
	}
}

func writeTypedErrorJSON(w http.ResponseWriter, te *TypedError) {
	status := http.StatusInternalServerError
	if te != nil && te.HTTPStatus >= 400 && te.HTTPStatus < 600 {
		status = te.HTTPStatus
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": te})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// secretRedactor scrubs configured control-plane secret strings and canonical
// credential patterns via pkg/secret.Redactor before any error message or
// structured response leaves the control plane.
type secretRedactor struct {
	inner *secret.Redactor
}

func newSecretRedactor(secrets ...string) *secretRedactor {
	inner := secret.NewRedactor()
	for _, s := range secrets {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			inner.Add(trimmed)
		}
	}
	return &secretRedactor{inner: inner}
}

func (r *secretRedactor) scrub(s string) string {
	if s == "" {
		return s
	}
	if r == nil || r.inner == nil {
		return secret.Scrub(s)
	}
	return r.inner.Scrub(s)
}

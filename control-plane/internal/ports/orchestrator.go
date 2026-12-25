package ports

import (
	"context"
	"time"
)

// WorkerLabelPredicate represents one scalar worker capability/affinity
// predicate (e.g. pack_go=1, nested=1, deploy_env=staging) without coupling
// callers to any specific orchestrator wire format.
type WorkerLabelPredicate struct {
	StrValue   *string `json:"strValue,omitempty"`
	IntValue   *int32  `json:"intValue,omitempty"`
	Required   bool    `json:"required"`
	Comparator string  `json:"comparator"`
	Weight     *int32  `json:"weight,omitempty"`
}

// WorkerInfo describes one live execution worker registered with the
// orchestrator.
type WorkerInfo struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Status   string   `json:"status"`
	Slots    int      `json:"slots"`
	Active   int      `json:"active"`
	Labels   []string `json:"labels,omitempty"`
	LastSeen *float64 `json:"last_seen"`
}

// WorkflowRunSummary describes one recent durable workflow run for fleet and
// project graph projections.
type WorkflowRunSummary struct {
	ID           string   `json:"id"`
	WorkflowID   string   `json:"workflow_id,omitempty"`
	WorkflowName string   `json:"workflow_name,omitempty"`
	Status       string   `json:"status"`
	PlanKey      string   `json:"plan_key,omitempty"`
	WorkerID     string   `json:"worker_id,omitempty"`
	WorkerName   string   `json:"worker_name,omitempty"`
	StartedAt    *float64 `json:"started_at,omitempty"`
	FinishedAt   *float64 `json:"finished_at,omitempty"`
	Error        string   `json:"error,omitempty"`
}

// WorkflowTriggerRequest submits a durable workflow execution to an
// Orchestrator implementation.
type WorkflowTriggerRequest struct {
	TenantID            string
	WorkflowName        string
	Input               map[string]any
	AdditionalMetadata  map[string]string
	DesiredWorkerLabels map[string]WorkerLabelPredicate
	Priority            int32
	Traceparent         string
	RequestID           string
}

// WorkflowTriggerReceipt acknowledges an accepted workflow run.
type WorkflowTriggerReceipt struct {
	RunID   string
	Status  string
	Backend string
}

// WorkflowRunStatus reports the current state and optional output of a durable
// workflow run.
type WorkflowRunStatus struct {
	RunID      string
	Status     string
	WorkerID   string
	WorkerName string
	Output     map[string]any
	Error      string
	StartedAt  *time.Time
	FinishedAt *time.Time
}

// Orchestrator abstracts the durable workflow scheduler (e.g. Hatchet) so
// control-plane handlers, dispatchers, and services depend strictly on a narrow
// interface rather than vendor HTTP/gRPC transports.
type Orchestrator interface {
	TriggerWorkflow(ctx context.Context, req WorkflowTriggerRequest) (WorkflowTriggerReceipt, error)
	GetRunStatus(ctx context.Context, runID string) (WorkflowRunStatus, error)
	CancelRun(ctx context.Context, runID string) error
	ListWorkers(ctx context.Context) ([]WorkerInfo, error)
	ListRuns(ctx context.Context, limit int) ([]WorkflowRunSummary, error)
}

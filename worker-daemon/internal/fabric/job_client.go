package fabric

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// JobState is the lifecycle state of a compute-fabric job.
type JobState string

const (
	JobStateQueued    JobState = "queued"
	JobStateRunning   JobState = "running"
	JobStateSucceeded JobState = "succeeded"
	JobStateFailed    JobState = "failed"
	JobStateCanceled  JobState = "canceled"
)

// IsTerminal reports whether s is a terminal JobState.
func (s JobState) IsTerminal() bool {
	return s == JobStateSucceeded || s == JobStateFailed || s == JobStateCanceled
}

// ComputeResources declares bounded CPU, memory, and disk envelopes for a
// compute job (matching ai-workers MicroVMEnvelope / worker-daemon Resources).
type ComputeResources struct {
	VCPUs       int   `json:"vcpus,omitempty"`
	MemoryMiB   int   `json:"memory_mib,omitempty"`
	DiskMiB     int   `json:"disk_mib,omitempty"`
	TimeoutSecs int   `json:"timeout_secs,omitempty"`
	NestedKVM   bool  `json:"nested_kvm,omitempty"`
	GPUCount    int   `json:"gpu_count,omitempty"`
	MaxLogBytes int64 `json:"max_log_bytes,omitempty"`
}

// ComputeJobSpec describes a domain-agnostic compute execution unit submitted
// by a Deliverable Adapter or steward to a ComputeFabric via JobClient.
type ComputeJobSpec struct {
	// IdempotencyKey deduplicates retries across crashes/re-deliveries.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// CancelGroup optionally cancels superseded runs sharing the same key.
	CancelGroup string `json:"cancel_group,omitempty"`
	// WorkstreamID correlates the compute job with the control-plane Workstream.
	WorkstreamID string `json:"workstream_id"`
	// TenantID scopes telemetry and isolation metadata.
	TenantID string `json:"tenant_id,omitempty"`
	// Backend optionally selects a SandboxBackendKind ("smolvm", "k8s-sandbox", etc.).
	Backend SandboxBackendKind `json:"backend,omitempty"`
	// PackOrImage identifies the sandbox rootfs pack or OCI image reference.
	PackOrImage string `json:"pack_or_image"`
	// Command is the argv executed inside the isolated sandbox.
	Command []string `json:"command"`
	// Env holds strictly non-secret environment variables passed into the sandbox.
	Env map[string]string `json:"env,omitempty"`
	// RequiredCapabilities lists orthogonal worker capability predicates (no hostnames).
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
	// CacheImports lists logical CAS cache keys to hydrate read-only/reflink before run.
	CacheImports []string `json:"cache_imports,omitempty"`
	// CacheExports lists logical CAS cache keys to publish on exit 0.
	CacheExports []string `json:"cache_exports,omitempty"`
	// Resources bounds CPU, RAM, disk, and wall-clock runtime.
	Resources ComputeResources `json:"resources"`
	// Labels attaches structured correlation labels.
	Labels map[string]string `json:"labels,omitempty"`
}

// Validate checks that s is well-formed fail-closed before submission.
func (s ComputeJobSpec) Validate() error {
	if strings.TrimSpace(s.WorkstreamID) == "" {
		return errors.New("fabric: workstream_id is required")
	}
	if strings.TrimSpace(s.PackOrImage) == "" {
		return errors.New("fabric: pack_or_image is required")
	}
	if len(s.Command) == 0 || strings.TrimSpace(s.Command[0]) == "" {
		return errors.New("fabric: command argv is required")
	}
	if s.Resources.VCPUs < 0 || s.Resources.MemoryMiB < 0 || s.Resources.DiskMiB < 0 || s.Resources.TimeoutSecs < 0 {
		return errors.New("fabric: resource bounds must be non-negative")
	}
	if s.Backend != "" && !s.Backend.IsValid() {
		return fmt.Errorf("fabric: invalid backend kind %q", s.Backend)
	}
	return nil
}

// JobReceipt is returned when a compute fabric accepts a ComputeJobSpec.
type JobReceipt struct {
	JobID     string    `json:"job_id"`
	State     JobState  `json:"state"`
	WorkerID  string    `json:"worker_id,omitempty"`
	Backend   string    `json:"backend,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// JobStatus reports live or terminal execution status for a compute job.
type JobStatus struct {
	JobID      string            `json:"job_id"`
	State      JobState          `json:"state"`
	WorkerID   string            `json:"worker_id,omitempty"`
	Backend    string            `json:"backend,omitempty"`
	ExitCode   int               `json:"exit_code"`
	StdoutTail string            `json:"stdout_tail,omitempty"`
	StderrTail string            `json:"stderr_tail,omitempty"`
	Error      string            `json:"error,omitempty"`
	StartedAt  *time.Time        `json:"started_at,omitempty"`
	FinishedAt *time.Time        `json:"finished_at,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
}

// JobClient is the least-privilege compute-fabric consumer interface used by
// Deliverable Adapters and stewards. Consumers never hold fleet administration,
// host enrollment, or credential-vault permissions.
type JobClient interface {
	SubmitJob(ctx context.Context, spec ComputeJobSpec) (JobReceipt, error)
	GetJobStatus(ctx context.Context, jobID string) (JobStatus, error)
	CancelJob(ctx context.Context, jobID string, reason string) error
}

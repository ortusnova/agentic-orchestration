package hatchet

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// PressureYield is the typed error a step returns when its host can no
// longer honor it: the pressure gate closed, or the host fell below the
// step's min axes. It wraps [ErrPressureYield], carries [ResumeSnapshotRef]
// so the engine can resume the step on another host, and says why.
//
// The step's failure is reported with [ErrorKindPressureYield] and
// should_not_retry, so the engine does not retry it on the same host but
// hands it to another worker that passes placement's Phase 1.
type PressureYield struct {
	// Reason is the typed deferral reason, such as "psi_mem".
	Reason string
	// SnapshotRef names where the yielding worker kept what the step
	// needs to resume: the cross-host resume snapshot.
	SnapshotRef string
	// Worker is the host the step yielded on.
	Worker string
	// Step names the lifecycle step that yielded, when known.
	Step string
}

// ResumeSnapshotRef is where the step resumes, as the error carries it.
func (e *PressureYield) ResumeSnapshotRef() string {
	if e == nil {
		return ""
	}
	return e.SnapshotRef
}

// Error implements error.
func (e *PressureYield) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%v: reason=%s worker=%s resume_snapshot_ref=%s",
		ErrPressureYield, Redact(e.Reason), Redact(e.Worker), Redact(e.SnapshotRef))
}

// Unwrap lets errors.Is(err, ErrPressureYield) hold.
func (e *PressureYield) Unwrap() error { return ErrPressureYield }

// YieldFor builds the error a step returns to yield under pressure, from
// the reason that closed the host and the snapshot it left behind.
func YieldFor(reason, worker, snapshotRef string) error {
	return &PressureYield{Reason: reason, Worker: worker, SnapshotRef: snapshotRef}
}

// AsPressureYield reads err as a [PressureYield], including one wrapped in
// another error. It is nil for any other error.
func AsPressureYield(err error) (*PressureYield, bool) {
	var y *PressureYield
	if errors.As(err, &y) && y != nil {
		return y, true
	}
	return nil, false
}

// yieldPayload is the failure payload of a pressure yield: its kind, its
// typed reason and where another host resumes it.
type yieldPayload struct {
	Error             string    `json:"error"`
	Kind              ErrorKind `json:"kind"`
	Step              string    `json:"step,omitempty"`
	Workstream        string    `json:"workstream,omitempty"`
	Reason            string    `json:"yield_reason"`
	Worker            string    `json:"worker,omitempty"`
	ResumeSnapshotRef string    `json:"resume_snapshot_ref"`
	Retryable         bool      `json:"retryable"`
}

// failurePayloadFor renders the failure payload of err with kind: a
// pressure yield carries its resume reference, every other error the
// redacted message it always had.
func failurePayloadFor(kind ErrorKind, step, workstream string, err error) string {
	y, ok := AsPressureYield(err)
	if !ok {
		return failurePayload(kind, step, workstream, err)
	}
	reason := Redact(y.Reason)
	b, merr := json.Marshal(yieldPayload{
		Error:             Redact(err.Error()),
		Kind:              kind,
		Step:              step,
		Workstream:        workstream,
		Reason:            reason,
		Worker:            Redact(y.Worker),
		ResumeSnapshotRef: Redact(y.SnapshotRef),
		Retryable:         false,
	})
	if merr != nil {
		return fmt.Sprintf(`{"error":%q,"kind":%q,"yield_reason":%q}`, Redact(err.Error()), kind, reason)
	}
	return string(sanitizeJSONNulls(b))
}

// ResourceTelemetry is the closed-loop resource record of one attempt
// (adaptive-resource-allocation): what the step was promised per axis,
// what it asked for as bounds, and the peak it actually used. Every member
// is OpenObserve and OTLP friendly: flat numeric fields under one object.
type ResourceTelemetry struct {
	// Job, Attempt, DeployEnv, Worker and Step correlate the record with
	// the run, as docs/telemetry.md requires.
	Job       string `json:"job,omitempty"`
	Attempt   int    `json:"attempt,omitempty"`
	DeployEnv string `json:"deploy_env,omitempty"`
	Worker    string `json:"worker,omitempty"`
	Step      string `json:"step,omitempty"`
	// Allocated is what the step was granted per axis.
	Allocated *protocol.Term `json:"allocated,omitempty"`
	// Requested is the least the step asked for per axis, and Maximum the
	// most it may grow to; both are omitted when the step sets none.
	Requested *protocol.Term `json:"requested,omitempty"`
	Maximum   *protocol.Term `json:"maximum,omitempty"`
	// Peak is the highest the attempt used per axis, cpu_peak,
	// mem_peak_gib and disk_peak_gib.
	Peak *protocol.Peak `json:"peak,omitempty"`
	// Yielded and Reason record a step that stopped to give its share
	// back, and the typed admission-deferral reason it did.
	Yielded bool   `json:"yielded,omitempty"`
	Reason  string `json:"yield_reason,omitempty"`
	// Outcome is "succeeded", "failed" or "yielded".
	Outcome string `json:"outcome,omitempty"`
}

// RequestedBounds is the requirement's min and max per axis, nil when the
// step sets no bound.
func RequestedBounds(req StepRequirements) (least, most *protocol.Term) {
	if req.MinCPU > 0 || req.MinMemGiB > 0 || req.MinDiskGiB > 0 {
		least = &protocol.Term{CPU: float64(req.MinCPU), MemGiB: float64(req.MinMemGiB), DiskGiB: float64(req.MinDiskGiB)}
	}
	if req.MaxCPU > 0 || req.MaxMemGiB > 0 || req.MaxDiskGiB > 0 {
		most = &protocol.Term{CPU: float64(req.MaxCPU), MemGiB: float64(req.MaxMemGiB), DiskGiB: float64(req.MaxDiskGiB)}
	}
	return least, most
}

func finiteOrZero(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

// LogAttrs are the record's flat attributes, for a structured log line an
// OpenObserve query and the workbench's calibrator both read.
func (t ResourceTelemetry) LogAttrs() []slog.Attr {
	attrs := []slog.Attr{
		slog.String("resource_event", "attempt_resources"),
		slog.String("job_id", t.Job),
		slog.Int("attempt", t.Attempt),
		slog.String("deploy_env", t.DeployEnv),
		slog.String("worker_id", t.Worker),
		slog.String("step", t.Step),
		slog.String("outcome", t.Outcome),
	}
	axes := func(prefix string, term *protocol.Term) []slog.Attr {
		if term == nil {
			return nil
		}
		return []slog.Attr{
			slog.Float64(prefix+".cpu", finiteOrZero(term.CPU)),
			slog.Float64(prefix+".mem_gib", finiteOrZero(term.MemGiB)),
			slog.Float64(prefix+".disk_gib", finiteOrZero(term.DiskGiB)),
		}
	}
	axesAttrs := append(axes("requested", t.Requested), axes("max", t.Maximum)...)
	axesAttrs = append(axesAttrs, axes("allocated", t.Allocated)...)
	if t.Peak != nil {
		axesAttrs = append(axesAttrs,
			slog.Float64("peak_cpu", finiteOrZero(t.Peak.CPUPeak)),
			slog.Float64("peak_mem_gib", finiteOrZero(t.Peak.MemPeakGiB)),
			slog.Float64("peak_disk_gib", finiteOrZero(t.Peak.DiskPeakGiB)))
	}
	attrs = append(attrs, axesAttrs...)
	if t.Yielded {
		attrs = append(attrs, slog.Bool("yielded", true), slog.String("yield_reason", Redact(t.Reason)))
	}
	return attrs
}

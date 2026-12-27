package steward

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

// FabricDispatchRequest describes a capability-scoped compute job submitted by
// a domain steward (planner-steward, spec-steward, release-steward, etc.)
// through the least-privilege compute-fabric consumer boundary.
type FabricDispatchRequest struct {
	Steward              string
	TenantID             string
	WorkstreamID         string
	DeployEnv            string
	IdempotencyKey       string
	CancelGroup          string
	Backend              fabric.SandboxBackendKind
	PackOrImage          string
	Command              []string
	Env                  map[string]string
	RequiredCapabilities []string
	CacheImports         []string
	CacheExports         []string
	Resources            fabric.ComputeResources
	Labels               map[string]string
}

// Validate checks that r is well-formed fail-closed before constructing a
// fabric.ComputeJobSpec.
func (r FabricDispatchRequest) Validate() error {
	stewardName := strings.TrimSpace(r.Steward)
	if stewardName == "" {
		return errors.New("steward: steward workflow name is required")
	}
	if !ValidWorkflowName(stewardName) {
		return fmt.Errorf("steward: unknown steward workflow %q", stewardName)
	}
	if strings.TrimSpace(r.TenantID) == "" {
		return errors.New("steward: tenant_id is required")
	}
	if strings.TrimSpace(r.WorkstreamID) == "" {
		return errors.New("steward: workstream_id is required")
	}
	if strings.TrimSpace(r.PackOrImage) == "" {
		return errors.New("steward: pack_or_image is required")
	}
	if len(r.Command) == 0 || strings.TrimSpace(r.Command[0]) == "" {
		return errors.New("steward: command argv is required")
	}
	if r.Backend != "" && !r.Backend.IsValid() {
		return fmt.Errorf("steward: invalid backend kind %q", r.Backend)
	}
	if r.Resources.VCPUs < 0 || r.Resources.MemoryMiB < 0 || r.Resources.DiskMiB < 0 ||
		r.Resources.TimeoutSecs < 0 || r.Resources.GPUCount < 0 || r.Resources.MaxLogBytes < 0 {
		return errors.New("steward: resource bounds must be non-negative")
	}
	for _, capName := range r.RequiredCapabilities {
		if err := validateCapabilityPredicate(capName); err != nil {
			return err
		}
	}
	for k := range r.Env {
		if strings.TrimSpace(k) == "" || strings.ContainsAny(k, "=\x00") {
			return fmt.Errorf("steward: invalid env key %q", k)
		}
	}
	return nil
}

// FabricBridge wraps deliverable.FabricExecutor so domain stewards can dispatch
// capability-scoped compute workloads without touching concrete worker machine
// or daemon internals.
type FabricBridge struct {
	executor            *deliverable.FabricExecutor
	defaultCapabilities []string
}

// NewFabricBridge constructs a FabricBridge backed by executor with optional
// default orthogonal capability predicates merged into every dispatched job.
func NewFabricBridge(executor *deliverable.FabricExecutor, defaultCapabilities ...string) (*FabricBridge, error) {
	if executor == nil {
		return nil, errors.New("steward: fabric executor is required")
	}
	cleanDefaults, err := normalizeCapabilities(defaultCapabilities)
	if err != nil {
		return nil, err
	}
	return &FabricBridge{
		executor:            executor,
		defaultCapabilities: cleanDefaults,
	}, nil
}

// NewFabricBridgeFromClient constructs a FabricBridge directly from a
// least-privilege fabric.JobClient and poll interval.
func NewFabricBridgeFromClient(client fabric.JobClient, pollInterval time.Duration, defaultCapabilities ...string) (*FabricBridge, error) {
	exec, err := deliverable.NewFabricExecutor(client, pollInterval)
	if err != nil {
		return nil, err
	}
	return NewFabricBridge(exec, defaultCapabilities...)
}

// BuildJobSpec validates req fail-closed and constructs a defensively copied,
// tenant- and workstream-correlated fabric.ComputeJobSpec.
func (b *FabricBridge) BuildJobSpec(req FabricDispatchRequest) (fabric.ComputeJobSpec, error) {
	if b == nil || b.executor == nil {
		return fabric.ComputeJobSpec{}, errors.New("steward: nil fabric bridge")
	}
	if err := req.Validate(); err != nil {
		return fabric.ComputeJobSpec{}, err
	}

	mergedCaps, err := normalizeCapabilities(b.defaultCapabilities, req.RequiredCapabilities)
	if err != nil {
		return fabric.ComputeJobSpec{}, err
	}

	stewardName := strings.TrimSpace(req.Steward)
	tenantID := strings.TrimSpace(req.TenantID)
	workstreamID := strings.TrimSpace(req.WorkstreamID)
	deployEnv := strings.TrimSpace(req.DeployEnv)

	labels := make(map[string]string, len(req.Labels)+4)
	maps.Copy(labels, req.Labels)
	// Enforce canonical correlation labels after copying caller labels so
	// correlation metadata cannot be spoofed.
	labels["steward"] = stewardName
	labels["tenant_id"] = tenantID
	labels["workstream_id"] = workstreamID
	if deployEnv != "" {
		labels["deploy_env"] = deployEnv
	}

	spec := fabric.ComputeJobSpec{
		IdempotencyKey:       strings.TrimSpace(req.IdempotencyKey),
		CancelGroup:          strings.TrimSpace(req.CancelGroup),
		WorkstreamID:         workstreamID,
		TenantID:             tenantID,
		Backend:              req.Backend,
		PackOrImage:          strings.TrimSpace(req.PackOrImage),
		Command:              slices.Clone(req.Command),
		Env:                  maps.Clone(req.Env),
		RequiredCapabilities: mergedCaps,
		CacheImports:         slices.Clone(req.CacheImports),
		CacheExports:         slices.Clone(req.CacheExports),
		Resources:            req.Resources,
		Labels:               labels,
	}
	if err := spec.Validate(); err != nil {
		return fabric.ComputeJobSpec{}, err
	}
	return spec, nil
}

// Dispatch validates req fail-closed, builds the correlated ComputeJobSpec,
// and executes it through the underlying deliverable.FabricExecutor.
func (b *FabricBridge) Dispatch(ctx context.Context, req FabricDispatchRequest) (fabric.JobStatus, error) {
	spec, err := b.BuildJobSpec(req)
	if err != nil {
		return fabric.JobStatus{}, err
	}
	return b.executor.Execute(ctx, spec)
}

// DefaultOpsVerifyPack is the fallback sandbox pack identifier used by
// NewOpsDevVerifier when a repair plan does not specify one.
const DefaultOpsVerifyPack = "ops-verify-dev-vm"

// NewOpsDevVerifier builds an ops.DevVerifier backed by b so ops-repair
// dev/ENV=vm verification executes through the least-privilege compute-fabric
// job contract (FabricBridge -> deliverable.FabricExecutor -> fabric.JobClient).
func (b *FabricBridge) NewOpsDevVerifier(deployEnv, tenantID, defaultPack string) ops.DevVerifier {
	pack := strings.TrimSpace(defaultPack)
	if pack == "" {
		pack = DefaultOpsVerifyPack
	}
	return &fabricOpsDevVerifier{
		bridge:      b,
		deployEnv:   strings.TrimSpace(deployEnv),
		tenantID:    strings.TrimSpace(tenantID),
		defaultPack: pack,
	}
}

type fabricOpsDevVerifier struct {
	bridge      *FabricBridge
	deployEnv   string
	tenantID    string
	defaultPack string
}

func (v *fabricOpsDevVerifier) VerifyDevVM(ctx context.Context, ws deliverable.WorkstreamContext, spec ops.RepairSpec, out ops.RepairOutput) (ops.VerificationResult, error) {
	if v == nil || v.bridge == nil {
		return ops.VerificationResult{}, errors.New("steward: fabric dev verifier is not configured")
	}
	env := strings.ToLower(strings.TrimSpace(spec.VerificationEnv))
	if env == "" {
		env = "dev"
	}
	mode := strings.ToLower(strings.TrimSpace(spec.EnvMode))
	if mode == "" {
		mode = "vm"
	}
	if env != "dev" || mode != "vm" {
		return ops.VerificationResult{}, fmt.Errorf("steward: ops-repair verification must target dev/vm, got %s/%s", env, mode)
	}
	tenantID := firstNonEmptyStr(ws.TenantID, v.tenantID)
	if tenantID == "" {
		return ops.VerificationResult{}, errors.New("steward: tenant_id is required for fabric dev verification")
	}
	workstreamID := firstNonEmptyStr(ws.WorkstreamID, spec.WorkstreamID)
	deployEnv := firstNonEmptyStr(ws.DeployEnv, v.deployEnv)

	cmd := []string{"sh", "-c", "ao-verify-dev-vm"}
	jobEnv := map[string]string{
		"ENV":                 "vm",
		"AO_VERIFICATION_ENV": "dev",
		"AO_REPOSITORY":       spec.Repository,
		"AO_BRANCH":           firstNonEmptyStr(out.Branch, spec.Branch),
		"AO_HEAD_SHA":         out.HeadSHA,
	}
	status, err := v.bridge.Dispatch(ctx, FabricDispatchRequest{
		Steward:        WorkflowOpsRepair,
		TenantID:       tenantID,
		WorkstreamID:   workstreamID,
		DeployEnv:      deployEnv,
		IdempotencyKey: fmt.Sprintf("ops-verify:%s:%s", workstreamID, out.HeadSHA),
		PackOrImage:    v.defaultPack,
		Command:        cmd,
		Env:            jobEnv,
		Resources: fabric.ComputeResources{
			TimeoutSecs: spec.TimeoutSeconds,
		},
	})
	if err != nil {
		return ops.VerificationResult{}, err
	}
	passed := status.State == fabric.JobStateSucceeded && status.ExitCode == 0
	summary := fmt.Sprintf("fabric job %s finished with state=%s exit=%d", status.JobID, status.State, status.ExitCode)
	if !passed && strings.TrimSpace(status.Error) != "" {
		summary = summary + ": " + strings.TrimSpace(status.Error)
	}
	evidence := map[string]string{
		"fabric_job_id":  status.JobID,
		"fabric_state":   string(status.State),
		"fabric_backend": status.Backend,
	}
	if status.StdoutTail != "" {
		evidence["stdout_tail"] = status.StdoutTail
	}
	if status.StderrTail != "" {
		evidence["stderr_tail"] = status.StderrTail
	}
	return ops.VerificationResult{
		Passed:      passed,
		Environment: "dev",
		EnvMode:     "vm",
		Summary:     summary,
		Commands:    cmd,
		Evidence:    evidence,
	}, nil
}

func validateCapabilityPredicate(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("steward: capability predicate must not be empty")
	}
	lower := strings.ToLower(trimmed)
	for _, forbidden := range []string{"host=", "hostname=", "node=", "machine="} {
		if strings.HasPrefix(lower, forbidden) {
			return fmt.Errorf("steward: capability %q violates capability-only placement (no host pinning)", raw)
		}
	}
	return nil
}

func normalizeCapabilities(groups ...[]string) ([]string, error) {
	var out []string
	seen := make(map[string]struct{})
	for _, group := range groups {
		for _, raw := range group {
			if err := validateCapabilityPredicate(raw); err != nil {
				return nil, err
			}
			c := strings.TrimSpace(raw)
			if _, ok := seen[c]; ok {
				continue
			}
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	return out, nil
}

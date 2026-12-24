package steward

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

type recordingFabricClient struct {
	mu          sync.Mutex
	specs       []fabric.ComputeJobSpec
	statuses    []fabric.JobStatus
	statusCalls int
	canceled    []string
	onStatus    func(call int)
}

func (r *recordingFabricClient) SubmitJob(_ context.Context, spec fabric.ComputeJobSpec) (fabric.JobReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.specs = append(r.specs, spec)
	return fabric.JobReceipt{
		JobID:    "steward-job-1",
		State:    fabric.JobStateQueued,
		Backend:  string(spec.Backend),
		WorkerID: "fabric-worker",
	}, nil
}

func (r *recordingFabricClient) GetJobStatus(_ context.Context, _ string) (fabric.JobStatus, error) {
	r.mu.Lock()
	call := r.statusCalls
	r.statusCalls++
	hook := r.onStatus
	var st fabric.JobStatus
	if len(r.statuses) > 0 {
		st = r.statuses[min(call, len(r.statuses)-1)]
	}
	r.mu.Unlock()

	if hook != nil {
		hook(call)
	}
	return st, nil
}

func (r *recordingFabricClient) CancelJob(_ context.Context, jobID string, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.canceled = append(r.canceled, jobID)
	return nil
}

func TestFabricBridgeCapabilityPropagationAndCorrelation(t *testing.T) {
	t.Parallel()

	for _, stewardName := range []string{WorkflowPlannerSteward, WorkflowSpecSteward, WorkflowReleaseSteward} {
		t.Run(stewardName, func(t *testing.T) {
			t.Parallel()

			client := &recordingFabricClient{
				statuses: []fabric.JobStatus{
					{
						JobID:      "steward-job-1",
						State:      fabric.JobStateSucceeded,
						ExitCode:   0,
						StdoutTail: "done\n",
					},
				},
			}
			bridge, err := NewFabricBridgeFromClient(client, time.Millisecond, "pack_go", "arch_arm64")
			if err != nil {
				t.Fatalf("NewFabricBridgeFromClient: %v", err)
			}

			reqLabels := map[string]string{
				"component":     "hygiene",
				"tenant_id":     "spoofed-tenant",
				"workstream_id": "spoofed-ws",
				"steward":       "spoofed-steward",
			}
			reqEnv := map[string]string{"GOFLAGS": "-trimpath"}
			reqCaps := []string{"pack_go", "nested_kvm"}
			reqCmd := []string{"go", "test", "./..."}

			req := FabricDispatchRequest{
				Steward:              stewardName,
				TenantID:             "tenant-prod",
				WorkstreamID:         "ws-steward-42",
				DeployEnv:            "staging",
				IdempotencyKey:       "idem-1",
				CancelGroup:          "cg-1",
				Backend:              fabric.BackendSmolVM,
				PackOrImage:          "go-1.27",
				Command:              reqCmd,
				Env:                  reqEnv,
				RequiredCapabilities: reqCaps,
				CacheImports:         []string{"gomod-v1"},
				CacheExports:         []string{"gomod-v1"},
				Resources:            fabric.ComputeResources{VCPUs: 2, MemoryMiB: 2048, NestedKVM: true},
				Labels:               reqLabels,
			}

			status, err := bridge.Dispatch(context.Background(), req)
			if err != nil {
				t.Fatalf("Dispatch: %v", err)
			}
			if status.State != fabric.JobStateSucceeded || status.StdoutTail != "done\n" {
				t.Fatalf("unexpected status: %+v", status)
			}

			// Mutate caller inputs after dispatch to confirm defensive cloning.
			reqCmd[0] = "mutated"
			reqEnv["GOFLAGS"] = "mutated"
			reqLabels["component"] = "mutated"
			reqCaps[0] = "mutated"

			if len(client.specs) != 1 {
				t.Fatalf("expected 1 submitted spec, got %d", len(client.specs))
			}
			got := client.specs[0]

			wantCaps := []string{"pack_go", "arch_arm64", "nested_kvm"}
			if !slices.Equal(got.RequiredCapabilities, wantCaps) {
				t.Fatalf("RequiredCapabilities = %v, want %v", got.RequiredCapabilities, wantCaps)
			}
			if got.TenantID != "tenant-prod" || got.WorkstreamID != "ws-steward-42" {
				t.Fatalf("tenant/workstream not propagated: tenant=%q ws=%q", got.TenantID, got.WorkstreamID)
			}
			if got.Labels["steward"] != stewardName ||
				got.Labels["tenant_id"] != "tenant-prod" ||
				got.Labels["workstream_id"] != "ws-steward-42" ||
				got.Labels["deploy_env"] != "staging" ||
				got.Labels["component"] != "hygiene" {
				t.Fatalf("unexpected correlation labels: %+v", got.Labels)
			}
			if got.Command[0] != "go" || got.Env["GOFLAGS"] != "-trimpath" {
				t.Fatalf("spec was mutated by caller changes: cmd=%v env=%v", got.Command, got.Env)
			}
		})
	}
}

func TestFabricBridgeFailClosedValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewFabricBridge(nil); err == nil {
		t.Fatal("expected error for nil executor")
	}

	client := &recordingFabricClient{}
	exec, err := deliverable.NewFabricExecutor(client, time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}
	if _, err := NewFabricBridge(exec, "hostname=worker-01"); err == nil {
		t.Fatal("expected hostname-pinning default capability to fail closed")
	}

	bridge, err := NewFabricBridge(exec)
	if err != nil {
		t.Fatalf("NewFabricBridge: %v", err)
	}

	base := FabricDispatchRequest{
		Steward:      WorkflowPlannerSteward,
		TenantID:     "tenant-1",
		WorkstreamID: "ws-1",
		PackOrImage:  "go-base",
		Command:      []string{"true"},
	}

	cases := []struct {
		name   string
		mutate func(r *FabricDispatchRequest)
	}{
		{name: "missing steward", mutate: func(r *FabricDispatchRequest) { r.Steward = "" }},
		{name: "unknown steward", mutate: func(r *FabricDispatchRequest) { r.Steward = "rogue-steward" }},
		{name: "missing tenant_id", mutate: func(r *FabricDispatchRequest) { r.TenantID = "" }},
		{name: "missing workstream_id", mutate: func(r *FabricDispatchRequest) { r.WorkstreamID = "" }},
		{name: "missing pack_or_image", mutate: func(r *FabricDispatchRequest) { r.PackOrImage = "" }},
		{name: "empty command", mutate: func(r *FabricDispatchRequest) { r.Command = nil }},
		{name: "invalid backend", mutate: func(r *FabricDispatchRequest) { r.Backend = "bad/backend" }},
		{name: "negative gpu", mutate: func(r *FabricDispatchRequest) { r.Resources.GPUCount = -1 }},
		{name: "empty capability", mutate: func(r *FabricDispatchRequest) { r.RequiredCapabilities = []string{" "} }},
		{name: "host pinning rejected", mutate: func(r *FabricDispatchRequest) { r.RequiredCapabilities = []string{"host=box-1"} }},
		{name: "hostname pinning rejected", mutate: func(r *FabricDispatchRequest) { r.RequiredCapabilities = []string{"HOSTNAME=box-1"} }},
		{name: "node pinning rejected", mutate: func(r *FabricDispatchRequest) { r.RequiredCapabilities = []string{"node=n1"} }},
		{name: "machine pinning rejected", mutate: func(r *FabricDispatchRequest) { r.RequiredCapabilities = []string{"machine=m1"} }},
		{name: "invalid env key", mutate: func(r *FabricDispatchRequest) { r.Env = map[string]string{"BAD=KEY": "1"} }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := base
			tc.mutate(&req)
			if _, err := bridge.Dispatch(context.Background(), req); err == nil {
				t.Fatalf("expected error for invalid request (%s)", tc.name)
			}
		})
	}

	if len(client.specs) != 0 {
		t.Fatalf("expected 0 submitted jobs for invalid requests, got %d", len(client.specs))
	}
}

func TestFabricBridgeCancellationPropagatesToFabricClient(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := &recordingFabricClient{
		statuses: []fabric.JobStatus{
			{JobID: "steward-job-1", State: fabric.JobStateRunning},
		},
		onStatus: func(call int) {
			if call == 0 {
				cancel()
			}
		},
	}

	bridge, err := NewFabricBridgeFromClient(client, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricBridgeFromClient: %v", err)
	}

	_, err = bridge.Dispatch(ctx, FabricDispatchRequest{
		Steward:      WorkflowReleaseSteward,
		TenantID:     "tenant-1",
		WorkstreamID: "ws-cancel",
		PackOrImage:  "ops-base",
		Command:      []string{"sleep", "30"},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if len(client.canceled) != 1 || client.canceled[0] != "steward-job-1" {
		t.Fatalf("expected CancelJob to be called for steward-job-1, got %v", client.canceled)
	}
}

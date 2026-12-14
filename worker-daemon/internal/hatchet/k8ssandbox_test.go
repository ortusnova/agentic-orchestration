package hatchet

import (
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

func TestBuildLabelsK8sSandboxDeclaresNoKVMNoNestedAndPreservesSmolvmDefault(t *testing.T) {
	nestedTrue := true
	snap := hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		KVM:              true,
		Nested:           true,
		CPUs:             16,
		MemTotalGiB:      64,
		MemAvailableGiB:  48,
		DiskTotalGiB:     500,
		DiskAvailableGiB: 400,
	}

	// Default smolvm config preserves KVM=true, Nested=true, Backend="smolvm".
	memRes := 8.0
	diskFloor := 20.0
	smolCfg := config.Config{
		WorkerID:  "worker-gpu-1",
		DeployEnv: "prod",
		Reserve:   &config.Reserve{MemGiB: &memRes},
		Floor:     &config.Floor{DiskGiB: &diskFloor},
		Smolvm:    config.Smolvm{Nested: &nestedTrue},
	}
	smolLabels := BuildLabels(smolCfg, snap)
	if smolLabels.Backend != BackendSmolvm || !smolLabels.KVM || !smolLabels.Nested {
		t.Fatalf("default smolvm BuildLabels = %+v, want backend=smolvm kvm=true nested=true", smolLabels)
	}

	// Opt-in k8s-sandbox forces Backend="k8s-sandbox", KVM=false, Nested=false
	// even if the host snapshot or smolvm.nested says true.
	k8sCfg := smolCfg
	k8sCfg.WorkerID = "talos-k8s-1"
	k8sCfg.Backend = config.BackendK8sSandbox
	k8sLabels := BuildLabels(k8sCfg, snap)
	if k8sLabels.Backend != BackendK8sSandbox {
		t.Errorf("k8s-sandbox Backend = %q, want %q", k8sLabels.Backend, BackendK8sSandbox)
	}
	if k8sLabels.KVM {
		t.Errorf("k8s-sandbox KVM = true, want false")
	}
	if k8sLabels.Nested {
		t.Errorf("k8s-sandbox Nested = true, want false")
	}
	flat := k8sLabels.Map()
	if flat["backend"] != BackendK8sSandbox || flat["nested"] != "false" {
		t.Errorf("k8s-sandbox Map() = %+v, want backend=k8s-sandbox nested=false", flat)
	}
	if _, hasKVM := flat["kvm"]; hasKVM {
		t.Errorf("k8s-sandbox Map() must omit kvm=true, got %v", flat["kvm"])
	}

	// A step requiring nested=true is refused by a k8s-sandbox worker.
	res := Match(k8sLabels, StepRequirements{DeployEnv: "prod", Nested: true})
	if res.Allowed {
		t.Fatal("k8s-sandbox worker must refuse nested=true Hatchet steps")
	}

	// A capability-free step is allowed on k8s-sandbox and preferred over smolvm.
	freeReq := StepRequirements{DeployEnv: "prod", MinCPU: 2, MinMemGiB: 4, MinDiskGiB: 10}
	if freeRes := Match(k8sLabels, freeReq); !freeRes.Allowed {
		t.Fatalf("k8s-sandbox worker should accept non-nested step: %+v", freeRes)
	}
	placement := SelectWorker([]HostPlacement{
		{Labels: smolLabels, Slots: 4},
		{Labels: k8sLabels, Slots: 4},
	}, freeReq)
	if placement.Worker != "talos-k8s-1" {
		t.Errorf("SelectWorker(capability-free) = %q, want talos-k8s-1 (preserving scarce smolvm/nested host)", placement.Worker)
	}
}

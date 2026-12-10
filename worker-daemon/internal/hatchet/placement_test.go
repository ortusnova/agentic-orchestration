package hatchet

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// capabilityWorker is a worker's declaration for the placement tests: what
// it is, how much it has free, and its live pressure.
type capabilityWorker struct {
	name     string
	nested   bool
	gpu      string
	vram     float64
	gpuArch  string
	os       string
	arch     string
	backend  string
	cpu      int
	mem      int
	disk     int
	pressure [3]float64
	deferral string
	extra    map[string]string
}

func (c capabilityWorker) labels() WorkerLabels {
	l := WorkerLabels{
		DeployEnv: "prod", WorkerID: c.name, OS: c.os, Arch: c.arch, Nested: c.nested, GPU: c.gpu,
		GPUVRAMGiB: c.vram, GPUArch: c.gpuArch, Backend: c.backend,
		CPU: c.cpu, MemGiB: c.mem, DiskGiB: c.disk, Extra: c.extra,
	}
	if l.OS == "" {
		l.OS = "linux"
	}
	if l.Arch == "" {
		l.Arch = "amd64"
	}
	if l.GPU == "" {
		l.GPU = "none"
	}
	return ApplyPressure(l, c.pressure[0], c.pressure[1], c.pressure[2])
}

// talosGVisor and workstation are the two hosts the spec's first scenario
// pits against each other.
func talosGVisor() capabilityWorker {
	return capabilityWorker{name: "talos-gvisor", os: "talos", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50}
}

func workstation() capabilityWorker {
	return capabilityWorker{name: "taichi", nested: true, gpu: "rtx-4090", vram: 24, gpuArch: "sm_89",
		backend: BackendSmolvm, cpu: 28, mem: 64, disk: 450}
}

func host(c capabilityWorker) HostPlacement {
	return HostPlacement{Labels: c.labels(), Slots: 2}
}

// Scenario: Capability-free job prefers non-nested gVisor worker over idle
// KVM/GPU workstation.
func TestCapabilityFreeStepPrefersNonNestedGVisorHost(t *testing.T) {
	gv, ws := talosGVisor(), workstation()
	req := StepRequirements{DeployEnv: "prod", MinCPU: 2, MinMemGiB: 4, MinDiskGiB: 10}
	for name, l := range map[string]WorkerLabels{"gvisor": gv.labels(), "workstation": ws.labels()} {
		if res := FilterEligible(l, req); !res.Allowed {
			t.Fatalf("Phase 1 must admit %s: %+v", name, res)
		}
	}
	// The workstation is idle and roomier, and still loses: it keeps its
	// scarce capability for the steps that need it.
	idle := HostPlacement{Labels: ws.labels(), Slots: 4}
	occupied := HostPlacement{Labels: gv.labels(), Slots: 2, Busy: 1}
	p := SelectWorker([]HostPlacement{idle, occupied}, req)
	if p.Worker != "talos-gvisor" {
		t.Fatalf("a capability-free step belongs on the gVisor worker, got %q: %+v", p.Worker, p)
	}
	if !slices.Equal(p.Eligible, []string{"taichi", "talos-gvisor"}) || len(p.Refused) != 0 {
		t.Fatalf("Phase 1 admits both, got eligible=%v refused=%v", p.Eligible, p.Refused)
	}

	// A step that needs nesting or a GPU still gets the workstation: the
	// preservation only applies to capability-free steps.
	for _, r := range []StepRequirements{
		{DeployEnv: "prod", Nested: true},
		{DeployEnv: "prod", GPU: "any"},
		{DeployEnv: "prod", GPUVRAMGiB: 24},
	} {
		p := SelectWorker([]HostPlacement{idle, occupied}, r)
		if p.Worker != "taichi" {
			t.Fatalf("%+v belongs on the workstation, got %q", r, p.Worker)
		}
	}
}

// Scenario: Job avoids pressured worker and selects lowest live PSI worker
// among eligible peers.
func TestPlacementAvoidsPressuredHosts(t *testing.T) {
	quiet := capabilityWorker{name: "quiet", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50,
		pressure: [3]float64{2, 3, 1}}
	busy := capabilityWorker{name: "busy", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50,
		pressure: [3]float64{48, 5, 2}}
	closed := capabilityWorker{name: "closed", backend: BackendGVisor, cpu: 64, mem: 128, disk: 500,
		pressure: [3]float64{91, 4, 2}, deferral: DeferralPSICPU}
	req := StepRequirements{DeployEnv: "prod", MinCPU: 2, MinMemGiB: 4, MinDiskGiB: 10}

	p := SelectWorker([]HostPlacement{host(busy), host(closed), host(quiet)}, req)
	if p.Worker != "quiet" {
		t.Fatalf("Phase 2 must pick the lowest live PSI host, got %q: %+v", p.Worker, p)
	}
	if len(p.Refused) != 1 || p.Refused[0].Worker != "closed" {
		t.Fatalf("Phase 1 must exclude only the closed host, got %+v", p.Refused)
	}
	refusal := p.Refused[0].Refusals
	if len(refusal) != 1 || refusal[0].Kind != RefusalPressure || refusal[0].Deferral != DeferralPSICPU {
		t.Fatalf("the closed host records its structured deferral reason, got %+v", refusal)
	}
	// A high-pressure but open host still takes work; only the level and
	// the scorer change.
	if h := closed.labels(); h.PressureGateOpen {
		t.Fatalf("91%% CPU pressure closes the gate: %+v", h)
	}
	if h := busy.labels(); !h.PressureGateOpen || h.Pressure != PressureHigh {
		t.Fatalf("48%% is high pressure with an open gate: %+v", h)
	}
}

// Scenario: Capability predicates act as strict Phase 1 hard filters
// independent of resource sizes.
func TestCapabilityPredicatesFilterRegardlessOfHeadroom(t *testing.T) {
	plenty := capabilityWorker{name: "plenty", backend: BackendGVisor, cpu: 256, mem: 1024, disk: 4096}
	cases := map[string]struct {
		req  StepRequirements
		code string
	}{
		"nested":      {StepRequirements{DeployEnv: "prod", Nested: true}, "nested"},
		"gpu_vram":    {StepRequirements{DeployEnv: "prod", GPUVRAMGiB: 24}, "gpu_vram_gib"},
		"gpu_arch":    {StepRequirements{DeployEnv: "prod", GPUArch: "sm_90"}, "gpu_arch"},
		"gpu_name":    {StepRequirements{DeployEnv: "prod", GPU: "a100"}, "gpu"},
		"backend":     {StepRequirements{DeployEnv: "prod", Backend: BackendSmolvm}, "backend"},
		"os":          {StepRequirements{DeployEnv: "prod", OS: "talos"}, "os"},
		"arch":        {StepRequirements{DeployEnv: "prod", Arch: "arm64"}, "arch"},
		"deploy_env":  {StepRequirements{DeployEnv: "dev"}, "deploy_env"},
		"extra_label": {StepRequirements{DeployEnv: "prod", RequiredLabels: map[string]string{"pool": "gpu"}}, "required_labels"},
	}
	for name, c := range cases {
		res := FilterEligible(plenty.labels(), c.req)
		if res.Allowed {
			t.Fatalf("%s: a worker with abundant headroom but no capability must be excluded", name)
		}
		if len(res.Refusals) != 1 || res.Refusals[0].Kind != RefusalCapability || res.Refusals[0].Code != c.code {
			t.Fatalf("%s: want one capability refusal %q, got %+v", name, c.code, res.Refusals)
		}
	}
}

func TestPhaseOneAppliesEachMinAxisIndependently(t *testing.T) {
	w := capabilityWorker{name: "small", backend: BackendGVisor, cpu: 4, mem: 8, disk: 20}
	l := w.labels()
	cases := map[string]struct {
		req  StepRequirements
		axis string
	}{
		"cpu":  {StepRequirements{DeployEnv: "prod", MinCPU: 5}, "cpu"},
		"mem":  {StepRequirements{DeployEnv: "prod", MinMemGiB: 9}, "mem"},
		"disk": {StepRequirements{DeployEnv: "prod", MinDiskGiB: 21}, "disk"},
	}
	for name, c := range cases {
		res := FilterEligible(l, c.req)
		if res.Allowed || len(res.Refusals) != 1 || res.Refusals[0].Axis != c.axis || res.Refusals[0].Kind != RefusalResource {
			t.Fatalf("%s: want one resource refusal on axis %q, got %+v", name, c.axis, res)
		}
	}
	// Each min passes on its own; they never borrow headroom from one another.
	if res := FilterEligible(l, StepRequirements{DeployEnv: "prod", MinCPU: 4, MinMemGiB: 8, MinDiskGiB: 20}); !res.Allowed {
		t.Fatalf("a step at every min is admitted: %+v", res)
	}
}

func TestSelectWorkerIsDeterministic(t *testing.T) {
	a := capabilityWorker{name: "a", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50}
	b := capabilityWorker{name: "b", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50}
	req := StepRequirements{DeployEnv: "prod", MinCPU: 2}
	var first string
	for i := range 20 {
		hosts := []HostPlacement{host(a), host(b)}
		if i%2 == 0 {
			hosts[0], hosts[1] = hosts[1], hosts[0]
		}
		if got := SelectWorker(hosts, req).Worker; i == 0 {
			first = got
		} else if got != first {
			t.Fatalf("the same hosts in another order chose %q, want %q", got, first)
		}
	}
	if first != "a" {
		t.Fatalf("a total order falls back to the name, got %q", first)
	}
}

func TestSelectWorkerReportsWhenNoHostIsEligible(t *testing.T) {
	p := SelectWorker([]HostPlacement{host(talosGVisor())}, StepRequirements{DeployEnv: "prod", Nested: true})
	if p.Worker != "" || p.Reason == "" || len(p.Refused) != 1 {
		t.Fatalf("no eligible host selects none and says why: %+v", p)
	}
}

func TestHeartbeatLabelsCarryLivePressureAndTypedReason(t *testing.T) {
	l := WorkerLabels{DeployEnv: "prod", WorkerID: "w"}
	var jsonLabels struct {
		MinCPU int `json:"min_cpu"`
		MaxCPU int `json:"max_cpu"`
	}
	_ = jsonLabels
	l = ApplyPressure(l, 5, 92.5, 1)
	if l.Pressure != PressureCritical || l.PressureGateOpen || l.DeferralReason != DeferralPSIMem || !l.PressureKnown {
		t.Fatalf("memory pressure closes the gate with its typed reason: %+v", l)
	}
	flat := l.Map()
	if flat["pressure_gate_open"] != "false" || flat["deferral_reason"] != "psi_mem" || flat["psi_mem_avg10"] != 92.5 {
		t.Fatalf("the label map carries the gate and reason: %v", flat)
	}
	// A heartbeat later, the host recovers: the reason clears.
	l = ApplyPressure(l, 5, 6, 1)
	flat = l.Map()
	if flat["pressure_gate_open"] != "true" || flat["deferral_reason"] != "" || flat["pressure"] != "ok" {
		t.Fatalf("a recovered host advertises an open gate with no reason: %v", flat)
	}
	// A host that measures nothing takes work.
	l = ApplyPressure(WorkerLabels{DeployEnv: "prod"}, nan(), nan(), nan())
	if !l.PressureGateOpen || l.PressureKnown || l.Pressure != PressureOK {
		t.Fatalf("an unmeasured host has an open gate: %+v", l)
	}
	if _, ok := l.Map()["psi_cpu_avg10"].(string); !ok {
		t.Fatalf("an unmeasured axis renders as nan: %v", l.Map())
	}
}

func nan() float64 { return math.NaN() }

func TestBuildLabelsRefreshesHeadroomFromSnapshot(t *testing.T) {
	mem, disk := 4.0, 10.0
	cfg := config.Config{WorkerID: "talos", DeployEnv: "prod",
		Reserve: &config.Reserve{MemGiB: &mem, CPU: 1}, Floor: &config.Floor{DiskGiB: &disk}}
	before := hostinfo.Snapshot{OS: "talos", Arch: "arm64", CPUs: 16, MemAvailableGiB: 32, DiskAvailableGiB: 100,
		PSICPUAvg10: 1, PSIMemAvg10: 2, PSIIOAvg10: 3}
	l := BuildLabels(cfg, before)
	if l.CPU != 15 || l.MemGiB != 28 || l.DiskGiB != 90 || l.Backend != BackendGVisor || !l.PressureGateOpen {
		t.Fatalf("labels: %+v", l)
	}
	if l.Map()["backend"] != "gvisor" || l.Map()["psi_cpu_avg10"] != 1.0 {
		t.Fatalf("flat labels: %v", l.Map())
	}
	after := before
	after.CPUs, after.MemAvailableGiB, after.DiskAvailableGiB = 8, 6, 12
	after.PSIMemAvg10 = 95
	fresh := ApplyHeadroom(l, cfg, after)
	if fresh.CPU != 7 || fresh.MemGiB != 2 || fresh.DiskGiB != 2 || fresh.DeployEnv != "prod" || fresh.Backend != BackendGVisor {
		t.Fatalf("refresh only moves headroom and pressure: %+v", fresh)
	}
	if fresh.PressureGateOpen || fresh.DeferralReason != DeferralPSIMem {
		t.Fatalf("the refreshed labels close the gate: %+v", fresh)
	}
}

func TestStepRequirementsBoundsRoundTrip(t *testing.T) {
	var req StepRequirements
	if err := json.Unmarshal([]byte(`{"deploy_env":"prod","min_cpu":{"min":2,"max":12},"min_mem_gib":8,"gpu":"any","gpu_vram_gib":24,"backend":"gvisor","os":"talos"}`), &req); err != nil {
		t.Fatal(err)
	}
	if req.MinCPU != 2 || req.MaxCPU != 12 || req.MinMemGiB != 8 || req.MaxMemGiB != 0 || req.GPUVRAMGiB != 24 {
		t.Fatalf("bounds read wrong: %+v", req)
	}
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if m, ok := back["min_cpu"].(map[string]any); !ok || m["min"] != 2.0 || m["max"] != 12.0 {
		t.Fatalf("a ranged axis writes back as {min, max}: %s", b)
	}
	if back["min_mem_gib"] != 8.0 {
		t.Fatalf("a flat axis stays a protocol 1 scalar: %s", b)
	}

	// The envelope's axes read both shapes, and merge takes the tighter
	// of each.
	env := StepEnvelope{DeployEnv: "prod", MinCPU: json.RawMessage(`{"min":4,"max":16}`), MinMemGiB: json.RawMessage(`6`)}
	er := env.Requirements()
	if er.MinCPU != 4 || er.MaxCPU != 16 || er.MinMemGiB != 6 || er.MaxMemGiB != 6 {
		t.Fatalf("envelope bounds read wrong: %+v", er)
	}
	merged := StepRequirements{DeployEnv: "prod"}
	if err := mergeRequirements(&merged, StepRequirements{DeployEnv: "prod", MinCPU: 2, MaxCPU: 8}); err != nil {
		t.Fatal(err)
	}
	if err := mergeRequirements(&merged, StepRequirements{MinCPU: 3, MaxCPU: 4}); err != nil {
		t.Fatal(err)
	}
	if merged.MinCPU != 3 || merged.MaxCPU != 8 {
		t.Fatalf("merged bounds keep the tightest min and the widest max: %+v", merged)
	}
	bad := StepRequirements{DeployEnv: "prod"}
	if err := mergeRequirements(&bad, StepRequirements{MinCPU: 8, MaxCPU: 4}); err == nil {
		t.Fatal("a max below its min is a conflict")
	}
}

func TestPressureYieldCarriesResumeSnapshotRef(t *testing.T) {
	err := YieldFor(DeferralPSIMem, "taichi", "s3://snapshots/ws-resume/turn-3.bundle")
	if !errors.Is(err, ErrPressureYield) {
		t.Fatalf("a yield is ErrPressureYield: %v", err)
	}
	if Classify(err) != ErrorKindPressureYield || !ShouldNotRetry(Classify(err)) {
		t.Fatalf("a yield is not retried in place: %v", Classify(err))
	}
	y, ok := AsPressureYield(err)
	if !ok || y.ResumeSnapshotRef() != "s3://snapshots/ws-resume/turn-3.bundle" || y.Reason != DeferralPSIMem {
		t.Fatalf("the typed yield carries its resume reference: %+v", y)
	}
	payload := failurePayloadFor(ErrorKindPressureYield, "execute_session", "ws-1", err)
	var ev map[string]any
	if err := json.Unmarshal([]byte(payload), &ev); err != nil {
		t.Fatal(err)
	}
	if ev["kind"] != "pressure_yield" || ev["resume_snapshot_ref"] != "s3://snapshots/ws-resume/turn-3.bundle" ||
		ev["yield_reason"] != DeferralPSIMem || ev["retryable"] != false {
		t.Fatalf("the failure payload carries the resume reference: %v", ev)
	}
}

func TestResourceTelemetryLogsPeaksAndBounds(t *testing.T) {
	least, most := RequestedBounds(StepRequirements{MinCPU: 2, MaxCPU: 8, MinMemGiB: 4})
	tele := ResourceTelemetry{
		Job: "ONS-1", Attempt: 1, DeployEnv: "prod", Worker: "talos-gvisor", Step: "execute_session",
		Allocated: &protocol.Term{CPU: 4, MemGiB: 4}, Requested: least, Maximum: most,
		Peak:    &protocol.Peak{CPUPeak: 3.5, MemPeakGiB: 3.1, DiskPeakGiB: 7.2},
		Outcome: "succeeded",
	}
	seen := map[string]any{}
	for _, a := range tele.LogAttrs() {
		seen[a.Key] = a.Value.Any()
	}
	if seen["peak_mem_gib"] != 3.1 || seen["allocated.cpu"] != 4.0 || seen["requested.cpu"] != 2.0 || seen["max.cpu"] != 8.0 {
		t.Fatalf("telemetry logs peaks beside the request and the grant: %v", seen)
	}
	if least.CPU != 2 || most.CPU != 8 || most.DiskGiB != 0 {
		t.Fatalf("bounds: least=%+v most=%+v", least, most)
	}
}

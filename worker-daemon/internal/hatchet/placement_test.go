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
	return capabilityWorker{name: "worker-gpu-1", nested: true, gpu: "rtx-4090", vram: 24, gpuArch: "sm_89",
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
	if !slices.Equal(p.Eligible, []string{"talos-gvisor", "worker-gpu-1"}) || len(p.Refused) != 0 {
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
		if p.Worker != "worker-gpu-1" {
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
	cfg := config.Config{WorkerID: "gvisor-node-1", DeployEnv: "prod",
		Hatchet: &config.Hatchet{Backend: BackendGVisor},
		Reserve: &config.Reserve{MemGiB: &mem, CPU: 1}, Floor: &config.Floor{DiskGiB: &disk}}
	before := hostinfo.Snapshot{OS: "linux", Arch: "arm64", CPUs: 16, MemAvailableGiB: 32, DiskAvailableGiB: 100,
		PSIAvailable: true, CPU: hostinfo.Pressure{Some10: 1}, Memory: hostinfo.Pressure{Some10: 2}, IO: hostinfo.Pressure{Some10: 3}}
	l := BuildLabels(cfg, before)
	if l.CPU != 15 || l.MemGiB != 28 || l.DiskGiB != 90 || l.Backend != BackendGVisor || !l.PressureGateOpen {
		t.Fatalf("labels: %+v", l)
	}
	if l.Map()["backend"] != "gvisor" || l.Map()["psi_cpu_avg10"] != 1.0 {
		t.Fatalf("flat labels: %v", l.Map())
	}
	after := before
	after.CPUs, after.MemAvailableGiB, after.DiskAvailableGiB = 8, 6, 12
	after.Memory.Some10 = 95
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
	err := YieldFor(DeferralPSIMem, "worker-gpu-1", "s3://snapshots/ws-resume/turn-3.bundle")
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

func TestFilterEligibleFailsClosedOnCorruptAndEdgeInputs(t *testing.T) {
	base := WorkerLabels{
		DeployEnv: "prod", WorkerID: "w1", OS: "linux", Arch: "amd64",
		GPU: "rtx-4090", GPUVRAMGiB: 24, GPUArch: "sm_89",
		CPU: 8, MemGiB: 16, DiskGiB: 50,
		Pressure: PressureOK, PressureGateOpen: true,
	}
	req := StepRequirements{DeployEnv: "prod", MinCPU: 2}

	cases := map[string]struct {
		mod  func(WorkerLabels, StepRequirements) (WorkerLabels, StepRequirements)
		code string
	}{
		"missing worker_id": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.WorkerID = ""
				return l, r
			},
			code: "worker_id",
		},
		"negative cpu headroom": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.CPU = -1
				r.MinCPU = 0
				return l, r
			},
			code: "min_cpu",
		},
		"inf pressure": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.PSIMemAvg10 = math.Inf(1)
				return l, r
			},
			code: "pressure_invalid",
		},
		"negative pressure": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.PSICPUAvg10 = -0.1
				return l, r
			},
			code: "pressure_invalid",
		},
		"nan pressure with known true": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.PressureKnown = true
				l.PSIIOAvg10 = math.NaN()
				return l, r
			},
			code: "pressure_invalid",
		},
		"nan pressure with blank level": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.Pressure = ""
				l.PSICPUAvg10 = math.NaN()
				return l, r
			},
			code: "pressure_invalid",
		},
		"critical psi with open gate": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.PSIMemAvg10 = PSICritical
				return l, r
			},
			code: "pressure_gate",
		},
		"nan worker gpu vram": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.GPUVRAMGiB = math.NaN()
				r.GPUVRAMGiB = 16
				return l, r
			},
			code: "gpu_vram_gib",
		},
		"stale gpu vram with gpu none": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.GPU = "none"
				r.GPUVRAMGiB = 16
				return l, r
			},
			code: "gpu_vram_gib",
		},
		"stale gpu arch with gpu none": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				l.GPU = "none"
				r.GPUArch = "sm_89"
				return l, r
			},
			code: "gpu_arch",
		},
		"invalid req max below min": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				r.MinCPU = 8
				r.MaxCPU = 4
				return l, r
			},
			code: "invalid_requires",
		},
		"invalid req gpu none with vram": {
			mod: func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) {
				r.GPU = "none"
				r.GPUVRAMGiB = 8
				return l, r
			},
			code: "invalid_requires",
		},
		"invalid req blank os": {
			mod:  func(l WorkerLabels, r StepRequirements) (WorkerLabels, StepRequirements) { r.OS = "   "; return l, r },
			code: "invalid_requires",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			l, r := tc.mod(base, req)
			res := FilterEligible(l, r)
			if res.Allowed {
				t.Fatalf("expected refusal, got allowed: %+v", res)
			}
			if len(res.Refusals) == 0 || res.Refusals[0].Code != tc.code {
				t.Fatalf("got refusals=%+v, want first code %q", res.Refusals, tc.code)
			}
		})
	}

	// Unmeasured host (NaN, NaN, NaN via ApplyPressure) stays allowed.
	unmeasured := ApplyPressure(base, math.NaN(), math.NaN(), math.NaN())
	if res := FilterEligible(unmeasured, req); !res.Allowed {
		t.Fatalf("unmeasured host must remain eligible: %+v", res)
	}
}

func TestStepRequirementsAndEnvelopeRejectMalformedBounds(t *testing.T) {
	badJSONs := []string{
		`{"deploy_env":"prod","min_cpu":-1}`,
		`{"deploy_env":"prod","min_cpu":{"min":-2,"max":4}}`,
		`{"deploy_env":"prod","min_cpu":{"min":10,"max":2}}`,
		`{"deploy_env":"prod","min_cpu":{"min":2,"maz":8}}`,
		`{"deploy_env":"prod","min_cpu":{"min":2,"max":8},"max_cpu":16}`,
		`{"deploy_env":"prod","gpu":"none","gpu_vram_gib":8}`,
	}
	for _, raw := range badJSONs {
		var req StepRequirements
		if err := json.Unmarshal([]byte(raw), &req); err == nil {
			t.Fatalf("expected error for malformed requirements %s", raw)
		}
		if _, _, err := decodePayloadBytes([]byte(raw), ""); err == nil {
			t.Fatalf("decodePayloadBytes must reject malformed payload %s", raw)
		}
	}

	// StepEnvelope must preserve explicit MaxCPU/MaxMemGiB/MaxDiskGiB beside scalar Min*.
	env := StepEnvelope{
		DeployEnv:  "prod",
		MinCPU:     json.RawMessage(`2`),
		MaxCPU:     12,
		MinMemGiB:  json.RawMessage(`4`),
		MaxMemGiB:  16,
		MaxDiskGiB: 40,
	}
	req, err := env.RequirementsErr()
	if err != nil {
		t.Fatal(err)
	}
	if req.MinCPU != 2 || req.MaxCPU != 12 || req.MinMemGiB != 4 || req.MaxMemGiB != 16 || req.MaxDiskGiB != 40 {
		t.Fatalf("StepEnvelope clobbered explicit max bounds: %+v", req)
	}
	req2 := env.Requirements()
	if req2.MaxCPU != 12 || req2.MaxMemGiB != 16 || req2.MaxDiskGiB != 40 {
		t.Fatalf("StepEnvelope.Requirements clobbered explicit max bounds: %+v", req2)
	}
}

func TestSelectWorkerPhase2PriorityAndSlotFiltering(t *testing.T) {
	// 1. Full worker (0 free slots) is filtered in Phase 1.
	full := HostPlacement{Labels: talosGVisor().labels(), Slots: 2, Busy: 2}
	avail := HostPlacement{Labels: capabilityWorker{name: "talos-2", os: "talos", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50}.labels(), Slots: 2, Busy: 1}
	p := SelectWorker([]HostPlacement{full, avail}, StepRequirements{DeployEnv: "prod", MinCPU: 2})
	if p.Worker != "talos-2" || len(p.Refused) != 1 || p.Refused[0].Refusals[0].Code != "run_slots" {
		t.Fatalf("full worker must be refused in Phase 1: %+v", p)
	}

	// 2. Lowest PSI pressure wins even when pressured host has more free slots.
	quiet := HostPlacement{Labels: capabilityWorker{name: "quiet", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50, pressure: [3]float64{2, 2, 1}}.labels(), Slots: 2}
	pressured := HostPlacement{Labels: capabilityWorker{name: "pressured", backend: BackendGVisor, cpu: 8, mem: 16, disk: 50, pressure: [3]float64{48, 2, 1}}.labels(), Slots: 8}
	p = SelectWorker([]HostPlacement{pressured, quiet}, StepRequirements{DeployEnv: "prod", MinCPU: 2})
	if p.Worker != "quiet" {
		t.Fatalf("quiet worker must beat pressured worker regardless of slot count, got %q", p.Worker)
	}

	// 3. Nested-only job prefers nested non-GPU worker over nested+GPU workstation.
	nestedNoGPU := HostPlacement{Labels: capabilityWorker{name: "kvm-plain", nested: true, backend: BackendSmolvm, cpu: 16, mem: 32, disk: 200}.labels(), Slots: 2}
	ws := HostPlacement{Labels: workstation().labels(), Slots: 8}
	p = SelectWorker([]HostPlacement{ws, nestedNoGPU}, StepRequirements{DeployEnv: "prod", Nested: true, MinCPU: 4})
	if p.Worker != "kvm-plain" {
		t.Fatalf("nested-only job must preserve GPU workstation, got %q", p.Worker)
	}

	// 4. Capability-free job prefers gVisor (!KVM) over non-nested KVM.
	gvisor := HostPlacement{Labels: talosGVisor().labels(), Slots: 1}
	kvmPlain := HostPlacement{Labels: WorkerLabels{DeployEnv: "prod", WorkerID: "kvm-box", OS: "linux", Arch: "amd64", KVM: true, Backend: BackendSmolvm, GPU: "none", CPU: 16, MemGiB: 32, DiskGiB: 100, Pressure: PressureOK, PressureGateOpen: true}, Slots: 4}
	p = SelectWorker([]HostPlacement{kvmPlain, gvisor}, StepRequirements{DeployEnv: "prod", MinCPU: 2})
	if p.Worker != "talos-gvisor" {
		t.Fatalf("capability-free job must prefer gVisor over KVM, got %q", p.Worker)
	}
}

func TestApplyHeadroomIntegratesHostinfoProportionalReservesAndNonSandboxCPU(t *testing.T) {
	mem, disk := 4.0, 10.0
	cfg := config.Config{
		WorkerID: "worker-gpu-1", DeployEnv: "prod",
		Reserve: &config.Reserve{MemGiB: &mem, MemPct: 10, CPU: 1, CPUPct: 10},
		Floor:   &config.Floor{DiskGiB: &disk, DiskPct: 5},
		Hatchet: &config.Hatchet{Backend: BackendSmolvm, GPUArch: "sm_89"},
	}
	s := hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", KVM: true, Nested: true,
		CPUs: 32, MemTotalGiB: 100, MemAvailableGiB: 80, DiskTotalGiB: 1000, DiskAvailableGiB: 500,
		NonSandboxCPU: 12,
		GPUs:          []hostinfo.GPU{{Vendor: "nvidia", Model: "rtx-4090", VRAMMiB: 24576}},
		PSIAvailable:  true,
		CPU:           hostinfo.Pressure{Some10: 5},
		Memory:        hostinfo.Pressure{Some10: 2, Full10: 0},
		IO:            hostinfo.Pressure{Some10: 1},
	}
	l := BuildLabels(cfg, s)
	// Reserves: CPU max(1, 3.2)=3.2, Mem max(4, 10)=10, Disk max(10, 50)=50
	// CPU headroom: 32 - 3.2 - 12 = 16.8 -> floor 16
	if l.CPU != 16 || l.MemGiB != 70 || l.DiskGiB != 450 {
		t.Fatalf("proportional + non-sandbox headroom wrong: %+v", l)
	}
	if l.GPU != "rtx-4090" || l.GPUVRAMGiB != 24 || l.GPUArch != "sm_89" {
		t.Fatalf("GPU auto-detection wrong: %+v", l)
	}

	// High swap-in closes gate with DeferralSwapIn.
	swapping := s
	swapping.SwapInPagesPerSec = 150
	lSwap := ApplyHeadroom(l, cfg, swapping)
	if lSwap.PressureGateOpen || lSwap.DeferralReason != DeferralSwapIn {
		t.Fatalf("swap thrashing must close gate: %+v", lSwap)
	}

	// Non-finite +Inf / NaN snapshot figures never produce phantom headroom.
	corrupt := s
	corrupt.CPUs = math.Inf(1)
	corrupt.MemAvailableGiB = math.NaN()
	corrupt.DiskAvailableGiB = -100
	lCorrupt := ApplyHeadroom(l, cfg, corrupt)
	if lCorrupt.CPU != 0 || lCorrupt.MemGiB != 0 || lCorrupt.DiskGiB != 0 {
		t.Fatalf("corrupt snapshot leaked headroom: %+v", lCorrupt)
	}
}

func TestPressureYieldRedactsSecretsAndHandlesNil(t *testing.T) {
	var nilYield *PressureYield
	if nilYield.Error() != "" || nilYield.ResumeSnapshotRef() != "" {
		t.Fatalf("nil PressureYield must return empty strings")
	}
	secretErr := YieldFor("psi_mem Bearer sk-secret-tok", "worker-1 ghp_Secret123", "https://u:p4ssw0rd@s3.example.com/snap\x00.bundle")
	if stringsContainsAny(secretErr.Error(), "sk-secret-tok", "ghp_Secret123", "p4ssw0rd") {
		t.Fatalf("PressureYield.Error leaked secret: %s", secretErr.Error())
	}
	payload := failurePayloadFor(ErrorKindPressureYield, "execute_session", "ws-1", secretErr)
	if stringsContainsAny(payload, "sk-secret-tok", "ghp_Secret123", "p4ssw0rd", `\u0000`) {
		t.Fatalf("failurePayloadFor leaked secret or raw NUL: %s", payload)
	}

	tele := ResourceTelemetry{
		Job: "ONS-1", Attempt: 1, DeployEnv: "prod", Worker: "w", Step: "s",
		Peak:    &protocol.Peak{CPUPeak: math.NaN(), MemPeakGiB: math.Inf(1), DiskPeakGiB: -1},
		Yielded: true, Reason: "Bearer sk-leak",
	}
	for _, a := range tele.LogAttrs() {
		if f, ok := a.Value.Any().(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
			t.Fatalf("LogAttrs emitted non-finite float %s=%v", a.Key, f)
		}
		if s, ok := a.Value.Any().(string); ok && s == "Bearer sk-leak" {
			t.Fatalf("LogAttrs leaked reason secret")
		}
	}
}

func stringsContainsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(sub) > 0 {
			for i := 0; i+len(sub) <= len(s); i++ {
				if s[i:i+len(sub)] == sub {
					return true
				}
			}
		}
	}
	return false
}

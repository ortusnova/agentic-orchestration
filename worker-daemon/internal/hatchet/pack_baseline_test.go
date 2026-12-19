package hatchet

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

func TestPackAndBaselineLabelSlugNormalization(t *testing.T) {
	packCases := map[string]string{
		"homelab.smolmachine":       "pack_homelab_smolmachine",
		"agent.smolmachine":         "pack_agent_smolmachine",
		"live-proof.smolmachine":    "pack_live_proof_smolmachine",
		"ghcr.io/ortusnova/agent:1": "pack_ghcr_io_ortusnova_agent_1",
		"  Homelab.SmolMachine  ":   "pack_homelab_smolmachine",
		"---":                       "",
		"":                          "",
	}
	for raw, want := range packCases {
		if got := PackLabelKey(raw); got != want {
			t.Errorf("PackLabelKey(%q) = %q, want %q", raw, got, want)
		}
	}

	baselineCases := map[string]string{
		"ci-master":  "baseline_ci_master",
		"ci.release": "baseline_ci_release",
		"  Dev_V2 ":  "baseline_dev_v2",
		"...":        "",
		"":           "",
	}
	for raw, want := range baselineCases {
		if got := BaselineLabelKey(raw); got != want {
			t.Errorf("BaselineLabelKey(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestBuildLabelsAndMapAdvertisePacksAndBaselines(t *testing.T) {
	cfg := config.Config{
		WorkerID:  "nested-worker-1",
		DeployEnv: "prod",
		Smolvm: config.Smolvm{
			Packs: map[string]string{
				"agent.smolmachine":   "/opt/packs/agent.smolmachine",
				"homelab.smolmachine": "/opt/packs/homelab-abc.smolmachine",
			},
		},
		Hatchet: &config.Hatchet{
			ExtraLabels: map[string]string{
				"pool":                     "nested",
				"pack_spoofed_smolmachine": "true",
				"baseline_spoofed":         "deadbeef",
			},
		},
	}
	s := hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		KVM:              true,
		Nested:           true,
		CPUs:             16,
		MemTotalGiB:      64,
		MemAvailableGiB:  48,
		DiskTotalGiB:     500,
		DiskAvailableGiB: 300,
		Packs:            []string{"live-proof.smolmachine", "homelab.smolmachine"},
		Baselines: []hostinfo.WarmBaseline{
			{Name: "ci-master", StorageCompatHash: "compat-hash-42"},
			{Name: "dev-warm", StorageCompatHash: ""},
		},
	}

	labels := BuildLabels(cfg, s)
	wantPacks := []string{"agent.smolmachine", "homelab.smolmachine", "live-proof.smolmachine"}
	if !slices.Equal(labels.Packs, wantPacks) {
		t.Fatalf("labels.Packs = %v, want %v", labels.Packs, wantPacks)
	}
	if labels.Baselines["ci-master"] != "compat-hash-42" || labels.Baselines["dev-warm"] != hostinfo.BaselinePresentValue {
		t.Fatalf("labels.Baselines = %+v", labels.Baselines)
	}

	flat := labels.Map()
	for k, want := range map[string]string{
		"pack_agent_smolmachine":      "true",
		"pack_homelab_smolmachine":    "true",
		"pack_live_proof_smolmachine": "true",
		"baseline_ci_master":          "compat-hash-42",
		"baseline_dev_warm":           hostinfo.BaselinePresentValue,
		"pool":                        "nested",
	} {
		if flat[k] != want {
			t.Errorf("Map()[%q] = %v, want %q", k, flat[k], want)
		}
	}
	if _, spoofed := flat["pack_spoofed_smolmachine"]; spoofed {
		t.Fatalf("extra_labels must not spoof pack_* labels: %v", flat)
	}
	if _, spoofed := flat["baseline_spoofed"]; spoofed {
		t.Fatalf("extra_labels must not spoof baseline_* labels: %v", flat)
	}

	// Kubernetes sandbox workers never advertise host smolvm packs or warm baselines.
	k8sCfg := cfg
	k8sCfg.Backend = config.BackendK8sSandbox
	k8sLabels := BuildLabels(k8sCfg, s)
	if len(k8sLabels.Packs) != 0 || len(k8sLabels.Baselines) != 0 {
		t.Fatalf("k8s-sandbox worker must not advertise smolvm packs or baselines: packs=%v baselines=%v", k8sLabels.Packs, k8sLabels.Baselines)
	}
}

func TestProtoLabelsOfEncodesNumericAsScaledIntAndCapabilitiesAsStr(t *testing.T) {
	labels := WorkerLabels{
		DeployEnv:        "prod",
		WorkerID:         "gpu-worker-1",
		OS:               "linux",
		Arch:             "amd64",
		Nested:           true,
		GPU:              "rtx-4090",
		GPUVRAMGiB:       24.5,
		GPUArch:          "sm_89",
		Backend:          BackendSmolvm,
		KVM:              true,
		Packs:            []string{"agent.smolmachine", "homelab.smolmachine"},
		Baselines:        map[string]string{"ci-master": "compat-abc123"},
		CPU:              16,
		MemGiB:           48,
		DiskGiB:          200,
		PSICPUAvg10:      12.34,
		PSIMemAvg10:      0.75,
		PSIIOAvg10:       3.5,
		PressureKnown:    true,
		Pressure:         PressureOK,
		PressureGateOpen: true,
	}

	proto := protoLabelsOf(labels)

	wantInts := map[string]int32{
		"gpu_vram_gib":  2450, // 24.5 * NumericLabelScale(100)
		"psi_cpu_avg10": 1234, // 12.34 * NumericLabelScale(100)
		"psi_mem_avg10": 75,   // 0.75 * NumericLabelScale(100)
		"psi_io_avg10":  350,  // 3.50 * NumericLabelScale(100)
		"cpu":           16,
		"mem_gib":       48,
		"disk_gib":      200,
	}
	for k, want := range wantInts {
		v, ok := proto[k]
		if !ok {
			t.Fatalf("protoLabelsOf missing key %q", k)
		}
		if v.IntValue == nil || v.StrValue != nil {
			t.Fatalf("proto[%q] must use IntValue only, got str=%v int=%v", k, v.StrValue, v.IntValue)
		}
		if v.GetIntValue() != want {
			t.Errorf("proto[%q].IntValue = %d, want %d", k, v.GetIntValue(), want)
		}
	}

	wantStrs := map[string]string{
		"pack_agent_smolmachine":   "true",
		"pack_homelab_smolmachine": "true",
		"baseline_ci_master":       "compat-abc123",
		"deploy_env":               "prod",
		"nested":                   "true",
		"pressure_gate_open":       "true",
	}
	for k, want := range wantStrs {
		v, ok := proto[k]
		if !ok {
			t.Fatalf("protoLabelsOf missing key %q", k)
		}
		if v.StrValue == nil || v.IntValue != nil {
			t.Fatalf("proto[%q] must use StrValue only, got str=%v int=%v", k, v.StrValue, v.IntValue)
		}
		if v.GetStrValue() != want {
			t.Errorf("proto[%q].StrValue = %q, want %q", k, v.GetStrValue(), want)
		}
	}

	// Unmeasured PSI (NaN with PressureKnown=false) encodes as IntValue 0 so <= comparators admit open hosts.
	unmeasured := ApplyPressure(WorkerLabels{
		DeployEnv: "prod", WorkerID: "w-unmeasured", GPU: "none", GPUVRAMGiB: 16,
	}, math.NaN(), math.NaN(), math.NaN())
	up := protoLabelsOf(unmeasured)
	for _, k := range []string{"psi_cpu_avg10", "psi_mem_avg10", "psi_io_avg10", "gpu_vram_gib"} {
		if up[k].IntValue == nil || up[k].StrValue != nil || up[k].GetIntValue() != 0 {
			t.Fatalf("unmeasured/no-gpu proto[%q] = %+v, want IntValue 0", k, up[k])
		}
	}

	// Corrupt/out-of-range PSI fails closed at MaxScaledPSI (10000).
	corrupt := WorkerLabels{
		DeployEnv: "prod", WorkerID: "w-corrupt",
		PSICPUAvg10: math.Inf(1), PSIMemAvg10: -5, PSIIOAvg10: math.NaN(),
		PressureKnown: true, Pressure: PressureCritical,
	}
	cp := protoLabelsOf(corrupt)
	for _, k := range []string{"psi_cpu_avg10", "psi_mem_avg10", "psi_io_avg10"} {
		if cp[k].IntValue == nil || cp[k].GetIntValue() != MaxScaledPSI {
			t.Fatalf("corrupt proto[%q] = %+v, want IntValue %d", k, cp[k], MaxScaledPSI)
		}
	}
}

func TestCapabilityRefusalsAndSelectWorkerEnforcePacksAndBaselines(t *testing.T) {
	workerA := WorkerLabels{
		DeployEnv:        "prod",
		WorkerID:         "worker-a",
		OS:               "linux",
		Arch:             "amd64",
		Nested:           true,
		Backend:          BackendSmolvm,
		Packs:            []string{"agent.smolmachine"},
		Baselines:        map[string]string{"dev-warm": "hash-dev"},
		CPU:              16,
		MemGiB:           64,
		DiskGiB:          400,
		Pressure:         PressureOK,
		PressureGateOpen: true,
	}
	workerB := WorkerLabels{
		DeployEnv:        "prod",
		WorkerID:         "worker-b",
		OS:               "linux",
		Arch:             "amd64",
		Nested:           true,
		Backend:          BackendSmolvm,
		Packs:            []string{"agent.smolmachine", "homelab.smolmachine"},
		Baselines:        map[string]string{"ci-master": "hash-v1"},
		CPU:              16,
		MemGiB:           64,
		DiskGiB:          400,
		Pressure:         PressureOK,
		PressureGateOpen: true,
	}

	packReq := StepRequirements{
		DeployEnv:     "prod",
		Nested:        true,
		Backend:       BackendSmolvm,
		RequiredPacks: []string{"homelab.smolmachine"},
	}
	if packReq.CapabilityFree() {
		t.Fatal("step requiring a pack must not be CapabilityFree")
	}

	resA := FilterEligible(workerA, packReq)
	if resA.Allowed {
		t.Fatalf("worker-a lacking homelab.smolmachine must be refused: %+v", resA)
	}
	if len(resA.Refusals) != 1 || resA.Refusals[0].Kind != RefusalCapability || resA.Refusals[0].Code != "pack:homelab.smolmachine" {
		t.Fatalf("worker-a refusals = %+v, want single capability refusal pack:homelab.smolmachine", resA.Refusals)
	}

	baselineReq := StepRequirements{
		DeployEnv:         "prod",
		RequiredBaselines: []string{"ci-master"},
	}
	if baselineReq.CapabilityFree() {
		t.Fatal("step requiring a warm baseline must not be CapabilityFree")
	}
	resBaseA := FilterEligible(workerA, baselineReq)
	if resBaseA.Allowed {
		t.Fatalf("worker-a lacking ci-master must be refused: %+v", resBaseA)
	}
	if len(resBaseA.Refusals) != 1 || resBaseA.Refusals[0].Kind != RefusalCapability || resBaseA.Refusals[0].Code != "baseline:ci-master" {
		t.Fatalf("worker-a baseline refusals = %+v, want single capability refusal baseline:ci-master", resBaseA.Refusals)
	}

	// Exact compat hash match succeeds on worker-b and fails closed on mismatch.
	hashMatchReq := StepRequirements{
		DeployEnv:         "prod",
		Nested:            true,
		Backend:           BackendSmolvm,
		RequiredPacks:     []string{"homelab.smolmachine"},
		RequiredBaselines: []string{"ci-master=hash-v1"},
	}
	if resB := FilterEligible(workerB, hashMatchReq); !resB.Allowed {
		t.Fatalf("worker-b matching pack and baseline hash must be allowed: %+v", resB)
	}

	hashMismatchReq := StepRequirements{
		DeployEnv:         "prod",
		RequiredBaselines: []string{"ci-master=hash-v2"},
	}
	resMismatch := FilterEligible(workerB, hashMismatchReq)
	if resMismatch.Allowed || len(resMismatch.Refusals) != 1 || resMismatch.Refusals[0].Code != "baseline:ci-master" {
		t.Fatalf("compat hash mismatch must refuse with baseline:ci-master, got %+v", resMismatch)
	}

	// SelectWorker skips worker-a with typed pack+baseline refusals and routes to worker-b.
	combinedReq := StepRequirements{
		DeployEnv:         "prod",
		Nested:            true,
		Backend:           BackendSmolvm,
		RequiredPacks:     []string{"homelab.smolmachine"},
		RequiredBaselines: []string{"ci-master"},
	}
	p := SelectWorker([]HostPlacement{{Labels: workerA, Slots: 2}, {Labels: workerB, Slots: 2}}, combinedReq)
	if p.Worker != "worker-b" {
		t.Fatalf("SelectWorker = %q, want worker-b (placement=%+v)", p.Worker, p)
	}
	if len(p.Refused) != 1 || p.Refused[0].Worker != "worker-a" {
		t.Fatalf("expected worker-a refused, got %+v", p.Refused)
	}
	var codes []string
	for _, r := range p.Refused[0].Refusals {
		codes = append(codes, r.Code)
	}
	if !slices.Equal(codes, []string{"pack:homelab.smolmachine", "baseline:ci-master"}) {
		t.Fatalf("worker-a refusal codes = %v, want [pack:homelab.smolmachine baseline:ci-master]", codes)
	}
}

func TestDesiredWorkerLabelsEmitsExactScalarAndScaledNumericConstraints(t *testing.T) {
	req := StepRequirements{
		DeployEnv:         "prod",
		Nested:            true,
		Backend:           BackendSmolvm,
		GPU:               "any",
		GPUVRAMGiB:        16.5,
		MinCPU:            8,
		MinMemGiB:         20,
		MinDiskGiB:        60,
		RequiredPacks:     []string{"homelab.smolmachine", "agent.smolmachine"},
		RequiredBaselines: []string{"ci-master", "release-base=sha256-xyz"},
		RequiredLabels:    map[string]string{"pool": "ci"},
	}
	got := req.DesiredWorkerLabels()

	assertStr := func(key, wantVal string, wantComp v1.WorkerLabelComparator) {
		t.Helper()
		lbl, ok := got[key]
		if !ok {
			t.Fatalf("DesiredWorkerLabels missing %q", key)
		}
		if !lbl.GetRequired() || lbl.StrValue == nil || lbl.GetStrValue() != wantVal || lbl.GetComparator() != wantComp {
			t.Fatalf("DesiredWorkerLabels[%q] = %+v, want required str=%q comp=%v", key, lbl, wantVal, wantComp)
		}
	}
	assertInt := func(key string, wantVal int32, wantComp v1.WorkerLabelComparator) {
		t.Helper()
		lbl, ok := got[key]
		if !ok {
			t.Fatalf("DesiredWorkerLabels missing %q", key)
		}
		if !lbl.GetRequired() || lbl.IntValue == nil || lbl.GetIntValue() != wantVal || lbl.GetComparator() != wantComp {
			t.Fatalf("DesiredWorkerLabels[%q] = %+v, want required int=%d comp=%v", key, lbl, wantVal, wantComp)
		}
	}

	assertStr("deploy_env", "prod", v1.WorkerLabelComparator_EQUAL)
	assertStr("pressure_gate_open", "true", v1.WorkerLabelComparator_EQUAL)
	assertStr("nested", "true", v1.WorkerLabelComparator_EQUAL)
	assertStr("backend", BackendSmolvm, v1.WorkerLabelComparator_EQUAL)
	assertStr("gpu", "none", v1.WorkerLabelComparator_NOT_EQUAL)
	assertStr("pack_homelab_smolmachine", "true", v1.WorkerLabelComparator_EQUAL)
	assertStr("pack_agent_smolmachine", "true", v1.WorkerLabelComparator_EQUAL)
	assertStr("baseline_ci_master", "", v1.WorkerLabelComparator_NOT_EQUAL)
	assertStr("baseline_release_base", "sha256-xyz", v1.WorkerLabelComparator_EQUAL)
	assertStr("pool", "ci", v1.WorkerLabelComparator_EQUAL)

	assertInt("gpu_vram_gib", 1650, v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	assertInt("cpu", 8, v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	assertInt("mem_gib", 20, v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	assertInt("disk_gib", 60, v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
}

func TestStepEnvelopeAndPayloadDecodePacksAndBaselines(t *testing.T) {
	env := StepEnvelope{
		WorkstreamID:      "ws-ci-1",
		DeployEnv:         "prod",
		Nested:            true,
		RequiredPacks:     []string{"homelab.smolmachine"},
		RequiredBaselines: []string{"ci-master=compat-1"},
		Input:             json.RawMessage(`{"pr":42}`),
	}
	encoded, err := EncodeEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	req, err := decodeRequirements(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(req.RequiredPacks, []string{"homelab.smolmachine"}) {
		t.Fatalf("decoded RequiredPacks = %v", req.RequiredPacks)
	}
	if !slices.Equal(req.RequiredBaselines, []string{"ci-master=compat-1"}) {
		t.Fatalf("decoded RequiredBaselines = %v", req.RequiredBaselines)
	}

	// Merging presence-only baseline with a pinned hash keeps the stricter pinned hash.
	merged := StepRequirements{DeployEnv: "prod", RequiredBaselines: []string{"ci-master"}}
	if err := mergeRequirements(&merged, StepRequirements{RequiredBaselines: []string{"ci-master=compat-9"}}); err != nil {
		t.Fatalf("merge stricter hash failed: %v", err)
	}
	if !slices.Equal(merged.RequiredBaselines, []string{"ci-master=compat-9"}) {
		t.Fatalf("merged RequiredBaselines = %v, want [ci-master=compat-9]", merged.RequiredBaselines)
	}

	// Conflicting baseline hashes across layers fail closed.
	if err := mergeRequirements(&merged, StepRequirements{RequiredBaselines: []string{"ci-master=compat-other"}}); err == nil {
		t.Fatal("expected error for conflicting baseline compat hashes")
	}

	// Invalid blank pack or trailing '=' baseline fails validation.
	for _, bad := range []StepRequirements{
		{DeployEnv: "prod", RequiredPacks: []string{"   "}},
		{DeployEnv: "prod", RequiredBaselines: []string{"ci-master="}},
		{DeployEnv: "prod", RequiredBaselines: []string{"ci-master=a", "ci-master=b"}},
	} {
		if err := bad.Validate(); err == nil {
			t.Fatalf("expected Validate error for %+v", bad)
		}
	}
}

func TestWorkerRefusesMissingPackAndBaselineWithoutRunningStep(t *testing.T) {
	backoffShort(t)
	f, e := newFixtures(t, "worker-a")
	e.deployEn = "prod"
	cfg := f.config(e)
	cfg.Smolvm.Packs = map[string]string{
		"agent.smolmachine": "/opt/packs/agent.smolmachine",
	}

	runs := map[string]int{}
	w := testWorker(t, cfg, f, countingSteps(&runs)...)
	stop := runWorker(t, w)
	waitFor(t, "worker registration", func() bool { return w.WorkerID() != "" })
	waitFor(t, "action listener", func() bool { return w.ListenStarted() > 0 })

	// Step requiring homelab.smolmachine must be refused fail-closed without executing.
	missingPackPayload, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID:  "ws-pack-check",
		DeployEnv:     "prod",
		Nested:        true,
		RequiredPacks: []string{"homelab.smolmachine"},
		Input:         json.RawMessage(`{"story_id":"STORY-1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	e.step(assignedStep(Action(EngKind, deliverable.StepPrepareWorkspace), missingPackPayload))
	waitFor(t, "pack refusal event", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1
	})
	if runs[deliverable.StepPrepareWorkspace] != 0 {
		t.Fatal("step missing required pack must never execute on worker")
	}
	ev1 := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !ev1.GetShouldNotRetry() || !strings.Contains(ev1.GetEventPayload(), "homelab.smolmachine") {
		t.Fatalf("unexpected pack refusal event: %+v", ev1)
	}

	// Step requiring ci-master baseline must also be refused fail-closed without executing.
	missingBaselinePayload, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID:      "ws-baseline-check",
		DeployEnv:         "prod",
		RequiredBaselines: []string{"ci-master"},
		Input:             json.RawMessage(`{"story_id":"STORY-2"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	e.step(assignedStep(Action(EngKind, deliverable.StepPrepareWorkspace), missingBaselinePayload))
	waitFor(t, "baseline refusal event", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 2
	})
	if runs[deliverable.StepPrepareWorkspace] != 0 {
		t.Fatal("step missing required warm baseline must never execute on worker")
	}
	ev2 := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[1]
	if !ev2.GetShouldNotRetry() || !strings.Contains(ev2.GetEventPayload(), "ci-master") {
		t.Fatalf("unexpected baseline refusal event: %+v", ev2)
	}

	// Direct VerifyAssignment confirms ErrStepRefused and typed refusal codes.
	res, verr := VerifyAssignment(w.Labels(), Assignment{
		RunID: "r1", StepID: "s1",
		Requirements: StepRequirements{
			DeployEnv:         "prod",
			RequiredPacks:     []string{"homelab.smolmachine"},
			RequiredBaselines: []string{"ci-master"},
		},
	})
	if !errors.Is(verr, ErrStepRefused) || len(res.Refusals) != 2 ||
		res.Refusals[0].Code != "pack:homelab.smolmachine" || res.Refusals[1].Code != "baseline:ci-master" {
		t.Fatalf("VerifyAssignment got res=%+v err=%v", res, verr)
	}

	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

func TestWorkerHeartbeatRefreshesPacksAndBaselinesWithoutRestart(t *testing.T) {
	backoffShortForHeartbeat(t)
	f, e := newFixtures(t, "nested-worker-live")
	e.deployEn = "prod"
	packDir := t.TempDir()
	baseDir := t.TempDir()

	cfg := f.config(e)
	cfg.Smolvm.PackDir = packDir
	cfg.Smolvm.Packs = map[string]string{
		"agent.smolmachine": filepath.Join(packDir, "agent.smolmachine"),
	}
	cfg.DiskPath = t.TempDir()

	probe := &hostinfo.Sampler{
		Source:          &staticDiskSource{},
		Env:             staticHostEnv(),
		PackDir:         packDir,
		ConfiguredPacks: cfg.Smolvm.Packs,
		BaselinesDir:    baseDir,
	}

	runs := map[string]int{}
	w, err := NewWorker(Options{
		Config:      cfg,
		Registry:    mustRegistry(t, countingSteps(&runs)...),
		Probe:       probe,
		Log:         discardLogger(),
		TLS:         f.tlsConfig(t),
		DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}

	stop := runWorker(t, w)
	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })
	waitFor(t, "action listener", func() bool { return w.ListenStarted() > 0 })

	// Registration carries agent pack, no homelab pack, no ci-master baseline, and scaled IntValue PSI/VRAM.
	e.mu.Lock()
	regLabels := e.registered[0].GetLabels()
	e.mu.Unlock()
	if regLabels["pack_agent_smolmachine"].GetStrValue() != "true" {
		t.Fatalf("registration missing pack_agent_smolmachine=true: %+v", regLabels)
	}
	if _, hasHomelab := regLabels["pack_homelab_smolmachine"]; hasHomelab {
		t.Fatalf("registration should not advertise absent homelab pack: %+v", regLabels)
	}
	if _, hasBaseline := regLabels["baseline_ci_master"]; hasBaseline {
		t.Fatalf("registration should not advertise absent ci-master baseline: %+v", regLabels)
	}
	if regLabels["gpu_vram_gib"].IntValue == nil || regLabels["psi_cpu_avg10"].IntValue == nil {
		t.Fatalf("registration must encode gpu_vram_gib and psi_cpu_avg10 as IntValue: %+v", regLabels)
	}

	// Add homelab.smolmachine and warm ci-master baseline on disk while worker is live (no restart).
	if err := os.WriteFile(filepath.Join(packDir, "homelab.smolmachine"), []byte("pack"), 0o600); err != nil {
		t.Fatal(err)
	}
	ciDir := filepath.Join(baseDir, "ci-master")
	if err := os.MkdirAll(ciDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ciDir, "baseline.json"), []byte(`{"storage_compat_hash":"compat-v1"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "heartbeat upserts new pack and warm baseline", func() bool {
		up := e.latestUpsert()
		if up == nil {
			return false
		}
		lbls := up.GetLabels()
		return lbls["pack_homelab_smolmachine"].GetStrValue() == "true" &&
			lbls["baseline_ci_master"].GetStrValue() == "compat-v1"
	})

	// Step requiring both homelab.smolmachine and ci-master=compat-v1 now executes and completes.
	matchPayload, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID:      "ws-live-ci",
		DeployEnv:         "prod",
		Nested:            true,
		RequiredPacks:     []string{"homelab.smolmachine"},
		RequiredBaselines: []string{"ci-master=compat-v1"},
		Input:             json.RawMessage(`{"pr":99}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	e.step(assignedStep(Action(EngKind, deliverable.StepPrepareWorkspace), matchPayload))
	waitFor(t, "matching step completion", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1
	})
	if runs[deliverable.StepPrepareWorkspace] != 1 {
		t.Fatalf("matching step runs = %d, want 1", runs[deliverable.StepPrepareWorkspace])
	}

	// Refresh baseline hash on disk -> heartbeat upserts new compat hash without restart.
	if err := os.WriteFile(filepath.Join(ciDir, "baseline.json"), []byte(`{"storage_compat_hash":"compat-v2"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "heartbeat upserts refreshed compat hash", func() bool {
		up := e.latestUpsert()
		return up != nil && up.GetLabels()["baseline_ci_master"].GetStrValue() == "compat-v2"
	})

	// Removing baseline on disk clears baseline_ci_master on the next heartbeat and fails closed.
	if err := os.Remove(filepath.Join(ciDir, "baseline.json")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "heartbeat clears removed baseline", func() bool {
		up := e.latestUpsert()
		if up == nil {
			return false
		}
		v, ok := up.GetLabels()["baseline_ci_master"]
		return ok && v.StrValue != nil && v.GetStrValue() == ""
	})
	if _, ok := w.Labels().Baselines["ci-master"]; ok {
		t.Fatalf("removed baseline must be cleared from local labels: %+v", w.Labels().Baselines)
	}

	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

type staticDiskSource struct{}

func (*staticDiskSource) BootTime() hostinfo.Duration { return 10e9 }
func (*staticDiskSource) Stat() (hostinfo.CPUTicks, bool, error) {
	return hostinfo.CPUTicks{}, false, nil
}
func (*staticDiskSource) Pressure(string) (hostinfo.Pressure, bool, error) {
	return hostinfo.Pressure{Some10: 1.25}, true, nil
}
func (*staticDiskSource) SwapIn() (uint64, bool, error) { return 0, false, nil }
func (*staticDiskSource) Cgroup(string) (hostinfo.Cgroup, bool, error) {
	return hostinfo.Cgroup{}, false, nil
}
func (*staticDiskSource) Disk(string) (uint64, uint64, error) {
	return 500 * hostinfo.GiB, 300 * hostinfo.GiB, nil
}

func staticHostEnv() *hostinfo.Environment {
	return &hostinfo.Environment{
		OS:     "linux",
		Arch:   "amd64",
		KVM:    true,
		Nested: true,
		CPUs:   16,
		MemInfo: func() (uint64, uint64, error) {
			return 48 * hostinfo.GiB, 64 * hostinfo.GiB, nil
		},
	}
}

func TestStepRequirementsPreferredIntLabelsSoftWeightedAndPreserveHardBounds(t *testing.T) {
	req := StepRequirements{
		DeployEnv: "prod",
		Nested:    true,
		Backend:   BackendSmolvm,
		PreferredIntLabels: []PreferredIntLabel{
			{Key: "cpu", Value: 16, Weight: 100},
			{Key: "mem_gib", Value: 32, Weight: 50},
		},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error: %v", err)
	}
	lbls := req.DesiredWorkerLabels()

	assertSoftInt := func(key string, wantVal, wantWeight int32) {
		t.Helper()
		got, ok := lbls[key]
		if !ok {
			t.Fatalf("DesiredWorkerLabels missing soft key %q", key)
		}
		if got.Required == nil || *got.Required {
			t.Fatalf("DesiredWorkerLabels[%q].Required = %v, want false", key, got.Required)
		}
		if got.IntValue == nil || *got.IntValue != wantVal || got.StrValue != nil {
			t.Fatalf("DesiredWorkerLabels[%q] int=%v str=%v, want int=%d", key, got.IntValue, got.StrValue, wantVal)
		}
		if got.GetComparator() != v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL {
			t.Fatalf("DesiredWorkerLabels[%q].Comparator = %v, want GREATER_THAN_OR_EQUAL", key, got.GetComparator())
		}
		if got.Weight == nil || *got.Weight != wantWeight {
			t.Fatalf("DesiredWorkerLabels[%q].Weight = %v, want %d", key, got.Weight, wantWeight)
		}
	}
	assertSoftInt("cpu", 16, 100)
	assertSoftInt("mem_gib", 32, 50)

	// Soft preferences must NEVER disqualify a smaller eligible worker.
	smallWorker := WorkerLabels{
		DeployEnv:        "prod",
		WorkerID:         "small-nested-worker",
		OS:               "linux",
		Arch:             "amd64",
		Nested:           true,
		Backend:          BackendSmolvm,
		CPU:              7,
		MemGiB:           17,
		DiskGiB:          100,
		Pressure:         PressureOK,
		PressureGateOpen: true,
	}
	if res := Match(smallWorker, req); !res.Allowed {
		t.Fatalf("soft preferences must not disqualify smaller eligible worker: %+v", res)
	}

	// Hard MinCPU/MinMemGiB constraints must never be overwritten by PreferredIntLabels.
	withHard := req
	withHard.MinCPU = 8
	hardLbls := withHard.DesiredWorkerLabels()
	cpuHard := hardLbls["cpu"]
	if cpuHard == nil || !cpuHard.GetRequired() || cpuHard.GetIntValue() != 8 || cpuHard.Weight != nil {
		t.Fatalf("hard MinCPU must not be overwritten by PreferredIntLabels: %+v", cpuHard)
	}
	memSoft := hardLbls["mem_gib"]
	if memSoft == nil || memSoft.GetRequired() || memSoft.GetIntValue() != 32 || memSoft.GetWeight() != 50 {
		t.Fatalf("soft mem_gib preference should still be emitted when only MinCPU is hard: %+v", memSoft)
	}

	// Invalid PreferredIntLabels fail Validate fail-closed.
	for _, bad := range []PreferredIntLabel{
		{Key: "  ", Value: 16, Weight: 100},
		{Key: "cpu", Value: -1, Weight: 100},
		{Key: "cpu", Value: 16, Weight: 0},
		{Key: "cpu", Value: 16, Weight: -5},
	} {
		invalid := StepRequirements{DeployEnv: "prod", PreferredIntLabels: []PreferredIntLabel{bad}}
		if err := invalid.Validate(); err == nil {
			t.Fatalf("expected Validate() error for invalid PreferredIntLabel %+v", bad)
		}
	}
}

func TestBaselineLifecycleLabelsOSCompatAndDynamicState(t *testing.T) {
	cfg := config.Config{
		WorkerID:  "nested-worker-1",
		DeployEnv: "prod",
		Hatchet: &config.Hatchet{
			BaselineName:       "ci-base",
			BaselineCompatHash: "compat1122334455",
		},
	}

	// 1. Nested worker with missing ci-base STILL advertises baseline_ci_base_compat + state=missing + empty os.
	missingSnap := hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		KVM:              true,
		Nested:           true,
		CPUs:             16,
		MemTotalGiB:      64,
		MemAvailableGiB:  48,
		DiskTotalGiB:     500,
		DiskAvailableGiB: 300,
	}
	missingLabels := BuildLabels(cfg, missingSnap)
	flatMissing := missingLabels.Map()
	if flatMissing["baseline_ci_base_os"] != "" {
		t.Fatalf("baseline_ci_base_os = %v, want empty when missing", flatMissing["baseline_ci_base_os"])
	}
	if flatMissing["baseline_ci_base_compat"] != "compat1122334455" {
		t.Fatalf("baseline_ci_base_compat = %v, want compat1122334455", flatMissing["baseline_ci_base_compat"])
	}
	if flatMissing["baseline_ci_base_state"] != BaselineStateMissing {
		t.Fatalf("baseline_ci_base_state = %v, want missing", flatMissing["baseline_ci_base_state"])
	}

	// 2. Nested worker with ci-base on disk advertises os_layer_hash, compat, and state=fresh.
	freshSnap := missingSnap
	freshSnap.Baselines = []hostinfo.WarmBaseline{
		{Name: "ci-base", OSLayerHash: "0123456789abcdef", StorageCompatHash: "compat1122334455"},
	}
	freshLabels := BuildLabels(cfg, freshSnap)
	flatFresh := freshLabels.Map()
	if flatFresh["baseline_ci_base_os"] != "0123456789abcdef" ||
		flatFresh["baseline_ci_base_compat"] != "compat1122334455" ||
		flatFresh["baseline_ci_base_state"] != BaselineStateFresh {
		t.Fatalf("unexpected fresh baseline labels: %v", flatFresh)
	}

	// 3. Worker.SetBaselineState flips state to warming without violating worker_protocol boundaries.
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wCfg := cfg
	wCfg.ControlPlane.URL = "http://127.0.0.1:8793"
	wCfg.StateDir = t.TempDir()
	wCfg.DiskPath = wCfg.StateDir
	wCfg.Hatchet = &config.Hatchet{
		URL:                "http://127.0.0.1:7070",
		TokenFile:          tokFile,
		BaselineName:       "ci-base",
		BaselineCompatHash: "compat1122334455",
	}
	reg := NewRegistry()
	if err := reg.Register(Step{Name: "test:noop", Deliverable: "test", Step: "noop", Run: func(_ context.Context, _ StepInput) (any, error) { return nil, nil }}); err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(Options{
		Config:   wCfg,
		Registry: reg,
		Probe:    staticProbe{s: freshSnap},
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	if err := w.SetBaselineState(t.Context(), "ci-base", BaselineStateWarming); err != nil {
		t.Fatalf("SetBaselineState(warming): %v", err)
	}
	if got := w.Labels().BaselineStateValue("ci-base"); got != BaselineStateWarming {
		t.Fatalf("BaselineStateValue after warming = %q, want warming", got)
	}
	// Heartbeat RefreshLabels preserves warming override until cleared.
	refreshed, err := w.RefreshLabels()
	if err != nil {
		t.Fatalf("RefreshLabels: %v", err)
	}
	if got := refreshed.BaselineStateValue("ci-base"); got != BaselineStateWarming {
		t.Fatalf("RefreshLabels lost warming override: got %q", got)
	}
	if err := w.SetBaselineState(t.Context(), "ci-base", ""); err != nil {
		t.Fatalf("SetBaselineState(clear): %v", err)
	}
	if got := w.Labels().BaselineStateValue("ci-base"); got != BaselineStateFresh {
		t.Fatalf("BaselineStateValue after clear = %q, want fresh", got)
	}
}

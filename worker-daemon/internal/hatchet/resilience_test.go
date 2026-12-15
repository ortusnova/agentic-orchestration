package hatchet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

// changingProbe reads a host whose free memory and pressure move from one
// snapshot to the next, as a host filling up under load does.
type changingProbe struct {
	mu   sync.Mutex
	snap hostinfo.Snapshot
}

func (p *changingProbe) Snapshot(string) (hostinfo.Snapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.snap, nil
}

func (p *changingProbe) set(s hostinfo.Snapshot) {
	p.mu.Lock()
	p.snap = s
	p.mu.Unlock()
}

func backoffShortForHeartbeat(t *testing.T) {
	t.Helper()
	backoffShort(t)
	old := HeartbeatInterval
	HeartbeatInterval = 50 * time.Millisecond
	t.Cleanup(func() { HeartbeatInterval = old })
}

// TestHeartbeatRefreshesLiveHeadroomAndPressure proves a beat re-advertises
// the host's live free memory and its pressure gate, not the labels the
// worker registered with once at startup.
func TestHeartbeatRefreshesLiveHeadroomAndPressure(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	backoffShortForHeartbeat(t)
	unmeasured := snap
	unmeasured.PSIAvailable = false
	probe := &changingProbe{snap: unmeasured}
	runs := map[string]int{}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&runs)...),
		Probe: probe, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	if l := w.Labels(); !l.PressureGateOpen || l.PressureKnown {
		t.Fatalf("an unmeasured host registers with an open gate: %+v", l)
	}
	stop := runWorker(t, w)
	waitFor(t, "the first heartbeat", func() bool { return w.Heartbeats() > 0 })

	// The host fills up and starts to thrash: the next beat must say so.
	full := snap
	full.MemAvailableGiB = 1
	full.PSIAvailable = true
	full.Memory.Some10 = 94
	probe.set(full)
	waitFor(t, "a heartbeat to carry the closed gate", func() bool {
		l := w.Labels()
		return !l.PressureGateOpen && l.DeferralReason == DeferralPSIMem && l.Pressure == PressureCritical
	})
	if l := w.Labels(); l.MemGiB >= int(snap.MemAvailableGiB) || l.PSICPUAvg10 != 0 {
		t.Fatalf("the beat carries the live headroom and PSI figures: %+v", l)
	}
	if l := w.CapabilityLabels(); l.Nested != snap.Nested || l.DeployEnv != "prod" {
		t.Fatalf("capability labels never change: %+v", l)
	}
	// A step offered to a host whose gate is closed is refused before it
	// runs, in defense in depth.
	s, _ := EncodeEnvelope(StepEnvelope{DeployEnv: "prod", Input: []byte(`{"story_id":"ONS-1"}`)})
	if _, err := VerifyAssignment(w.Labels(), Assignment{RunID: "r", StepID: "s", Requirements: StepRequirements{DeployEnv: "prod"}}); !errors.Is(err, ErrStepRefused) {
		t.Fatalf("a closed gate refuses every step: %v", err)
	}
	_ = s
	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

// TestConcurrentLabelRefreshAndReads exercises the worker's label state
// under -race: heartbeats refresh it while other goroutines read it and
// place steps against it.
func TestConcurrentLabelRefreshAndReads(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	cfg := f.config(e)
	probe := &changingProbe{snap: snap}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe: probe, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	var snaps atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				l := w.Labels()
				if l.Extra != nil {
					l.Extra["mutated"] = "yes"
				}
				capLabels := w.CapabilityLabels()
				if capLabels.Extra != nil {
					capLabels.Extra["mutated"] = "yes"
				}
				_ = l.Map()
				_ = FilterEligible(l, StepRequirements{DeployEnv: "prod", MinMemGiB: 2})
				_ = SelectWorker([]HostPlacement{{Labels: l, Slots: 2}}, StepRequirements{DeployEnv: "prod"})
			}
		})
	}
	for i := range 200 {
		s := snap
		s.MemAvailableGiB = float64(1 + i%30)
		s.PSIAvailable = true
		s.Memory.Some10 = float64((i * 7) % 100)
		probe.set(s)
		if _, err := w.RefreshLabels(); err != nil {
			t.Fatal(err)
		}
		snaps.Add(1)
	}
	close(stop)
	wg.Wait()
	if snaps.Load() != 200 {
		t.Fatalf("refreshed %d times", snaps.Load())
	}
}

// TestFailingProbeKeepsRegisteredLabels proves a beat whose host cannot be
// read advertises the labels the worker last had, never zero headroom.
func TestFailingProbeKeepsRegisteredLabels(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	cfg := f.config(e)
	probe := &flakyProbe{s: snap}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe: probe, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	before := w.Labels()
	probe.fail.Store(true)
	if _, err := w.RefreshLabels(); err == nil {
		t.Fatal("a host that cannot be read reports it")
	}
	if got := w.Labels(); !got.equal(before) {
		t.Fatalf("the labels it had are kept: got %+v want %+v", got, before)
	}
	_ = e
}

type flakyProbe struct {
	s    hostinfo.Snapshot
	fail atomic.Bool
}

func (p *flakyProbe) Snapshot(string) (hostinfo.Snapshot, error) {
	if p.fail.Load() {
		return hostinfo.Snapshot{}, errors.New("the host cannot be read")
	}
	return p.s, nil
}

// TestPressureYieldPropagatesToHatchet proves a step that yields reports a
// non-retryable failure whose payload carries its resume snapshot ref, so
// the engine reschedules it on another host rather than retrying it here.
func TestPressureYieldPropagatesToHatchet(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	backoffShort(t)
	const ref = "s3://snapshots/ws-resume/turn-3.bundle"
	yielding := Step{
		Name: Action(EngKind, "execute_session"), Deliverable: EngKind, Step: "execute_session",
		Run: func(context.Context, StepInput) (any, error) {
			return nil, YieldFor(DeferralPSIMem, "worker-gpu-1-prod", ref)
		},
	}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, yielding), Probe: staticProbe{snap},
		Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := runWorker(t, w)
	waitFor(t, "the worker to register", func() bool { return w.WorkerID() != "" })
	e.step(assignedStep(yielding.Name, envelope(t, "prod")))
	waitFor(t, "the yield's failure", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1
	})
	ev := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !ev.GetShouldNotRetry() {
		t.Fatalf("a yield is not retried in place: %+v", ev)
	}
	var payload struct {
		Kind              string `json:"kind"`
		Reason            string `json:"yield_reason"`
		ResumeSnapshotRef string `json:"resume_snapshot_ref"`
	}
	if err := json.Unmarshal([]byte(ev.GetEventPayload()), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Kind != string(ErrorKindPressureYield) || payload.Reason != DeferralPSIMem || payload.ResumeSnapshotRef != ref {
		t.Fatalf("the failure carries the typed yield and its resume reference: %+v", payload)
	}
	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

// TestWorkerFailsFastWhenStepOutputExceedsMaxMessageSize proves that when a
// step returns a payload larger than the gRPC 4 MiB send limit, the worker does
// not retry the oversized send or silently abandon the step until Hatchet's
// step timeout; it immediately reports a non-retryable STEP_EVENT_TYPE_FAILED
// explaining the rejected payload size.
func TestWorkerFailsFastWhenStepOutputExceedsMaxMessageSize(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	backoffShort(t)
	oversized := Step{
		Name: Action(EngKind, "oversized_step"), Deliverable: EngKind, Step: "oversized_step",
		Run: func(context.Context, StepInput) (any, error) {
			return map[string]string{"blob": strings.Repeat("a", 5<<20)}, nil
		},
	}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, oversized), Probe: staticProbe{snap},
		Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := runWorker(t, w)
	waitFor(t, "the worker to register", func() bool { return w.WorkerID() != "" })
	started := time.Now()
	e.step(assignedStep(oversized.Name, envelope(t, "prod")))
	waitFor(t, "fast failure for oversized step output", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1
	})
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("oversized output took %v to fail fast; should not retry ResourceExhausted max-size errors", elapsed)
	}
	ev := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !ev.GetShouldNotRetry() {
		t.Fatalf("oversized step output must fail with ShouldNotRetry=true: %+v", ev)
	}
	if !strings.Contains(ev.GetEventPayload(), "ResourceExhausted") || !strings.Contains(ev.GetEventPayload(), "bytes") {
		t.Fatalf("expected failure payload to include gRPC code and byte count, got: %s", ev.GetEventPayload())
	}
	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

// TestPlacementConcurrentScenarios places many steps against a moving fleet
// at once, and checks every decision against a sequential re-run: the same
// input always gives the same placement.
func TestPlacementConcurrentScenarios(t *testing.T) {
	gv, ws := talosGVisor(), workstation()
	fleet := []HostPlacement{host(gv), host(ws), {Labels: capabilityWorker{name: "busy", nested: true,
		backend: BackendGVisor, cpu: 4, mem: 4, disk: 10, pressure: [3]float64{55, 1, 1}}.labels(), Slots: 1}}
	steps := []StepRequirements{
		{DeployEnv: "prod", MinCPU: 2, MinMemGiB: 2},
		{DeployEnv: "prod", Nested: true},
		{DeployEnv: "prod", GPUVRAMGiB: 24},
		{DeployEnv: "prod", MinMemGiB: 100},
	}
	want := make([]string, len(steps))
	for i, s := range steps {
		want[i] = SelectWorker(fleet, s).Worker
	}
	var wg sync.WaitGroup
	errs := make(chan string, 100)
	for range 8 {
		wg.Go(func() {
			for range 25 {
				for i, s := range steps {
					p := SelectWorker(fleet, s)
					if p.Worker != want[i] {
						errs <- fmt.Sprintf("%+v: got %q want %q", s, p.Worker, want[i])
					}
					// A rotated host order never changes the answer.
					rotated := slices.Clone(fleet)
					slices.Reverse(rotated)
					if q := SelectWorker(rotated, s); q.Worker != want[i] {
						errs <- fmt.Sprintf("%+v in rotation: got %q want %q", s, q.Worker, want[i])
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Error(msg)
	}
	if len(errs) > 0 {
		t.FailNow()
	}
	if want[0] != "talos-gvisor" || want[1] != "worker-gpu-1" || want[2] != "worker-gpu-1" || want[3] != "" {
		t.Fatalf("placement choices: %v", want)
	}
}

// equal compares two label sets.
func (l WorkerLabels) equal(o WorkerLabels) bool {
	return slices.Equal(sortedKeys(l.Extra), sortedKeys(o.Extra)) && slices.Equal(l.Packs, o.Packs) &&
		maps.Equal(l.Baselines, o.Baselines) && l.CPU == o.CPU && l.MemGiB == o.MemGiB &&
		l.DiskGiB == o.DiskGiB && l.Pressure == o.Pressure && l.PressureGateOpen == o.PressureGateOpen &&
		l.DeferralReason == o.DeferralReason
}

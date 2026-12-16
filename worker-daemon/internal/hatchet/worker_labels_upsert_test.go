package hatchet

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
)

type recordingUpsertClient struct {
	dispatcher.DispatcherClient
	calls   []*dispatcher.UpsertWorkerLabelsRequest
	nextErr error
}

func (c *recordingUpsertClient) UpsertWorkerLabels(_ context.Context, in *dispatcher.UpsertWorkerLabelsRequest, _ ...grpc.CallOption) (*dispatcher.UpsertWorkerLabelsResponse, error) {
	c.calls = append(c.calls, in)
	if c.nextErr != nil {
		err := c.nextErr
		c.nextErr = nil
		return nil, err
	}
	return &dispatcher.UpsertWorkerLabelsResponse{WorkerId: in.GetWorkerId()}, nil
}

func TestUpsertLabelsDeduplicatesUnchangedAndTracksDynamicAndReconnect(t *testing.T) {
	f, e := newFixtures(t, "worker-dedup-prod")
	cfg := f.config(e)
	probe := &changingProbe{snap: snap}
	w, err := NewWorker(Options{
		Config:      cfg,
		Registry:    mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe:       probe,
		Log:         discardLogger(),
		TLS:         f.tlsConfig(t),
		DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	client := &recordingUpsertClient{}

	// Simulate initial registration with workerID "w-1" and dynamic pack + baseline.
	base := w.Labels()
	base.Packs = []string{"agent.smolmachine"}
	base.Baselines = map[string]string{"ci-master": "compat-v1"}
	w.mu.Lock()
	w.workerID = "w-1"
	w.advertisedDynamic = dynamicCapabilityKeys(protoLabelsOf(base))
	w.mu.Unlock()

	// 1. First heartbeat calls UpsertWorkerLabels.
	if err := w.upsertLabels(ctx, client, base); err != nil {
		t.Fatalf("first upsertLabels: %v", err)
	}
	if len(client.calls) != 1 {
		t.Fatalf("first heartbeat upserts = %d, want 1", len(client.calls))
	}
	if got := client.calls[0].GetWorkerId(); got != "w-1" {
		t.Fatalf("first upsert worker_id = %q, want w-1", got)
	}

	// 2. Subsequent heartbeats with unchanged labels make 0 UpsertWorkerLabels calls.
	for i := range 5 {
		if err := w.upsertLabels(ctx, client, cloneLabels(base)); err != nil {
			t.Fatalf("unchanged upsertLabels #%d: %v", i+1, err)
		}
	}
	if len(client.calls) != 1 {
		t.Fatalf("unchanged heartbeats triggered %d upserts, want 1 total", len(client.calls))
	}

	// 3a. Changing a static/headroom label triggers UpsertWorkerLabels.
	changedStatic := cloneLabels(base)
	changedStatic.MemGiB = base.MemGiB - 4
	if err := w.upsertLabels(ctx, client, changedStatic); err != nil {
		t.Fatalf("changed static upsertLabels: %v", err)
	}
	if len(client.calls) != 2 {
		t.Fatalf("static label change upserts = %d, want 2", len(client.calls))
	}
	// Repeating the same changed snapshot makes 0 additional calls.
	if err := w.upsertLabels(ctx, client, cloneLabels(changedStatic)); err != nil {
		t.Fatalf("repeat changed static upsertLabels: %v", err)
	}
	if len(client.calls) != 2 {
		t.Fatalf("repeat changed static upserts = %d, want 2", len(client.calls))
	}

	// 3b. Changing a dynamic label triggers UpsertWorkerLabels.
	changedDynamic := cloneLabels(changedStatic)
	changedDynamic.Packs = append(changedDynamic.Packs, "homelab.smolmachine")
	changedDynamic.Baselines["ci-master"] = "compat-v2"
	if err := w.upsertLabels(ctx, client, changedDynamic); err != nil {
		t.Fatalf("changed dynamic upsertLabels: %v", err)
	}
	if len(client.calls) != 3 {
		t.Fatalf("dynamic label change upserts = %d, want 3", len(client.calls))
	}
	if got := client.calls[2].GetLabels()["baseline_ci_master"].GetStrValue(); got != "compat-v2" {
		t.Fatalf("baseline_ci_master = %q, want compat-v2", got)
	}
	if got := client.calls[2].GetLabels()["pack_homelab_smolmachine"].GetStrValue(); got != "true" {
		t.Fatalf("pack_homelab_smolmachine = %q, want true", got)
	}

	// 4. Removing dynamic pack_* and baseline_* publishes empty-string clears
	//    AND subsequent unchanged ticks stop publishing.
	removedDynamic := cloneLabels(changedDynamic)
	removedDynamic.Packs = []string{"agent.smolmachine"}
	removedDynamic.Baselines = nil
	if err := w.upsertLabels(ctx, client, removedDynamic); err != nil {
		t.Fatalf("removed dynamic upsertLabels: %v", err)
	}
	if len(client.calls) != 4 {
		t.Fatalf("dynamic label removal upserts = %d, want 4", len(client.calls))
	}
	clearLbls := client.calls[3].GetLabels()
	if v, ok := clearLbls["pack_homelab_smolmachine"]; !ok || v.StrValue == nil || v.GetStrValue() != "" {
		t.Fatalf("expected empty-string clear for pack_homelab_smolmachine, got %+v", v)
	}
	if v, ok := clearLbls["baseline_ci_master"]; !ok || v.StrValue == nil || v.GetStrValue() != "" {
		t.Fatalf("expected empty-string clear for baseline_ci_master, got %+v", v)
	}
	for i := range 3 {
		if err := w.upsertLabels(ctx, client, cloneLabels(removedDynamic)); err != nil {
			t.Fatalf("post-removal unchanged upsertLabels #%d: %v", i+1, err)
		}
	}
	if len(client.calls) != 4 {
		t.Fatalf("post-removal unchanged heartbeats triggered %d upserts, want 4 total", len(client.calls))
	}

	// 5. Upsert failure invalidates cache so the next tick retries cleanly.
	withExtra := cloneLabels(removedDynamic)
	withExtra.Extra = map[string]string{"pool": "ci"}
	client.nextErr = status.Error(codes.Unavailable, "transient engine error")
	if err := w.upsertLabels(ctx, client, withExtra); err == nil {
		t.Fatal("expected transient upsert error")
	}
	if len(client.calls) != 5 {
		t.Fatalf("failed upsert count = %d, want 5", len(client.calls))
	}
	if err := w.upsertLabels(ctx, client, cloneLabels(withExtra)); err != nil {
		t.Fatalf("retry after failure upsertLabels: %v", err)
	}
	if len(client.calls) != 6 {
		t.Fatalf("retry after failure count = %d, want 6", len(client.calls))
	}

	// 6. Reconnecting with a new workerID re-publishes identical labels.
	w.mu.Lock()
	w.workerID = "w-2"
	w.mu.Unlock()
	if err := w.upsertLabels(ctx, client, cloneLabels(withExtra)); err != nil {
		t.Fatalf("reconnect new workerID upsertLabels: %v", err)
	}
	if len(client.calls) != 7 {
		t.Fatalf("reconnect new workerID upserts = %d, want 7", len(client.calls))
	}
	if got := client.calls[6].GetWorkerId(); got != "w-2" {
		t.Fatalf("reconnected upsert worker_id = %q, want w-2", got)
	}
	// Subsequent unchanged tick under new workerID does not re-publish.
	if err := w.upsertLabels(ctx, client, cloneLabels(withExtra)); err != nil {
		t.Fatalf("post-reconnect unchanged upsertLabels: %v", err)
	}
	if len(client.calls) != 7 {
		t.Fatalf("post-reconnect unchanged upserts = %d, want 7", len(client.calls))
	}
}

func TestHeartbeatLoopSkipsUnchangedUpsertWorkerLabelsOverGRPC(t *testing.T) {
	backoffShortForHeartbeat(t)
	f, e := newFixtures(t, "worker-idle-prod")
	e.deployEn = "prod"
	cfg := f.config(e)

	initial := snap
	initial.PSIAvailable = true
	initial.Memory.Some10 = 1.0
	probe := &changingProbe{snap: initial}

	w, err := NewWorker(Options{
		Config:      cfg,
		Registry:    mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe:       probe,
		Log:         discardLogger(),
		TLS:         f.tlsConfig(t),
		DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}

	stop := runWorker(t, w)
	// Wait for at least 5 steady-state idle heartbeats.
	waitFor(t, "multiple idle heartbeats", func() bool { return w.Heartbeats() >= 5 })

	e.mu.Lock()
	idleUpserts := len(e.upserted)
	e.mu.Unlock()
	if idleUpserts != 1 {
		t.Fatalf("idle heartbeats (%d beats) triggered %d UpsertWorkerLabels RPCs, want exactly 1", w.Heartbeats(), idleUpserts)
	}

	// Changing host headroom triggers one fresh UpsertWorkerLabels RPC, then stabilizes again.
	updated := initial
	updated.MemAvailableGiB = 12
	probe.set(updated)
	waitFor(t, "headroom change upsert", func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return len(e.upserted) == 2
	})
	beatsAfterChange := w.Heartbeats()
	waitFor(t, "additional steady heartbeats after change", func() bool { return w.Heartbeats() >= beatsAfterChange+3 })

	e.mu.Lock()
	finalUpserts := len(e.upserted)
	e.mu.Unlock()
	if finalUpserts != 2 {
		t.Fatalf("steady heartbeats after single change triggered %d UpsertWorkerLabels RPCs, want 2", finalUpserts)
	}

	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

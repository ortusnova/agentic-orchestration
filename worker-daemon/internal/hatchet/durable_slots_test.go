package hatchet

import (
	"testing"
)

func TestWorkerRegisterAdvertisesDurableSlots(t *testing.T) {
	f, e := newFixtures(t, "worker-durable")
	e.deployEn = "prod"
	cfg := f.config(e)
	runs := map[string]int{}
	w := testWorker(t, cfg, f, countingSteps(&runs)...)
	stop := runWorker(t, w)
	defer func() {
		if err := stop(); err != nil {
			t.Errorf("shutdown worker: %v", err)
		}
	}()

	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	e.mu.Lock()
	if len(e.registered) == 0 {
		e.mu.Unlock()
		t.Fatal("expected at least one registration request")
	}
	slots := e.registered[0].GetSlotConfig()
	e.mu.Unlock()

	if slots["default"] <= 0 {
		t.Fatalf("slot_config must advertise positive default slots: %+v", slots)
	}
	if slots["durable"] < slots["default"] || slots["durable"] < 16 {
		t.Fatalf("slot_config must advertise durable slots for Hatchet v1 durable tasks (verify_gate/HITL): %+v", slots)
	}
}

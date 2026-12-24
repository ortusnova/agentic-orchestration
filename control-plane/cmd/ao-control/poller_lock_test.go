package main

import (
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestCIRehearsalPollLockKeyDeterministicAndScoped(t *testing.T) {
	kProd := ciRehearsalPollLockKey("prod")
	kProd2 := ciRehearsalPollLockKey(" prod ")
	kVM := ciRehearsalPollLockKey("vm")
	if kProd <= 0 || kVM <= 0 {
		t.Fatalf("expected positive advisory lock keys, got prod=%d vm=%d", kProd, kVM)
	}
	if kProd != kProd2 {
		t.Fatalf("expected trimmed deploy_env to produce identical key: %d != %d", kProd, kProd2)
	}
	if kProd == kVM {
		t.Fatalf("expected distinct deploy_env values to produce distinct lock keys: %d == %d", kProd, kVM)
	}
}

func TestStorePollLockerMutualExclusionAndEnvIsolation(t *testing.T) {
	st, err := store.Open(t.Context(), store.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	defer func() { _ = st.Close() }()

	lockerVM := newCIRehearsalPollLocker(st, "vm")
	lockerProd := newCIRehearsalPollLocker(st, "prod")

	releaseVM, ok, err := lockerVM.TryLock(t.Context())
	if err != nil || !ok || releaseVM == nil {
		t.Fatalf("first TryLock(vm) = (ok=%v, err=%v), want true/nil", ok, err)
	}

	// Same deploy_env contends through st.TryAdvisoryLock.
	releaseVM2, ok2, err2 := lockerVM.TryLock(t.Context())
	if err2 != nil || ok2 || releaseVM2 != nil {
		t.Fatalf("contended TryLock(vm) = (ok=%v, err=%v), want false/nil", ok2, err2)
	}

	// Distinct deploy_env uses a distinct advisory lock key and succeeds concurrently.
	releaseProd, okProd, errProd := lockerProd.TryLock(t.Context())
	if errProd != nil || !okProd || releaseProd == nil {
		t.Fatalf("TryLock(prod) while vm held = (ok=%v, err=%v), want true/nil", okProd, errProd)
	}
	releaseProd()

	// Idempotent release allows subsequent acquisition.
	releaseVM()
	releaseVM()

	releaseVM3, ok3, err3 := lockerVM.TryLock(t.Context())
	if err3 != nil || !ok3 || releaseVM3 == nil {
		t.Fatalf("post-release TryLock(vm) = (ok=%v, err=%v), want true/nil", ok3, err3)
	}
	releaseVM3()

	// Closed store fails closed instead of silently reporting unlocked.
	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	if _, okClosed, errClosed := lockerVM.TryLock(t.Context()); errClosed == nil || okClosed {
		t.Fatalf("TryLock on closed store = (ok=%v, err=%v), want (false, non-nil)", okClosed, errClosed)
	}
}

func TestLocalPollLockerFallbackWhenStoreNil(t *testing.T) {
	locker := newCIRehearsalPollLocker(nil, "vm")
	release, ok, err := locker.TryLock(t.Context())
	if err != nil || !ok || release == nil {
		t.Fatalf("first local TryLock = (ok=%v, err=%v), want true/nil", ok, err)
	}
	if release2, ok2, err2 := locker.TryLock(t.Context()); err2 != nil || ok2 || release2 != nil {
		t.Fatalf("contended local TryLock = (ok=%v, err=%v), want false/nil", ok2, err2)
	}
	release()
	release()
	release3, ok3, err3 := locker.TryLock(t.Context())
	if err3 != nil || !ok3 || release3 == nil {
		t.Fatalf("post-release local TryLock = (ok=%v, err=%v), want true/nil", ok3, err3)
	}
	release3()
}

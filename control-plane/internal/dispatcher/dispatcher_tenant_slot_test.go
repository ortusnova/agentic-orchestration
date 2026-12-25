package dispatcher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type slotTestLedger struct {
	mu         sync.Mutex
	stories    map[tenantSlotKey]StoryRecord
	dispatched []string
	failures   []string
}

func newSlotTestLedger(records ...StoryRecord) *slotTestLedger {
	m := make(map[tenantSlotKey]StoryRecord, len(records))
	for _, r := range records {
		tid := r.TenantID
		if tid == "" {
			tid = DefaultTenantID
		}
		m[tenantSlotKey{tenantID: tid, id: r.StoryID}] = r
	}
	return &slotTestLedger{stories: m}
}

func (l *slotTestLedger) ListDispatchable(_ context.Context) ([]StoryRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]StoryRecord, 0, len(l.stories))
	for _, r := range l.stories {
		if r.Status == "" || r.Status == "ready" || r.Status == "approved" {
			out = append(out, r)
		}
	}
	return out, nil
}

func (l *slotTestLedger) GetStoryForTenant(_ context.Context, tenantID, storyID string) (StoryRecord, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if tenantID == "" {
		tenantID = DefaultTenantID
	}
	r, ok := l.stories[tenantSlotKey{tenantID: tenantID, id: storyID}]
	return r, ok, nil
}

func (l *slotTestLedger) SetStatus(tenantID, storyID, status string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if tenantID == "" {
		tenantID = DefaultTenantID
	}
	k := tenantSlotKey{tenantID: tenantID, id: storyID}
	if r, ok := l.stories[k]; ok {
		r.Status = status
		l.stories[k] = r
	}
}

func (l *slotTestLedger) MarkDispatched(ctx context.Context, storyID, runID string, _ int) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	tid := TenantIDFromContext(ctx)
	if tid == "" {
		tid = DefaultTenantID
	}
	l.dispatched = append(l.dispatched, tid+":"+storyID+":"+runID)
	k := tenantSlotKey{tenantID: tid, id: storyID}
	if r, ok := l.stories[k]; ok {
		r.Status = "in_progress"
		l.stories[k] = r
	}
	return nil
}

func (l *slotTestLedger) RecordDispatchFailure(_ context.Context, storyID, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures = append(l.failures, storyID+":"+reason)
	return nil
}

type slotTestTokenMinter struct {
	mu      sync.Mutex
	minted  []tokens.MintRequest
	revoked []string
}

func (m *slotTestTokenMinter) Mint(_ context.Context, req tokens.MintRequest) (tokens.MintResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.minted = append(m.minted, req)
	return tokens.MintResponse{
		Token:     "tok-" + req.TenantID + "-" + req.Job,
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func (m *slotTestTokenMinter) Revoke(_ context.Context, req tokens.RevokeRequest) (tokens.RevokeResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.revoked = append(m.revoked, req.Token)
	return tokens.RevokeResponse{Revoked: 1}, nil
}

type slotTestHatchet struct {
	mu       sync.Mutex
	triggers []TriggerRequest
	delay    time.Duration
}

func (h *slotTestHatchet) TriggerEngineering(_ context.Context, req TriggerRequest) (TriggerReceipt, error) {
	if h.delay > 0 {
		time.Sleep(h.delay)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.triggers = append(h.triggers, req)
	return TriggerReceipt{
		WorkflowRunID: "run-" + req.TenantID + "-" + req.StoryID,
		WorkflowName:  req.WorkflowName,
		Accepted:      true,
	}, nil
}

type fakeAdvisoryLocker struct {
	mu      sync.Mutex
	held    map[int64]bool
	failErr error
}

func newFakeAdvisoryLocker() *fakeAdvisoryLocker {
	return &fakeAdvisoryLocker{held: make(map[int64]bool)}
}

func (l *fakeAdvisoryLocker) TryAdvisoryLock(_ context.Context, key int64) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failErr != nil {
		return nil, false, l.failErr
	}
	if l.held[key] {
		return nil, false, nil
	}
	l.held[key] = true
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			delete(l.held, key)
			l.mu.Unlock()
		})
	}, true, nil
}

func approvedSlotStory(tenantID, storyID, repo string) StoryRecord {
	return StoryRecord{
		TenantID:    tenantID,
		StoryID:     storyID,
		Title:       "Story " + storyID,
		Repository:  repo,
		WorkClassID: workclass.PresetAutonomousFeature,
		Status:      "ready",
		Approval: &ApprovalAttestation{
			ApprovedBy: "approver@example.com",
			Roles:      []string{"approver"},
			AuthMethod: "oidc",
			AuditID:    "aud-" + storyID,
			Status:     "approved",
		},
	}
}

func singleConcurrencyCatalog(t *testing.T, wcID string) *workclass.Catalog {
	t.Helper()
	overlay := []byte(`{"version":"v1","workclasses":{"` + wcID + `":{"budget":{"concurrency":1,"max_open_prs":1}}}}`)
	merged, err := workclass.ParseOverlay(overlay)
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	return merged
}

func TestDispatcher_DeliveredStatusFreesInFlightSlot(t *testing.T) {
	cat := singleConcurrencyCatalog(t, workclass.PresetAutonomousFeature)
	s1 := approvedSlotStory("tenant-a", "story-1", "org/repo")
	s2 := approvedSlotStory("tenant-a", "story-2", "org/repo")
	ledger := newSlotTestLedger(s1, s2)
	minter := &slotTestTokenMinter{}
	hatchet := &slotTestHatchet{}

	d, err := New(Config{
		DeployEnv:   "test",
		Catalog:     cat,
		Ledger:      ledger,
		Tokens:      minter,
		Hatchet:     hatchet,
		MultiTenant: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := d.DispatchStory(context.Background(), s1); err != nil {
		t.Fatalf("DispatchStory(s1): %v", err)
	}
	if got := d.InFlightCountForTenant("tenant-a"); got != 1 {
		t.Fatalf("InFlightCountForTenant(tenant-a) = %d, want 1", got)
	}

	// While s1 is in_progress, s2 is blocked by max_concurrent=1.
	if _, err := d.DispatchStory(context.Background(), s2); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("DispatchStory(s2) while s1 in_progress = %v, want ErrConcurrencyLimited", err)
	}

	// Transition s1 to "delivered" — reconcileInFlight MUST release its slot!
	ledger.SetStatus("tenant-a", "story-1", "delivered")

	out2, err := d.DispatchStory(context.Background(), s2)
	if err != nil {
		t.Fatalf("DispatchStory(s2) after s1 delivered: %v", err)
	}
	if !out2.Dispatched {
		t.Fatalf("expected s2 dispatched after s1 delivered, got %+v", out2)
	}
	if got := d.InFlightCountForTenant("tenant-a"); got != 1 {
		t.Fatalf("InFlightCountForTenant(tenant-a) = %d, want 1 (only s2)", got)
	}
}

func TestDispatcher_HAAdvisoryLockPreventsDoubleDispatch(t *testing.T) {
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	s1 := approvedSlotStory("tenant-a", "story-ha-1", "org/repo")
	ledger := newSlotTestLedger(s1)
	minter := &slotTestTokenMinter{}
	hatchet := &slotTestHatchet{delay: 50 * time.Millisecond}
	locker := newFakeAdvisoryLocker()

	d1, err := New(Config{
		DeployEnv:       "test",
		Catalog:         cat,
		Ledger:          ledger,
		Tokens:          minter,
		Hatchet:         hatchet,
		Locker:          locker,
		AdvisoryLockKey: 4242,
		MultiTenant:     true,
	})
	if err != nil {
		t.Fatalf("New d1: %v", err)
	}
	d2, err := New(Config{
		DeployEnv:       "test",
		Catalog:         cat,
		Ledger:          ledger,
		Tokens:          minter,
		Hatchet:         hatchet,
		Locker:          locker,
		AdvisoryLockKey: 4242,
		MultiTenant:     true,
	})
	if err != nil {
		t.Fatalf("New d2: %v", err)
	}

	var skippedCount atomic.Int32
	var dispatchedCount atomic.Int32
	var wg sync.WaitGroup
	wg.Add(2)
	runTick := func(d *Dispatcher) {
		defer wg.Done()
		res, terr := d.Tick(context.Background())
		if terr != nil {
			t.Errorf("Tick error: %v", terr)
			return
		}
		if res.Skipped {
			skippedCount.Add(1)
		}
		dispatchedCount.Add(int32(res.Dispatched))
	}
	go runTick(d1)
	time.Sleep(10 * time.Millisecond)
	go runTick(d2)
	wg.Wait()

	if skippedCount.Load() != 1 {
		t.Fatalf("expected exactly 1 replica tick skipped by advisory lock, got %d", skippedCount.Load())
	}
	if dispatchedCount.Load() != 1 {
		t.Fatalf("expected story dispatched exactly once across HA replicas, got %d", dispatchedCount.Load())
	}
	if len(hatchet.triggers) != 1 {
		t.Fatalf("expected 1 Hatchet trigger, got %d", len(hatchet.triggers))
	}

	// Lock acquisition error fails closed.
	locker.failErr = errors.New("db unreachable")
	if _, err := d1.Tick(context.Background()); err == nil {
		t.Fatal("expected advisory lock error to fail Tick closed")
	}
}

func TestDispatcher_CrossTenantInFlightAndWorkClassIsolation(t *testing.T) {
	cat := singleConcurrencyCatalog(t, workclass.PresetAutonomousFeature)
	storyA := approvedSlotStory("tenant-a", "shared-story-id", "org/repo")
	storyB := approvedSlotStory("tenant-b", "shared-story-id", "org/repo")
	storyNoTenant := approvedSlotStory("", "story-no-tenant", "org/repo")

	ledger := newSlotTestLedger(storyA, storyB)
	minter := &slotTestTokenMinter{}
	hatchet := &slotTestHatchet{}
	var callbackLog []string

	d, err := New(Config{
		DeployEnv:   "test",
		Catalog:     cat,
		Ledger:      ledger,
		Tokens:      minter,
		Hatchet:     hatchet,
		MultiTenant: true,
		OnAttemptDispatched: func(_ context.Context, tenantID string, story StoryRecord, out DispatchOutcome) {
			callbackLog = append(callbackLog, tenantID+":"+story.StoryID+":"+out.WorkflowRunID)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Missing tenant_id in MultiTenant=true fails closed.
	if _, err := d.DispatchStory(context.Background(), storyNoTenant); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("empty tenant DispatchStory = %v, want ErrPolicyDenied", err)
	}

	// Tenant A occupies max_concurrent=1 for autonomous-feature AND story ID "shared-story-id".
	outA, err := d.DispatchStory(context.Background(), storyA)
	if err != nil || !outA.Dispatched || outA.TenantID != "tenant-a" {
		t.Fatalf("DispatchStory(tenant-a) = (%+v, %v)", outA, err)
	}

	// Tenant B with the SAME story_id and SAME workclass MUST succeed (no collision, no starvation).
	outB, err := d.DispatchStory(context.Background(), storyB)
	if err != nil || !outB.Dispatched || outB.TenantID != "tenant-b" {
		t.Fatalf("DispatchStory(tenant-b) = (%+v, %v)", outB, err)
	}

	if got := d.InFlightCount(); got != 2 {
		t.Fatalf("total InFlightCount = %d, want 2", got)
	}
	if got := d.InFlightCountForTenant("tenant-a"); got != 1 {
		t.Fatalf("InFlightCountForTenant(tenant-a) = %d, want 1", got)
	}
	if got := d.InFlightCountForTenant("tenant-b"); got != 1 {
		t.Fatalf("InFlightCountForTenant(tenant-b) = %d, want 1", got)
	}

	// Verify TenantID propagated into minted tokens, StorySpec, TriggerRequest, Metadata, and callback.
	if len(minter.minted) != 2 || minter.minted[0].TenantID != "tenant-a" || minter.minted[1].TenantID != "tenant-b" {
		t.Fatalf("minted token tenants mismatch: %+v", minter.minted)
	}
	if len(hatchet.triggers) != 2 ||
		hatchet.triggers[0].TenantID != "tenant-a" || hatchet.triggers[0].Metadata["tenant_id"] != "tenant-a" || hatchet.triggers[0].Spec.TenantID != "tenant-a" ||
		hatchet.triggers[1].TenantID != "tenant-b" || hatchet.triggers[1].Metadata["tenant_id"] != "tenant-b" || hatchet.triggers[1].Spec.TenantID != "tenant-b" {
		t.Fatalf("hatchet trigger tenants mismatch: %+v", hatchet.triggers)
	}
	if len(callbackLog) != 2 || callbackLog[0] != "tenant-a:shared-story-id:run-tenant-a-shared-story-id" || callbackLog[1] != "tenant-b:shared-story-id:run-tenant-b-shared-story-id" {
		t.Fatalf("OnAttemptDispatched log = %v", callbackLog)
	}

	// Releasing Tenant A does NOT release Tenant B.
	d.ReleaseStoryForTenant("tenant-a", "shared-story-id")
	if got := d.InFlightCountForTenant("tenant-a"); got != 0 {
		t.Fatalf("InFlightCountForTenant(tenant-a) after release = %d, want 0", got)
	}
	if got := d.InFlightCountForTenant("tenant-b"); got != 1 {
		t.Fatalf("InFlightCountForTenant(tenant-b) after tenant-a release = %d, want 1", got)
	}
}

func TestDispatcher_TenantWorkClassResolverOverridesPolicy(t *testing.T) {
	baseCat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	tenantACat, err := workclass.ParseOverlay([]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"scope":{"repos":["tenant-a/service"]}}}}`))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}

	sAllowed := approvedSlotStory("tenant-a", "story-ok", "tenant-a/service")
	sDenied := approvedSlotStory("tenant-a", "story-denied", "other-org/service")
	sErrTenant := approvedSlotStory("tenant-err", "story-err", "org/repo")

	ledger := newSlotTestLedger(sAllowed, sDenied, sErrTenant)
	d, err := New(Config{
		DeployEnv:   "test",
		Catalog:     baseCat,
		Ledger:      ledger,
		Tokens:      &slotTestTokenMinter{},
		Hatchet:     &slotTestHatchet{},
		MultiTenant: true,
		WorkClassResolver: func(_ context.Context, tenantID string) (*workclass.Catalog, error) {
			switch tenantID {
			case "tenant-a":
				return tenantACat, nil
			case "tenant-err":
				return nil, errors.New("catalog store down")
			default:
				return baseCat, nil
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if out, err := d.DispatchStory(context.Background(), sAllowed); err != nil || !out.Dispatched {
		t.Fatalf("allowed repo failed: out=%+v err=%v", out, err)
	}
	if _, err := d.DispatchStory(context.Background(), sDenied); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("out-of-scope repo under tenant workclass override = %v, want ErrPolicyDenied", err)
	}
	if _, err := d.DispatchStory(context.Background(), sErrTenant); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("resolver error should fail closed with ErrPolicyDenied, got %v", err)
	}
}

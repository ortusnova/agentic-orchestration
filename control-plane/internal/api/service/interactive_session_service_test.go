package service_test

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

type serviceTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *serviceTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *serviceTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func openServiceStoreWithClock(t *testing.T, clk func() time.Time) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), store.Config{
		SQLitePath: filepath.Join(t.TempDir(), "ao.db"),
		Now:        clk,
	})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func seedInteractiveSessionTenants(t *testing.T, st *store.Store, tenants ...domain.Tenant) {
	t.Helper()
	if err := st.System(context.Background(), func(sys system.Repos) error {
		for _, ten := range tenants {
			if ten.Slug == "" {
				ten.Slug = string(ten.ID)
			}
			if ten.Name == "" {
				ten.Name = ten.Slug
			}
			if ten.Status == "" {
				ten.Status = domain.TenantStatusActive
			}
			if _, err := sys.Tenants.UpsertTenant(context.Background(), ten); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seedInteractiveSessionTenants: %v", err)
	}
}

func TestInteractiveSessionService_UnconfiguredFailsClosed(t *testing.T) {
	ctx := context.Background()
	svc := service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{})
	if svc.HasSystemStore() {
		t.Fatal("expected HasSystemStore() == false")
	}
	if _, err := svc.ListActiveTenantIDs(ctx); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("ListActiveTenantIDs err = %v, want ErrCodeStoreClosed", err)
	}
	if _, err := svc.GetSession(ctx, "acme", "isess-1"); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("GetSession err = %v, want ErrCodeStoreClosed", err)
	}
	if _, err := svc.CreateSession(ctx, "acme", domain.Session{ID: "isess-1"}); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("CreateSession err = %v, want ErrCodeStoreClosed", err)
	}
	if _, err := svc.ListIdleSessions(ctx, "acme", time.Now()); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("ListIdleSessions err = %v, want ErrCodeStoreClosed", err)
	}
}

func TestInteractiveSessionService_LifecycleBrokerMergeGrantsAndEvents(t *testing.T) {
	ctx := context.Background()
	clk := &serviceTestClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	st := openServiceStoreWithClock(t, clk.Now)
	seedInteractiveSessionTenants(t, st, domain.Tenant{ID: "acme"})

	svc := service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{
		Store: st,
	})
	if !svc.HasSystemStore() {
		t.Fatal("expected HasSystemStore() == true when *store.Store is provided")
	}

	// 1. Create pending session before lease start.
	created, err := svc.CreateSession(ctx, "acme", domain.Session{
		ID:                 "isess-life-1",
		Mode:               domain.SessionModeInteractive,
		OwnerPrincipal:     "user:alice",
		OwnerKey:           "proxy:alice",
		OwnerGroups:        []string{"eng"},
		Profile:            "standard",
		WorkClass:          "autonomous-feature",
		Status:             domain.SessionStatusCreating,
		WorkspaceURI:       "git://acme/repo",
		Model:              "openai/gpt-5",
		Provider:           "openai",
		Backend:            "",
		ACPSessionID:       "isess-life-1",
		IdleTimeoutSeconds: 300,
		Metadata:           map[string]any{"origin": "unit"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if created.Status != domain.SessionStatusCreating {
		t.Fatalf("created status = %q, want creating", created.Status)
	}

	// 2. Simulate an in-flight worker broker callback arriving BEFORE FinalizeSessionStart.
	cbOut, err := svc.RecordBrokerCallback(ctx, "acme", "isess-life-1", service.BrokerCallbackInput{
		BrokerURL:      "http://127.0.0.1:8123/s1",
		WorkerID:       "worker-fast-1",
		SandboxID:      "sb-fast-1",
		Backend:        "smolvm",
		HasViewerToken: true,
		WorkstreamID:   "ws-42",
	})
	if err != nil {
		t.Fatalf("RecordBrokerCallback: %v", err)
	}
	if cbOut.ClearViewerToken || cbOut.Session.WorkerID != "worker-fast-1" {
		t.Fatalf("unexpected broker callback outcome: %+v", cbOut)
	}
	if cbOut.Session.Metadata["viewer_token_configured"] != true {
		t.Fatalf("expected viewer_token_configured metadata flag, got %+v", cbOut.Session.Metadata)
	}

	// 3. FinalizeSessionStart must preserve worker-registered BrokerURL/WorkerID/SandboxID/Backend.
	finalized, stateEv, err := svc.FinalizeSessionStart(ctx, "acme", "isess-life-1", service.SessionStartFinalizeInput{
		BaseMetadata: map[string]any{"origin": "unit"},
		WarmPool:     true,
		Backend:      "gvisor",
		WorkerID:     "worker-default",
		HatchetRunID: "run-123",
		SandboxID:    "sb-default",
		BrokerURL:    "http://127.0.0.1:9999/default",
		SessionMode:  "interactive",
	})
	if err != nil {
		t.Fatalf("FinalizeSessionStart: %v", err)
	}
	if finalized.Status != domain.SessionStatusRunning ||
		finalized.WorkerID != "worker-fast-1" ||
		finalized.SandboxID != "sb-fast-1" ||
		finalized.BrokerURL != "http://127.0.0.1:8123/s1" ||
		finalized.Backend != "smolvm" ||
		finalized.HatchetRunID != "run-123" ||
		finalized.Metadata["warm_pool"] != true {
		t.Fatalf("FinalizeSessionStart clobbered callback fields: %+v", finalized)
	}
	if stateEv.EventType != "state" || stateEv.Seq == 0 {
		t.Fatalf("expected persisted state event, got %+v", stateEv)
	}

	// 4. Grants: record one active and one already-expired grant; verify ListActiveGrants filters cleanly.
	grantOut, err := svc.RecordGrant(ctx, "acme", service.RecordSessionGrantInput{
		SessionID:    "isess-life-1",
		ACPSessionID: finalized.ACPSessionID,
		GrantKind:    domain.SessionGrantPath,
		Target:       ".github/CODEOWNERS",
		GrantedBy:    "approver:carol",
		Reason:       "review",
		Now:          clk.Now(),
		ExpiresAt:    clk.Now().Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("RecordGrant: %v", err)
	}
	if len(grantOut.ActiveGrants) != 1 || grantOut.Event.EventType != "grant" {
		t.Fatalf("unexpected RecordGrant outcome: %+v", grantOut)
	}
	clk.Advance(10 * time.Minute)
	activeAfterExpiry, err := svc.ListActiveGrants(ctx, "acme", "isess-life-1", clk.Now())
	if err != nil || len(activeAfterExpiry) != 0 {
		t.Fatalf("ListActiveGrants after expiry = (%+v, %v), want empty", activeAfterExpiry, err)
	}

	// 5. Model + idle timeout updates and activity touch + event append.
	updModel, err := svc.UpdateSessionModel(ctx, "acme", "isess-life-1", "anthropic/claude-sonnet-4", "anthropic")
	if err != nil || updModel.Model != "anthropic/claude-sonnet-4" || updModel.Provider != "anthropic" {
		t.Fatalf("UpdateSessionModel = (%+v, %v)", updModel, err)
	}
	updIdle, err := svc.UpdateSessionIdleTimeout(ctx, "acme", "isess-life-1", 600)
	if err != nil || updIdle.IdleTimeoutSeconds != 600 {
		t.Fatalf("UpdateSessionIdleTimeout = (%+v, %v)", updIdle, err)
	}
	if _, err := svc.TouchActivity(ctx, "acme", "isess-life-1"); err != nil {
		t.Fatalf("TouchActivity: %v", err)
	}
	steerEv, err := svc.TouchActivityAndAppendEvent(ctx, "acme", "isess-life-1", "steer", map[string]any{"text": "focus"})
	if err != nil || steerEv.EventType != "steer" || steerEv.Seq <= grantOut.Event.Seq {
		t.Fatalf("TouchActivityAndAppendEvent = (%+v, %v)", steerEv, err)
	}

	// 6. Checkpoint -> Hibernate -> MarkResuming -> RevertHibernated -> RecordSessionResumed -> Stop -> Delete.
	hib, ckptEv, err := svc.RecordCheckpoint(ctx, "acme", "isess-life-1", service.SessionCheckpointInput{
		NextStatus:    domain.SessionStatusHibernated,
		CheckpointRef: "ckpt://acme/s1/v1",
		Hibernate:     true,
	})
	if err != nil || hib.Status != domain.SessionStatusHibernated || hib.SandboxID != "" || hib.BrokerURL != "" || ckptEv.EventType != "checkpoint" {
		t.Fatalf("RecordCheckpoint(hibernate) = (%+v, %+v, %v)", hib, ckptEv, err)
	}
	if err := svc.MarkSessionResuming(ctx, "acme", "isess-life-1"); err != nil {
		t.Fatalf("MarkSessionResuming: %v", err)
	}
	if err := svc.RevertSessionHibernated(ctx, "acme", "isess-life-1"); err != nil {
		t.Fatalf("RevertSessionHibernated: %v", err)
	}
	resumed, resEv, err := svc.RecordSessionResumed(ctx, "acme", "isess-life-1", service.SessionResumeInput{
		Backend:       "smolvm",
		WorkerID:      "worker-2",
		HatchetRunID:  "run-456",
		SandboxID:     "sb-2",
		BrokerURL:     "http://127.0.0.1:8124/s1",
		CheckpointRef: "ckpt://acme/s1/v1",
	})
	if err != nil || resumed.Status != domain.SessionStatusRunning || resumed.WorkerID != "worker-2" || resEv.EventType != "resumed" {
		t.Fatalf("RecordSessionResumed = (%+v, %+v, %v)", resumed, resEv, err)
	}

	// Broker callback transitioning to hibernated requests clearing viewer token.
	hibCB, err := svc.RecordBrokerCallback(ctx, "acme", "isess-life-1", service.BrokerCallbackInput{
		State:         "hibernated",
		CheckpointRef: "ckpt://acme/s1/v2",
		Reason:        "worker_evict",
	})
	if err != nil || !hibCB.ClearViewerToken || hibCB.Session.Status != domain.SessionStatusHibernated || hibCB.Session.BrokerURL != "" {
		t.Fatalf("RecordBrokerCallback(hibernated) = (%+v, %v)", hibCB, err)
	}

	stopped, endedEv, err := svc.RecordSessionStopped(ctx, "acme", "isess-life-1", "ckpt://acme/s1/v2", "done")
	if err != nil || stopped.Status != domain.SessionStatusStopped || endedEv.EventType != "ended" {
		t.Fatalf("RecordSessionStopped = (%+v, %+v, %v)", stopped, endedEv, err)
	}

	// Verify event history replay.
	events, err := svc.ListSessionEvents(ctx, "acme", "isess-life-1", 0, 100)
	if err != nil || len(events) < 6 {
		t.Fatalf("ListSessionEvents = (%d events, %v), want >= 6", len(events), err)
	}

	deleted, err := svc.DeleteSession(ctx, "acme", "isess-life-1")
	if err != nil || !deleted {
		t.Fatalf("DeleteSession = (%v, %v), want (true, nil)", deleted, err)
	}
	if _, err := svc.GetSession(ctx, "acme", "isess-life-1"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetSession after delete err = %v, want ErrCodeNotFound", err)
	}
}

func TestInteractiveSessionService_EscalationsSharedAndSeparateStores(t *testing.T) {
	ctx := context.Background()
	clk := &serviceTestClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	primary := openServiceStoreWithClock(t, clk.Now)
	secondary := openServiceStoreWithClock(t, clk.Now)
	seedInteractiveSessionTenants(t, primary, domain.Tenant{ID: "acme"})
	seedInteractiveSessionTenants(t, secondary, domain.Tenant{ID: "acme"})

	newSession := func(t *testing.T, svc *service.InteractiveSessionService, id domain.SessionID) {
		t.Helper()
		if _, err := svc.CreateSession(ctx, "acme", domain.Session{
			ID:             id,
			Mode:           domain.SessionModeInteractive,
			OwnerPrincipal: "user:alice",
			OwnerKey:       "proxy:alice",
			Profile:        "standard",
			Status:         domain.SessionStatusRunning,
			WorkspaceURI:   "git://acme/repo",
			ACPSessionID:   id.String(),
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", id, err)
		}
	}

	// Shared store: escalation event + AttentionItem in same transaction.
	sharedSvc := service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{Store: primary})
	newSession(t, sharedSvc, "isess-esc-shared")
	sharedOut, err := sharedSvc.RecordEscalation(ctx, "acme", "isess-esc-shared", service.SessionEscalationInput{
		Kind:         "permission",
		Source:       "acp-broker",
		Severity:     domain.SeverityHigh,
		Title:        "Needs approval",
		Message:      "Edit protected path",
		DecisionMode: domain.DecisionModeRuntimeHITL,
	})
	if err != nil || sharedOut.AttentionItemID == "" || sharedOut.Deduplicated {
		t.Fatalf("shared RecordEscalation = (%+v, %v)", sharedOut, err)
	}

	// Separate escalation store: event in primary, AttentionItem in secondary.
	splitSvc := service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{
		Store:       primary,
		Escalations: secondary,
	})
	newSession(t, splitSvc, "isess-esc-split")
	splitOut, err := splitSvc.RecordEscalation(ctx, "acme", "isess-esc-split", service.SessionEscalationInput{
		Kind:         "escalation",
		Source:       "worker-daemon",
		Severity:     domain.SeverityMedium,
		Title:        "Needs help",
		Message:      "Blocked on external API",
		DecisionMode: domain.DecisionModeRuntimeHITL,
	})
	if err != nil || splitOut.AttentionItemID == "" {
		t.Fatalf("split RecordEscalation = (%+v, %v)", splitOut, err)
	}
	var foundInSecondary bool
	if err := secondary.Read(ctx, "acme", func(repos store.Repos) error {
		items, listErr := repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{})
		if listErr != nil {
			return listErr
		}
		for _, item := range items {
			if item.ID == splitOut.AttentionItemID {
				foundInSecondary = true
			}
		}
		return nil
	}); err != nil || !foundInSecondary {
		t.Fatalf("expected attention item %q in secondary store (found=%v, err=%v)", splitOut.AttentionItemID, foundInSecondary, err)
	}
}

func TestInteractiveSessionService_IdleReaperCrossTenantIsolationAndRace(t *testing.T) {
	ctx := context.Background()
	clk := &serviceTestClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	st := openServiceStoreWithClock(t, clk.Now)
	seedInteractiveSessionTenants(t, st,
		domain.Tenant{ID: "acme", Status: domain.TenantStatusActive},
		domain.Tenant{ID: "beta", Status: domain.TenantStatusActive},
		domain.Tenant{ID: "frozen", Status: domain.TenantStatusSuspended},
	)

	svc := service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{Store: st})

	activeTenants, err := svc.ListActiveTenantIDs(ctx)
	if err != nil {
		t.Fatalf("ListActiveTenantIDs: %v", err)
	}
	if !slices.Contains(activeTenants, domain.TenantID("acme")) ||
		!slices.Contains(activeTenants, domain.TenantID("beta")) ||
		slices.Contains(activeTenants, domain.TenantID("frozen")) {
		t.Fatalf("unexpected active tenants: %v", activeTenants)
	}

	// Create running sessions in acme and beta.
	for _, tc := range []struct {
		tid domain.TenantID
		sid domain.SessionID
		ttl int
	}{
		{"acme", "isess-acme-idle", 60},
		{"beta", "isess-beta-active", 3600},
	} {
		if _, err := svc.CreateSession(ctx, tc.tid, domain.Session{
			ID:                 tc.sid,
			Mode:               domain.SessionModeInteractive,
			OwnerPrincipal:     "user:op",
			OwnerKey:           "proxy:op",
			Profile:            "standard",
			Status:             domain.SessionStatusRunning,
			WorkspaceURI:       "git://org/repo",
			ACPSessionID:       tc.sid.String(),
			IdleTimeoutSeconds: tc.ttl,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", tc.sid, err)
		}
	}

	// Cross-tenant isolation: beta cannot read or delete acme's session.
	if _, err := svc.GetSession(ctx, "beta", "isess-acme-idle"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("cross-tenant GetSession err = %v, want ErrCodeNotFound", err)
	}
	if list, err := svc.ListSessions(ctx, "beta", store.InteractiveSessionFilter{}); err != nil || len(list) != 1 || list[0].ID != "isess-beta-active" {
		t.Fatalf("ListSessions(beta) = (%+v, %v), want only isess-beta-active", list, err)
	}

	// Advance clock by 5 minutes: only acme's 60s-TTL session should be idle.
	clk.Advance(5 * time.Minute)
	acmeIdle, err := svc.ListIdleSessions(ctx, "acme", clk.Now())
	if err != nil || len(acmeIdle) != 1 || acmeIdle[0].ID != "isess-acme-idle" {
		t.Fatalf("ListIdleSessions(acme) = (%+v, %v), want [isess-acme-idle]", acmeIdle, err)
	}
	betaIdle, err := svc.ListIdleSessions(ctx, "beta", clk.Now())
	if err != nil || len(betaIdle) != 0 {
		t.Fatalf("ListIdleSessions(beta) = (%+v, %v), want empty", betaIdle, err)
	}

	// Hibernate idle session and verify state + event.
	hib, hibEv, err := svc.RecordIdleHibernated(ctx, "acme", "isess-acme-idle", "ckpt://acme/idle/1")
	if err != nil || hib.Status != domain.SessionStatusHibernated || hib.CheckpointRef != "ckpt://acme/idle/1" || hibEv.EventType != "hibernated" {
		t.Fatalf("RecordIdleHibernated = (%+v, %+v, %v)", hib, hibEv, err)
	}

	// Concurrent event appends and reads under -race.
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			if _, err := svc.AppendSessionEvent(ctx, "beta", "isess-beta-active", "update", map[string]any{"ok": true}); err != nil {
				t.Errorf("concurrent AppendSessionEvent: %v", err)
			}
			if _, err := svc.ListSessionEvents(ctx, "beta", "isess-beta-active", 0, 50); err != nil {
				t.Errorf("concurrent ListSessionEvents: %v", err)
			}
		})
	}
	wg.Wait()
}

type spyNaiveTenantTxRunner struct {
	mu    sync.Mutex
	calls int
}

func (r *spyNaiveTenantTxRunner) Read(_ context.Context, _ domain.TenantID, _ func(store.Repos) error) error {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	return nil
}

func (r *spyNaiveTenantTxRunner) WithTx(_ context.Context, _ domain.TenantID, _ func(store.Repos) error) error {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	return nil
}

func (r *spyNaiveTenantTxRunner) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestInteractiveSessionService_InvalidTenantIDFailsClosedBeforeTx(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	runner := &spyNaiveTenantTxRunner{}
	escRunner := &spyNaiveTenantTxRunner{}
	svc := service.NewInteractiveSessionService(service.InteractiveSessionServiceConfig{
		Store:       runner,
		Escalations: escRunner,
	})

	for _, badTID := range []domain.TenantID{"", "   ", "../evil", "bad tenant"} {
		check := func(name string, err error) {
			t.Helper()
			if !domain.IsCode(err, domain.ErrCodeValidation) {
				t.Errorf("%s(%q) err = %v, want ErrCodeValidation", name, badTID, err)
			}
		}

		_, err := svc.GetSession(ctx, badTID, "isess-1")
		check("GetSession", err)
		_, err = svc.ListSessions(ctx, badTID, store.InteractiveSessionFilter{})
		check("ListSessions", err)
		_, err = svc.CreateSession(ctx, badTID, domain.Session{ID: "isess-1"})
		check("CreateSession", err)
		_, err = svc.DeleteSession(ctx, badTID, "isess-1")
		check("DeleteSession", err)
		_, _, err = svc.FinalizeSessionStart(ctx, badTID, "isess-1", service.SessionStartFinalizeInput{})
		check("FinalizeSessionStart", err)
		_, _, err = svc.RecordCheckpoint(ctx, badTID, "isess-1", service.SessionCheckpointInput{})
		check("RecordCheckpoint", err)
		check("MarkSessionResuming", svc.MarkSessionResuming(ctx, badTID, "isess-1"))
		check("RevertSessionHibernated", svc.RevertSessionHibernated(ctx, badTID, "isess-1"))
		_, _, err = svc.RecordSessionResumed(ctx, badTID, "isess-1", service.SessionResumeInput{})
		check("RecordSessionResumed", err)
		_, _, err = svc.RecordSessionStopped(ctx, badTID, "isess-1", "", "done")
		check("RecordSessionStopped", err)
		_, err = svc.TouchActivity(ctx, badTID, "isess-1")
		check("TouchActivity", err)
		_, err = svc.TouchActivityAndAppendEvent(ctx, badTID, "isess-1", "steer", nil)
		check("TouchActivityAndAppendEvent", err)
		_, err = svc.RecordBrokerCallback(ctx, badTID, "isess-1", service.BrokerCallbackInput{})
		check("RecordBrokerCallback", err)
		_, err = svc.RecordGrant(ctx, badTID, service.RecordSessionGrantInput{SessionID: "isess-1"})
		check("RecordGrant", err)
		_, err = svc.ListActiveGrants(ctx, badTID, "isess-1", now)
		check("ListActiveGrants", err)
		_, err = svc.UpdateSessionModel(ctx, badTID, "isess-1", "m", "p")
		check("UpdateSessionModel", err)
		_, err = svc.UpdateSessionIdleTimeout(ctx, badTID, "isess-1", 60)
		check("UpdateSessionIdleTimeout", err)
		_, err = svc.AppendSessionEvent(ctx, badTID, "isess-1", "update", nil)
		check("AppendSessionEvent", err)
		_, err = svc.ListSessionEvents(ctx, badTID, "isess-1", 0, 10)
		check("ListSessionEvents", err)
		_, err = svc.RecordEscalation(ctx, badTID, "isess-1", service.SessionEscalationInput{})
		check("RecordEscalation", err)
		_, err = svc.ListIdleSessions(ctx, badTID, now)
		check("ListIdleSessions", err)
		_, _, err = svc.RecordIdleHibernated(ctx, badTID, "isess-1", "ckpt://1")
		check("RecordIdleHibernated", err)
	}

	if got := runner.count(); got != 0 {
		t.Fatalf("naive Store TenantTxRunner was called %d times on invalid TenantID, want 0", got)
	}
	if got := escRunner.count(); got != 0 {
		t.Fatalf("naive Escalations TenantTxRunner was called %d times on invalid TenantID, want 0", got)
	}
}

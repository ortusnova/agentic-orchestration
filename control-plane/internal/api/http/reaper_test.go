package apihttp

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

type failingCheckpointHatchet struct {
	*LocalHatchetLeaseClient
	failSessionID string
}

func (f *failingCheckpointHatchet) CheckpointLease(ctx context.Context, sessionID, hatchetRunID string, hibernate bool) (CheckpointResult, error) {
	if sessionID == f.failSessionID {
		return CheckpointResult{}, errors.New("hatchet checkpoint timeout for " + sessionID)
	}
	return f.LocalHatchetLeaseClient.CheckpointLease(ctx, sessionID, hatchetRunID, hibernate)
}

func TestIdleSessionReaperLogsErrorsAndContinuesSweep(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC))
	hatchet := &failingCheckpointHatchet{
		LocalHatchetLeaseClient: NewLocalHatchetLeaseClient(),
		failSessionID:           "isess-fail-1",
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	mgr, _, _ := openTestInteractiveManager(t, clk, hatchet)
	mgr.log = logger

	ctx := context.Background()
	alice := testOperatorAlice()

	timeout60 := 60
	timeout600 := 600
	if _, err := mgr.Create(ctx, alice, CreateSessionRequest{
		SessionID:          "isess-fail-1",
		Profile:            "standard",
		WorkspaceURI:       "scratch://alice",
		IdleTimeoutSeconds: &timeout60,
	}); err != nil {
		t.Fatalf("Create fail session: %v", err)
	}
	if _, err := mgr.Create(ctx, alice, CreateSessionRequest{
		SessionID:          "isess-ok-2",
		Profile:            "standard",
		WorkspaceURI:       "scratch://alice",
		IdleTimeoutSeconds: &timeout60,
	}); err != nil {
		t.Fatalf("Create ok session: %v", err)
	}
	if _, err := mgr.Create(ctx, alice, CreateSessionRequest{
		SessionID:          "isess-active-3",
		Profile:            "standard",
		WorkspaceURI:       "scratch://alice",
		IdleTimeoutSeconds: &timeout600,
	}); err != nil {
		t.Fatalf("Create active session: %v", err)
	}

	// Advance clock 120s: first two are idle (>60s), third is still active (<600s).
	clk.Advance(120 * time.Second)

	reaper, err := NewIdleSessionReaper(IdleSessionReaperConfig{
		Manager:  mgr,
		Interval: 10 * time.Millisecond,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("NewIdleSessionReaper: %v", err)
	}

	res := reaper.SweepOnce(authtest.ContextWithTenantID(ctx, testTenantID))
	if res.ListError != nil {
		t.Fatalf("unexpected ListError: %v", res.ListError)
	}
	if len(res.Hibernated) != 1 || res.Hibernated[0] != "isess-ok-2" {
		t.Fatalf("expected [isess-ok-2] hibernated, got %+v", res.Hibernated)
	}
	if len(res.Errors) != 1 || res.Errors["isess-fail-1"] == nil {
		t.Fatalf("expected error recorded for isess-fail-1, got %+v", res.Errors)
	}

	// Verify actual error & session_id were logged cleanly (fixing Python's logging bug).
	logs := logBuf.String()
	if !strings.Contains(logs, "isess-fail-1") || !strings.Contains(logs, "hatchet checkpoint timeout") {
		t.Fatalf("expected error log to include session_id and actual error, got:\n%s", logs)
	}

	// Verify DB state of all three sessions.
	sFail, _ := mgr.Get(ctx, alice, "isess-fail-1")
	sOK, _ := mgr.Get(ctx, alice, "isess-ok-2")
	sActive, _ := mgr.Get(ctx, alice, "isess-active-3")
	if sFail.Status != string(domain.SessionStatusRunning) {
		t.Fatalf("expected failed session to remain running, got %q", sFail.Status)
	}
	if sOK.Status != string(domain.SessionStatusHibernated) {
		t.Fatalf("expected idle session isess-ok-2 to be hibernated, got %q", sOK.Status)
	}
	if sActive.Status != string(domain.SessionStatusRunning) {
		t.Fatalf("expected active session isess-active-3 to stay running, got %q", sActive.Status)
	}
}

func TestIdleSessionReaperRunAndGracefulShutdown(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC))
	mgr, _, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	ctx := context.Background()
	alice := testOperatorAlice()

	timeout30 := 30
	if _, err := mgr.Create(ctx, alice, CreateSessionRequest{
		SessionID:          "isess-periodic-1",
		Profile:            "standard",
		WorkspaceURI:       "scratch://alice",
		IdleTimeoutSeconds: &timeout30,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	clk.Advance(60 * time.Second)

	reaper, err := NewIdleSessionReaper(IdleSessionReaperConfig{
		Manager:  mgr,
		Interval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewIdleSessionReaper: %v", err)
	}

	runCtx, cancel := context.WithCancel(authtest.ContextWithTenantID(ctx, testTenantID))
	done := make(chan error, 1)
	go func() {
		done <- reaper.Run(runCtx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s, gerr := mgr.Get(ctx, alice, "isess-periodic-1")
		if gerr == nil && s.Status == string(domain.SessionStatusHibernated) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("expected nil on graceful reaper shutdown, got %v", err)
	}

	s, err := mgr.Get(ctx, alice, "isess-periodic-1")
	if err != nil || s.Status != string(domain.SessionStatusHibernated) {
		t.Fatalf("expected session hibernated by periodic reaper, got %+v (%v)", s, err)
	}
}

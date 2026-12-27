package apihttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestEscalationEmitter_RetryBackoffAndDedup(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	st, err := store.Open(ctx, store.Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	var hits atomic.Int32
	var seenTitle, seenPriority, seenAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		seenTitle = r.Header.Get("Title")
		seenPriority = r.Header.Get("Priority")
		seenAuth = r.Header.Get("Authorization")
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	backend, err := NewNtfyEscalationBackend(srv.URL+"/alerts", "ntfy-secret", nil)
	if err != nil {
		t.Fatalf("NewNtfyEscalationBackend: %v", err)
	}
	var sleeps []time.Duration
	emitter, err := NewEscalationEmitter(EscalationEmitterConfig{
		Backend:     backend,
		Store:       st,
		HTTPClient:  srv.Client(),
		MaxRetries:  3,
		BackoffBase: 100 * time.Millisecond,
		BackoffMax:  500 * time.Millisecond,
		DedupTTL:    10 * time.Minute,
		Now:         func() time.Time { return now },
		Sleep: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewEscalationEmitter: %v", err)
	}

	esc := domain.Escalation{
		ID:       "inc-1",
		Kind:     domain.AttentionKindIncidentBrief,
		Status:   domain.AttentionStatusPending,
		Severity: domain.SeverityCritical,
		Title:    "Cluster degraded",
		Summary:  "Worker pool unavailable",
		DedupKey: "incident:cluster-degraded",
	}

	ctx = authtest.ContextWithTenantID(ctx, testTenantID)

	// 1. Retries twice on 503 with exponential backoff (100ms, 200ms) and succeeds on attempt 3.
	res := emitter.Emit(ctx, esc, "created")
	if !res.Sent || res.Attempts != 3 || res.StatusCode == nil || *res.StatusCode != http.StatusOK {
		t.Fatalf("unexpected emit result: %+v", res)
	}
	if len(sleeps) != 2 || sleeps[0] != 100*time.Millisecond || sleeps[1] != 200*time.Millisecond {
		t.Fatalf("unexpected backoff sleeps: %v", sleeps)
	}
	if seenPriority != "urgent" || seenAuth != "Bearer ntfy-secret" || seenTitle == "" {
		t.Fatalf("unexpected ntfy headers: title=%q prio=%q auth=%q", seenTitle, seenPriority, seenAuth)
	}

	// 2. Duplicate emit within TTL is suppressed without hitting server.
	res2 := emitter.Emit(ctx, esc, "created")
	if res2.Sent || !res2.Deduplicated || hits.Load() != 3 {
		t.Fatalf("expected deduplicated emit: res=%+v hits=%d", res2, hits.Load())
	}

	// 3. Store-backed dedup suppresses a fresh emitter instance when an earlier
	// attention_item with the same dedup_key already exists within TTL.
	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		_, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:       "inc-1",
			Kind:     domain.AttentionKindIncidentBrief,
			Severity: domain.SeverityCritical,
			Title:    "Cluster degraded",
			DedupKey: "incident:cluster-degraded",
		})
		return err
	}); err != nil {
		t.Fatalf("CreateAttentionItem: %v", err)
	}
	freshEmitter, err := NewEscalationEmitter(EscalationEmitterConfig{
		Backend:    backend,
		Store:      st,
		HTTPClient: srv.Client(),
		DedupTTL:   10 * time.Minute,
		Now:        func() time.Time { return now.Add(2 * time.Minute) },
	})
	if err != nil {
		t.Fatalf("fresh NewEscalationEmitter: %v", err)
	}
	esc2 := esc
	esc2.ID = "inc-2"
	res3 := freshEmitter.Emit(ctx, esc2, "created")
	if res3.Sent || !res3.Deduplicated || hits.Load() != 3 {
		t.Fatalf("expected store-backed dedup on fresh emitter: res=%+v hits=%d", res3, hits.Load())
	}

	// 4. Non-prod release_promotion is strictly suppressed.
	nonProd := domain.Escalation{
		ID:          "rel-staging",
		Kind:        domain.AttentionKindReleasePromotion,
		Status:      domain.AttentionStatusPending,
		Severity:    domain.SeverityHigh,
		Title:       "Staging deploy",
		Environment: "staging",
	}
	res4 := freshEmitter.Emit(ctx, nonProd, "created")
	if res4.Sent || res4.Reason != "not_prod_promotion" {
		t.Fatalf("expected non-prod suppression, got %+v", res4)
	}
}

func TestEscalationBackends_WebhookAndPushover(t *testing.T) {
	wh, err := BuildEscalationBackend(EscalationBackendConfig{
		Kind:  "webhook",
		URL:   "https://hooks.example.test/ao",
		Token: "tok-1",
	})
	if err != nil {
		t.Fatalf("BuildEscalationBackend webhook: %v", err)
	}
	post, err := wh.Prepare(domain.Escalation{
		ID:       "gate-1",
		Kind:     domain.AttentionKindHITLGate,
		Severity: domain.SeverityHigh,
		Title:    "Approve arch boundary",
	}, "hitl_gate:gate-1")
	if err != nil {
		t.Fatalf("webhook Prepare: %v", err)
	}
	if post.Headers["Authorization"] != "Bearer tok-1" || post.Headers["X-AO-Dedup-Key"] != "hitl_gate:gate-1" {
		t.Fatalf("unexpected webhook headers: %+v", post.Headers)
	}

	po, err := BuildEscalationBackend(EscalationBackendConfig{
		Kind:  "pushover",
		Token: "app-tok",
		User:  "usr-key",
	})
	if err != nil {
		t.Fatalf("BuildEscalationBackend pushover: %v", err)
	}
	poPost, err := po.Prepare(domain.Escalation{
		ID:       "esc-1",
		Kind:     domain.AttentionKindEscalation,
		Severity: domain.SeverityMedium,
		Title:    "Needs operator",
	}, "escalation:esc-1")
	if err != nil {
		t.Fatalf("pushover Prepare: %v", err)
	}
	if poPost.URL != PushoverAPIURL || poPost.ContentType != "application/x-www-form-urlencoded" {
		t.Fatalf("unexpected pushover post: %+v", poPost)
	}
}

func TestEscalationEmitter_ConcurrentTenantsDoNotStallOnSlowWebhook(t *testing.T) {
	ctx := context.Background()
	tenantABlocked := make(chan struct{})
	releaseTenantA := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-AO-Dedup-Key") == "slow-key" {
			close(tenantABlocked)
			<-releaseTenantA
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	backend, err := BuildEscalationBackend(EscalationBackendConfig{
		Kind: "webhook",
		URL:  srv.URL + "/hook",
	})
	if err != nil {
		t.Fatalf("BuildEscalationBackend: %v", err)
	}
	emitter, err := NewEscalationEmitter(EscalationEmitterConfig{
		Backend:    backend,
		HTTPClient: srv.Client(),
		MaxRetries: 0,
	})
	if err != nil {
		t.Fatalf("NewEscalationEmitter: %v", err)
	}

	escA := domain.Escalation{
		ID:       "esc-a",
		Kind:     domain.AttentionKindIncidentBrief,
		Status:   domain.AttentionStatusPending,
		Severity: domain.SeverityCritical,
		Title:    "Slow tenant A",
		DedupKey: "slow-key",
	}
	escB := domain.Escalation{
		ID:       "esc-b",
		Kind:     domain.AttentionKindIncidentBrief,
		Status:   domain.AttentionStatusPending,
		Severity: domain.SeverityCritical,
		Title:    "Fast tenant B",
		DedupKey: "fast-key",
	}

	doneA := make(chan EmitResult, 1)
	go func() {
		doneA <- emitter.Emit(authtest.ContextWithTenantID(ctx, "tenant-a"), escA, "created")
	}()

	select {
	case <-tenantABlocked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for tenant A webhook to enter handler")
	}

	// Tenant B must complete immediately while Tenant A's webhook is still blocked.
	doneB := make(chan EmitResult, 1)
	go func() {
		doneB <- emitter.Emit(authtest.ContextWithTenantID(ctx, "tenant-b"), escB, "created")
	}()

	select {
	case resB := <-doneB:
		if !resB.Sent {
			t.Fatalf("expected tenant B escalation to succeed concurrently, got %+v", resB)
		}
	case <-time.After(2 * time.Second):
		close(releaseTenantA)
		t.Fatal("tenant B escalation stalled behind tenant A webhook (mutex held during I/O)")
	}

	close(releaseTenantA)
	resA := <-doneA
	if !resA.Sent {
		t.Fatalf("expected tenant A escalation to succeed after release, got %+v", resA)
	}
}

func TestEscalationEmitter_SSRFAndRedirectBlocked(t *testing.T) {
	ctx := context.Background()
	var redirectTargetHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/target", http.StatusFound)
			return
		}
		redirectTargetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	esc := domain.Escalation{
		ID:       "esc-ssrf",
		Kind:     domain.AttentionKindIncidentBrief,
		Status:   domain.AttentionStatusPending,
		Severity: domain.SeverityCritical,
		Title:    "SSRF test",
		DedupKey: "ssrf-test",
	}

	t.Run("default client blocks loopback SSRF", func(t *testing.T) {
		backend, err := BuildEscalationBackend(EscalationBackendConfig{
			Kind: "webhook",
			URL:  srv.URL + "/target",
		})
		if err != nil {
			t.Fatalf("BuildEscalationBackend: %v", err)
		}
		emitter, err := NewEscalationEmitter(EscalationEmitterConfig{
			Backend:    backend,
			MaxRetries: 0,
		})
		if err != nil {
			t.Fatalf("NewEscalationEmitter: %v", err)
		}
		res := emitter.Emit(ctx, esc, "created")
		if res.Sent {
			t.Fatalf("expected default SSRF-guarded client to block loopback webhook, got %+v", res)
		}
		if redirectTargetHits.Load() != 0 {
			t.Fatalf("loopback server was contacted despite SSRF dial filter: hits=%d", redirectTargetHits.Load())
		}
	})

	t.Run("injected client blocks HTTP redirects", func(t *testing.T) {
		backend, err := BuildEscalationBackend(EscalationBackendConfig{
			Kind: "webhook",
			URL:  srv.URL + "/redirect",
		})
		if err != nil {
			t.Fatalf("BuildEscalationBackend: %v", err)
		}
		emitter, err := NewEscalationEmitter(EscalationEmitterConfig{
			Backend:    backend,
			HTTPClient: srv.Client(),
			MaxRetries: 0,
		})
		if err != nil {
			t.Fatalf("NewEscalationEmitter: %v", err)
		}
		res := emitter.Emit(ctx, esc, "created")
		if res.Sent {
			t.Fatalf("expected redirect to be blocked, got %+v", res)
		}
		if redirectTargetHits.Load() != 0 {
			t.Fatalf("redirect target was contacted despite CheckRedirect block: hits=%d", redirectTargetHits.Load())
		}
	})
}

func TestEscalationEmitter_ConcurrentSameKeySingleFlightWhileOtherTenantProceeds(t *testing.T) {
	ctx := context.Background()
	var dupHits atomic.Int32
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-AO-Dedup-Key") == "same-key" {
			if dupHits.Add(1) == 1 {
				close(firstEntered)
				<-releaseFirst
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	backend, err := BuildEscalationBackend(EscalationBackendConfig{
		Kind: "webhook",
		URL:  srv.URL + "/hook",
	})
	if err != nil {
		t.Fatalf("BuildEscalationBackend: %v", err)
	}
	emitter, err := NewEscalationEmitter(EscalationEmitterConfig{
		Backend:    backend,
		HTTPClient: srv.Client(),
		MaxRetries: 0,
		DedupTTL:   10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewEscalationEmitter: %v", err)
	}

	escSame := domain.Escalation{
		ID:       "esc-dup",
		Kind:     domain.AttentionKindIncidentBrief,
		Status:   domain.AttentionStatusPending,
		Severity: domain.SeverityCritical,
		Title:    "Duplicate key test",
		DedupKey: "same-key",
	}
	escOther := domain.Escalation{
		ID:       "esc-other",
		Kind:     domain.AttentionKindIncidentBrief,
		Status:   domain.AttentionStatusPending,
		Severity: domain.SeverityCritical,
		Title:    "Other tenant test",
		DedupKey: "other-key",
	}

	res1Ch := make(chan EmitResult, 1)
	go func() {
		res1Ch <- emitter.Emit(authtest.ContextWithTenantID(ctx, "tenant-a"), escSame, "created")
	}()

	select {
	case <-firstEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first emit to reach webhook")
	}

	// Start a second concurrent emit for the exact same (tenant-a, same-key);
	// it must wait on inFlight rather than sending a duplicate webhook.
	res2Ch := make(chan EmitResult, 1)
	go func() {
		res2Ch <- emitter.Emit(authtest.ContextWithTenantID(ctx, "tenant-a"), escSame, "created")
	}()

	// Meanwhile, tenant-b with a different key must proceed without stalling.
	resOtherCh := make(chan EmitResult, 1)
	go func() {
		resOtherCh <- emitter.Emit(authtest.ContextWithTenantID(ctx, "tenant-b"), escOther, "created")
	}()
	select {
	case resOther := <-resOtherCh:
		if !resOther.Sent {
			t.Fatalf("expected other tenant emit to succeed concurrently, got %+v", resOther)
		}
	case <-time.After(2 * time.Second):
		close(releaseFirst)
		t.Fatal("other tenant emit stalled while tenant-a key was in flight")
	}

	close(releaseFirst)
	r1 := <-res1Ch
	r2 := <-res2Ch

	if got := dupHits.Load(); got != 1 {
		t.Fatalf("same-key webhook hits = %d, want exactly 1 (r1=%+v r2=%+v)", got, r1, r2)
	}
	oneSentOneDedup := (r1.Sent && r2.Deduplicated) || (r2.Sent && r1.Deduplicated)
	if !oneSentOneDedup {
		t.Fatalf("expected one Sent and one Deduplicated, got r1=%+v r2=%+v", r1, r2)
	}
}

package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

type fakeForgeClient struct {
	kind       domain.ForgeKind
	pulls      map[string][]ForgePR
	commits    map[string]string
	pullErr    error
	commitErr  error
	sinceSeen  []string
	commitSeen []string
}

func (f *fakeForgeClient) Kind() domain.ForgeKind { return f.kind }

func (f *fakeForgeClient) PullsSince(_ context.Context, repo, since string) ([]ForgePR, error) {
	f.sinceSeen = append(f.sinceSeen, since)
	if f.pullErr != nil {
		return nil, f.pullErr
	}
	return append([]ForgePR(nil), f.pulls[repo]...), nil
}

func (f *fakeForgeClient) CommitMessage(_ context.Context, _ string, sha string) (string, error) {
	f.commitSeen = append(f.commitSeen, sha)
	if f.commitErr != nil {
		return "", f.commitErr
	}
	return f.commits[sha], nil
}

func openTestForgeStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), store.Config{
		Now: func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)
	return st
}

func TestForgeSync_WebhookVerificationAndDedup(t *testing.T) {
	st := openTestForgeStore(t)
	const secret = "webhook-hmac-secret-test"
	var changedKeys []string

	svc, err := NewForgeSyncService(ForgeSyncConfig{
		Store:         st,
		TenantID:      testTenantID,
		WebhookSecret: secret,
		ProjectForPlanKey: func(planKey, _ string) string {
			return "demo"
		},
		OnDeliveriesChanged: func(keys []string) {
			changedKeys = append(changedKeys, keys...)
		},
	})
	if err != nil {
		t.Fatalf("NewForgeSyncService: %v", err)
	}

	mux := http.NewServeMux()
	RegisterForgeSyncRoutes(mux, nil, svc)

	payload := []byte(`{
		"action": "closed",
		"repository": {"full_name": "ortusnova/factory"},
		"pull_request": {
			"number": 42,
			"title": "feat: add work ledger",
			"merged": true,
			"merged_at": "2026-06-01T11:00:00Z",
			"updated_at": "2026-06-01T11:00:05Z",
			"html_url": "https://github.com/ortusnova/factory/pull/42",
			"merge_commit_sha": "abc123def",
			"head": {"ref": "sortie/work-ledger--stories-api"},
			"body": "Implements story API."
		}
	}`)

	// 1. Missing signature -> 401.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(payload)))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing sig status = %d, want 401", rec.Code)
	}

	// 2. Bad signature -> 401.
	badReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(payload))
	badReq.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, badReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad sig status = %d, want 401", rec.Code)
	}

	// 3. Unknown forge path -> 404.
	unknownReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/gitlab", bytes.NewReader(payload))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, unknownReq)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown forge status = %d, want 404", rec.Code)
	}

	// 4. Valid GitHub webhook -> 202 Accepted and records delivery.
	okReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(payload))
	okReq.Header.Set("X-Hub-Signature-256", SignGitHubWebhook(secret, payload))
	okReq.Header.Set("X-GitHub-Event", "pull_request")
	okReq.Header.Set("X-GitHub-Delivery", "gh-deliv-1")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, okReq)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("valid webhook status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var res WebhookResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode webhook response: %v", err)
	}
	if res.Status != "recorded" || res.CreatedCount != 1 || res.Forge != domain.ForgeKindGitHub {
		t.Fatalf("unexpected webhook result: %+v", res)
	}
	if len(changedKeys) != 1 || changedKeys[0] != "work-ledger/stories-api" {
		t.Fatalf("changedKeys = %v, want [work-ledger/stories-api]", changedKeys)
	}

	// 5. Replay with identical delivery ID -> 200 duplicate.
	replayReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/forge", bytes.NewReader(payload))
	replayReq.Header.Set("X-Hub-Signature-256", SignGitHubWebhook(secret, payload))
	replayReq.Header.Set("X-GitHub-Event", "pull_request")
	replayReq.Header.Set("X-GitHub-Delivery", "gh-deliv-1")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, replayReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", rec.Code)
	}
	var replayRes WebhookResult
	if err := json.Unmarshal(rec.Body.Bytes(), &replayRes); err != nil {
		t.Fatalf("decode replay response: %v", err)
	}
	if !replayRes.Replayed || replayRes.Status != "duplicate" || replayRes.CreatedCount != 0 {
		t.Fatalf("unexpected replay result: %+v", replayRes)
	}

	// 6. Valid Forgejo webhook via trailer attribution.
	fjPayload := []byte(`{
		"action": "closed",
		"repository": {"full_name": "ortusnova/factory"},
		"pull_request": {
			"number": 43,
			"title": "feat: forgejo delivery",
			"merged": true,
			"merged_at": "2026-06-01T11:30:00Z",
			"updated_at": "2026-06-01T11:30:01Z",
			"html_url": "https://forge.example/ortusnova/factory/pulls/43",
			"head": {"ref": "feature/trailer-only"},
			"body": "Summary\n\nStory: work-ledger/forge-sync\n"
		}
	}`)
	fjReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/forge", bytes.NewReader(fjPayload))
	fjReq.Header.Set("X-Forgejo-Signature", SignForgejoWebhook(secret, fjPayload))
	fjReq.Header.Set("X-Forgejo-Event", "pull_request")
	fjReq.Header.Set("X-Forgejo-Delivery", "fj-deliv-1")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, fjReq)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("forgejo webhook status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var fjRes WebhookResult
	if err := json.Unmarshal(rec.Body.Bytes(), &fjRes); err != nil {
		t.Fatalf("decode forgejo response: %v", err)
	}
	if fjRes.Forge != domain.ForgeKindForgejo || fjRes.CreatedCount != 1 || fjRes.Recorded[0].Attribution != domain.AttributionTrailer {
		t.Fatalf("unexpected forgejo result: %+v", fjRes)
	}
}

// Regression test for the CRITICAL invariant:
// Webhooks MUST NEVER advance cursor_updated_at or last_pr_number. Only full
// poll loops advance the sync cursor so missed earlier webhooks are recovered.
func TestForgeSync_WebhookNeverAdvancesPollCursor(t *testing.T) {
	st := openTestForgeStore(t)
	const secret = "cursor-invariant-secret"
	repo := "ortusnova/factory"

	fake := &fakeForgeClient{
		kind: domain.ForgeKindGitHub,
		pulls: map[string][]ForgePR{
			repo: {
				{
					Number:     102,
					Title:      "Earlier missed PR",
					Merged:     true,
					MergedAt:   "2026-06-01T10:00:00Z",
					UpdatedAt:  "2026-06-01T10:00:00Z",
					HeadBranch: "sortie/alpha--s1",
				},
				{
					Number:     105,
					Title:      "Later webhook PR",
					Merged:     true,
					MergedAt:   "2026-06-01T11:00:00Z",
					UpdatedAt:  "2026-06-01T11:00:00Z",
					HeadBranch: "sortie/alpha--s2",
				},
			},
		},
	}

	svc, err := NewForgeSyncService(ForgeSyncConfig{
		Store:         st,
		TenantID:      testTenantID,
		Client:        fake,
		ForgeKind:     domain.ForgeKindGitHub,
		WebhookSecret: secret,
		Repositories:  []string{repo},
	})
	if err != nil {
		t.Fatalf("NewForgeSyncService: %v", err)
	}

	// Step A: Webhook arrives FIRST for PR #105 (while PR #102's webhook was dropped).
	wh105 := []byte(`{
		"action": "closed",
		"repository": {"full_name": "ortusnova/factory"},
		"pull_request": {
			"number": 105,
			"title": "Later webhook PR",
			"merged": true,
			"merged_at": "2026-06-01T11:00:00Z",
			"updated_at": "2026-06-01T11:00:00Z",
			"head": {"ref": "sortie/alpha--s2"}
		}
	}`)
	hdr := http.Header{
		"X-Hub-Signature-256": {SignGitHubWebhook(secret, wh105)},
		"X-GitHub-Event":      {"pull_request"},
		"X-GitHub-Delivery":   {"deliv-105"},
	}
	res, err := svc.HandleWebhook(context.Background(), wh105, hdr, "github")
	if err != nil || res.CreatedCount != 1 {
		t.Fatalf("HandleWebhook #105: res=%+v err=%v", res, err)
	}

	// Verify cursor_updated_at and last_pr_number stayed empty/zero after webhook!
	var stateAfterWH domain.ForgeSyncState
	err = st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var getErr error
		stateAfterWH, getErr = repos.Forge.GetForgeSyncState(context.Background(), domain.ForgeKindGitHub, repo)
		return getErr
	})
	if err != nil {
		t.Fatalf("GetForgeSyncState after webhook: %v", err)
	}
	if stateAfterWH.CursorUpdatedAt != "" || stateAfterWH.LastPRNumber != 0 {
		t.Fatalf("INVARIANT VIOLATION: webhook advanced cursor to (%q, %d), want (\"\", 0)",
			stateAfterWH.CursorUpdatedAt, stateAfterWH.LastPRNumber)
	}
	if stateAfterWH.LastDeliveryID != "deliv-105" || stateAfterWH.LastWebhookAt == nil {
		t.Fatalf("expected webhook receipt telemetry, got %+v", stateAfterWH)
	}

	// Step B: Full poll runs, scans from "" cursor, catches missed PR #102,
	// and NOW advances cursor to (2026-06-01T11:00:00Z, 105).
	pollRes, err := svc.PollRepository(context.Background(), repo, false)
	if err != nil {
		t.Fatalf("PollRepository #1: %v", err)
	}
	if pollRes.CreatedCount != 1 {
		t.Fatalf("poll #1 created_count = %d, want 1 (missed PR #102)", pollRes.CreatedCount)
	}
	var stateAfterPoll domain.ForgeSyncState
	err = st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var getErr error
		stateAfterPoll, getErr = repos.Forge.GetForgeSyncState(context.Background(), domain.ForgeKindGitHub, repo)
		return getErr
	})
	if err != nil {
		t.Fatalf("GetForgeSyncState after poll: %v", err)
	}
	if stateAfterPoll.CursorUpdatedAt != "2026-06-01T11:00:00Z" || stateAfterPoll.LastPRNumber != 105 {
		t.Fatalf("cursor after poll = (%q, %d), want (2026-06-01T11:00:00Z, 105)",
			stateAfterPoll.CursorUpdatedAt, stateAfterPoll.LastPRNumber)
	}

	// Step C: Another webhook arrives for PR #120 at 13:00 while PR #115 at 12:00 was missed.
	wh120 := []byte(`{
		"action": "closed",
		"repository": {"full_name": "ortusnova/factory"},
		"pull_request": {
			"number": 120,
			"title": "Newer webhook PR",
			"merged": true,
			"merged_at": "2026-06-01T13:00:00Z",
			"updated_at": "2026-06-01T13:00:00Z",
			"head": {"ref": "sortie/alpha--s4"}
		}
	}`)
	hdr2 := http.Header{
		"X-Hub-Signature-256": {SignGitHubWebhook(secret, wh120)},
		"X-GitHub-Event":      {"pull_request"},
		"X-GitHub-Delivery":   {"deliv-120"},
	}
	if _, err := svc.HandleWebhook(context.Background(), wh120, hdr2, "github"); err != nil {
		t.Fatalf("HandleWebhook #120: %v", err)
	}
	var stateAfterWH2 domain.ForgeSyncState
	err = st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var getErr error
		stateAfterWH2, getErr = repos.Forge.GetForgeSyncState(context.Background(), domain.ForgeKindGitHub, repo)
		return getErr
	})
	if err != nil {
		t.Fatalf("GetForgeSyncState after webhook #2: %v", err)
	}
	if stateAfterWH2.CursorUpdatedAt != "2026-06-01T11:00:00Z" || stateAfterWH2.LastPRNumber != 105 {
		t.Fatalf("INVARIANT VIOLATION: second webhook changed cursor to (%q, %d), want (2026-06-01T11:00:00Z, 105)",
			stateAfterWH2.CursorUpdatedAt, stateAfterWH2.LastPRNumber)
	}

	// Step D: Poll #2 recovers missed PR #115 at 12:00 and advances cursor to (13:00, 120).
	fake.pulls[repo] = append(fake.pulls[repo],
		ForgePR{Number: 115, Merged: true, MergedAt: "2026-06-01T12:00:00Z", UpdatedAt: "2026-06-01T12:00:00Z", HeadBranch: "sortie/alpha--s3"},
		ForgePR{Number: 120, Merged: true, MergedAt: "2026-06-01T13:00:00Z", UpdatedAt: "2026-06-01T13:00:00Z", HeadBranch: "sortie/alpha--s4"},
	)
	pollRes2, err := svc.PollRepository(context.Background(), repo, false)
	if err != nil {
		t.Fatalf("PollRepository #2: %v", err)
	}
	if pollRes2.CreatedCount != 1 {
		t.Fatalf("poll #2 created_count = %d, want 1 (missed PR #115)", pollRes2.CreatedCount)
	}
	var delivered map[string]struct{}
	err = st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var getErr error
		delivered, getErr = repos.Execution.DeliveredPlanKeys(context.Background(), "")
		return getErr
	})
	if err != nil {
		t.Fatalf("DeliveredPlanKeys: %v", err)
	}
	for _, want := range []string{"alpha/s1", "alpha/s2", "alpha/s3", "alpha/s4"} {
		if _, ok := delivered[want]; !ok {
			t.Errorf("missing delivered plan_key %q (got %v)", want, delivered)
		}
	}
}

func TestForgeSync_HTTPClientsAndSyncRoute(t *testing.T) {
	// Test GitHub HTTP client pagination, commit lookup, and POST /api/v1/forge/sync route.
	fakeGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/ortusnova/core/pulls":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":           10,
					"title":            "PR with commit trailer",
					"merged_at":        "2026-06-01T10:00:00Z",
					"updated_at":       "2026-06-01T10:00:00Z",
					"html_url":         "https://github.com/ortusnova/core/pull/10",
					"merge_commit_sha": "sha-10",
					"head":             map[string]any{"ref": "feat/custom"},
				},
			})
		case "/repos/ortusnova/core/commits/sha-10":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commit": map[string]any{"message": "Merge PR #10\n\nStory: core/ingest"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeGH.Close()

	ghClient, err := NewHTTPForgeClient(domain.ForgeKindGitHub, fakeGH.URL, "gh-tok", fakeGH.Client())
	if err != nil {
		t.Fatalf("NewHTTPForgeClient: %v", err)
	}
	st := openTestForgeStore(t)
	svc, err := NewForgeSyncService(ForgeSyncConfig{
		Store:        st,
		TenantID:     testTenantID,
		Client:       ghClient,
		Repositories: []string{"ortusnova/core"},
	})
	if err != nil {
		t.Fatalf("NewForgeSyncService: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Subject: "op1", Username: "op", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	mux := http.NewServeMux()
	RegisterForgeSyncRoutes(mux, auth, svc)

	// Unauthenticated POST /api/v1/forge/sync -> 401.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/forge/sync", http.NoBody))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth POST /api/v1/forge/sync = %d, want 401", rec.Code)
	}

	// Authenticated POST /api/v1/forge/sync -> 200 and records trailer delivery.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/forge/sync", http.NoBody)
	req.Header.Set("Authorization", "Bearer op-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("auth POST /api/v1/forge/sync = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Results   []PollResult        `json:"results"`
		SyncState []ForgeSyncStateDTO `json:"sync_state"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode sync response: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].CreatedCount != 1 || len(resp.SyncState) != 1 {
		t.Fatalf("unexpected sync response: %+v", resp)
	}
}

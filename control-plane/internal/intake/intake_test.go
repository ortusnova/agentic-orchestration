package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

type fakeSubmitter struct {
	mu          sync.Mutex
	submissions []workstream.ChildWorkstreamSubmission
	delay       time.Duration
	failErr     error
	notifyCh    chan workstream.ChildWorkstreamSubmission
}

func newFakeSubmitter() *fakeSubmitter {
	return &fakeSubmitter{
		notifyCh: make(chan workstream.ChildWorkstreamSubmission, 32),
	}
}

func (f *fakeSubmitter) SubmitWorkstream(ctx context.Context, sub workstream.ChildWorkstreamSubmission) (workstream.SpawnReceipt, error) {
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return workstream.SpawnReceipt{}, ctx.Err()
		}
	}
	f.mu.Lock()
	if f.failErr != nil {
		err := f.failErr
		f.mu.Unlock()
		return workstream.SpawnReceipt{}, err
	}
	f.submissions = append(f.submissions, sub)
	n := len(f.submissions)
	f.mu.Unlock()

	select {
	case f.notifyCh <- sub:
	default:
	}

	return workstream.SpawnReceipt{
		WorkstreamID:  sub.WorkstreamID,
		WorkflowRunID: fmt.Sprintf("hatchet-run-%d", n),
		WorkflowName:  sub.WorkflowName,
		Accepted:      true,
	}, nil
}

func (f *fakeSubmitter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.submissions)
}

func (f *fakeSubmitter) list() []workstream.ChildWorkstreamSubmission {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]workstream.ChildWorkstreamSubmission, len(f.submissions))
	copy(out, f.submissions)
	return out
}

func mustLoadPresetsPolicy(t *testing.T) *workclass.PolicyEvaluator {
	t.Helper()
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	return workclass.NewPolicyEvaluator(cat)
}

func TestSlackSocketModeIntakeDedupeAndCallbacks(t *testing.T) {
	const (
		appToken = "xapp-1-test-secret"
		botToken = "xoxb-test-secret"
	)

	var (
		openCalls atomic.Int32
		acksMu    sync.Mutex
		acks      []string
		postsMu   sync.Mutex
		posts     []map[string]any
		postCh    = make(chan map[string]any, 16)
		reconnCh  = make(chan struct{}, 4)
	)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/apps.connections.open":
			if r.Header.Get("Authorization") != "Bearer "+appToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			n := openCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":  true,
				"url": httpToWSURL(srv.URL) + fmt.Sprintf("/ws?session=%d", n),
			})

		case "/api/chat.postMessage":
			if r.Header.Get("Authorization") != "Bearer "+botToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			postsMu.Lock()
			posts = append(posts, body)
			postsMu.Unlock()
			select {
			case postCh <- body:
			default:
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "ts": "1700.999"})

		case "/ws":
			ws := upgradeTestWS(t, w, r)
			if ws == nil {
				return
			}
			defer ws.close()

			sessionNum := r.URL.Query().Get("session")
			_ = ws.writeText(`{"type":"hello","num_connections":1}`)

			if sessionNum == "2" {
				select {
				case reconnCh <- struct{}{}:
				default:
				}
				// Hold open until client disconnects on context cancel.
				_, _, _ = ws.readClientFrame()
				return
			}

			// Event 1: valid ops-triage app_mention -> submits workstream & posts thread callback.
			_ = ws.writeText(`{
				"envelope_id": "env-1",
				"type": "events_api",
				"payload": {
					"event_id": "Ev1",
					"team_id": "T1",
					"event": {
						"type": "app_mention",
						"channel": "C100",
						"user": "U42",
						"text": "<@UBOT> workclass:ops-triage repo:org/svc investigate pod restarts",
						"ts": "1700.001"
					}
				}
			}`)
			if _, raw, err := ws.readClientFrame(); err == nil {
				var ack map[string]string
				if json.Unmarshal(raw, &ack) == nil {
					acksMu.Lock()
					acks = append(acks, ack["envelope_id"])
					acksMu.Unlock()
				}
			}

			// Event 2: duplicate mention in the SAME thread -> deduplicated, no second Hatchet run.
			_ = ws.writeText(`{
				"envelope_id": "env-2",
				"type": "events_api",
				"payload": {
					"event_id": "Ev2",
					"team_id": "T1",
					"event": {
						"type": "app_mention",
						"channel": "C100",
						"user": "U43",
						"text": "<@UBOT> workclass:ops-triage any updates?",
						"ts": "1700.002",
						"thread_ts": "1700.001"
					}
				}
			}`)
			if _, raw, err := ws.readClientFrame(); err == nil {
				var ack map[string]string
				if json.Unmarshal(raw, &ack) == nil {
					acksMu.Lock()
					acks = append(acks, ack["envelope_id"])
					acksMu.Unlock()
				}
			}

			// Event 3: disallowed WorkClass trigger (autonomous-feature forbids manual) -> fail-closed.
			_ = ws.writeText(`{
				"envelope_id": "env-3",
				"type": "events_api",
				"payload": {
					"event_id": "Ev3",
					"team_id": "T1",
					"event": {
						"type": "app_mention",
						"channel": "C100",
						"user": "U44",
						"text": "<@UBOT> workclass:autonomous-feature trigger:manual bypass approval",
						"ts": "1700.003"
					}
				}
			}`)
			if _, raw, err := ws.readClientFrame(); err == nil {
				var ack map[string]string
				if json.Unmarshal(raw, &ack) == nil {
					acksMu.Lock()
					acks = append(acks, ack["envelope_id"])
					acksMu.Unlock()
				}
			}

			// Request reconnect to verify Socket Mode disconnect recovery.
			_ = ws.writeText(`{"type":"disconnect","reason":"refresh_requested"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sub := newFakeSubmitter()
	router := NewRouter(RouterConfig{
		Policy:    mustLoadPresetsPolicy(t),
		Submitter: sub,
		DeployEnv: "dev",
	})
	slackConn, err := NewSlackConnector(SlackConfig{
		AppToken:           appToken,
		BotToken:           botToken,
		APIBaseURL:         srv.URL + "/api",
		BotUserID:          "UBOT",
		ReconnectBaseDelay: 20 * time.Millisecond,
		ReconnectMaxDelay:  50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSlackConnector: %v", err)
	}
	mgr := NewManager(router, nil)
	if err := mgr.Register(slackConn); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- mgr.Run(ctx)
	}()

	// Wait for 3 callbacks (submitted, deduplicated, rejected) and reconnect.
	for i := range 3 {
		select {
		case <-postCh:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Slack callback %d", i+1)
		}
	}
	select {
	case <-reconnCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for Slack Socket Mode reconnect")
	}

	// Verify exactly 1 Hatchet workstream submitted.
	if got := sub.count(); got != 1 {
		t.Fatalf("hatchet submissions = %d, want 1", got)
	}
	submitted := sub.list()[0]
	if submitted.WorkClassID != workclass.PresetOpsTriage {
		t.Errorf("workclass_id = %q, want %q", submitted.WorkClassID, workclass.PresetOpsTriage)
	}
	if submitted.Repo != "org/svc" {
		t.Errorf("repo = %q, want org/svc", submitted.Repo)
	}
	if submitted.Metadata["intake.thread_key"] != "slack:C100:1700.001" {
		t.Errorf("thread_key = %q, want slack:C100:1700.001", submitted.Metadata["intake.thread_key"])
	}

	// Verify UpdateStatus posts a completion callback back to the Slack thread.
	if _, err := router.UpdateStatus(ctx, submitted.WorkstreamID, StatusCompleted, "Triage report complete."); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	select {
	case cb := <-postCh:
		if cb["channel"] != "C100" || cb["thread_ts"] != "1700.001" {
			t.Errorf("completion callback targeted %v, want C100/1700.001", cb)
		}
		if !strings.Contains(fmt.Sprint(cb["text"]), "Triage report complete.") {
			t.Errorf("completion text = %v", cb["text"])
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for completion callback")
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Manager.Run returned unexpected error: %v", err)
	}

	acksMu.Lock()
	if len(acks) != 3 {
		t.Errorf("socket mode acks = %v, want 3", acks)
	}
	acksMu.Unlock()

	postsMu.Lock()
	defer postsMu.Unlock()
	if len(posts) != 4 {
		t.Fatalf("slack chat.postMessage count = %d, want 4", len(posts))
	}
	if !strings.Contains(fmt.Sprint(posts[0]["text"]), submitted.WorkstreamID) {
		t.Errorf("first callback missing workstream ID: %v", posts[0]["text"])
	}
	if !strings.Contains(fmt.Sprint(posts[1]["text"]), "already tracked") {
		t.Errorf("second callback should indicate deduplication: %v", posts[1]["text"])
	}
	if !strings.Contains(fmt.Sprint(posts[2]["text"]), "rejected") {
		t.Errorf("third callback should indicate rejection: %v", posts[2]["text"])
	}
}

func TestDiscordGatewayIntakeDedupeAndCallbacks(t *testing.T) {
	const botToken = "discord-bot-secret"

	var (
		identifySeen  atomic.Bool
		heartbeatSeen atomic.Bool
		postCh        = make(chan map[string]any, 16)
	)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v10/gateway/bot":
			if r.Header.Get("Authorization") != "Bot "+botToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"url": httpToWSURL(srv.URL) + "/gateway",
			})

		case "/api/v10/channels/ch-42/messages":
			if r.Header.Get("Authorization") != "Bot "+botToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			select {
			case postCh <- body:
			default:
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"reply-1"}`))

		case "/gateway":
			ws := upgradeTestWS(t, w, r)
			if ws == nil {
				return
			}
			defer ws.close()

			// OP 10 Hello with fast heartbeat interval for testing.
			_ = ws.writeText(`{"op":10,"d":{"heartbeat_interval":35}}`)

			// Read OP 2 Identify and at least one OP 1 Heartbeat.
			go func() {
				for {
					_, raw, err := ws.readClientFrame()
					if err != nil {
						return
					}
					var f struct {
						Op int             `json:"op"`
						D  json.RawMessage `json:"d"`
					}
					if json.Unmarshal(raw, &f) != nil {
						continue
					}
					switch f.Op {
					case discordOpIdentify:
						if strings.Contains(string(f.D), botToken) {
							identifySeen.Store(true)
						}
						_ = ws.writeText(`{"op":0,"s":1,"t":"READY","d":{"session_id":"s-1","user":{"id":"9999","username":"intake-bot"}}}`)
						// Bot's own message must be ignored.
						_ = ws.writeText(`{"op":0,"s":2,"t":"MESSAGE_CREATE","d":{"id":"m-bot","channel_id":"ch-42","guild_id":"g-1","content":"<@9999> workclass:ops-triage ignore me","author":{"id":"9999","username":"intake-bot","bot":true}}}`)
						// Valid mention.
						_ = ws.writeText(`{"op":0,"s":3,"t":"MESSAGE_CREATE","d":{"id":"m-1","channel_id":"ch-42","guild_id":"g-1","content":"<@9999> workclass:research-spike analyze wal contention","author":{"id":"u-1","username":"alice"},"mentions":[{"id":"9999"}]}}`)
						// Reply on same thread -> deduplicated.
						_ = ws.writeText(`{"op":0,"s":4,"t":"MESSAGE_CREATE","d":{"id":"m-2","channel_id":"ch-42","guild_id":"g-1","content":"<@!9999> workclass:research-spike follow up","author":{"id":"u-2","username":"bob"},"mentions":[{"id":"9999"}],"message_reference":{"message_id":"m-1"}}}`)
						// Disallowed arch-boundary -> fail-closed.
						_ = ws.writeText(`{"op":0,"s":5,"t":"MESSAGE_CREATE","d":{"id":"m-3","channel_id":"ch-42","guild_id":"g-1","content":"<@9999> workclass:arch-boundary edit protected","author":{"id":"u-1","username":"alice"},"mentions":[{"id":"9999"}]}}`)
					case discordOpHeartbeat:
						heartbeatSeen.Store(true)
						_ = ws.writeText(`{"op":11}`)
					}
				}
			}()

			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sub := newFakeSubmitter()
	router := NewRouter(RouterConfig{
		Policy:    mustLoadPresetsPolicy(t),
		Submitter: sub,
	})
	discordConn, err := NewDiscordConnector(DiscordConfig{
		BotToken:           botToken,
		APIBaseURL:         srv.URL + "/api/v10",
		ReconnectBaseDelay: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDiscordConnector: %v", err)
	}
	mgr := NewManager(router, nil)
	if err := mgr.Register(discordConn); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- mgr.Run(ctx)
	}()

	var received []map[string]any
	for i := range 3 {
		select {
		case msg := <-postCh:
			received = append(received, msg)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Discord callback %d", i+1)
		}
	}

	// Wait briefly to confirm heartbeat fired.
	deadline := time.Now().Add(1 * time.Second)
	for !heartbeatSeen.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Manager.Run: %v", err)
	}

	if !identifySeen.Load() {
		t.Error("expected Discord Gateway OP 2 Identify frame")
	}
	if !heartbeatSeen.Load() {
		t.Error("expected Discord Gateway OP 1 Heartbeat frame")
	}
	if got := sub.count(); got != 1 {
		t.Fatalf("hatchet submissions = %d, want 1", got)
	}
	if sub.list()[0].WorkClassID != workclass.PresetResearchSpike {
		t.Errorf("workclass_id = %q, want %q", sub.list()[0].WorkClassID, workclass.PresetResearchSpike)
	}
	if len(received) != 3 {
		t.Fatalf("discord callbacks = %d, want 3", len(received))
	}
	if !strings.Contains(fmt.Sprint(received[1]["content"]), "already tracked") {
		t.Errorf("expected deduplicated Discord callback, got %v", received[1]["content"])
	}
	if !strings.Contains(fmt.Sprint(received[2]["content"]), "rejected") {
		t.Errorf("expected rejected Discord callback, got %v", received[2]["content"])
	}
}

func TestHMACWebhookTeamsEmailTamperedAndReplayed(t *testing.T) {
	const (
		hmacSecret     = "super-secret-hmac-key"
		callbackSecret = "callback-hmac-key"
	)

	now := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	var callbackSigVerified atomic.Bool
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		ts := r.Header.Get(DefaultWebhookTimestampHeader)
		nonce := r.Header.Get(DefaultWebhookNonceHeader)
		sig := r.Header.Get(DefaultWebhookSignatureHeader)
		expected := "sha256=" + fmt.Sprintf("%x", computeWebhookHMAC(callbackSecret, ts, nonce, body))
		if sig == expected && nonce != "" {
			callbackSigVerified.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer cbSrv.Close()

	sub := newFakeSubmitter()
	router := NewRouter(RouterConfig{
		Policy:    mustLoadPresetsPolicy(t),
		Submitter: sub,
		Now:       nowFn,
	})

	teamsAdapter, err := NewTeamsWebhookAdapter(BridgeAdapterConfig{
		Name:           "teams",
		CallbackURL:    cbSrv.URL,
		CallbackSecret: callbackSecret,
	})
	if err != nil {
		t.Fatalf("NewTeamsWebhookAdapter: %v", err)
	}
	teamsConn, err := NewHMACWebhookConnector(HMACWebhookConfig{
		Name:    "teams",
		Secret:  hmacSecret,
		Adapter: teamsAdapter,
		Router:  router,
		Now:     nowFn,
	})
	if err != nil {
		t.Fatalf("NewHMACWebhookConnector teams: %v", err)
	}
	router.RegisterConnector(teamsConn)

	emailAdapter, err := NewEmailWebhookAdapter(BridgeAdapterConfig{
		Name: "email",
	})
	if err != nil {
		t.Fatalf("NewEmailWebhookAdapter: %v", err)
	}
	emailConn, err := NewHMACWebhookConnector(HMACWebhookConfig{
		Name:    "email",
		Secret:  hmacSecret,
		Adapter: emailAdapter,
		Router:  router,
		Now:     nowFn,
	})
	if err != nil {
		t.Fatalf("NewHMACWebhookConnector email: %v", err)
	}
	router.RegisterConnector(emailConn)

	sendSigned := func(h http.Handler, body []byte, secret string, ts time.Time, nonce string) *httptest.ResponseRecorder {
		tsHdr, sigHdr := SignWebhook(secret, ts, nonce, body)
		req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(DefaultWebhookTimestampHeader, tsHdr)
		req.Header.Set(DefaultWebhookNonceHeader, nonce)
		req.Header.Set(DefaultWebhookSignatureHeader, sigHdr)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	validTeamsBody := []byte(`{
		"id": "teams-msg-1",
		"channel_id": "teams-ops",
		"thread_id": "teams-thread-1",
		"workclass": "ops-triage",
		"subject": "High 5xx rate in gateway",
		"text": "Investigate elevated 5xx responses",
		"from": {"id": "u-teams", "name": "OnCall"}
	}`)

	// 1. Valid signed Teams webhook -> 202 Accepted, 1 Hatchet submission, signed callback posted.
	rr := sendSigned(teamsConn, validTeamsBody, hmacSecret, now, "nonce-1")
	if rr.Code != http.StatusAccepted {
		t.Fatalf("valid teams status = %d body=%s, want 202", rr.Code, rr.Body.String())
	}
	if sub.count() != 1 {
		t.Fatalf("hatchet count = %d, want 1", sub.count())
	}
	if !callbackSigVerified.Load() {
		t.Error("expected outbound webhook status callback to carry valid HMAC-SHA256 signature")
	}

	// 2. Exact replay of the same signed delivery -> 401 replay_detected.
	rr = sendSigned(teamsConn, validTeamsBody, hmacSecret, now, "nonce-1")
	if rr.Code != http.StatusUnauthorized || !strings.Contains(rr.Body.String(), string(ErrCodeReplayDetected)) {
		t.Fatalf("replay response = %d %s, want 401 replay_detected", rr.Code, rr.Body.String())
	}

	// 3. Tampered payload reusing a valid signature -> 401 invalid_signature.
	tsHdr, sigHdr := SignWebhook(hmacSecret, now, "nonce-tamper", validTeamsBody)
	tamperedBody := bytes.ReplaceAll(validTeamsBody, []byte("ops-triage"), []byte("ops-repair"))
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(tamperedBody))
	req.Header.Set(DefaultWebhookTimestampHeader, tsHdr)
	req.Header.Set(DefaultWebhookNonceHeader, "nonce-tamper")
	req.Header.Set(DefaultWebhookSignatureHeader, sigHdr)
	rr = httptest.NewRecorder()
	teamsConn.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized || !strings.Contains(rr.Body.String(), string(ErrCodeInvalidSignature)) {
		t.Fatalf("tampered response = %d %s, want 401 invalid_signature", rr.Code, rr.Body.String())
	}

	// 4. Wrong HMAC secret -> 401 invalid_signature.
	rr = sendSigned(teamsConn, validTeamsBody, "wrong-secret", now, "nonce-wrong")
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("wrong secret status = %d, want 401", rr.Code)
	}

	// 5. Expired timestamp (outside 5m skew) -> 401 timestamp_skew.
	rr = sendSigned(teamsConn, validTeamsBody, hmacSecret, now.Add(-10*time.Minute), "nonce-old")
	if rr.Code != http.StatusUnauthorized || !strings.Contains(rr.Body.String(), string(ErrCodeTimestampSkew)) {
		t.Fatalf("expired ts response = %d %s, want 401 timestamp_skew", rr.Code, rr.Body.String())
	}

	// 6. Future timestamp (outside 5m skew) -> 401 timestamp_skew.
	rr = sendSigned(teamsConn, validTeamsBody, hmacSecret, now.Add(10*time.Minute), "nonce-future")
	if rr.Code != http.StatusUnauthorized || !strings.Contains(rr.Body.String(), string(ErrCodeTimestampSkew)) {
		t.Fatalf("future ts response = %d %s, want 401 timestamp_skew", rr.Code, rr.Body.String())
	}

	// 7. Disallowed WorkClass trigger (autonomous-feature does not allow webhook trigger) -> 403 trigger_not_allowed.
	disallowedBody := []byte(`{
		"id": "teams-msg-2",
		"channel_id": "teams-ops",
		"thread_id": "teams-thread-2",
		"workclass": "autonomous-feature",
		"text": "Ship unapproved feature"
	}`)
	rr = sendSigned(teamsConn, disallowedBody, hmacSecret, now, "nonce-disallowed")
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), string(ErrCodeTriggerNotAllowed)) {
		t.Fatalf("disallowed trigger response = %d %s, want 403 trigger_not_allowed", rr.Code, rr.Body.String())
	}
	if sub.count() != 1 {
		t.Fatalf("hatchet count after denials = %d, want 1", sub.count())
	}

	// 8. Email bridge RFC 5322 thread deduplication across reply messages.
	email1 := []byte(`{
		"message_id": "<msg-1@example.com>",
		"from": "ops@example.com",
		"to": "intake@example.com",
		"subject": "Disk saturation alert",
		"text": "workclass:ops-triage check node-3 disk",
		"workclass": "ops-triage"
	}`)
	email2 := []byte(`{
		"message_id": "<msg-2@example.com>",
		"in_reply_to": "<msg-1@example.com>",
		"references": ["<msg-1@example.com>"],
		"from": "ops@example.com",
		"to": "intake@example.com",
		"subject": "Re: Disk saturation alert",
		"text": "still seeing alerts",
		"workclass": "ops-triage"
	}`)
	rr = sendSigned(emailConn, email1, hmacSecret, now, "email-nonce-1")
	if rr.Code != http.StatusAccepted {
		t.Fatalf("email1 status = %d %s, want 202", rr.Code, rr.Body.String())
	}
	rr = sendSigned(emailConn, email2, hmacSecret, now, "email-nonce-2")
	if rr.Code != http.StatusAccepted {
		t.Fatalf("email2 status = %d %s, want 202", rr.Code, rr.Body.String())
	}
	var email2Res IntakeResult
	if err := json.Unmarshal(rr.Body.Bytes(), &email2Res); err != nil {
		t.Fatalf("decode email2 result: %v", err)
	}
	if !email2Res.Deduplicated || email2Res.Status != StatusDeduplicated {
		t.Fatalf("expected email2 to deduplicate onto thread, got %+v", email2Res)
	}
	if sub.count() != 2 {
		t.Fatalf("total hatchet submissions = %d, want 2 (1 teams + 1 email thread)", sub.count())
	}
}

func TestRouterWorkClassPoliciesAndConcurrentThreadDedupe(t *testing.T) {
	overlayJSON := []byte(`{
		"version": "v1",
		"node": "test-node",
		"workclasses": {
			"ops-triage": {
				"scope": {
					"repos": ["ortusnova/agentic-orchestration"]
				},
				"budget": {
					"concurrency": 1
				}
			}
		}
	}`)
	cat, err := workclass.ParseOverlay(overlayJSON)
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}

	sub := newFakeSubmitter()
	sub.delay = 25 * time.Millisecond
	router := NewRouter(RouterConfig{
		Catalog:   cat,
		Submitter: sub,
	})

	ctx := context.Background()

	// 1. Out-of-scope repo fails closed.
	_, err = router.Route(ctx, InboundRequest{
		Source:      SourceMCP,
		Trigger:     workclass.TriggerManual,
		WorkClassID: workclass.PresetOpsTriage,
		Title:       "Out of scope",
		Repo:        "other/repo",
	})
	var ie *IntakeError
	if !errors.As(err, &ie) || ie.Code != ErrCodeRepoOutOfScope {
		t.Fatalf("out-of-scope err = %v, want repo_out_of_scope", err)
	}

	// 2. Protected path fails closed.
	_, err = router.Route(ctx, InboundRequest{
		Source:      SourceMCP,
		Trigger:     workclass.TriggerManual,
		WorkClassID: workclass.PresetOpsTriage,
		Title:       "Touch protected path",
		Repo:        "ortusnova/agentic-orchestration",
		TargetPaths: []string{"control-plane/internal/workclass/schema.go"},
	})
	if !errors.As(err, &ie) || ie.Code != ErrCodePathViolation {
		t.Fatalf("protected path err = %v, want protected_path_violation", err)
	}

	// 3. Unverified human_signed and spoofed spawned triggers fail closed.
	_, err = router.Route(ctx, InboundRequest{
		Source:      SourceMCP,
		Trigger:     workclass.TriggerHumanSigned,
		WorkClassID: workclass.PresetArchBoundary,
		Title:       "Bypass signed approval",
	})
	if !errors.As(err, &ie) || ie.Code != ErrCodeTriggerNotAllowed {
		t.Fatalf("human_signed err = %v, want trigger_not_allowed", err)
	}
	_, err = router.Route(ctx, InboundRequest{
		Source:      SourceSlack,
		Trigger:     workclass.TriggerSpawned,
		WorkClassID: workclass.PresetAutonomousFeature,
		Title:       "Spoof spawned trigger from external intake",
	})
	if !errors.As(err, &ie) || ie.Code != ErrCodeTriggerNotAllowed {
		t.Fatalf("spawned trigger err = %v, want trigger_not_allowed", err)
	}
	if sub.count() != 0 {
		t.Fatalf("hatchet submissions after trigger denials = %d, want 0", sub.count())
	}

	// 4. Concurrent submissions on the same thread deduplicate atomically under -race.
	var wg sync.WaitGroup
	results := make([]IntakeResult, 5)
	errs := make([]error, 5)
	for i := range 5 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = router.Route(ctx, InboundRequest{
				Source:      SourceSlack,
				Trigger:     workclass.TriggerManual,
				WorkClassID: workclass.PresetOpsTriage,
				Title:       "Concurrent thread mention",
				Repo:        "ortusnova/agentic-orchestration",
				Thread: ThreadRef{
					Source:    SourceSlack,
					ChannelID: "C-race",
					ThreadID:  "T-race",
				},
			})
		}(i)
	}
	wg.Wait()

	submittedCount := 0
	dedupCount := 0
	var wsID string
	var runID string
	for i := range 5 {
		if errs[i] != nil {
			t.Fatalf("concurrent call %d failed: %v", i, errs[i])
		}
		if results[i].Deduplicated {
			dedupCount++
		} else {
			submittedCount++
			wsID = results[i].WorkstreamID
			runID = results[i].WorkflowRunID
		}
	}
	if submittedCount != 1 || dedupCount != 4 || sub.count() != 1 {
		t.Fatalf("submitted=%d dedup=%d hatchet=%d, want 1/4/1", submittedCount, dedupCount, sub.count())
	}
	for i := range 5 {
		if results[i].WorkstreamID != wsID || results[i].WorkflowRunID != runID {
			t.Fatalf("concurrent result %d = (%q, %q), want (%q, %q)", i, results[i].WorkstreamID, results[i].WorkflowRunID, wsID, runID)
		}
	}
	if rec, ok := router.GetStatus(wsID); !ok || rec.DuplicateCount != 4 {
		t.Fatalf("record after concurrent dedupe = (%+v, %v), want duplicate_count=4", rec, ok)
	}

	// 5. Concurrency cap (1) rejects a second distinct thread while first is active.
	_, err = router.Route(ctx, InboundRequest{
		Source:      SourceSlack,
		Trigger:     workclass.TriggerManual,
		WorkClassID: workclass.PresetOpsTriage,
		Title:       "Second thread hits concurrency cap",
		Repo:        "ortusnova/agentic-orchestration",
		Thread: ThreadRef{
			Source:    SourceSlack,
			ChannelID: "C-race",
			ThreadID:  "T-other",
		},
	})
	if !errors.As(err, &ie) || ie.Code != ErrCodeLimitExceeded || ie.HTTPStatus != http.StatusTooManyRequests {
		t.Fatalf("concurrency cap err = %v, want 429 limit_exceeded", err)
	}

	// 6. Completing first workstream releases the concurrency slot.
	if _, err := router.UpdateStatus(ctx, wsID, StatusCompleted, "done"); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	res2, err := router.Route(ctx, InboundRequest{
		Source:      SourceSlack,
		Trigger:     workclass.TriggerManual,
		WorkClassID: workclass.PresetOpsTriage,
		Title:       "Second thread now allowed",
		Repo:        "ortusnova/agentic-orchestration",
		Thread: ThreadRef{
			Source:    SourceSlack,
			ChannelID: "C-race",
			ThreadID:  "T-other",
		},
	})
	if err != nil || res2.Status != StatusSubmitted {
		t.Fatalf("post-completion route = (%+v, %v), want submitted", res2, err)
	}

	// 7. Nil policy catalog fails closed.
	nilRouter := NewRouter(RouterConfig{Submitter: sub})
	_, err = nilRouter.Route(ctx, InboundRequest{
		Source:      SourceMCP,
		Trigger:     workclass.TriggerManual,
		WorkClassID: workclass.PresetOpsTriage,
		Title:       "Should fail closed",
	})
	if !errors.As(err, &ie) || ie.Code != ErrCodePolicyUnavailable {
		t.Fatalf("nil policy err = %v, want policy_unavailable", err)
	}
}

func TestMCPIntakeServerSubmitStatusAndAuth(t *testing.T) {
	sub := newFakeSubmitter()
	router := NewRouter(RouterConfig{
		Policy:    mustLoadPresetsPolicy(t),
		Submitter: sub,
	})
	auth, err := NewBearerTokenAuthenticator(BearerAuthConfig{
		Token: "mcp-secret-token",
	})
	if err != nil {
		t.Fatalf("NewBearerTokenAuthenticator: %v", err)
	}
	mcpSrv, err := NewMCPServer(MCPConfig{
		Authenticator: auth,
		Router:        router,
	})
	if err != nil {
		t.Fatalf("NewMCPServer: %v", err)
	}

	callRPC := func(token string, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, mcpSrv.RoutePath(), strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("X-Intake-Principal", "operator-alice")
		rr := httptest.NewRecorder()
		mcpSrv.ServeHTTP(rr, req)
		return rr
	}

	// 1. Unauthenticated call fails closed with 401.
	rr := callRPC("", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", rr.Code)
	}
	rr = callRPC("wrong-token", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("bad token status = %d, want 401", rr.Code)
	}

	// 2. tools/list exposes submit_workstream and get_workstream_intake_status.
	rr = callRPC("mcp-secret-token", `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("tools/list status = %d %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), ToolSubmitWorkstream) || !strings.Contains(rr.Body.String(), ToolGetWorkstreamIntakeStatus) {
		t.Fatalf("tools/list missing expected tools: %s", rr.Body.String())
	}

	// 3. submit_workstream succeeds and submits to Hatchet.
	submitBody := `{
		"jsonrpc": "2.0",
		"id": 3,
		"method": "tools/call",
		"params": {
			"name": "submit_workstream",
			"arguments": {
				"workclass": "ops-triage",
				"title": "Check elevated latency",
				"description": "Investigate p99 spikes on api-gateway",
				"channel_id": "mcp-ops",
				"thread_id": "incident-77"
			}
		}
	}`
	rr = callRPC("mcp-secret-token", submitBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("submit_workstream status = %d %s", rr.Code, rr.Body.String())
	}
	var rpcResp struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *rpcError `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &rpcResp); err != nil {
		t.Fatalf("decode rpcResp: %v", err)
	}
	if rpcResp.Error != nil || len(rpcResp.Result.Content) != 1 {
		t.Fatalf("unexpected rpc response: %s", rr.Body.String())
	}
	var submitRes IntakeResult
	if err := json.Unmarshal([]byte(rpcResp.Result.Content[0].Text), &submitRes); err != nil {
		t.Fatalf("decode submitRes: %v", err)
	}
	if submitRes.Status != StatusSubmitted || submitRes.Deduplicated || submitRes.WorkstreamID == "" {
		t.Fatalf("unexpected submitRes: %+v", submitRes)
	}

	// 4. Duplicate submit_workstream on same thread deduplicates.
	rr = callRPC("mcp-secret-token", submitBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("dup submit_workstream status = %d %s", rr.Code, rr.Body.String())
	}
	rpcResp = struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *rpcError `json:"error"`
	}{}
	_ = json.Unmarshal(rr.Body.Bytes(), &rpcResp)
	var dupRes IntakeResult
	_ = json.Unmarshal([]byte(rpcResp.Result.Content[0].Text), &dupRes)
	if !dupRes.Deduplicated || dupRes.WorkstreamID != submitRes.WorkstreamID {
		t.Fatalf("expected deduplication onto %s, got %+v", submitRes.WorkstreamID, dupRes)
	}
	if sub.count() != 1 {
		t.Fatalf("hatchet submissions = %d, want 1", sub.count())
	}

	// 5. get_workstream_intake_status by workstream_id and by channel_id/thread_id.
	statusByID := fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"get_workstream_intake_status","arguments":{"workstream_id":%q}}}`, submitRes.WorkstreamID)
	rr = callRPC("mcp-secret-token", statusByID)
	if rr.Code != http.StatusOK {
		t.Fatalf("get status by id = %d %s", rr.Code, rr.Body.String())
	}
	var statusRec IntakeRecord
	_ = json.Unmarshal(rr.Body.Bytes(), &rpcResp)
	_ = json.Unmarshal([]byte(rpcResp.Result.Content[0].Text), &statusRec)
	if statusRec.WorkstreamID != submitRes.WorkstreamID || statusRec.DuplicateCount != 1 {
		t.Fatalf("unexpected status record: %+v", statusRec)
	}

	statusByThread := `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"get_workstream_intake_status","arguments":{"channel_id":"mcp-ops","thread_id":"incident-77"}}}`
	rr = callRPC("mcp-secret-token", statusByThread)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), submitRes.WorkstreamID) {
		t.Fatalf("get status by thread = %d %s", rr.Code, rr.Body.String())
	}

	// 6. get_workstream_intake_status unknown ID -> 404 not_found.
	rr = callRPC("mcp-secret-token", `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get_workstream_intake_status","arguments":{"workstream_id":"ws-missing"}}}`)
	if rr.Code != http.StatusNotFound || !strings.Contains(rr.Body.String(), string(ErrCodeNotFound)) {
		t.Fatalf("missing status = %d %s, want 404 not_found", rr.Code, rr.Body.String())
	}

	// 7. Disallowed trigger (and spoofed spawned trigger) in submit_workstream fail closed (403 trigger_not_allowed).
	rr = callRPC("mcp-secret-token", `{
		"jsonrpc":"2.0",
		"id":7,
		"method":"tools/call",
		"params":{
			"name":"submit_workstream",
			"arguments":{
				"workclass":"autonomous-feature",
				"trigger":"manual",
				"title":"Bypass signed approval"
			}
		}
	}`)
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), string(ErrCodeTriggerNotAllowed)) {
		t.Fatalf("disallowed trigger = %d %s, want 403 trigger_not_allowed", rr.Code, rr.Body.String())
	}
	rr = callRPC("mcp-secret-token", `{
		"jsonrpc":"2.0",
		"id":71,
		"method":"tools/call",
		"params":{
			"name":"submit_workstream",
			"arguments":{
				"workclass":"autonomous-feature",
				"trigger":"spawned",
				"title":"Spoof spawned trigger via MCP"
			}
		}
	}`)
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), string(ErrCodeTriggerNotAllowed)) {
		t.Fatalf("spoofed spawned trigger = %d %s, want 403 trigger_not_allowed", rr.Code, rr.Body.String())
	}
	if sub.count() != 1 {
		t.Fatalf("hatchet submissions = %d, want 1", sub.count())
	}

	// 8. IntrospectAuthenticator enforces flow and AllowedMCP scope.
	introAuth := &IntrospectAuthenticator{
		Introspect: func(_ context.Context, token string) (*workstream.TokenGrant, error) {
			switch token {
			case "tok-ok":
				return &workstream.TokenGrant{
					Job:        "job-1",
					Flow:       "mcp",
					WorkClass:  workclass.PresetOpsTriage,
					AllowedMCP: []string{MCPServerName},
				}, nil
			case "tok-bad-scope":
				return &workstream.TokenGrant{
					Job:        "job-2",
					Flow:       "mcp",
					AllowedMCP: []string{"other-mcp"},
				}, nil
			default:
				return nil, nil
			}
		},
	}
	introSrv, err := NewMCPServer(MCPConfig{Authenticator: introAuth, Router: router})
	if err != nil {
		t.Fatalf("NewMCPServer intro: %v", err)
	}
	reqOK := httptest.NewRequest(http.MethodPost, introSrv.RoutePath(), strings.NewReader(`{"jsonrpc":"2.0","id":8,"method":"ping"}`))
	reqOK.Header.Set("Authorization", "Bearer tok-ok")
	reqOK.Header.Set(workstream.DefaultIdentityHeader, "worker-1")
	rrOK := httptest.NewRecorder()
	introSrv.ServeHTTP(rrOK, reqOK)
	if rrOK.Code != http.StatusOK {
		t.Fatalf("introspect ok status = %d %s", rrOK.Code, rrOK.Body.String())
	}

	reqBadScope := httptest.NewRequest(http.MethodPost, introSrv.RoutePath(), strings.NewReader(`{"jsonrpc":"2.0","id":9,"method":"ping"}`))
	reqBadScope.Header.Set("Authorization", "Bearer tok-bad-scope")
	reqBadScope.Header.Set(workstream.DefaultIdentityHeader, "worker-1")
	rrBad := httptest.NewRecorder()
	introSrv.ServeHTTP(rrBad, reqBadScope)
	if rrBad.Code != http.StatusForbidden {
		t.Fatalf("introspect bad scope status = %d, want 403", rrBad.Code)
	}
}

type failFirstSubmitter struct {
	mu       sync.Mutex
	calls    int
	started  chan struct{}
	unblock  chan struct{}
	accepted int
}

func (f *failFirstSubmitter) SubmitWorkstream(_ context.Context, sub workstream.ChildWorkstreamSubmission) (workstream.SpawnReceipt, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.mu.Unlock()

	if call == 1 {
		close(f.started)
		<-f.unblock
		return workstream.SpawnReceipt{}, errors.New("transient hatchet error")
	}
	f.mu.Lock()
	f.accepted++
	n := f.accepted
	f.mu.Unlock()
	return workstream.SpawnReceipt{
		WorkstreamID:  sub.WorkstreamID,
		WorkflowRunID: fmt.Sprintf("recovered-run-%d", n),
		WorkflowName:  sub.WorkflowName,
		Accepted:      true,
	}, nil
}

func TestRouterConcurrentWaiterRecoversAfterSubmitFailure(t *testing.T) {
	sub := &failFirstSubmitter{
		started: make(chan struct{}),
		unblock: make(chan struct{}),
	}
	router := NewRouter(RouterConfig{
		Policy:    mustLoadPresetsPolicy(t),
		Submitter: sub,
	})

	req := InboundRequest{
		Source:      SourceSlack,
		Trigger:     workclass.TriggerManual,
		WorkClassID: workclass.PresetOpsTriage,
		Title:       "Investigate transient outage",
		Thread: ThreadRef{
			Source:    SourceSlack,
			ChannelID: "C-recover",
			ThreadID:  "T-recover",
		},
	}

	ctx := context.Background()
	errCh1 := make(chan error, 1)
	go func() {
		_, err := router.Route(ctx, req)
		errCh1 <- err
	}()

	<-sub.started

	resCh2 := make(chan IntakeResult, 1)
	errCh2 := make(chan error, 1)
	go func() {
		res, err := router.Route(ctx, req)
		resCh2 <- res
		errCh2 <- err
	}()

	// Let second caller enter wait on inFlight, then fail the first submission.
	time.Sleep(20 * time.Millisecond)
	close(sub.unblock)

	if err1 := <-errCh1; err1 == nil {
		t.Fatal("expected first submission to fail")
	}
	err2 := <-errCh2
	res2 := <-resCh2
	if err2 != nil {
		t.Fatalf("second caller failed after first rollback: %v", err2)
	}
	if res2.Deduplicated || res2.Status != StatusSubmitted || res2.WorkstreamID == "" || res2.WorkflowRunID != "recovered-run-1" {
		t.Fatalf("unexpected recovery result: %+v", res2)
	}
}

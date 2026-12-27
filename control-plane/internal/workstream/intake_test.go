package workstream

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type recordingEmitter struct {
	mu      sync.Mutex
	events  []HatchetEvent
	failErr error
	delay   time.Duration
	onEmit  func(ev HatchetEvent)
}

func (e *recordingEmitter) EmitEvent(_ context.Context, ev HatchetEvent) (EmitResult, error) {
	if e.delay > 0 {
		time.Sleep(e.delay)
	}
	e.mu.Lock()
	err := e.failErr
	hook := e.onEmit
	if err == nil {
		e.events = append(e.events, ev)
	}
	e.mu.Unlock()
	if err != nil {
		return EmitResult{}, err
	}
	if hook != nil {
		hook(ev)
	}
	return EmitResult{HatchetEventID: "hatchet-evt-" + ev.EventID, Accepted: true}, nil
}

func (e *recordingEmitter) list() []HatchetEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]HatchetEvent, len(e.events))
	copy(out, e.events)
	return out
}

func (e *recordingEmitter) setFail(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.failErr = err
}

func makeTestClientCert(t *testing.T, dnsNames []string, cn string) (*x509.CertPool, *x509.Certificate) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-intake-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: cn},
		DNSNames:     dnsNames,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafCert, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatal(err)
	}
	return pool, leafCert
}

func TestIntakeHandler_Authentication(t *testing.T) {
	const validToken = "internal-intake-secret-token-xyz"
	emitter := &recordingEmitter{}
	pool, clientCert := makeTestClientCert(t, []string{"openobserve.internal"}, "openobserve")
	_, untrustedCert := makeTestClientCert(t, []string{"openobserve.internal"}, "openobserve")
	_, wrongSANCert := makeTestClientCert(t, []string{"rogue.internal"}, "rogue")
	// Sign wrongSANCert with the trusted pool? Let's test both untrusted CA and disallowed identity cleanly.
	_ = wrongSANCert

	newTenantReq := func(method, target string, body io.Reader) *http.Request {
		req := httptest.NewRequest(method, target, body)
		return req.WithContext(ContextWithTenantID(req.Context(), "tenant-test"))
	}

	t.Run("unconfigured auth fails closed 401", func(t *testing.T) {
		h, err := NewIntakeHandler(IntakeConfig{Emitter: emitter})
		if err != nil {
			t.Fatal(err)
		}
		req := newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"daily"}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401; body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("constant-time bearer verification", func(t *testing.T) {
		h, err := NewIntakeHandler(IntakeConfig{
			Token:   secret.New(validToken),
			Tokens:  []secret.Secret{secret.New("rotated-token-2")},
			Emitter: emitter,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Missing Authorization -> 401
		req := newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"s1"}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("missing auth status = %d, want 401", rec.Code)
		}

		// Wrong bearer -> 401
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"s1"}`))
		req.Header.Set("Authorization", "Bearer wrong-token")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("wrong bearer status = %d, want 401", rec.Code)
		}

		// Duplicate Authorization headers -> 401
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"s1"}`))
		req.Header.Add("Authorization", "Bearer "+validToken)
		req.Header.Add("Authorization", "Bearer "+validToken)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("duplicate auth header status = %d, want 401", rec.Code)
		}

		// Valid primary bearer -> 202
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"s1","fingerprint":"fp-auth-1"}`))
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("valid primary bearer status = %d, want 202; body=%s", rec.Code, rec.Body.String())
		}

		// Valid secondary (rotated) bearer -> 202
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"s2","fingerprint":"fp-auth-2"}`))
		req.Header.Set("Authorization", "Bearer rotated-token-2")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("valid rotated bearer status = %d, want 202; body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("mTLS verification and identity allowlist", func(t *testing.T) {
		h, err := NewIntakeHandler(IntakeConfig{
			Token:                 secret.New(validToken),
			AllowMTLS:             true,
			ClientCAs:             pool,
			AllowedMTLSIdentities: []string{"openobserve.internal"},
			MTLSTenantMap:         map[string]string{"openobserve.internal": "tenant-test"},
			Emitter:               emitter,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Valid mTLS client cert without bearer -> 202
		req := newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"mtls-ok","fingerprint":"fp-mtls-1"}`))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{clientCert}}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("valid mTLS status = %d, want 202; body=%s", rec.Code, rec.Body.String())
		}

		// Valid mTLS + invalid bearer must still return 401
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"mtls-bad-bearer","fingerprint":"fp-mtls-2"}`))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{clientCert}}
		req.Header.Set("Authorization", "Bearer bad-token")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("valid mTLS + invalid bearer status = %d, want 401", rec.Code)
		}

		// Untrusted CA cert -> 401
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"mtls-untrusted","fingerprint":"fp-mtls-3"}`))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{untrustedCert}}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("untrusted mTLS cert status = %d, want 401", rec.Code)
		}

		// VerifiedChains with disallowed SAN -> 401
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"mtls-wrong-san","fingerprint":"fp-mtls-4"}`))
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{wrongSANCert}}}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("disallowed SAN status = %d, want 401", rec.Code)
		}
	})

	t.Run("RequireMTLS enforces both mTLS and bearer when both configured", func(t *testing.T) {
		h, err := NewIntakeHandler(IntakeConfig{
			Token:                 secret.New(validToken),
			RequireMTLS:           true,
			ClientCAs:             pool,
			AllowedMTLSIdentities: []string{"openobserve.internal"},
			MTLSTenantMap:         map[string]string{"openobserve.internal": "tenant-test"},
			Emitter:               emitter,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Bearer alone fails when RequireMTLS=true
		req := newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"req-mtls"}`))
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("bearer without mTLS status = %d, want 401", rec.Code)
		}

		// mTLS alone fails when bearer token is also configured and RequireMTLS=true
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"req-mtls"}`))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{clientCert}}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("mTLS without bearer status = %d, want 401", rec.Code)
		}

		// Both valid -> 202
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"req-mtls","fingerprint":"fp-both"}`))
		req.Header.Set("Authorization", "Bearer "+validToken)
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{clientCert}}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("both valid status = %d, want 202; body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("method and payload validation", func(t *testing.T) {
		h, err := NewIntakeHandler(IntakeConfig{
			Token:        secret.New(validToken),
			MaxBodyBytes: 64,
			Emitter:      emitter,
		})
		if err != nil {
			t.Fatal(err)
		}
		// GET -> 405
		req := newTenantReq(http.MethodGet, EventIntakePath, nil)
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("GET status = %d, want 405", rec.Code)
		}

		// Oversized -> 413
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"cron.triggered","schedule_name":"`+strings.Repeat("a", 100)+`"}`))
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized status = %d, want 413", rec.Code)
		}

		// Unknown event_type -> 400
		req = newTenantReq(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"totally.unknown"}`))
		req.Header.Set("Authorization", "Bearer "+validToken)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("unknown event_type status = %d, want 400", rec.Code)
		}
	})
}

func TestIntakeHandler_NormalizationAllSources(t *testing.T) {
	const tok = "intake-norm-token"
	fixedNow := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)
	emitter := &recordingEmitter{}

	h, err := NewIntakeHandler(IntakeConfig{
		Token:     secret.New(tok),
		DeployEnv: "prod",
		Emitter:   emitter,
		Now:       func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatal(err)
	}

	post := func(headers map[string]string, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(body))
		req = req.WithContext(ContextWithTenantID(req.Context(), "tenant-test"))
		req.Header.Set("Authorization", "Bearer "+tok)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. OpenObserve flat alert.fired
	rec := post(map[string]string{"X-Correlation-ID": "corr-oo-1"}, `{
		"alert_name": "HighCrashLoopRate",
		"alert_status": "firing",
		"org_name": "default",
		"stream_name": "k8s_logs",
		"severity": "critical",
		"labels": {"namespace": "factory", "pod": "worker-1"},
		"message": "worker-1 crashlooping"
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("openobserve alert.fired status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 2. OpenObserve flat alert.resolved (same labels -> identical fingerprint, transitions state!)
	rec = post(map[string]string{"X-Correlation-ID": "corr-oo-2"}, `{
		"alert_name": "HighCrashLoopRate",
		"alert_status": "resolved",
		"org_name": "default",
		"stream_name": "k8s_logs",
		"labels": {"pod": "worker-1", "namespace": "factory"}
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("openobserve alert.resolved status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Forgejo pr.merged webhook
	rec = post(map[string]string{
		"X-Forgejo-Event":    "pull_request",
		"X-Forgejo-Delivery": "deliv-forge-1",
	}, `{
		"action": "closed",
		"repository": {"full_name": "ortusnova/agentic-orchestration"},
		"pull_request": {
			"number": 254,
			"merged": true,
			"title": "feat: workclass engine",
			"merge_commit_sha": "034654c",
			"head": {"ref": "feat/workclass", "sha": "abc123"},
			"base": {"ref": "main"}
		}
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("forgejo pr.merged status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 4. GitHub pull_request opened -> ignored, not emitted
	rec = post(map[string]string{"X-GitHub-Event": "pull_request"}, `{
		"action": "opened",
		"repository": {"full_name": "ortusnova/agentic-orchestration"},
		"pull_request": {"number": 255, "merged": false, "title": "wip"}
	}`)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"ignored"`) {
		t.Fatalf("github pr opened = %d %s, want 202 ignored", rec.Code, rec.Body.String())
	}

	// 5. GitHub workflow_run ci.failed webhook
	rec = post(map[string]string{
		"X-GitHub-Event":    "workflow_run",
		"X-GitHub-Delivery": "deliv-gh-ci-1",
	}, `{
		"action": "completed",
		"repository": {"full_name": "ortusnova/agentic-orchestration"},
		"workflow_run": {
			"id": 9876,
			"name": "control-plane-ci",
			"conclusion": "failure",
			"head_sha": "deadbeef",
			"head_branch": "main"
		}
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("github ci.failed status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 6. Forgejo commit status failure -> ci.failed
	rec = post(map[string]string{"X-Forgejo-Event": "status"}, `{
		"state": "failure",
		"context": "lint",
		"sha": "cafebabe",
		"repository": {"full_name": "ortusnova/agentic-orchestration"},
		"description": "golangci-lint failed"
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("forgejo status failure = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 7. Hatchet completion callbacks (completed & failed)
	rec = post(nil, `{
		"workflow_run_id": "run-100",
		"workstream_id": "ws-child-1",
		"parent_workstream_id": "ws-parent-1",
		"workclass_id": "ops-repair",
		"status": "COMPLETED",
		"repo": "ortusnova/agentic-orchestration"
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("hatchet completed status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	rec = post(nil, `{
		"workflow_run_id": "run-101",
		"workstream_id": "ws-child-2",
		"status": "FAILED",
		"error": "tests timed out"
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("hatchet failed status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 8. Cron trigger
	rec = post(nil, `{
		"schedule_name": "planner-steward-15m",
		"cron": "*/15 * * * *",
		"workclass_id": "planner-steward",
		"window": "2026-12-10T15:00:00Z"
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("cron trigger status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 9. OpenObserve Alertmanager-style alerts[] batch (second alert duplicates first -> suppressed)
	rec = post(nil, `{
		"status": "firing",
		"commonLabels": {"env": "prod"},
		"alerts": [
			{"status": "firing", "labels": {"alertname": "DiskAlmostFull", "host": "node-1"}, "fingerprint": "fp-am-1"},
			{"status": "firing", "labels": {"alertname": "DiskAlmostFull", "host": "node-1"}, "fingerprint": "fp-am-1"}
		]
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("openobserve batch status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var batchResp IntakeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &batchResp); err != nil {
		t.Fatalf("unmarshal batch response: %v", err)
	}
	if batchResp.Status != "batch" || len(batchResp.Results) != 2 || batchResp.Results[0].Status != "emitted" || batchResp.Results[1].Status != "suppressed" {
		t.Fatalf("unexpected batch response: %+v", batchResp)
	}

	got := emitter.list()
	if len(got) != 9 {
		t.Fatalf("emitted %d events, want 9: %+v", len(got), got)
	}

	// Verify alert.fired & alert.resolved shared the exact same canonical fingerprint despite label key order.
	if got[0].Key != string(EventAlertFired) || got[0].Source != SourceOpenObserve || got[0].Trigger != workclass.TriggerAlert {
		t.Errorf("event[0] = %+v, want openobserve alert.fired", got[0])
	}
	if got[1].Key != string(EventAlertResolved) || got[1].Fingerprint != got[0].Fingerprint {
		t.Errorf("event[1] = %+v, want alert.resolved with matching fingerprint %q", got[1], got[0].Fingerprint)
	}
	if got[0].Correlation.CorrelationID != "corr-oo-1" || got[0].Correlation.DeployEnv != "prod" {
		t.Errorf("event[0] correlation = %+v, want corr-oo-1 + prod", got[0].Correlation)
	}
	if got[2].Key != string(EventPRMerged) || got[2].Source != SourceForgejo || got[2].Correlation.PRNumber != 254 || got[2].Correlation.DeliveryID != "deliv-forge-1" {
		t.Errorf("event[2] = %+v, want forgejo pr.merged #254", got[2])
	}
	if got[3].Key != string(EventCIFailed) || got[3].Source != SourceGitHub || got[3].Trigger != workclass.TriggerCIFailure {
		t.Errorf("event[3] = %+v, want github ci.failed", got[3])
	}
	if got[4].Key != string(EventCIFailed) || got[4].Source != SourceForgejo {
		t.Errorf("event[4] = %+v, want forgejo ci.failed", got[4])
	}
	if got[5].Key != string(EventWorkstreamCompleted) || got[5].Source != SourceHatchet || got[5].Correlation.ParentWorkstreamID != "ws-parent-1" {
		t.Errorf("event[5] = %+v, want hatchet workstream.completed", got[5])
	}
	if got[6].Key != string(EventWorkstreamFailed) || got[6].Source != SourceHatchet {
		t.Errorf("event[6] = %+v, want hatchet workstream.failed", got[6])
	}
	if got[7].Key != string(EventCronTriggered) || got[7].Source != SourceCron || got[7].Trigger != workclass.TriggerSchedule {
		t.Errorf("event[7] = %+v, want cron.triggered", got[7])
	}

	// 10. OpenObserve payload carrying a non-canonical top-level "type" field
	//     (e.g. "realtime") must still route to OpenObserve normalizer, not 400.
	rec = post(nil, `{
		"type": "realtime",
		"alert_name": "RealtimeErrorSpike",
		"alert_status": "firing",
		"org_name": "default",
		"stream_name": "logs"
	}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("openobserve with type=realtime status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	if all := emitter.list(); len(all) != 10 || all[9].Key != string(EventAlertFired) || all[9].Source != SourceOpenObserve {
		t.Fatalf("expected 10th event openobserve alert.fired, got %d: %+v", len(all), all[len(all)-1])
	}
}

func TestIntakeHandler_AlertStormDedupeAndCooldownExpiry(t *testing.T) {
	const tok = "storm-token"
	var nowMu sync.Mutex
	now := time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	emitter := &recordingEmitter{delay: 15 * time.Millisecond}
	h, err := NewIntakeHandler(IntakeConfig{
		Token:    secret.New(tok),
		Cooldown: 5 * time.Minute,
		Emitter:  emitter,
		Now:      clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	alertPayload := `{
		"alert_name": "EgressLatencySpike",
		"alert_status": "firing",
		"org_name": "default",
		"stream_name": "otel",
		"labels": {"service": "cp-egress"}
	}`

	newStormReq := func(body string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(body))
		req = req.WithContext(ContextWithTenantID(req.Context(), "tenant-test"))
		req.Header.Set("Authorization", "Bearer "+tok)
		return req
	}

	// Fire 40 identical alerts concurrently (alert storm under -race).
	const stormSize = 40
	var emittedCount, suppressedCount atomic.Int32
	var wg sync.WaitGroup
	wg.Add(stormSize)
	for range stormSize {
		go func() {
			defer wg.Done()
			req := newStormReq(alertPayload)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Errorf("unexpected status %d: %s", rec.Code, rec.Body.String())
				return
			}
			var resp IntakeResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Errorf("unmarshal: %v", err)
				return
			}
			switch resp.Status {
			case "emitted":
				emittedCount.Add(1)
			case "suppressed":
				suppressedCount.Add(1)
			default:
				t.Errorf("unexpected status %q", resp.Status)
			}
		}()
	}
	wg.Wait()

	if emittedCount.Load() != 1 {
		t.Fatalf("emittedCount = %d, want 1", emittedCount.Load())
	}
	if suppressedCount.Load() != stormSize-1 {
		t.Fatalf("suppressedCount = %d, want %d", suppressedCount.Load(), stormSize-1)
	}
	if len(emitter.list()) != 1 {
		t.Fatalf("emitter received %d events, want 1", len(emitter.list()))
	}

	// Still suppressed at 4m59s.
	advance(4*time.Minute + 59*time.Second)
	req := newStormReq(alertPayload)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var resp IntakeResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if !resp.Deduplicated || resp.Status != "suppressed" {
		t.Fatalf("expected suppressed before cooldown expiry, got %+v", resp)
	}

	// Different source with same fingerprint is NOT suppressed.
	otherSrcReq := newStormReq(`{
		"event_type": "ci.failed",
		"source": "github",
		"fingerprint": "` + emitter.list()[0].Fingerprint + `",
		"repo": "ortusnova/agentic-orchestration"
	}`)
	otherRec := httptest.NewRecorder()
	h.ServeHTTP(otherRec, otherSrcReq)
	var otherResp IntakeResponse
	_ = json.Unmarshal(otherRec.Body.Bytes(), &otherResp)
	if otherResp.Status != "emitted" {
		t.Fatalf("distinct source same fingerprint should emit, got %+v", otherResp)
	}

	// After cooldown expires (+2s -> 5m01s), alert emits again.
	advance(2 * time.Second)
	req = newStormReq(alertPayload)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var afterResp IntakeResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &afterResp)
	if afterResp.Status != "emitted" || afterResp.Deduplicated {
		t.Fatalf("expected emitted after cooldown expiry, got %+v", afterResp)
	}

	// Transient emitter error rolls back dedupe so retry immediately succeeds.
	emitter.setFail(errors.New("hatchet temporarily unavailable"))
	failReq := newStormReq(`{"event_type":"pr.merged","source":"forgejo","fingerprint":"fp-retry","repo":"org/repo"}`)
	failRec := httptest.NewRecorder()
	h.ServeHTTP(failRec, failReq)
	if failRec.Code != http.StatusBadGateway {
		t.Fatalf("emitter failure status = %d, want 502", failRec.Code)
	}
	emitter.setFail(nil)
	retryReq := newStormReq(`{"event_type":"pr.merged","source":"forgejo","fingerprint":"fp-retry","repo":"org/repo"}`)
	retryReq.Header.Set("Authorization", "Bearer "+tok)
	retryRec := httptest.NewRecorder()
	h.ServeHTTP(retryRec, retryReq)
	var retryResp IntakeResponse
	_ = json.Unmarshal(retryRec.Body.Bytes(), &retryResp)
	if retryRec.Code != http.StatusAccepted || retryResp.Status != "emitted" {
		t.Fatalf("retry after emitter failure should emit, got %d %+v", retryRec.Code, retryResp)
	}
}

func TestHTTPHatchetClient_InjectsTokenAndRedactsErrors(t *testing.T) {
	const secretToken = "hatchet-super-secret-token-999"
	var sawAuth, sawPath string
	var failNext atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAuth = r.Header.Get("Authorization")
		sawPath = r.URL.Path
		if failNext.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("internal error echoing " + secretToken))
			return
		}
		var body bytes.Buffer
		_, _ = body.ReadFrom(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"id": "hatchet-id-42"}})
	}))
	defer srv.Close()

	client, err := NewHTTPHatchetClient(HTTPHatchetConfig{
		BaseURL: srv.URL,
		Tenant:  "tenant-prod",
		Token:   secret.New(secretToken),
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetClient: %v", err)
	}

	res, err := client.EmitEvent(context.Background(), HatchetEvent{
		Key:         "alert.fired",
		EventID:     "evt-1",
		Source:      SourceOpenObserve,
		Fingerprint: "fp-1",
		Trigger:     workclass.TriggerAlert,
		OccurredAt:  time.Now().UTC(),
		Correlation: CorrelationMeta{CorrelationID: "corr-1"},
	})
	if err != nil {
		t.Fatalf("EmitEvent: %v", err)
	}
	if !res.Accepted || res.HatchetEventID != "hatchet-id-42" {
		t.Fatalf("EmitEvent result = %+v", res)
	}
	if sawAuth != "Bearer "+secretToken {
		t.Errorf("Authorization = %q, want Bearer secret", sawAuth)
	}
	if sawPath != "/api/v1/tenants/tenant-prod/events" {
		t.Errorf("path = %q", sawPath)
	}

	// SubmitWorkstream hits workflow trigger endpoint.
	receipt, err := client.SubmitWorkstream(context.Background(), ChildWorkstreamSubmission{
		WorkstreamID:       "ws-child-1",
		ParentWorkstreamID: "ws-parent-1",
		SpawnDepth:         1,
		WorkClassID:        workclass.PresetOpsRepair,
		DeliverableAdapter: string(workclass.AdapterEngineering),
		WorkflowName:       "engineering",
		Title:              "Fix crashloop",
	})
	if err != nil {
		t.Fatalf("SubmitWorkstream: %v", err)
	}
	if !receipt.Accepted || receipt.WorkflowRunID != "hatchet-id-42" {
		t.Fatalf("receipt = %+v", receipt)
	}
	if sawPath != "/api/v1/stable/tenants/tenant-prod/workflow-runs/trigger" {
		t.Errorf("submit path = %q", sawPath)
	}

	// Error response must scrub the Hatchet token.
	failNext.Store(true)
	_, err = client.EmitEvent(context.Background(), HatchetEvent{Key: "alert.fired"})
	if err == nil {
		t.Fatal("expected error on 500")
	}
	if strings.Contains(err.Error(), secretToken) {
		t.Fatalf("error leaked Hatchet secret: %v", err)
	}
	if !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("error missing [REDACTED]: %v", err)
	}
}

func TestHTTPHatchetClient_EmitEventGRPC(t *testing.T) {
	const secretToken = "hatchet-grpc-secret-token-xyz"
	var sawPath, sawCT, sawAuth string
	var sawBody []byte

	// Stand up an h2c HTTP/2 server mimicking Hatchet v1 EventsService.Push.
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawPath = r.URL.Path
		sawCT = r.Header.Get("Content-Type")
		sawAuth = r.Header.Get("Authorization")
		sawBody, _ = io.ReadAll(r.Body)

		// Encode protobuf Event{tenant_id: "t-1", event_id: "ev-grpc-99"}
		var respMsg []byte
		respMsg = appendProtoBytes(respMsg, 1, []byte("t-1"))
		respMsg = appendProtoBytes(respMsg, 2, []byte("ev-grpc-99"))
		frame := make([]byte, 5+len(respMsg))
		frame[0] = 0
		frame[1] = byte(len(respMsg) >> 24)
		frame[2] = byte(len(respMsg) >> 16)
		frame[3] = byte(len(respMsg) >> 8)
		frame[4] = byte(len(respMsg))
		copy(frame[5:], respMsg)

		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(frame)
		w.Header().Set("Grpc-Status", "0")
	}))
	protos := new(http.Protocols)
	protos.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = protos
	srv.Start()
	defer srv.Close()

	client, err := NewHTTPHatchetClient(HTTPHatchetConfig{
		BaseURL: "http://hatchet-api.invalid:8080",
		GRPCURL: srv.URL,
		Tenant:  "tenant-prod",
		Token:   secret.New(secretToken),
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetClient: %v", err)
	}
	res, err := client.EmitEvent(context.Background(), HatchetEvent{
		Key:         "alert.fired",
		EventID:     "ev-local-1",
		Source:      SourceOpenObserve,
		Fingerprint: "fp-grpc-1",
		OccurredAt:  time.Date(2026, 12, 13, 3, 0, 0, 0, time.UTC),
		Payload:     map[string]any{"alert": "pod-oom"},
	})
	if err != nil {
		t.Fatalf("EmitEvent gRPC: %v", err)
	}
	if !res.Accepted || res.HatchetEventID != "ev-grpc-99" {
		t.Fatalf("EmitEvent gRPC result = %+v", res)
	}
	if sawPath != "/EventsService/Push" {
		t.Errorf("path = %q, want /EventsService/Push", sawPath)
	}
	if sawCT != "application/grpc" {
		t.Errorf("Content-Type = %q", sawCT)
	}
	if sawAuth != "Bearer "+secretToken {
		t.Errorf("Authorization = %q", sawAuth)
	}
	if len(sawBody) < 10 || !bytes.Contains(sawBody, []byte("alert.fired")) || !bytes.Contains(sawBody, []byte(`"incident_fingerprint":"fp-grpc-1"`)) || !bytes.Contains(sawBody, []byte(`"event_kind":"alert.fired"`)) {
		t.Errorf("unexpected gRPC request frame len=%d body=%q", len(sawBody), sawBody)
	}
}

func TestIntake_StaticTokenPinnedTenantAndFailClosedUnscoped(t *testing.T) {
	if _, err := NewIntakeHandler(IntakeConfig{
		Token:       secret.New("tok-bad"),
		TokenTenant: "../invalid",
	}); err == nil {
		t.Fatal("expected NewIntakeHandler to reject invalid TokenTenant")
	}

	emitter := &recordingEmitter{}
	unpinned, err := NewIntakeHandler(IntakeConfig{
		Token:   secret.New("tok-unpinned"),
		Emitter: emitter,
	})
	if err != nil {
		t.Fatalf("NewIntakeHandler(unpinned): %v", err)
	}
	reqUnpinned := httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"alert.resolved","source":"openobserve","fingerprint":"fp-unpinned"}`))
	reqUnpinned.Header.Set("Authorization", "Bearer tok-unpinned")
	rec := httptest.NewRecorder()
	unpinned.ServeHTTP(rec, reqUnpinned)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unpinned static intake token status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	pinned, err := NewIntakeHandler(IntakeConfig{
		Token:       secret.New("tok-pinned"),
		TokenTenant: "default",
		Emitter:     emitter,
	})
	if err != nil {
		t.Fatalf("NewIntakeHandler(pinned): %v", err)
	}
	reqPinned := httptest.NewRequest(http.MethodPost, EventIntakePath, strings.NewReader(`{"event_type":"alert.resolved","source":"openobserve","fingerprint":"fp-pinned"}`))
	reqPinned.Header.Set("Authorization", "Bearer tok-pinned")
	rec = httptest.NewRecorder()
	pinned.ServeHTTP(rec, reqPinned)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("pinned static intake token status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	emitted := emitter.list()
	if len(emitted) != 1 || emitted[0].TenantID != "default" {
		t.Fatalf("emitted = %+v, want 1 event with TenantID=default", emitted)
	}
}

package e2e

import (
	"bufio"
	"context"
	"crypto/sha1" // #nosec G505 -- RFC 6455 WebSocket handshake requires SHA-1
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func writeTempToken(t *testing.T, val string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(p, []byte(val+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// testWSUpgrade performs an RFC 6455 server-side WebSocket handshake and returns
// the hijacked net.Conn + buffered reader.
func testWSUpgrade(w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.ReadWriter, error) {
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
		return nil, nil, fmt.Errorf("missing key")
	}
	h := sha1.New() // #nosec G401 -- RFC 6455 Sec-WebSocket-Accept
	_, _ = io.WriteString(h, key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
	accept := base64.StdEncoding.EncodeToString(h.Sum(nil))

	hj, ok := w.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("hijack unsupported")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return nil, nil, err
	}
	_, _ = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, rw, nil
}

func testWSReadFrame(br *bufio.Reader) (byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return 0, nil, err
	}
	opcode := hdr[0] & 0x0f
	masked := (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7f)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	var maskKey [4]byte
	if masked {
		if _, err := io.ReadFull(br, maskKey[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(br, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= maskKey[i%4]
		}
	}
	return opcode, payload, nil
}

func testWSWriteText(w io.Writer, msg string) error {
	payload := []byte(msg)
	var frame []byte
	frame = append(frame, 0x81)
	switch {
	case len(payload) < 126:
		frame = append(frame, byte(len(payload)))
	case len(payload) < 65536:
		frame = append(frame, 126, byte(len(payload)>>8), byte(len(payload)))
	default:
		frame = append(frame, 127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(len(payload)))
		frame = append(frame, ext[:]...)
	}
	frame = append(frame, payload...)
	_, err := w.Write(frame)
	return err
}

func TestProbeMultitenantCrossTenantIsolation(t *testing.T) {
	const ctrlTok = "ctrl-mt-secret"
	var leakStory, leakOrgCtx atomic.Bool

	var mu sync.Mutex
	stories := map[string]string{}     // storyID -> tenant
	flows := map[string]string{}       // flowID -> tenant
	quotas := map[string]string{}      // quotaID -> tenant
	bundles := map[string]string{}     // path -> tenant
	overrides := map[string][]string{} // tenant -> jobs
	tokens := map[string]string{}      // tok -> tenant

	orgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		// Tenant A's pinned operator token rejects X-Tenant-ID spoof for tenant-b.
		if auth == "Bearer "+ctrlTok {
			if tid := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); tid != "" && tid != "tenant-a" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"demo-sample-app"}]}}`))
			return
		}
		// Worker attempt token path resolves tenant from token registry.
		tok := strings.TrimPrefix(auth, "Bearer ")
		mu.Lock()
		tid := tokens[tok]
		mu.Unlock()
		if tid == "" || strings.TrimSpace(r.Header.Get("X-AO-Worker-Identity")) == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if tid == "tenant-a" || leakOrgCtx.Load() {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"demo-sample-app"}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
	}))
	defer orgSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		cookie := r.Header.Get("Cookie")
		tenantForReq := func() string {
			if strings.Contains(cookie, "sess-a") || auth == "Bearer tok-appr-a" {
				return "tenant-a"
			}
			if strings.Contains(cookie, "sess-b") || auth == "Bearer tok-appr-b" {
				return "tenant-b"
			}
			if tok, ok := strings.CutPrefix(auth, "Bearer "); ok {
				mu.Lock()
				tid := tokens[tok]
				mu.Unlock()
				return tid
			}
			return ""
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/me":
			tid := tenantForReq()
			if tid == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "tenant_id": tid})
			return

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tokens/mint":
			if auth != "Bearer "+ctrlTok {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			tid := asString(req["tenant_id"])
			flow := asString(req["flow"])
			tok := fmt.Sprintf("minted-%s-%s-%d", tid, flow, time.Now().UnixNano())
			mu.Lock()
			tokens[tok] = tid
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": tok})
			return

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories":
			tid := tenantForReq()
			mu.Lock()
			stories["story-mt-1"] = tid
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "story-mt-1"}})
			return

		case strings.HasPrefix(r.URL.Path, "/api/v1/stories/"):
			tid := tenantForReq()
			if strings.HasSuffix(r.URL.Path, "/cancel") {
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
				return
			}
			if strings.HasSuffix(r.URL.Path, "/approve") {
				if tid != "tenant-a" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 1})
				return
			}
			if tid == "tenant-a" || leakStory.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "story-mt-1"}})
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/flows":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			flows[asString(req["id"])] = tenantForReq()
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"flow": req})
			return

		case strings.HasPrefix(r.URL.Path, "/api/v1/flows/"):
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusOK)
				return
			}
			id := strings.TrimPrefix(r.URL.Path, "/api/v1/flows/")
			mu.Lock()
			owner := flows[id]
			mu.Unlock()
			if owner != tenantForReq() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"flow": map[string]any{"id": id}})
			return

		case r.URL.Path == "/api/v1/metering/quotas":
			tid := tenantForReq()
			switch r.Method {
			case http.MethodPost:
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			case http.MethodPut:
				var req map[string]any
				_ = json.NewDecoder(r.Body).Decode(&req)
				if strings.TrimSpace(asString(req["period"])) == "" {
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": "period is required"})
					return
				}
				mu.Lock()
				quotas[asString(req["id"])] = tid
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]any{"quota": req})
				return
			case http.MethodGet:
				mu.Lock()
				var list []map[string]any
				for qid, qtid := range quotas {
					if qtid == tid {
						list = append(list, map[string]any{"id": qid})
					}
				}
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"quotas": list})
				return
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}

		case strings.HasPrefix(r.URL.Path, "/api/v1/tenants/") && strings.HasSuffix(r.URL.Path, "/memberships"):
			target := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/tenants/"), "/memberships")
			if target != tenantForReq() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusOK)
			return

		case r.URL.Path == "/api/egress/budget-override":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			tid := tenantForReq()
			mu.Lock()
			overrides[tid] = append(overrides[tid], asString(req["job"]))
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			return

		case r.URL.Path == "/api/egress/usage":
			tid := tenantForReq()
			mu.Lock()
			jobs := overrides[tid]
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"jobs": jobs})
			return

		case strings.HasPrefix(r.URL.Path, "/api/v1/bundles/"):
			if auth == "Bearer "+ctrlTok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			tid := tenantForReq()
			if tid == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if r.Method == http.MethodPut {
				mu.Lock()
				bundles[r.URL.Path] = tid
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				return
			}
			mu.Lock()
			owner := bundles[r.URL.Path]
			mu.Unlock()
			if owner != tid {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte("ok"))
			return

		case r.URL.Path == "/mcp/ro/factory-state":
			if auth == "Bearer "+ctrlTok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if tenantForReq() == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			rawTok := strings.TrimPrefix(auth, "Bearer ")
			if !strings.Contains(rawTok, "-mcp-") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:       ctrlSrv.URL,
		OrgContextURL:    orgSrv.URL,
		AuthMode:         "oidc",
		ControlTokenFile: writeTempToken(t, ctrlTok),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.capSet["org-context"] = struct{}{}
	r.actorCache["approver"] = &ActorAuth{Role: "approver", Cookie: "sess-a", Origin: ctrlSrv.URL}
	r.actorCache["approver-b"] = &ActorAuth{Role: "approver-b", Cookie: "sess-b", Origin: ctrlSrv.URL}

	// Happy path: full cross-tenant isolation passes!
	res, err := probeMultitenantCrossTenantIsolation(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeMultitenantCrossTenantIsolation pass case: %v", err)
	}
	if !strings.Contains(res.Detail, "tenant-a vs tenant-b") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Negative case 1: cross-tenant story leak MUST fail the probe.
	leakStory.Store(true)
	if _, err := probeMultitenantCrossTenantIsolation(context.Background(), r, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "cross-tenant leak") {
		t.Fatalf("expected cross-tenant story leak failure, got: %v", err)
	}
	leakStory.Store(false)

	// Negative case 2: cross-tenant org-context leak MUST fail the probe.
	leakOrgCtx.Store(true)
	if _, err := probeMultitenantCrossTenantIsolation(context.Background(), r, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "cross-tenant org-context leak") {
		t.Fatalf("expected cross-tenant org-context leak failure, got: %v", err)
	}
}

func TestProbeSandboxNetworkEgressIsolation(t *testing.T) {
	const ctrlTok = "ctrl-egress-iso"
	var allowConnect atomic.Bool

	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodConnect {
			if allowConnect.Load() {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer egressSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "tenant_id": "tenant-a"})
		case "/api/v1/tokens/mint":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "minted-egress-tok"})
		case "/api/egress/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{"jobs": map[string]any{}})
		case "/mcp/ro/cluster-ro":
			// First reject unscoped static control token (403) to exercise multi-tenant minted fallback!
			if r.Header.Get("Authorization") == "Bearer "+ctrlTok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if r.Header.Get("Authorization") != "Bearer minted-egress-tok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:       ctrlSrv.URL,
		EgressURL:        egressSrv.URL,
		AuthMode:         "bearer",
		ControlTokenFile: writeTempToken(t, ctrlTok),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeSandboxNetworkEgressIsolation(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeSandboxNetworkEgressIsolation pass case: %v", err)
	}
	if !strings.Contains(res.Detail, "direct_egress_checked=true") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Negative case: if CONNECT pastebin.com:443 succeeds (200), probe MUST fail closed.
	allowConnect.Store(true)
	if _, err := probeSandboxNetworkEgressIsolation(context.Background(), r, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "allowlist failed open") {
		t.Fatalf("expected allowlist failed open error, got: %v", err)
	}
	allowConnect.Store(false)

	// Negative case: env=local with empty EgressURL MUST fail closed instead of skipping direct egress check.
	rLocalNoEgress, err := NewRunner(Config{
		Env:              "local",
		ControlURL:       ctrlSrv.URL,
		AuthMode:         "bearer",
		ControlTokenFile: writeTempToken(t, ctrlTok),
	})
	if err != nil {
		t.Fatalf("NewRunner(local no egress): %v", err)
	}
	if _, err := probeSandboxNetworkEgressIsolation(context.Background(), rLocalNoEgress, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "requires --egress-url in local env") {
		t.Fatalf("expected fail-closed error for env=local without --egress-url, got: %v", err)
	}
}

func TestProbeObservabilityCorrelatedOTLPRelay(t *testing.T) {
	const ctrlTok = "ctrl-otlp-test"
	var echoSpoofed atomic.Bool

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "tenant_id": "tenant-a"})
		case "/api/v1/tokens/mint":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "minted-otlp-tok"})
		case "/api/v1/telemetry/otlp/v1/traces":
			if r.Header.Get("Authorization") != "Bearer minted-otlp-tok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			tid := "tenant-a"
			if echoSpoofed.Load() {
				tid = "spoofed-cross-tenant"
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "accepted", "tenant_id": tid})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:       ctrlSrv.URL,
		AuthMode:         "bearer",
		ControlTokenFile: writeTempToken(t, ctrlTok),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeObservabilityCorrelatedOTLPRelay(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeObservabilityCorrelatedOTLPRelay pass case: %v", err)
	}
	if !strings.Contains(res.Detail, "tenant_id=tenant-a") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Negative case: echoing spoofed tenant MUST fail!
	echoSpoofed.Store(true)
	if _, err := probeObservabilityCorrelatedOTLPRelay(context.Background(), r, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "caller-spoofed") {
		t.Fatalf("expected caller-spoofed error, got: %v", err)
	}
}

func TestProbeGovernanceAuditImmutabilityAndApproverRBAC(t *testing.T) {
	var dropAudit atomic.Bool
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/api/egress/budget-override":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if auth == "Bearer op-tok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/v1/stories":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "st-gov-1"}})
		case "/api/v1/stories/st-gov-1/approve":
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 101})
		case "/api/v1/stories/st-gov-1/cancel":
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 102})
		case "/api/v1/stories/st-gov-1":
			audits := []map[string]any{
				{"id": 101, "decision": "approve"},
				{"id": 102, "decision": "cancel"},
			}
			if dropAudit.Load() {
				audits = []map[string]any{{"id": 102, "decision": "cancel"}}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "st-gov-1"}, "audit": audits})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeGovernanceAuditImmutabilityAndApproverRBAC(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeGovernanceAuditImmutabilityAndApproverRBAC pass case: %v", err)
	}
	if !strings.Contains(res.Detail, "approve=101") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Negative case: missing original approve audit row MUST fail.
	dropAudit.Store(true)
	if _, err := probeGovernanceAuditImmutabilityAndApproverRBAC(context.Background(), r, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("expected append-only audit failure, got: %v", err)
	}
}

func TestProbeCatalogFlowsProjectsAndMetering(t *testing.T) {
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		if auth == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost && auth == "Bearer op-tok" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch {
		case r.Method == http.MethodPost && (r.URL.Path == "/api/v1/flows" ||
			r.URL.Path == "/api/v1/catalog/projects" ||
			r.URL.Path == "/api/v1/catalog/repositories" ||
			r.URL.Path == "/api/v1/catalog/workclasses" ||
			r.URL.Path == "/api/v1/metering/usage" ||
			r.URL.Path == "/api/v1/metering/quotas"):
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/metering/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{"records": []map[string]any{{"id": "u1"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/metering/quotas":
			_ = json.NewEncoder(w).Encode(map[string]any{"quotas": []map[string]any{{"id": "q1"}}})
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeCatalogFlowsProjectsAndMetering(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeCatalogFlowsProjectsAndMetering: %v", err)
	}
	if res.Detail == "" {
		t.Fatal("expected non-empty detail")
	}
}

func TestProbeRuntimeTokensAndFilespolicySecurity(t *testing.T) {
	var failOpen atomic.Bool
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failOpen.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{ControlURL: ctrlSrv.URL, AuthMode: "bearer"})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if _, err := probeRuntimeTokensAndFilespolicySecurity(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeRuntimeTokensAndFilespolicySecurity pass case: %v", err)
	}
	failOpen.Store(true)
	if _, err := probeRuntimeTokensAndFilespolicySecurity(context.Background(), r, FlowSpec{}); err == nil {
		t.Fatal("expected fail-closed error when token route returned 200")
	}
}

func TestProbeRuntimeSessionReaperAndAuthModes(t *testing.T) {
	var gets atomic.Int32
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/auth/mode":
			_ = json.NewEncoder(w).Encode(map[string]any{"local_auth": false})
		case r.Method == http.MethodPost && r.URL.Path == "/api/login":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-reap-1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-reap-1":
			status := "active"
			if gets.Add(1) >= 2 {
				status = "hibernated"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-reap-1", "status": status}})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/sessions/sess-reap-1":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeRuntimeSessionReaperAndAuthModes(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeRuntimeSessionReaperAndAuthModes: %v", err)
	}
	if !strings.Contains(res.Detail, `status="hibernated"`) {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeHITLEscalationSSEAndBudgetOverride(t *testing.T) {
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-hitl-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-hitl-1/escalate":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"attention_item_id": "item-hitl-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/inbox":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{"id": "item-hitl-1", "gate_id": "gate-hitl-1", "title": "HITL escalation gate"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sessions/sess-hitl-1/events":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, ": heartbeat\n\nid: 1\nevent: escalation\ndata: {\"kind\":\"hitl_gate\"}\n\n")
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/gates/gate-hitl-1/decision":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 77})
		case r.Method == http.MethodPost && r.URL.Path == "/api/egress/budget-override":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"workstream_id": "ws-1", "ok": true})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
		RunAO: func(_ context.Context, _ []string, _ io.Reader, _, _ io.Writer, _ map[string]string) int {
			return 1 // exercise direct HTTP fallback paths cleanly
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeHITLEscalationSSEAndBudgetOverride(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeHITLEscalationSSEAndBudgetOverride: %v", err)
	}
	if !strings.Contains(res.Detail, "gate-hitl-1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeWorkstreamResearchSpikeHydration(t *testing.T) {
	var emptyOutput atomic.Bool
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/remote-tasks":
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"task_id": "rs-task-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/remote-tasks/rs-task-1":
			if emptyOutput.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{"id": "rs-task-1", "status": "completed"}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{"id": "rs-task-1", "status": "completed", "summary": "README inspected"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/remote-tasks/rs-task-1/events":
			_ = json.NewEncoder(w).Encode(map[string]any{"events": []map[string]any{}})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if _, err := probeWorkstreamResearchSpikeHydration(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeWorkstreamResearchSpikeHydration pass case: %v", err)
	}

	emptyOutput.Store(true)
	if _, err := probeWorkstreamResearchSpikeHydration(context.Background(), r, FlowSpec{}); err == nil || !strings.Contains(err.Error(), "empty output") {
		t.Fatalf("expected empty output error, got: %v", err)
	}
}

func TestProbeEgressProviderFailover429AndWSClient(t *testing.T) {
	var reqCount atomic.Int32
	fakeLLMSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(reqCount.Load())
		list := make([]map[string]any, n)
		for i := range list {
			list[i] = map[string]any{"path": "/v1/chat/completions"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": list})
	}))
	defer fakeLLMSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/sessions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-fo-1"}})
		case "/api/egress/usage":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/api/v1/acp":
			conn, rw, err := testWSUpgrade(w, r)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			for {
				op, payload, err := testWSReadFrame(rw.Reader)
				if err != nil || op == 0x8 {
					return
				}
				var msg map[string]any
				_ = json.Unmarshal(payload, &msg)
				id := msg["id"]
				method := asString(msg["method"])
				switch method {
				case "initialize":
					_ = testWSWriteText(rw, fmt.Sprintf(`{"jsonrpc":"2.0","id":%v,"result":{"protocolVersion":1}}`, id))
				case "session/load":
					_ = testWSWriteText(rw, fmt.Sprintf(`{"jsonrpc":"2.0","id":%v,"result":{"loaded":true}}`, id))
				case "session/prompt":
					reqCount.Add(1)
					_ = testWSWriteText(rw, `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"fallback model reply ok"}}}}`)
					_ = testWSWriteText(rw, fmt.Sprintf(`{"jsonrpc":"2.0","id":%v,"result":{"stopReason":"end_turn"}}`, id))
				}
				_ = rw.Flush()
			}
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		FakeLLMURL:        fakeLLMSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.capSet["fake-fixtures"] = struct{}{}

	res, err := probeEgressProviderFailover429(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeEgressProviderFailover429: %v", err)
	}
	if !strings.Contains(res.Detail, "fake_llm_delta=2") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Also verify wsStatusError formatting cleanly.
	hsErr := &wsStatusError{StatusCode: 403, Status: "403 Forbidden"}
	if !strings.Contains(hsErr.Error(), "403") {
		t.Fatalf("unexpected wsStatusError: %s", hsErr.Error())
	}
}

func TestDexApproveDeviceAndAuthHelpers(t *testing.T) {
	dexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/device":
			_, _ = io.WriteString(w, `<form action="/device/code" method="post"><input name="user_code" value=""/></form>`)
		case r.Method == http.MethodPost && r.URL.Path == "/device/code":
			_, _ = io.WriteString(w, `<a href="/auth/local?req=abc">Login with Email</a>`)
		case r.Method == http.MethodGet && r.URL.Path == "/auth/local":
			_, _ = io.WriteString(w, `<form action="/auth/local" method="post"><input name="login" value=""/><input name="password" value=""/></form>`)
		case r.Method == http.MethodPost && r.URL.Path == "/auth/local":
			_, _ = io.WriteString(w, `<form action="/approval" method="post"><input type="hidden" name="req" value="abc"/><input type="submit" name="approval" value="approve"/></form>`)
		case r.Method == http.MethodPost && r.URL.Path == "/approval":
			_, _ = io.WriteString(w, `<h1>Device authorized - You may now close this window</h1>`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer dexSrv.Close()

	if err := DexApproveDevice(context.Background(), dexSrv.Client(), dexSrv.URL+"/device", "ABCD-1234", "operator@example.local", "dev-password"); err != nil {
		t.Fatalf("DexApproveDevice: %v", err)
	}

	if got := findLocalConnectorLink(`<a href="/auth/local?req=1">local</a>`); got != "/auth/local?req=1" {
		t.Fatalf("findLocalConnectorLink = %q", got)
	}

	r, err := NewRunner(Config{ControlURL: dexSrv.URL, AuthMode: "oidc"})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if r.RunID() == "" {
		t.Fatal("RunID() must be non-empty")
	}
	for _, role := range []string{"operator", "planner", "approver", "approver-b", "operator-b"} {
		em, pw := r.credentialsForRole(role)
		if em == "" || pw == "" {
			t.Errorf("credentialsForRole(%q) returned empty (%q, %q)", role, em, pw)
		}
	}
}

func TestProbeAuthCLIDeviceLoginAndHelpers(t *testing.T) {
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/me" && r.Header.Get("Authorization") == "Bearer device-id-jwt" {
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "email": "operator@example.local"})
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer ctrlSrv.Close()

	dexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<h1>Login successful</h1>`)
	}))
	defer dexSrv.Close()

	r, err := NewRunner(Config{
		ControlURL: ctrlSrv.URL,
		OIDCIssuer: dexSrv.URL,
		AuthMode:   "oidc",
		RunAO: func(_ context.Context, args []string, _ io.Reader, _, stderr io.Writer, _ map[string]string) int {
			var credsPath string
			for i := 0; i < len(args)-1; i++ {
				if args[i] == "--credentials-file" {
					credsPath = args[i+1]
				}
			}
			_, _ = fmt.Fprintf(stderr, "Authorize this device at: %s/device\nEnter user code: WXYZ-9876\n", dexSrv.URL)
			if credsPath != "" {
				_ = os.WriteFile(credsPath, []byte(`{"id_token":"device-id-jwt"}`), 0o600)
			}
			return 0
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeAuthCLIDeviceLogin(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeAuthCLIDeviceLogin: %v", err)
	}
	if !strings.Contains(res.Detail, "operator@example.local") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Cover helper functions in probes.go and probe_auth.go.
	if asset := extractFirstSPAAsset(`<script src="/assets/app.js"></script>`); asset != "/assets/app.js" {
		t.Fatalf("extractFirstSPAAsset = %q", asset)
	}
	if asset := extractFirstSPAAsset(`import("/_app/immutable/entry.js")`); asset != "/_app/immutable/entry.js" {
		t.Fatalf("extractFirstSPAAsset fallback = %q", asset)
	}
	if got := asInt64(json.Number("42")); got != 42 {
		t.Fatalf("asInt64(json.Number) = %d, want 42", got)
	}
	if got := asInt64(float64(99)); got != 99 {
		t.Fatalf("asInt64(float64) = %d, want 99", got)
	}
	if got := asInt64(int64(7)); got != 7 {
		t.Fatalf("asInt64(int64) = %d, want 7", got)
	}
	reqs, toks := extractUsageTotals(map[string]any{
		"totals": map[string]any{"requests": float64(3), "total_tokens": float64(500)},
	})
	if reqs != 3 || toks != 500 {
		t.Fatalf("extractUsageTotals = (%d, %d), want (3, 500)", reqs, toks)
	}
	if _, err := readOptionalTokenFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("expected error reading missing token file")
	}
}

func TestProbeWorkstreamGoalApproveEngineeringPR(t *testing.T) {
	var llmReqs atomic.Int32
	fakeLLMSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(llmReqs.Load())
		reqs := make([]map[string]any, n)
		for i := range reqs {
			reqs[i] = map[string]any{"path": "/v1/chat/completions"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": reqs})
	}))
	defer fakeLLMSrv.Close()

	var runID string
	fakeGitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"pulls": []map[string]any{{
				"number":   42,
				"title":    "PR for " + runID,
				"body":     "Automated engineering PR",
				"html_url": "http://fake-git.localhost:8091/demo/sample-app/pull/42",
				"head":     map[string]any{"ref": "ao/" + runID},
			}},
		})
	}))
	defer fakeGitSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "goal-eng-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "story-eng-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories/story-eng-1/approve":
			llmReqs.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 11})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/remote-tasks":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tasks": []map[string]any{{
					"task_id":  "ws-eng-1",
					"story_id": "story-eng-1",
					"title":    "workstream " + runID,
					"status":   "completed",
					"pr_url":   "http://fake-git.localhost:8091/demo/sample-app/pull/42",
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stories/story-eng-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "story-eng-1", "status": "done"}})
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		FakeLLMURL:        fakeLLMSrv.URL,
		FakeGitURL:        fakeGitSrv.URL,
		AuthMode:          "bearer",
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
		ControlTokenFile:  writeTempToken(t, "ctrl-tok"),
		RunAO: func(_ context.Context, _ []string, _ io.Reader, _, _ io.Writer, _ map[string]string) int {
			return 1 // exercise HTTP fallback paths
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	runID = r.runID
	r.capSet["fake-fixtures"] = struct{}{}

	res, err := probeWorkstreamGoalApproveEngineeringPR(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeWorkstreamGoalApproveEngineeringPR: %v", err)
	}
	if !strings.Contains(res.Detail, "story=story-eng-1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeStewardsDirectHatchetRuns(t *testing.T) {
	var runSeq atomic.Int32
	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/workflow-runs/trigger") {
			id := fmt.Sprintf("hrun-%d", runSeq.Add(1))
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"run": map[string]any{"metadata": map[string]any{"id": id}}})
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/workflow-runs/") {
			_ = json.NewEncoder(w).Encode(map[string]any{"run": map[string]any{"status": "COMPLETED"}})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer hatchetSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:       hatchetSrv.URL,
		HatchetURL:       hatchetSrv.URL,
		HatchetTenant:    "tenant-uuid-1",
		HatchetTokenFile: writeTempToken(t, "hatchet-jwt"),
		AuthMode:         "bearer",
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if res, err := probeStewardPlannerSpecReleaseRuns(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardPlannerSpecReleaseRuns: %v", err)
	} else if !strings.Contains(res.Detail, "Hatchet steward runs completed") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	if res, err := probeStewardOpsRepairRun(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardOpsRepairRun: %v", err)
	} else if !strings.Contains(res.Detail, "ops-repair") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeInteractiveACPSessionAndProxy(t *testing.T) {
	var turnCount atomic.Int32
	fakeLLMSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(turnCount.Load())
		reqs := make([]map[string]any, n)
		for i := range reqs {
			reqs[i] = map[string]any{"path": "/v1/chat/completions"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": reqs})
	}))
	defer fakeLLMSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-int-1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/egress/usage":
			w.Header().Set("Content-Type", "application/json")
			n := turnCount.Load()
			_ = json.NewEncoder(w).Encode(map[string]any{"totals": map[string]any{"requests": n, "total_tokens": n * 100}})
		case r.URL.Path == "/api/v1/acp":
			if r.Header.Get("Origin") == "https://untrusted.example" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			conn, rw, err := testWSUpgrade(w, r)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			for {
				op, payload, err := testWSReadFrame(rw.Reader)
				if err != nil || op == 0x8 {
					return
				}
				var msg map[string]any
				_ = json.Unmarshal(payload, &msg)
				id := msg["id"]
				switch asString(msg["method"]) {
				case "initialize":
					_ = testWSWriteText(rw, fmt.Sprintf(`{"jsonrpc":"2.0","id":%v,"result":{"protocolVersion":1}}`, id))
				case "session/load":
					_ = testWSWriteText(rw, fmt.Sprintf(`{"jsonrpc":"2.0","id":%v,"result":{"loaded":true}}`, id))
				case "session/prompt":
					turnCount.Add(1)
					_ = testWSWriteText(rw, `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"workspace verified ok"}}}}`)
					_ = testWSWriteText(rw, fmt.Sprintf(`{"jsonrpc":"2.0","id":%v,"result":{"stopReason":"end_turn"}}`, id))
				}
				_ = rw.Flush()
			}
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		FakeLLMURL:        fakeLLMSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.capSet["fake-fixtures"] = struct{}{}

	res, err := probeInteractiveACPSessionAndProxy(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeInteractiveACPSessionAndProxy: %v", err)
	}
	if !strings.Contains(res.Detail, "sess-int-1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeStewardMultiTenantIntakeAndFallback(t *testing.T) {
	const ctrlTok = "ctrl-intake-mt"
	var mintedCount atomic.Int32
	seenFP := map[string]bool{}
	var mu sync.Mutex

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/api/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "tenant_id": "tenant-a"})
		case "/api/v1/tokens/mint":
			mintedCount.Add(1)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "minted-intake-tok"})
		case "/v1/events/intake":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if auth == "Bearer static-intake-tok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			fp := asString(body["fingerprint"])
			mu.Lock()
			dup := seenFP[fp]
			seenFP[fp] = true
			mu.Unlock()
			status := "emitted"
			if dup {
				status = "suppressed"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": status, "event_id": "ev-1", "hatchet_event_id": "hev-1"})
		case "/mcp/ro/factory-state":
			if auth == "Bearer "+ctrlTok {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:           ctrlSrv.URL,
		AuthMode:             "bearer",
		ControlTokenFile:     writeTempToken(t, ctrlTok),
		EventIntakeTokenFile: writeTempToken(t, "static-intake-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if res, err := probeStewardEventIntakeAndOpsTriage(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardEventIntakeAndOpsTriage: %v", err)
	} else if !strings.Contains(res.Detail, "dedupe suppressed") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
	if mintedCount.Load() == 0 {
		t.Fatal("expected tenant-scoped intake token mint fallback to trigger")
	}

	// Also exercise planner/spec/release intake fallback path (no HatchetURL).
	rFallback, err := NewRunner(Config{
		ControlURL:       ctrlSrv.URL,
		AuthMode:         "bearer",
		ControlTokenFile: writeTempToken(t, ctrlTok),
	})
	if err != nil {
		t.Fatalf("NewRunner fallback: %v", err)
	}
	rFallback.actorCache["intake"] = &ActorAuth{Role: "intake", BearerToken: "minted-intake-tok"}
	if _, err := probeStewardPlannerSpecReleaseRuns(context.Background(), rFallback, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardPlannerSpecReleaseRuns fallback: %v", err)
	}
}

func TestRunMCPStdioBatchAndCLIGoalLifecycle(t *testing.T) {
	r, err := NewRunner(Config{
		ControlURL:        "http://127.0.0.1:18793",
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		RunAO: func(_ context.Context, args []string, _ io.Reader, stdout, _ io.Writer, _ map[string]string) int {
			switch args[0] {
			case "mcp-serve":
				_, _ = io.WriteString(stdout, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"tools\":[{\"name\":\"dispatch_task\"}]}}\n{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"structuredContent\":{\"task_id\":\"t-mcp-1\"}}}\n")
				return 0
			case "goal":
				if len(args) > 1 && args[1] == "add" {
					_, _ = io.WriteString(stdout, `{"id":"goal-cli-1"}`)
					return 0
				}
				_, _ = io.WriteString(stdout, `{"ok":true}`)
				return 0
			}
			return 1
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	op, err := r.ResolveActor(context.Background(), "operator")
	if err != nil {
		t.Fatalf("ResolveActor: %v", err)
	}

	// Test runMCPStdioBatch via RunAO stdio loop.
	resps, err := r.runMCPStdioBatch(context.Background(), op, []map[string]any{
		{"jsonrpc": "2.0", "id": 1, "method": "initialize"},
		{"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
		{"jsonrpc": "2.0", "id": 3, "method": "tools/call"},
	})
	if err != nil || len(resps) != 3 {
		t.Fatalf("runMCPStdioBatch = (%d, %v), want 3", len(resps), err)
	}

	// Test CLI goal creation & mutation paths.
	gid, err := r.createGoalForLifecycle(context.Background(), op, "CLI Lifecycle Goal")
	if err != nil || gid != "goal-cli-1" {
		t.Fatalf("createGoalForLifecycle = (%q, %v), want goal-cli-1", gid, err)
	}
	if err := r.runGoalMutation(context.Background(), op, gid, "pause", []string{"goal", "pause", gid}, "/api/ao/goals/"+gid+"/pause", map[string]any{"reason": "pause"}); err != nil {
		t.Fatalf("runGoalMutation CLI: %v", err)
	}
}

func TestRegistryDiscoveryAndExternalParsingEdgeCases(t *testing.T) {
	root := repoRootFromE2ETest(t)
	flowsPath := filepath.Join(root, "e2e", "flows.yaml")

	// DiscoverFlowsPath via explicit, env, and directory walk-up.
	if got, err := DiscoverFlowsPath(flowsPath, ""); err != nil || got != flowsPath {
		t.Fatalf("DiscoverFlowsPath(explicit) = (%q, %v)", got, err)
	}
	t.Setenv("AO_E2E_FLOWS", flowsPath)
	if got, err := DiscoverFlowsPath("", ""); err != nil || got != flowsPath {
		t.Fatalf("DiscoverFlowsPath(env) = (%q, %v)", got, err)
	}
	t.Setenv("AO_E2E_FLOWS", "")
	if got, err := DiscoverFlowsPath("", filepath.Join(root, "control-plane", "internal", "e2e")); err != nil || got != flowsPath {
		t.Fatalf("DiscoverFlowsPath(walkup) = (%q, %v)", got, err)
	}
	if _, err := DiscoverFlowsPath(filepath.Join(t.TempDir(), "nope.yaml"), ""); err == nil {
		t.Fatal("expected error for missing explicit flows path")
	}

	// normalizeOutcomeStatus variants.
	for _, tc := range []struct {
		raw  string
		want OutcomeStatus
	}{
		{"ok", OutcomePass},
		{"PASSED", OutcomePass},
		{"error", OutcomeFail},
		{"FAILED", OutcomeFail},
		{"skipped", OutcomeSkip},
		{"deferred", OutcomeDeferred},
	} {
		got, err := normalizeOutcomeStatus(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("normalizeOutcomeStatus(%q) = (%q, %v), want %q", tc.raw, got, err, tc.want)
		}
	}
	if _, err := normalizeOutcomeStatus("mystery"); err == nil {
		t.Fatal("expected error for unknown outcome status")
	}

	// ParseExternalResults array & map forms + invalid inputs.
	arrRes, err := ParseExternalResults([]byte(`[{"probe":"p1","status":"PASSED"},{"flow_id":"f2","status":"SKIPPED"}]`))
	if err != nil || arrRes["p1"].Status != OutcomePass || arrRes["f2"].Status != OutcomeSkip {
		t.Fatalf("ParseExternalResults(array) = (%v, %v)", arrRes, err)
	}
	mapRes, err := ParseExternalResults([]byte(`{"p3":{"status":"DEFERRED"},"p4":{"status":"FAILED"}}`))
	if err != nil || mapRes["p3"].Status != OutcomeDeferred || mapRes["p4"].Status != OutcomeFail {
		t.Fatalf("ParseExternalResults(map) = (%v, %v)", mapRes, err)
	}
	if _, err := ParseExternalResults([]byte("   ")); err == nil {
		t.Fatal("expected error on empty external results")
	}
	if _, err := ParseExternalResults([]byte(`[{"status":"PASS"}]`)); err == nil {
		t.Fatal("expected error when both probe and flow_id are missing")
	}

	// Helper coverage: asInt64, pollUntil timeout, fakeLLMRequests error.
	if got := asInt64(int(5)); got != 5 {
		t.Fatalf("asInt64(int) = %d", got)
	}
	if got := asInt64(struct{}{}); got != 0 {
		t.Fatalf("asInt64(other) = %d, want 0", got)
	}
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := pollUntil(shortCtx, 5*time.Millisecond, func(context.Context) (bool, error) { return false, nil }); err == nil {
		t.Fatal("expected pollUntil timeout error")
	}
}

func TestProbeGovernanceProtectedPathAndCLICoverage(t *testing.T) {
	var createdProposalID string
	var mu sync.Mutex
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/api/v1/boundary-proposals":
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mu.Lock()
			pid := createdProposalID
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"proposals": []map[string]any{{
					"id":                   pid,
					"attention_item_id":    pid,
					"forge_merge_required": true,
					"proposal_pr_only":     true,
				}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/remote-tasks":
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "workclass requires approval"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/inbox":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			pid := firstNonEmptyStr(asString(body["id"]), "bp-1")
			mu.Lock()
			createdProposalID = pid
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"item": map[string]any{"id": pid}})
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/ao/gates/") && strings.HasSuffix(r.URL.Path, "/decision"):
			if auth == "Bearer op-tok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 55})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "st-prot-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories/st-prot-1/approve":
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 56})
		case strings.Contains(r.URL.Path, "/workflow-runs"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rows": []map[string]any{{
					"metadata":           map[string]any{"id": "hrun-prot-1"},
					"additionalMetadata": map[string]any{"story_id": "st-prot-1"},
					"status":             "FAILED",
					"errorMessage":       "verify_gate refused protected_path edit: arch-boundary escalation required",
				}},
			})
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		HatchetURL:        ctrlSrv.URL,
		HatchetTenant:     "t1",
		HatchetTokenFile:  writeTempToken(t, "hat-tok"),
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
		ControlTokenFile:  writeTempToken(t, "ctrl-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.capSet["k8s-sandbox"] = struct{}{}
	r.capSet["fake-fixtures"] = struct{}{}

	res, err := probeWorkclassGovernedBoundaryAndUpstream(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeWorkclassGovernedBoundaryAndUpstream: %v", err)
	}
	if !strings.Contains(res.Detail, "hrun-prot-1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeProviderCustodyAndPlanningCLIFlows(t *testing.T) {
	var connected atomic.Bool
	var ctrlURL string
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		cookie := r.Header.Get("Cookie")
		if auth == "" && cookie == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if cookie != "" && r.Method == http.MethodPost && r.Header.Get("Origin") != ctrlURL {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch {
		case r.URL.Path == "/api/v1/models":
			_ = json.NewEncoder(w).Encode(map[string]any{"models": []map[string]any{{"alias": "default"}}})
		case r.URL.Path == "/api/v1/auth/providers":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"providers": []map[string]any{{"provider": "anthropic", "connected": connected.Load()}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/providers/anthropic/connect":
			connected.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"connected": true})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/auth/providers/anthropic":
			connected.Store(false)
			_ = json.NewEncoder(w).Encode(map[string]any{"revoked": true})
		case r.URL.Path == "/api/projects":
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []map[string]any{{"slug": "demo"}}})
		case r.URL.Path == "/api/projects/demo":
			_ = json.NewEncoder(w).Encode(map[string]any{"slug": "demo"})
		case r.URL.Path == "/api/projects/demo/graph":
			_ = json.NewEncoder(w).Encode(map[string]any{"nodes": []any{}})
		case r.URL.Path == "/api/projects/demo/validation":
			_ = json.NewEncoder(w).Encode(map[string]any{"valid": true})
		case r.URL.Path == "/api/projects/demo/sync/retry":
			_ = json.NewEncoder(w).Encode(map[string]any{"queued": true})
		case r.URL.Path == "/api/v1/planning-store/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case r.URL.Path == "/api/v1/planning-store/deliveries":
			_ = json.NewEncoder(w).Encode(map[string]any{"deliveries": []any{}})
		case r.URL.Path == "/api/v1/planning-store/backlog":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case r.URL.Path == "/api/v1/planning-store/snapshot":
			_ = json.NewEncoder(w).Encode(map[string]any{"goals_yaml": "goals: []"})
		case r.URL.Path == "/api/v1/spec-prs":
			_ = json.NewEncoder(w).Encode(map[string]any{"spec_prs": []any{}})
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()
	ctrlURL = ctrlSrv.URL

	r, err := NewRunner(Config{
		ControlURL:       ctrlSrv.URL,
		AuthMode:         "oidc",
		ControlTokenFile: writeTempToken(t, "ctrl-tok"),
		RunAO: func(_ context.Context, args []string, _ io.Reader, stdout, _ io.Writer, _ map[string]string) int {
			switch args[0] {
			case "auth":
				if len(args) > 1 && args[1] == "models" {
					_, _ = io.WriteString(stdout, `{"models":[{"alias":"default"}]}`)
					return 0
				}
				if len(args) > 1 && args[1] == "connect" {
					connected.Store(true)
					_, _ = io.WriteString(stdout, `{"connected":true}`)
					return 0
				}
				if len(args) > 1 && args[1] == "revoke" {
					connected.Store(false)
					_, _ = io.WriteString(stdout, `{"revoked":true}`)
					return 0
				}
			case "spec-prs":
				_, _ = io.WriteString(stdout, `{"spec_prs":[]}`)
				return 0
			}
			return 1
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.actorCache["operator"] = &ActorAuth{Role: "operator", Cookie: "op-cookie", Origin: ctrlSrv.URL}
	r.actorCache["approver"] = &ActorAuth{Role: "approver", Cookie: "appr-cookie", Origin: ctrlSrv.URL}

	if _, err := probeAuthProviderCustodyAndModels(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeAuthProviderCustodyAndModels: %v", err)
	}
	if _, err := probePlanningProjectsGraphSyncAndSpecPRs(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probePlanningProjectsGraphSyncAndSpecPRs: %v", err)
	}
}

func TestProbeRuntimeTasksGrantAndAOLifecycleCoverage(t *testing.T) {
	var goalState string
	goalState = "active"
	var goalPrio = 50
	var mu sync.Mutex

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		auth := r.Header.Get("Authorization")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/remote-tasks":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"task_id": "rt-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/remote-tasks":
			_ = json.NewEncoder(w).Encode(map[string]any{"tasks": []map[string]any{{"task_id": "rt-1", "status": "queued"}}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/remote-tasks/rt-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{"task_id": "rt-1", "status": "queued"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/remote-tasks/rt-1/cancel":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "cancelled"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"session": map[string]any{"id": "sess-grant-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-grant-1/grant":
			if auth == "Bearer op-tok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"granted": true})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sessions/sess-grant-1/checkpoint":
			_ = json.NewEncoder(w).Encode(map[string]any{"checkpoint_id": "ckpt-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "goal-lc-1", "status": "active", "priority": 50}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/ao/goals/goal-lc-1":
			mu.Lock()
			st, pr := goalState, goalPrio
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"goal": map[string]any{"id": "goal-lc-1", "status": st, "priority": pr}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals/goal-lc-1/pause":
			mu.Lock()
			goalState = "paused"
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "paused"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals/goal-lc-1/resume":
			mu.Lock()
			goalState = "active"
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "active"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/ao/goals/goal-lc-1/reprioritize":
			mu.Lock()
			goalPrio = 15
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"priority": 15})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "st-lc-1"}})
		case r.Method == http.MethodPost && (r.URL.Path == "/api/v1/stories/st-lc-1/reject" || r.URL.Path == "/api/v1/stories/st-lc-1/cancel"):
			if auth == "Bearer op-tok" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 88})
		case r.URL.Path == "/api/ao/workstreams":
			_ = json.NewEncoder(w).Encode(map[string]any{"workstreams": []any{}})
		case strings.HasPrefix(r.URL.Path, "/api/ao/workstreams/") && strings.HasSuffix(r.URL.Path, "/commands"):
			if auth == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
		RunAO: func(_ context.Context, args []string, _ io.Reader, stdout, _ io.Writer, _ map[string]string) int {
			switch args[0] {
			case "session":
				if len(args) > 1 && args[1] == "create" {
					_, _ = io.WriteString(stdout, `{"session":{"id":"sess-grant-1"}}`)
					return 0
				}
				_, _ = io.WriteString(stdout, `{"ok":true}`)
				return 0
			case "workstreams":
				_, _ = io.WriteString(stdout, `{"workstreams":[]}`)
				return 0
			}
			return 1
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if _, err := probeRuntimeRemoteTaskCancelAndSessionGrant(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeRuntimeRemoteTaskCancelAndSessionGrant: %v", err)
	}
	if _, err := probeAOGoalStoryLifecycleAndCommands(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeAOGoalStoryLifecycleAndCommands: %v", err)
	}
}

func TestRegistryValidationAndOverlayErrorCoverage(t *testing.T) {
	// Exercise remaining Validate() and MergeOverlay() error branches cleanly.
	badSpecs := []string{
		`schema_version: 99`,
		"schema_version: 1\nprofiles: {}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: ['']}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: [a, a]}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 150}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: []",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: '', title: t1, priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: f1, title: '', priority: P0, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P9, tier: uncovered}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: bogus}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: behavioral_e2e}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered, requires: ['']}]",
		"schema_version: 1\nprofiles: {default: {capabilities: []}}\nratchet: {default: 90}\nflows: [{id: f1, title: t1, priority: P0, tier: uncovered, covers: {roles: ['']}}]",
	}
	for i, raw := range badSpecs {
		if _, err := ParseRegistry([]byte(raw)); err == nil {
			t.Errorf("badSpecs[%d] unexpectedly passed ParseRegistry", i)
		}
	}

	var nilReg *Registry
	if err := nilReg.Validate(); err == nil {
		t.Fatal("nilReg.Validate expected error")
	}
	if _, _, _, err := nilReg.ResolveProfile("local"); err == nil {
		t.Fatal("nilReg.ResolveProfile expected error")
	}
	if err := nilReg.MergeOverlay(OverlayDoc{}); err == nil {
		t.Fatal("nilReg.MergeOverlay expected error")
	}
}

func TestProbeCIRehearsalAndOrgContextEmbeddingsCoverage(t *testing.T) {
	var embedReqs atomic.Int32
	fakeLLMSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(embedReqs.Load())
		reqs := make([]map[string]any, n)
		for i := range reqs {
			reqs[i] = map[string]any{"path": "/v1/embeddings"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": reqs})
	}))
	defer fakeLLMSrv.Close()

	orgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		params, _ := req["params"].(map[string]any)
		if asString(params["name"]) == "search_org_context" {
			embedReqs.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
	}))
	defer orgSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "tenant_id": "tenant-a"})
		case "/api/v1/ci/rehearse":
			if r.Header.Get("Authorization") == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if firstNonEmptyStr(asString(body["repository"]), asString(body["repo"])) != "demo/sample-app" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"run_id": "ci-run-1", "status": "queued"})
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		OrgContextURL:     orgSrv.URL,
		FakeLLMURL:        fakeLLMSrv.URL,
		AuthMode:          "bearer",
		ControlTokenFile:  writeTempToken(t, "ctrl-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
		OperatorTokenFile: writeTempToken(t, "op-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.capSet["fake-fixtures"] = struct{}{}

	if res, err := probeContextOrgContextEmbeddings(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeContextOrgContextEmbeddings: %v", err)
	} else if !strings.Contains(res.Detail, "embeddings_delta=1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	if res, err := probeCIRehearsalTriggerAndFailClosed(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeCIRehearsalTriggerAndFailClosed: %v", err)
	} else if !strings.Contains(res.Detail, "status=202") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}

	// Also exercise org-context AllowDummyLLMKey + EgressURL plumbing branch.
	egressEmbedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "upstream_unavailable"}})
	}))
	defer egressEmbedSrv.Close()

	rDummy, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		OrgContextURL:     orgSrv.URL,
		EgressURL:         egressEmbedSrv.URL,
		AllowDummyLLMKey:  true,
		AuthMode:          "bearer",
		ControlTokenFile:  writeTempToken(t, "ctrl-tok"),
		ApproverTokenFile: writeTempToken(t, "appr-tok"),
		OperatorTokenFile: writeTempToken(t, "op-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner dummy: %v", err)
	}
	if res, err := probeContextOrgContextEmbeddings(context.Background(), rDummy, FlowSpec{}); err != nil {
		t.Fatalf("probeContextOrgContextEmbeddings(dummy-key): %v", err)
	} else if !strings.Contains(res.Detail, "dummy-key mode") {
		t.Fatalf("unexpected dummy-key detail: %s", res.Detail)
	}
}

func TestProbeAuthDexPKCESPAAndRBACCoverage(t *testing.T) {
	var ctrlURL string
	dexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/auth":
			_, _ = io.WriteString(w, `<a href="/auth/local">Local</a>`)
		case r.Method == http.MethodGet && r.URL.Path == "/auth/local":
			_, _ = io.WriteString(w, `<form action="/auth/local" method="post"><input name="login"/><input name="password"/></form>`)
		case r.Method == http.MethodPost && r.URL.Path == "/auth/local":
			_ = r.ParseForm()
			code := "code-op"
			if strings.Contains(r.FormValue("login"), "approver") {
				code = "code-appr"
			}
			http.Redirect(w, r, ctrlURL+"/api/auth/callback?code="+code, http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer dexSrv.Close()

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie := r.Header.Get("Cookie")
		switch {
		case r.URL.Path == "/":
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, `<!doctype html><html><head><script src="/assets/app.js"></script></head><body><div id="app"></div></body></html>`)
		case r.URL.Path == "/assets/app.js":
			w.Header().Set("Content-Type", "application/javascript")
			_, _ = io.WriteString(w, `console.log("ao spa ok");`)
		case r.URL.Path == "/api/auth/mode":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"oidc_enabled": true})
		case r.URL.Path == "/api/auth/login":
			http.Redirect(w, r, dexSrv.URL+"/auth", http.StatusFound)
		case r.URL.Path == "/api/auth/callback":
			val := "cookie-op"
			if r.URL.Query().Get("code") == "code-appr" {
				val = "cookie-appr"
			}
			http.SetCookie(w, &http.Cookie{Name: "workbench_session", Value: val, HttpOnly: true, Path: "/"})
			http.Redirect(w, r, ctrlURL+"/", http.StatusFound)
		case r.URL.Path == "/api/me":
			w.Header().Set("Content-Type", "application/json")
			if cookie == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			canApprove := strings.Contains(cookie, "cookie-appr")
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "can_approve": canApprove})
		case r.URL.Path == "/api/ao/goals":
			if r.Header.Get("Origin") != ctrlURL {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"story": map[string]any{"id": "st-pkce-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stories/st-pkce-1/approve":
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(cookie, "cookie-op") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"audit_id": 21})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stories/st-pkce-1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"story": map[string]any{"id": "st-pkce-1"},
				"audit": []map[string]any{{"id": 21, "decision": "approve"}},
			})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ctrlSrv.Close()
	ctrlURL = ctrlSrv.URL

	r, err := NewRunner(Config{
		ControlURL: ctrlSrv.URL,
		OIDCIssuer: dexSrv.URL,
		AuthMode:   "oidc",
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeAuthDexPKCESPAAndRBAC(context.Background(), r, FlowSpec{})
	if err != nil {
		t.Fatalf("probeAuthDexPKCESPAAndRBAC: %v", err)
	}
	if !strings.Contains(res.Detail, "st-pkce-1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestProbeMCPStdioAndWSURLHelpersCoverage(t *testing.T) {
	if got, err := deriveACPWSURL("https://ao.example.com"); err != nil || got != "wss://ao.example.com/api/v1/acp" {
		t.Fatalf("deriveACPWSURL(https) = (%q, %v)", got, err)
	}
	if _, err := deriveACPWSURL("ftp://ao.example.com"); err == nil {
		t.Fatal("expected error for unsupported scheme in deriveACPWSURL")
	}

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/mcp/ro/") {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:        ctrlSrv.URL,
		AuthMode:          "bearer",
		OperatorTokenFile: writeTempToken(t, "op-tok"),
		ControlTokenFile:  writeTempToken(t, "ctrl-tok"),
		RunAO: func(_ context.Context, args []string, _ io.Reader, stdout, _ io.Writer, _ map[string]string) int {
			if len(args) > 0 && args[0] == "mcp-serve" {
				_, _ = io.WriteString(stdout, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"tools\":[{\"name\":\"dispatch_task\"}]}}\n{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"structuredContent\":{\"task_id\":\"t-stdio-1\"}}}\n{\"jsonrpc\":\"2.0\",\"id\":4,\"result\":{\"structuredContent\":{\"status\":\"queued\"}}}\n{\"jsonrpc\":\"2.0\",\"id\":5,\"result\":{\"structuredContent\":{\"cancelled\":true}}}\n")
				return 0
			}
			return 1
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	r.capSet["k8s-sandbox"] = struct{}{}

	if res, err := probeMCPStdioDispatchAndReadonlySecurity(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeMCPStdioDispatchAndReadonlySecurity: %v", err)
	} else if !strings.Contains(res.Detail, "t-stdio-1") {
		t.Fatalf("unexpected detail: %s", res.Detail)
	}
}

func TestExtraBranchCoverageOpsRepairWSFramesAndOTLPFallback(t *testing.T) {
	// 1. probeStewardOpsRepairRun intake fallback (no HatchetURL).
	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/events/intake":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "emitted", "event_id": "ev-ops-1"})
		case "/mcp/ro/factory-state":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"[]"}]}}`))
		case "/api/me":
			_ = json.NewEncoder(w).Encode(map[string]any{"signed_in": true, "tenant_id": "tenant-a"})
		case "/api/v1/telemetry/otlp/v1/traces":
			if r.Header.Get("Authorization") != "Bearer appr-tok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "accepted", "tenant_id": "tenant-a"})
		case "/api/v1/acp":
			conn, rw, err := testWSUpgrade(w, r)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			// Send a ping frame (0x9), then a 200-byte extended-length text frame (>=126 bytes).
			_, _ = rw.Write([]byte{0x89, 0x02, 'h', 'i'})
			_ = testWSWriteText(rw, strings.Repeat("A", 200))
			_ = rw.Flush()
			_, _, _ = testWSReadFrame(rw.Reader)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ctrlSrv.Close()

	r, err := NewRunner(Config{
		ControlURL:           ctrlSrv.URL,
		AuthMode:             "bearer",
		ApproverTokenFile:    writeTempToken(t, "appr-tok"),
		EventIntakeTokenFile: writeTempToken(t, "intake-tok"),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if _, err := probeStewardOpsRepairRun(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeStewardOpsRepairRun fallback: %v", err)
	}
	// OTLP relay without controlToken (uses approver/control actor + X-Tenant-ID).
	if _, err := probeObservabilityCorrelatedOTLPRelay(context.Background(), r, FlowSpec{}); err != nil {
		t.Fatalf("probeObservabilityCorrelatedOTLPRelay no-control-token fallback: %v", err)
	}

	// 2. WebSocket client ping/pong + extended payload (>=126 bytes) + redact + usageSnapshot CLI path.
	wsURL, err := deriveACPWSURL(ctrlSrv.URL)
	if err != nil {
		t.Fatalf("deriveACPWSURL: %v", err)
	}
	ws, err := dialWS(context.Background(), wsURL, http.Header{"Origin": {ctrlSrv.URL}}, 5*time.Second)
	if err != nil {
		t.Fatalf("dialWS: %v", err)
	}
	got, err := ws.RecvText(time.Now().Add(5 * time.Second))
	if err != nil || len(got) != 200 {
		t.Fatalf("RecvText(200B after ping) = (%d, %v)", len(got), err)
	}
	if err := ws.SendText(strings.Repeat("B", 200)); err != nil {
		t.Fatalf("SendText(200B): %v", err)
	}
	_ = ws.Close()

	if redacted := r.redact("secret appr-tok leaked"); strings.Contains(redacted, "appr-tok") {
		t.Fatalf("redact failed to scrub token: %q", redacted)
	}
}

package releasesteward

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeTempToken(t *testing.T, tok string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte(tok+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestMCPFactoryStateAndOpenObserveClients(t *testing.T) {
	tokenFile := writeTempToken(t, "secret-mcp-bearer-123")
	var seenTools []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-mcp-bearer-123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Method != "tools/call" {
			http.Error(w, "unexpected method", http.StatusBadRequest)
			return
		}
		seenTools = append(seenTools, req.Params.Name)

		var structured any
		switch req.Params.Name {
		case "record_merged_build", "mark_build_refused", "save_promotion", "mark_builds_promoted", "emit_escalation":
			structured = map[string]any{"ok": true}
		case "list_pending_builds":
			structured = map[string]any{"builds": []MergedBuild{{BuildID: "b-1", Repository: "acme/app", PRNumber: 12}}}
		case "get_check_results":
			structured = map[string]any{"checks": []CheckResult{{Name: "dev", Status: "passed"}}}
		case "get_active_promotion", "get_promotion":
			structured = map[string]any{"promotion": &PromotionRecord{PromotionID: "promo-1", Status: PromotionStatusAwaitingApproval}}
		case "query_error_rate":
			structured = ErrorRateSample{ErrorRatePct: 2.5, ErrorCount: 5, TotalCount: 200}
		case "query_pod_health":
			structured = PodHealthSample{CrashLoopPods: []PodStatus{{Namespace: "prod", Pod: "app-1", Reason: "CrashLoopBackOff"}}}
		case "query_active_alerts":
			structured = map[string]any{"alerts": []ActiveAlert{{Name: "ErrSpike", Severity: "critical", State: "firing"}}}
		case "query_correlated_evidence":
			// Exercise content[].text JSON decoding path as well.
			payload, _ := json.Marshal(map[string]any{
				"logs":   []LogEntry{{Service: "api", Level: "ERROR", Message: "boom", TraceID: "tr-1"}},
				"traces": []TraceSummary{{TraceID: "tr-1", Service: "api", Operation: "GET /", Status: "ERROR"}},
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"content": []map[string]string{{"type": "text", "text": string(payload)}}},
			})
			return
		default:
			http.Error(w, "unknown tool", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  map[string]any{"structuredContent": structured},
		})
	}))
	defer srv.Close()

	ctx := context.Background()
	ep := MCPEndpoint{URL: srv.URL, TokenFile: tokenFile, Timeout: 5 * time.Second}
	fs := NewMCPFactoryStateClient(ep, srv.Client())
	oo := NewMCPOpenObserveClient(ep, srv.Client())

	if err := fs.RecordMergedBuild(ctx, MergedBuild{BuildID: "b-1"}); err != nil {
		t.Fatal(err)
	}
	builds, err := fs.ListPendingBuilds(ctx, "prod", "metal-prod")
	if err != nil || len(builds) != 1 || builds[0].BuildID != "b-1" {
		t.Fatalf("ListPendingBuilds: %+v err=%v", builds, err)
	}
	checks, err := fs.GetCheckResults(ctx, "acme/app", "abc1234")
	if err != nil || len(checks) != 1 || checks[0].Name != "dev" {
		t.Fatalf("GetCheckResults: %+v err=%v", checks, err)
	}
	if err := fs.MarkBuildRefused(ctx, "b-1", RefusalMissingDigestSignature, "unsigned"); err != nil {
		t.Fatal(err)
	}
	active, err := fs.GetActivePromotion(ctx, "prod", "metal-prod")
	if err != nil || active == nil || active.PromotionID != "promo-1" {
		t.Fatalf("GetActivePromotion: %+v err=%v", active, err)
	}
	got, err := fs.GetPromotion(ctx, "promo-1")
	if err != nil || got == nil || got.PromotionID != "promo-1" {
		t.Fatalf("GetPromotion: %+v err=%v", got, err)
	}
	if err := fs.SavePromotion(ctx, *got); err != nil {
		t.Fatal(err)
	}
	if err := fs.MarkBuildsPromoted(ctx, []string{"b-1"}, "promo-1"); err != nil {
		t.Fatal(err)
	}
	if err := fs.EmitEscalation(ctx, Escalation{EscalationID: "e-1", Severity: "urgent"}); err != nil {
		t.Fatal(err)
	}

	win := TimeRange{Start: time.Now().Add(-time.Minute), End: time.Now()}
	er, err := oo.QueryErrorRate(ctx, "SELECT 1", win)
	if err != nil || er.ErrorRatePct != 2.5 {
		t.Fatalf("QueryErrorRate: %+v err=%v", er, err)
	}
	ph, err := oo.QueryPodHealth(ctx, "SELECT 2", win)
	if err != nil || len(ph.CrashLoopPods) != 1 {
		t.Fatalf("QueryPodHealth: %+v err=%v", ph, err)
	}
	al, err := oo.QueryActiveAlerts(ctx, "SELECT 3", win)
	if err != nil || len(al) != 1 || al[0].Name != "ErrSpike" {
		t.Fatalf("QueryActiveAlerts: %+v err=%v", al, err)
	}
	logs, traces, err := oo.QueryCorrelatedEvidence(ctx, "SELECT 4", win, 10)
	if err != nil || len(logs) != 1 || len(traces) != 1 {
		t.Fatalf("QueryCorrelatedEvidence: logs=%+v traces=%+v err=%v", logs, traces, err)
	}
	if len(seenTools) != 13 {
		t.Fatalf("expected 13 MCP tool calls, got %d (%v)", len(seenTools), seenTools)
	}
}

func TestMCPClientRedactsBearerTokensInErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "rejected Bearer super-secret-tok-999", http.StatusForbidden)
	}))
	defer srv.Close()

	cl := &MCPClient{Endpoint: srv.URL, HTTP: srv.Client(), Timeout: 5 * time.Second}
	err := cl.CallTool(context.Background(), "query_error_rate", map[string]any{}, nil)
	if err == nil {
		t.Fatal("expected HTTP 403 error")
	}
	if strings.Contains(err.Error(), "super-secret-tok-999") {
		t.Fatalf("error leaked bearer token: %v", err)
	}
}

func TestHTTPZotClientVerifySignedDigest(t *testing.T) {
	tokenFile := writeTempToken(t, "zot-ro-token")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer zot-ro-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v2/acme/api/manifests/" + digestAPIv1:
			w.Header().Set("Docker-Content-Digest", digestAPIv1)
			w.WriteHeader(http.StatusOK)
		case "/v2/acme/api/referrers/" + digestAPIv1:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"manifests": []map[string]any{{
					"mediaType":    "application/vnd.oci.image.manifest.v1+json",
					"artifactType": "application/vnd.dev.cosign.artifact.sig.v1+json",
					"digest":       digestSigRef1,
					"annotations":  map[string]string{"io.forgejo.signer": "forgejo-buildkit@acme.example"},
				}},
			})
		case "/v2/acme/api/manifests/" + digestAPIv2:
			w.Header().Set("Docker-Content-Digest", digestAPIv2)
			w.WriteHeader(http.StatusOK)
		case "/v2/acme/api/referrers/" + digestAPIv2:
			http.NotFound(w, r)
		case "/v2/acme/api/manifests/" + strings.Replace(digestAPIv2, ":", "-", 1) + ".sig":
			w.Header().Set("Docker-Content-Digest", digestSigRef2)
			w.Header().Set("X-Zot-Signer", "forgejo-buildkit@acme.example")
			w.WriteHeader(http.StatusOK)
		case "/v2/acme/api/manifests/" + digestBadSig:
			w.Header().Set("Docker-Content-Digest", digestBadSig)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	zot := NewHTTPZotClient(ZotConfig{BaseURL: srv.URL, RegistryHost: "zot.example.internal", TokenFile: tokenFile}, srv.Client())
	ctx := context.Background()

	// 1. Signed via OCI 1.1 Referrers API.
	v1, err := zot.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", digestAPIv1)
	if err != nil || !v1.Exists || !v1.Signed || v1.SignatureRef != digestSigRef1 || v1.SignerIdentity != "forgejo-buildkit@acme.example" {
		t.Fatalf("expected verified referrers signature, got %+v err=%v", v1, err)
	}

	// 2. Signed via cosign .sig tag fallback.
	v2, err := zot.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", digestAPIv2)
	if err != nil || !v2.Exists || !v2.Signed || v2.SignatureRef != digestSigRef2 {
		t.Fatalf("expected verified cosign tag signature, got %+v err=%v", v2, err)
	}

	// 3. Present in zot, missing signature.
	vUnsigned, err := zot.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", digestBadSig)
	if err != nil || !vUnsigned.Exists || vUnsigned.Signed {
		t.Fatalf("expected exists=true signed=false, got %+v err=%v", vUnsigned, err)
	}

	// 4. Not found in zot.
	vMissing, err := zot.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", digestMissing)
	if err != nil || vMissing.Exists || vMissing.Signed {
		t.Fatalf("expected exists=false signed=false, got %+v err=%v", vMissing, err)
	}

	// 5. Invalid mutable tag rejected without HTTP call.
	vTag, err := zot.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", "latest")
	if err != nil || vTag.Exists || vTag.Signed {
		t.Fatalf("expected invalid tag rejected, got %+v err=%v", vTag, err)
	}

	// 6. Traversal image path rejected without HTTP call.
	vTrav, err := zot.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/../secret", digestAPIv1)
	if err != nil || vTrav.Exists || vTrav.Signed {
		t.Fatalf("expected traversal image path rejected, got %+v err=%v", vTrav, err)
	}
}

func TestMCPClientIsErrorSSEAndFleetSCM(t *testing.T) {
	ctx := context.Background()

	// 1. Write tools with out==nil must NOT swallow MCP result.isError=true.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
			http.Error(w, "missing event-stream accept", http.StatusNotAcceptable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"isError": true,
				"content": []map[string]string{{"type": "text", "text": "db down with Bearer leak-tok-42"}},
			},
		})
	}))
	defer errSrv.Close()

	fsErr := NewMCPFactoryStateClient(MCPEndpoint{URL: errSrv.URL, Timeout: 5 * time.Second}, errSrv.Client())
	err := fsErr.SavePromotion(ctx, PromotionRecord{PromotionID: "p-1"})
	if err == nil {
		t.Fatal("expected error when MCP write tool returns isError=true")
	}
	if strings.Contains(err.Error(), "leak-tok-42") {
		t.Fatalf("error leaked bearer token: %v", err)
	}

	// 2. Streamable HTTP text/event-stream responses and MCPFleetSCMClient tools.
	sseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     int64 `json:"id"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var structured any
		switch req.Params.Name {
		case "get_current_pins":
			structured = map[string]any{"pins": map[string]DigestPin{"api": {Component: "api", Digest: digestAPIOld}}}
		case "upsert_promotion_pr":
			structured = PullRequestInfo{Number: 77, URL: "https://git.example/acme/fleet/pulls/77", State: "open"}
		case "get_pull_request":
			structured = PullRequestInfo{Number: 77, State: "merged", Merged: true, MergedBy: "op"}
		case "open_rollback_pr":
			structured = PullRequestInfo{Number: 78, URL: "https://git.example/acme/fleet/pulls/78", State: "open"}
		default:
			http.Error(w, "unknown tool", http.StatusNotFound)
			return
		}
		payload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  map[string]any{"structuredContent": structured},
		})
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: message\ndata: " + string(payload) + "\n\n"))
	}))
	defer sseSrv.Close()

	scm := NewMCPFleetSCMClient(MCPEndpoint{URL: sseSrv.URL, Timeout: 5 * time.Second}, sseSrv.Client())
	pins, err := scm.GetCurrentPins(ctx, "acme/fleet", "main", []string{"api"})
	if err != nil || pins["api"].Digest != digestAPIOld {
		t.Fatalf("GetCurrentPins SSE: %+v err=%v", pins, err)
	}
	pr, err := scm.UpsertPromotionPR(ctx, PromotionPRRequest{FleetRepo: "acme/fleet"})
	if err != nil || pr.Number != 77 {
		t.Fatalf("UpsertPromotionPR SSE: %+v err=%v", pr, err)
	}
	gotPR, err := scm.GetPullRequest(ctx, "acme/fleet", 77)
	if err != nil || !gotPR.Merged {
		t.Fatalf("GetPullRequest SSE: %+v err=%v", gotPR, err)
	}
	rbPR, err := scm.OpenRollbackPR(ctx, RollbackPRRequest{FleetRepo: "acme/fleet"})
	if err != nil || rbPR.Number != 78 {
		t.Fatalf("OpenRollbackPR SSE: %+v err=%v", rbPR, err)
	}
}

func TestHTTPZotClientReturnsTransientErrorsOnReferrersAndSigTag(t *testing.T) {
	ctx := context.Background()

	// Referrers returns 503 -> must return error, not signed=false.
	refErrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/acme/api/manifests/" + digestAPIv1:
			w.Header().Set("Docker-Content-Digest", digestAPIv1)
			w.WriteHeader(http.StatusOK)
		case "/v2/acme/api/referrers/" + digestAPIv1:
			http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer refErrSrv.Close()

	z1 := NewHTTPZotClient(ZotConfig{BaseURL: refErrSrv.URL}, refErrSrv.Client())
	if _, err := z1.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", digestAPIv1); err == nil {
		t.Fatal("expected transient error on HTTP 503 from zot referrers")
	}

	// Referrers returns 404, .sig tag returns 503 -> must return error, not signed=false.
	sigErrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/acme/api/manifests/" + digestAPIv1:
			w.Header().Set("Docker-Content-Digest", digestAPIv1)
			w.WriteHeader(http.StatusOK)
		case "/v2/acme/api/referrers/" + digestAPIv1:
			http.NotFound(w, r)
		case "/v2/acme/api/manifests/" + strings.Replace(digestAPIv1, ":", "-", 1) + ".sig":
			http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer sigErrSrv.Close()

	z2 := NewHTTPZotClient(ZotConfig{BaseURL: sigErrSrv.URL}, sigErrSrv.Client())
	if _, err := z2.VerifySignedDigest(ctx, "zot.example.internal", "zot.example.internal/acme/api", digestAPIv1); err == nil {
		t.Fatal("expected transient error on HTTP 503 from zot .sig tag")
	}
}

func TestMCPFactoryStateClientUnknownPendingBuildsToolReturnsEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"error": map[string]any{
				"code":    -32602,
				"message": `unknown tool "list_pending_builds"`,
			},
		})
	}))
	defer srv.Close()

	fs := NewMCPFactoryStateClient(MCPEndpoint{URL: srv.URL, Timeout: 5 * time.Second}, srv.Client())
	builds, err := fs.ListPendingBuilds(context.Background(), "prod", "vm-rehearsal")
	if err != nil {
		t.Fatalf("expected nil error on read-only unknown tool, got %v", err)
	}
	if len(builds) != 0 {
		t.Fatalf("expected 0 pending builds, got %+v", builds)
	}
}

func TestDefaultReleaseHTTPClientRejectsRedirects(t *testing.T) {
	t.Parallel()
	if defaultReleaseHTTPClient == nil || defaultReleaseHTTPClient.CheckRedirect == nil {
		t.Fatal("expected defaultReleaseHTTPClient to configure CheckRedirect")
	}
	if err := defaultReleaseHTTPClient.CheckRedirect(&http.Request{}, nil); err == nil {
		t.Fatal("expected defaultReleaseHTTPClient CheckRedirect to reject redirects")
	}
}

package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

type testOIDCProvider struct {
	server *httptest.Server
	key    *rsa.PrivateKey
	kid    string
}

func newTestOIDCProvider(t *testing.T) *testOIDCProvider {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	p := &testOIDCProvider{key: priv, kid: "test-e2e-rsa-1"}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":                                p.server.URL,
			"jwks_uri":                              p.server.URL + "/jwks.json",
			"authorization_endpoint":                p.server.URL + "/authorize",
			"token_endpoint":                        p.server.URL + "/token",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		pub := p.key.PublicKey
		nBytes := pub.N.Bytes()
		eBytes := big.NewInt(int64(pub.E)).Bytes()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{{
				"kty": "RSA",
				"kid": p.kid,
				"alg": "RS256",
				"use": "sig",
				"n":   base64.RawURLEncoding.EncodeToString(nBytes),
				"e":   base64.RawURLEncoding.EncodeToString(eBytes),
			}},
		})
	})
	p.server = httptest.NewServer(mux)
	t.Cleanup(p.server.Close)
	return p
}

func (p *testOIDCProvider) signJWT(t *testing.T, claims map[string]any) string {
	t.Helper()
	hdrBytes, err := json.Marshal(map[string]any{
		"alg": "RS256",
		"typ": "JWT",
		"kid": p.kid,
	})
	if err != nil {
		t.Fatalf("marshal jwt header: %v", err)
	}
	now := time.Now().UTC()
	merged := map[string]any{
		"iss": p.server.URL,
		"aud": "ao-cli",
		"iat": now.Add(-10 * time.Second).Unix(),
		"exp": now.Add(30 * time.Minute).Unix(),
	}
	maps.Copy(merged, claims)
	payloadBytes, err := json.Marshal(merged)
	if err != nil {
		t.Fatalf("marshal jwt claims: %v", err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payloadBytes)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, p.key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("sign RS256 jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func reserveLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func waitHTTPReady(t *testing.T, urlStr string, procLogs *bytes.Buffer) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	client := &http.Client{Timeout: 2 * time.Second}
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, urlStr, http.NoBody)
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to return 200; logs:\n%s", urlStr, procLogs.String())
}

// TestUnifiedAllRoleLiveE2EWithOIDCAndCLI boots a REAL compiled `ao-control --role=all`
// OS subprocess backed by SQLite + a real RS256 OIDC JWKS IdP + real OTLP HTTP
// collector, and exercises both the real compiled `ao` CLI binary and HTTP APIs
// end-to-end across RBAC, MFA step-up, append-only SQLite audit immutability,
// OTLP tenant-enforcement relay, and strict multi-tenant isolation.
func TestUnifiedAllRoleLiveE2EWithOIDCAndCLI(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "ao-selfhosted.db")
	bundlesDir := filepath.Join(dir, "bundles")
	aoControlBin := filepath.Join(dir, "ao-control")
	aoCLIBin := filepath.Join(dir, "ao")

	// 1. Compile real ao-control and ao CLI binaries.
	buildBin := func(outPath, pkg string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "go", "build", "-o", outPath, pkg)
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOWORK=off")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v\n%s", pkg, err, string(out))
		}
	}
	buildBin(aoControlBin, ".")
	buildBin(aoCLIBin, "../ao")

	// 2. Start real local RS256 OIDC IdP and OTLP collector.
	oidc := newTestOIDCProvider(t)

	var otlpMu sync.Mutex
	var otlpBodies []string
	var otlpTraceparents []string
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		otlpMu.Lock()
		if r.URL.Path == "/v1/traces" {
			otlpBodies = append(otlpBodies, string(raw))
			otlpTraceparents = append(otlpTraceparents, r.Header.Get("traceparent"))
		}
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(otlpSrv.Close)

	// 3. Provision the sole immutable superadmin platform tenant pre-HTTP via
	// the real compiled `ao-control install` subcommand, then seed sibling tenants.
	installOut, err := exec.CommandContext(ctx, aoControlBin,
		"install",
		"-sqlite-path", dbPath,
		"-tenant-id", "platform",
		"-tenant-name", "Platform Admin",
		"-admin-issuer", oidc.server.URL,
		"-admin-subject", "sub-platform-admin",
		"-json",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("ao-control install failed: %v\noutput:\n%s", err, string(installOut))
	}

	st, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("seed store.Open: %v", err)
	}
	if err := st.System(ctx, func(sys system.Repos) error {
		for _, tid := range []domain.TenantID{"tenant-a", "tenant-b"} {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     tid,
				Slug:   string(tid),
				Name:   string(tid),
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		members := []domain.TenantMembership{
			{Issuer: oidc.server.URL, Subject: "sub-appr-a", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover}},
			{Issuer: oidc.server.URL, Subject: "sub-op-a", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator}},
			{Issuer: oidc.server.URL, Subject: "sub-appr-b", TenantID: "tenant-b", Roles: []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover}},
		}
		for _, m := range members {
			if _, err := sys.Tenants.UpsertMembership(ctx, m); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants/memberships: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close seed store: %v", err)
	}

	// 4. Launch real `ao-control --role=all` OS subprocess on ephemeral ports.
	controlAddr := reserveLoopbackAddr(t)
	egressAddr := reserveLoopbackAddr(t)
	acpAddr := reserveLoopbackAddr(t)

	ctrlSecret := "live-all-role-ctrl-secret-12345"
	ctrlTokFile := writeTempSecret(t, dir, "control-token", ctrlSecret)
	sessionSecFile := writeTempSecret(t, dir, "session-secret", "live-all-role-session-secret-67890")
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "live-all-role-nono-pass")
	caCert, caKey := writeTempCA(t, dir)

	procCtx, procCancel := context.WithCancel(ctx)
	var procLogs bytes.Buffer
	proc := exec.CommandContext(procCtx, aoControlBin,
		"--role=all",
		"-multi-tenant=true",
		"-default-tenant-id=tenant-a",
		"-deploy-env=self-hosted-e2e",
		"-control-listen="+controlAddr,
		"-egress-listen="+egressAddr,
		"-acp-listen="+acpAddr,
		"-sqlite-path="+dbPath,
		"-bundles-dir="+bundlesDir,
		"-control-token-file="+ctrlTokFile,
		"-session-secret-file="+sessionSecFile,
		"-require-mfa=true",
		"-cookie-secure=false",
		"-oidc-issuer="+oidc.server.URL,
		"-oidc-client-id=ao-workbench",
		"-oidc-device-client-id=ao-cli",
		"-oidc-redirect-url=http://"+controlAddr+"/api/auth/callback",
		"-oidc-roles-claim=groups",
		"-oidc-operator-groups=ao-operators",
		"-oidc-planner-groups=ao-planners",
		"-oidc-approver-groups=ao-approvers",
		"-oidc-allowed-audiences=ao-workbench,ao-cli",
		"-otlp-endpoint="+otlpSrv.URL,
		"-nono=127.0.0.1:17699",
		"-nono-pass-file="+nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert="+caCert,
		"-llm-ca-key="+caKey,
	)
	proc.Stdout = &procLogs
	proc.Stderr = &procLogs
	if err := proc.Start(); err != nil {
		t.Fatalf("start ao-control --role=all: %v", err)
	}
	t.Cleanup(func() {
		procCancel()
		_ = proc.Wait()
	})

	ctrlBase := "http://" + controlAddr
	waitHTTPReady(t, ctrlBase+"/readyz", &procLogs)
	waitHTTPReady(t, "http://"+egressAddr+"/readyz", &procLogs)
	waitHTTPReady(t, "http://"+acpAddr+"/readyz", &procLogs)

	// 5. Mint real RS256 OIDC JWTs (with and without MFA).
	jwtApprAMFA := oidc.signJWT(t, map[string]any{
		"sub":    "sub-appr-a",
		"email":  "approver-a@example.com",
		"groups": []string{"ao-operators", "ao-planners", "ao-approvers"},
		"amr":    []string{"pwd", "hwk", "mfa"},
	})
	jwtApprANoMFA := oidc.signJWT(t, map[string]any{
		"sub":    "sub-appr-a",
		"email":  "approver-a@example.com",
		"groups": []string{"ao-operators", "ao-planners", "ao-approvers"},
		"amr":    []string{"pwd"},
	})
	jwtOpA := oidc.signJWT(t, map[string]any{
		"sub":    "sub-op-a",
		"email":  "operator-a@example.com",
		"groups": []string{"ao-operators"},
		"amr":    []string{"pwd", "mfa"},
	})
	jwtApprBMFA := oidc.signJWT(t, map[string]any{
		"sub":    "sub-appr-b",
		"email":  "approver-b@example.com",
		"groups": []string{"ao-operators", "ao-planners", "ao-approvers"},
		"amr":    []string{"pwd", "hwk", "mfa"},
	})

	authHdr := func(jwt string) map[string]string {
		return map[string]string{"Authorization": "Bearer " + jwt}
	}

	// 6. Verify real `ao` CLI against the running unified process (`goal add` + `goal list`).
	runAO := func(jwt string, args ...string) string {
		t.Helper()
		fullArgs := append([]string{"--url", ctrlBase, "--token", jwt}, args...)
		cmd := exec.CommandContext(ctx, aoCLIBin, fullArgs...)
		cmd.Env = append(os.Environ(), "HOME="+dir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("ao %v failed: %v\noutput:\n%s", args, err, string(out))
		}
		return string(out)
	}

	addOut := runAO(jwtApprAMFA, "goal", "add", "--json", "Tenant A Unified Goal")
	if !strings.Contains(addOut, "Tenant A Unified Goal") {
		t.Fatalf("ao goal add output missing title: %s", addOut)
	}
	listA := runAO(jwtApprAMFA, "goal", "list", "--json")
	if !strings.Contains(listA, "Tenant A Unified Goal") {
		t.Fatalf("Tenant A ao goal list missing goal: %s", listA)
	}
	listB := runAO(jwtApprBMFA, "goal", "list", "--json")
	if strings.Contains(listB, "Tenant A Unified Goal") {
		t.Fatalf("cross-tenant leak: Tenant B ao goal list saw Tenant A goal: %s", listB)
	}

	// 7. Create Project, WorkstreamFlow, WorkClass (MFA enforced!), and Story in Tenant A.
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/catalog/projects", authHdr(jwtApprAMFA), map[string]any{
		"id":             "proj-unified-a",
		"slug":           "proj-unified-a",
		"name":           "Unified Project A",
		"default_branch": "main",
	}); stCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/catalog/projects = %d %s", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/flows", authHdr(jwtApprAMFA), map[string]any{
		"id":                 "flow-unified-a",
		"slug":               "flow-unified-a",
		"name":               "Unified Flow A",
		"workclass":          "autonomous-feature",
		"default_budget_usd": 5.0,
		"steps":              []map[string]any{{"id": "build", "name": "Build", "kind": "agent", "workclass": "autonomous-feature"}},
	}); stCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/flows = %d %s", stCode, string(raw))
	}
	wcPayload := map[string]any{
		"id":          "wc-unified-a",
		"name":        "unified-workclass-a",
		"description": "Tenant A hardened workclass overlay",
		"config_json": `{"budget":{"max_usd":15},"scope":{"protected_paths":[".ael/**"]}}`,
	}
	// Approver WITHOUT MFA must be denied 403 on WorkClass creation.
	if stCode, _ := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/catalog/workclasses", authHdr(jwtApprANoMFA), wcPayload); stCode != http.StatusForbidden {
		t.Fatalf("POST /api/v1/catalog/workclasses without MFA = %d, want 403", stCode)
	}
	// Weakening overlay attempting to remove a mandatory protected path MUST fail closed 400.
	weakeningWCPayload := map[string]any{
		"id":          "wc-unified-weak",
		"name":        "unified-workclass-weak",
		"description": "Weakening overlay must be rejected",
		"config_json": `{"scope":{"remove_protected_paths":[".github/CODEOWNERS"]}}`,
	}
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/catalog/workclasses", authHdr(jwtApprAMFA), weakeningWCPayload); stCode != http.StatusBadRequest {
		t.Fatalf("POST /api/v1/catalog/workclasses weakening overlay = %d %s, want 400", stCode, string(raw))
	}
	if stCode, raw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/catalog/workclasses", authHdr(jwtApprAMFA), wcPayload); stCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/catalog/workclasses with MFA = %d %s", stCode, string(raw))
	}

	// Create Story in Tenant A.
	stCode, storyRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories", authHdr(jwtApprAMFA), map[string]any{
		"change_name":      "unified-e2e",
		"story_key":        "story-1",
		"title":            "Unified E2E Story A",
		"body":             "Verify MFA approval custody and SQLite audit immutability",
		"deliverable_kind": "story",
		"repository":       "acme-a/repo",
	})
	if stCode != http.StatusCreated && stCode != http.StatusOK {
		t.Fatalf("POST /api/v1/stories = %d %s", stCode, string(storyRaw))
	}
	var createdStory struct {
		Story struct {
			ID string `json:"id"`
		} `json:"story"`
	}
	if err := json.Unmarshal(storyRaw, &createdStory); err != nil || createdStory.Story.ID == "" {
		t.Fatalf("decode story id: %v %s", err, string(storyRaw))
	}
	storyID := createdStory.Story.ID

	// 8. Story approval: operator denied 403, approver without MFA denied 403, approver WITH MFA succeeds 200!
	approveURL := ctrlBase + "/api/v1/stories/" + url.PathEscape(storyID) + "/approve"
	if code, _ := httpDoJSON(t, http.MethodPost, approveURL, authHdr(jwtOpA), map[string]any{"reason": "op attempt"}); code != http.StatusForbidden {
		t.Fatalf("operator story approve = %d, want 403", code)
	}
	if code, _ := httpDoJSON(t, http.MethodPost, approveURL, authHdr(jwtApprANoMFA), map[string]any{"reason": "no-mfa attempt"}); code != http.StatusForbidden {
		t.Fatalf("approver without MFA story approve = %d, want 403", code)
	}
	if code, raw := httpDoJSON(t, http.MethodPost, approveURL, authHdr(jwtApprAMFA), map[string]any{"reason": "mfa verified approval"}); code != http.StatusOK {
		t.Fatalf("approver WITH MFA story approve = %d %s", code, string(raw))
	}

	// 9. Verify real SQLite persistence AND append-only audit immutability triggers!
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite db for immutability check: %v", err)
	}
	defer func() { _ = rawDB.Close() }()
	var auditCount int
	if err := rawDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM approval_audit WHERE tenant_id = ? AND story_id = ? AND decision = 'approve'`, "tenant-a", storyID).Scan(&auditCount); err != nil {
		t.Fatalf("query approval_audit: %v", err)
	}
	if auditCount != 1 {
		t.Fatalf("approval_audit count = %d, want 1", auditCount)
	}
	if _, err := rawDB.ExecContext(ctx, `UPDATE approval_audit SET reason = 'tampered' WHERE story_id = ?`, storyID); err == nil {
		t.Fatal("UPDATE approval_audit succeeded; expected SQLite append-only immutability trigger to fail closed")
	}
	if _, err := rawDB.ExecContext(ctx, `DELETE FROM approval_audit WHERE story_id = ?`, storyID); err == nil {
		t.Fatal("DELETE FROM approval_audit succeeded; expected SQLite append-only immutability trigger to fail closed")
	}

	// 10. Multi-tenant isolation: Tenant B sees zero Tenant A projects/flows/workclasses/stories.
	for _, path := range []string{
		"/api/v1/catalog/projects/proj-unified-a",
		"/api/v1/flows/flow-unified-a",
		"/api/v1/catalog/workclasses/wc-unified-a",
		"/api/v1/stories/" + url.PathEscape(storyID),
	} {
		if code, raw := httpDoJSON(t, http.MethodGet, ctrlBase+path, authHdr(jwtApprBMFA), nil); code != http.StatusNotFound {
			t.Fatalf("Tenant B GET %s = %d %s, want 404", path, code, string(raw))
		}
	}
	if code, _ := httpDoJSON(t, http.MethodPost, approveURL, authHdr(jwtApprBMFA), map[string]any{"reason": "cross-tenant hijack"}); code != http.StatusNotFound && code != http.StatusForbidden {
		t.Fatalf("Tenant B approve Tenant A story = %d, want 404 or 403", code)
	}

	// 11. OTLP relay: fail-closed unauthenticated 401 + server-side tenant.id enforcement!
	mintCode, mintRaw := httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", map[string]string{"Authorization": "Bearer " + ctrlSecret}, map[string]any{
		"tenant_id":     "tenant-a",
		"job":           "unified-otlp-job",
		"attempt":       1,
		"flow":          "engineering",
		"workstream_id": "ws-unified-1",
	})
	if mintCode != http.StatusOK && mintCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/tokens/mint = %d %s", mintCode, string(mintRaw))
	}
	var minted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(mintRaw, &minted); err != nil || minted.Token == "" {
		t.Fatalf("decode minted token: %v %s", err, string(mintRaw))
	}

	const wantTP = "00-abcdef1234567890abcdef1234567890-1234567890abcdef-01"
	const spoofBatch = `{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"tenant-b"}},{"key":"service.name","value":{"stringValue":"worker-e2e"}}]},"scopeSpans":[]}]}`

	unauthReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/traces", strings.NewReader(spoofBatch))
	unauthReq.Header.Set("Content-Type", "application/json")
	unauthResp, err := http.DefaultClient.Do(unauthReq)
	if err != nil {
		t.Fatalf("unauth OTLP relay: %v", err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth OTLP relay = %d, want 401", unauthResp.StatusCode)
	}

	authReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ctrlBase+"/api/v1/telemetry/otlp/v1/traces", strings.NewReader(spoofBatch))
	authReq.Header.Set("Authorization", "Bearer "+minted.Token)
	authReq.Header.Set("Content-Type", "application/json")
	authReq.Header.Set("traceparent", wantTP)
	authResp, err := http.DefaultClient.Do(authReq)
	if err != nil {
		t.Fatalf("auth OTLP relay: %v", err)
	}
	authRespBody, _ := io.ReadAll(authResp.Body)
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusAccepted {
		t.Fatalf("auth OTLP relay = %d %s, want 202", authResp.StatusCode, string(authRespBody))
	}

	otlpMu.Lock()
	defer otlpMu.Unlock()
	matched := false
	for i, body := range otlpBodies {
		if otlpTraceparents[i] == wantTP {
			if strings.Contains(body, `"tenant-b"`) {
				t.Fatalf("OTLP relay failed to scrub spoofed tenant.id=tenant-b: %s", body)
			}
			if !strings.Contains(body, `"tenant-a"`) {
				t.Fatalf("OTLP relay missing server-enforced tenant.id=tenant-a: %s", body)
			}
			matched = true
		}
	}
	if !matched {
		t.Fatalf("expected relayed OTLP trace batch with traceparent=%s; saw %d batches", wantTP, len(otlpBodies))
	}
}

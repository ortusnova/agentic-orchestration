package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

func probeAuthDexPKCESPAAndRBAC(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	// 1. Verify /api/auth/mode advertises OIDC metadata.
	status, modeDoc, raw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/auth/mode", nil, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/auth/mode: %w", err)
	}
	if status != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/auth/mode returned HTTP %d: %s", status, truncateStr(string(raw), 200))
	}
	oidcEnabled, _ := modeDoc["oidc_enabled"].(bool)
	if !oidcEnabled {
		return ProbeResult{}, errors.New("GET /api/auth/mode reports oidc_enabled=false")
	}

	// 2. Verify embedded Svelte SPA HTML + static asset loading.
	spaStatus, spaHdrs, spaBody, err := r.doRaw(ctx, http.MethodGet, r.cfg.ControlURL+"/", map[string]string{"Accept": "text/html"}, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET / (Svelte SPA): %w", err)
	}
	if spaStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET / returned HTTP %d", spaStatus)
	}
	spaHTML := string(spaBody)
	lowHTML := strings.ToLower(spaHTML)
	if !strings.Contains(lowHTML, "<html") && !strings.Contains(lowHTML, "<!doctype html") {
		return ProbeResult{}, fmt.Errorf("GET / did not return HTML (content-type=%q)", spaHdrs.Get("Content-Type"))
	}
	assetPath := extractFirstSPAAsset(spaHTML)
	if assetPath != "" {
		baseU, uerr := url.Parse(r.cfg.ControlURL + "/")
		if uerr == nil {
			assetURL, rerr := resolveRelativeURL(baseU, assetPath)
			if rerr == nil {
				aStatus, _, aBody, aerr := r.doRaw(ctx, http.MethodGet, assetURL, nil, nil)
				if aerr != nil {
					return ProbeResult{}, fmt.Errorf("fetch SPA asset %s: %w", assetPath, aerr)
				}
				if aStatus != http.StatusOK || len(aBody) == 0 {
					return ProbeResult{}, fmt.Errorf("SPA asset %s returned HTTP %d (len=%d)", assetPath, aStatus, len(aBody))
				}
			}
		}
	}

	// 3. Drive real Dex PKCE browser login for operator and verify HttpOnly cookie + /api/me.
	opActor, opCookies, err := DexPKCELogin(ctx, r.client, r.cfg.ControlURL, r.cfg.OperatorEmail, r.cfg.OperatorPassword)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("operator Dex PKCE login: %w", err)
	}
	opActor.Role = "operator"
	var sawHTTPOnly bool
	for _, c := range opCookies {
		if c.Name == "workbench_session" && c.Value != "" && c.HttpOnly {
			sawHTTPOnly = true
			break
		}
	}
	if !sawHTTPOnly {
		return ProbeResult{}, errors.New("workbench_session cookie missing HttpOnly flag")
	}

	meStatus, opMe, rawMe, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/me", opActor, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("operator GET /api/me: %w", err)
	}
	if meStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("operator GET /api/me returned HTTP %d: %s", meStatus, truncateStr(string(rawMe), 200))
	}
	if signedIn, _ := opMe["signed_in"].(bool); !signedIn {
		return ProbeResult{}, errors.New("operator GET /api/me returned signed_in=false")
	}
	if canApprove, _ := opMe["can_approve"].(bool); canApprove {
		return ProbeResult{}, errors.New("operator principal unexpectedly has can_approve=true")
	}

	// 4. Verify CSRF/Origin enforcement on cookie-authenticated mutations.
	badOriginStatus, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/goals", opActor, map[string]string{
		"Origin": "https://untrusted.example",
	}, map[string]any{"title": r.runID + " csrf test"})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("CSRF bad-origin check: %w", err)
	}
	if badOriginStatus != http.StatusForbidden {
		return ProbeResult{}, fmt.Errorf("cross-origin cookie POST expected HTTP 403, got %d", badOriginStatus)
	}

	noOriginHdrs := map[string]string{
		"Accept":       "application/json",
		"Content-Type": "application/json",
		"Cookie":       "workbench_session=" + opActor.Cookie,
	}
	noOriginStatus, _, _, err := r.doRaw(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/goals", noOriginHdrs, []byte(`{"title":"missing-origin"}`))
	if err != nil {
		return ProbeResult{}, fmt.Errorf("CSRF missing-origin check: %w", err)
	}
	if noOriginStatus != http.StatusForbidden {
		return ProbeResult{}, fmt.Errorf("cookie POST without Origin/Referer expected HTTP 403, got %d", noOriginStatus)
	}

	// 5. Drive real Dex PKCE browser login for approver and verify /api/me.
	appActor, _, err := DexPKCELogin(ctx, r.client, r.cfg.ControlURL, r.cfg.ApproverEmail, r.cfg.ApproverPassword)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver Dex PKCE login: %w", err)
	}
	appActor.Role = "approver"
	meStatus, appMe, rawMe, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/me", appActor, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver GET /api/me: %w", err)
	}
	if meStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("approver GET /api/me returned HTTP %d: %s", meStatus, truncateStr(string(rawMe), 200))
	}
	if canApprove, _ := appMe["can_approve"].(bool); !canApprove {
		return ProbeResult{}, errors.New("approver GET /api/me returned can_approve=false")
	}

	// Cache verified OIDC sessions for downstream probes.
	r.authMu.Lock()
	r.actorCache["operator"] = opActor
	r.actorCache["approver"] = appActor
	r.authMu.Unlock()

	// 6. Verify RBAC story approval custody: operator 403, approver 200 + approval_audit.
	createStatus, created, rawStory, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories", appActor, nil, map[string]any{
		"change_name":      r.runID,
		"story_key":        "rbac-check",
		"title":            fmt.Sprintf("[%s] RBAC approval custody check", r.runID),
		"body":             "Synthetic E2E story verifying operator 403 and approver audit record.",
		"deliverable_kind": "story",
		"repository":       r.cfg.TargetRepo,
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/stories: %w", err)
	}
	if createStatus != http.StatusCreated && createStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/stories returned HTTP %d: %s", createStatus, truncateStr(string(rawStory), 200))
	}
	storyObj, _ := created["story"].(map[string]any)
	storyID := asString(storyObj["id"])
	if storyID == "" {
		return ProbeResult{}, errors.New("POST /api/v1/stories response missing story.id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/cancel", appActor, nil, map[string]any{
			"reason": "e2e cleanup " + r.runID,
		})
	}()

	denyStatus, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/approve", opActor, nil, map[string]any{
		"reason": "operator must be denied",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("operator story approve check: %w", err)
	}
	if denyStatus != http.StatusForbidden {
		return ProbeResult{}, fmt.Errorf("operator story approve expected HTTP 403, got %d", denyStatus)
	}

	appStatus, appResp, rawApp, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/approve", appActor, nil, map[string]any{
		"reason": "e2e approver decision",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver story approve: %w", err)
	}
	if appStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("approver story approve returned HTTP %d: %s", appStatus, truncateStr(string(rawApp), 200))
	}
	auditID := asInt64(appResp["audit_id"])
	if auditID <= 0 {
		return ProbeResult{}, fmt.Errorf("approver story approve missing positive audit_id: %v", appResp["audit_id"])
	}

	getStatus, gotStory, rawGot, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID), appActor, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/stories/%s: %w", storyID, err)
	}
	if getStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/stories/%s returned HTTP %d: %s", storyID, getStatus, truncateStr(string(rawGot), 200))
	}
	audits := toMapList(gotStory["audit"])
	foundApproveAudit := false
	for _, a := range audits {
		if asString(a["decision"]) == "approve" {
			foundApproveAudit = true
			break
		}
	}
	if !foundApproveAudit {
		return ProbeResult{}, fmt.Errorf("story %s audit log missing approve record (count=%d)", storyID, len(audits))
	}

	return ProbeResult{
		Detail: fmt.Sprintf("Dex PKCE + HttpOnly cookie + CSRF 403 + Svelte SPA + RBAC (story=%s audit=%d)", storyID, auditID),
		Artifacts: map[string]any{
			"story_id": storyID,
			"audit_id": auditID,
			"asset":    assetPath,
		},
	}, nil
}

func extractFirstSPAAsset(htmlBody string) string {
	if m := reScriptSrc.FindStringSubmatch(htmlBody); len(m) == 2 {
		return m[1]
	}
	if m := reAssetSrcPath.FindStringSubmatch(htmlBody); len(m) == 2 {
		return m[1]
	}
	return ""
}

func probeAuthCLIDeviceLogin(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	// Discover issuer and device client ID from /api/auth/mode when not explicitly pinned.
	issuer := r.cfg.OIDCIssuer
	clientID := r.cfg.OIDCDeviceClientID
	status, modeDoc, _, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/auth/mode", nil, nil, nil)
	if err == nil && status == http.StatusOK {
		if oidcObj, ok := modeDoc["oidc"].(map[string]any); ok {
			if discIss := asString(oidcObj["issuer"]); discIss != "" {
				issuer = discIss
			}
			if clientID == "" {
				clientID = firstNonEmptyStr(asString(oidcObj["device_client_id"]), asString(oidcObj["client_id"]))
			}
		}
	}
	if clientID == "" {
		clientID = "ao-cli"
	}

	tmpDir, err := os.MkdirTemp("", "ao-e2e-device-*")
	if err != nil {
		return ProbeResult{}, fmt.Errorf("create temp credentials dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	credsPath := filepath.Join(tmpDir, "credentials.json")

	pr, pw := io.Pipe()
	var stdoutBuf, stderrCopy bytes.Buffer
	errWriter := io.MultiWriter(pw, &stderrCopy)

	approveErrCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(pr)
		var verifyURI, userCode string
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if after, ok := strings.CutPrefix(line, "Authorize this device at:"); ok {
				verifyURI = strings.TrimSpace(after)
			} else if after, ok := strings.CutPrefix(line, "Enter user code:"); ok {
				userCode = strings.TrimSpace(after)
			}
			if verifyURI != "" && (userCode != "" || strings.Contains(verifyURI, "user_code=")) {
				approveErrCh <- DexApproveDevice(ctx, r.client, verifyURI, userCode, r.cfg.ApproverEmail, r.cfg.ApproverPassword)
				_, _ = io.Copy(io.Discard, pr)
				return
			}
		}
		if verifyURI != "" {
			approveErrCh <- DexApproveDevice(ctx, r.client, verifyURI, userCode, r.cfg.ApproverEmail, r.cfg.ApproverPassword)
			return
		}
		approveErrCh <- errors.New("ao login did not emit device verification URI on stderr")
	}()

	args := []string{
		"login",
		"--url", r.cfg.ControlURL,
		"--issuer", issuer,
		"--client-id", clientID,
		"--flow", "device",
		"--credentials-file", credsPath,
		"--json",
	}
	code := r.runAO(ctx, args, strings.NewReader(""), &stdoutBuf, errWriter)
	_ = pw.Close()

	approveErr := <-approveErrCh
	if approveErr != nil {
		return ProbeResult{}, fmt.Errorf("dex device approval failed: %w (ao stderr: %s)", approveErr, truncateStr(stderrCopy.String(), 300))
	}
	if code != 0 {
		return ProbeResult{}, fmt.Errorf("ao login --flow device exited %d: %s", code, truncateStr(stderrCopy.String(), 300))
	}

	info, err := os.Stat(credsPath)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("stat saved credentials file: %w", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		return ProbeResult{}, fmt.Errorf("credentials file permissions %#o, want 0600", perm)
	}
	rawCreds, err := os.ReadFile(filepath.Clean(credsPath)) // #nosec G304 -- temp credentials file created by probe
	if err != nil {
		return ProbeResult{}, fmt.Errorf("read credentials file: %w", err)
	}
	var creds map[string]any
	if err := json.Unmarshal(rawCreds, &creds); err != nil {
		return ProbeResult{}, fmt.Errorf("decode credentials JSON: %w", err)
	}
	tok := firstNonEmptyStr(asString(creds["id_token"]), asString(creds["access_token"]))
	if tok == "" {
		return ProbeResult{}, errors.New("saved device credentials missing id_token and access_token")
	}

	deviceActor := &ActorAuth{Role: "approver", BearerToken: tok, Origin: originOfURL(r.cfg.ControlURL)}
	meStatus, meDoc, rawMe, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/me", deviceActor, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/me with device token: %w", err)
	}
	if meStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/me with device token returned HTTP %d: %s", meStatus, truncateStr(string(rawMe), 200))
	}
	if signedIn, _ := meDoc["signed_in"].(bool); !signedIn {
		return ProbeResult{}, errors.New("device token GET /api/me returned signed_in=false")
	}

	return ProbeResult{
		Detail: fmt.Sprintf("ao login RFC 8628 device flow verified (client=%s user=%s)", clientID, asString(meDoc["email"])),
		Artifacts: map[string]any{
			"client_id": clientID,
			"email":     asString(meDoc["email"]),
		},
	}, nil
}

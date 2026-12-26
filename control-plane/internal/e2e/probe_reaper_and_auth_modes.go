package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func probeRuntimeSessionReaperAndAuthModes(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Verify /api/auth/mode & fail-closed POST /api/login when local password auth is disabled.
	modeSt, modeDoc, modeRaw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/auth/mode", nil, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/auth/mode: %w", err)
	}
	if modeSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/auth/mode returned HTTP %d: %s", modeSt, truncateStr(string(modeRaw), 200))
	}
	localAuth, _ := modeDoc["local_auth"].(bool)
	if !localAuth {
		loginSt, _, _, lerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/login", nil, map[string]string{
			"Origin": r.cfg.ControlURL,
		}, map[string]any{ //nolint:gosec // G101: synthetic e2e test fixture
			"password": "invalid-e2e-password",
		})
		if lerr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/login (local_auth=false): %w", lerr)
		}
		if loginSt < 400 || loginSt >= 500 {
			return ProbeResult{}, fmt.Errorf("POST /api/login with local_auth=false expected 4xx fail-closed, got %d", loginSt)
		}
	}

	// 2. Create an interactive session with short idle_timeout_seconds=2 and verify IdleSessionReaper sweeps it.
	workspaceURI := fmt.Sprintf("scratch://e2e-reaper-%s", r.runID)
	st, sdoc, sraw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions", operator, nil, map[string]any{
		"profile":              r.cfg.SessionProfile,
		"workspace_uri":        workspaceURI,
		"idle_timeout_seconds": 2,
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions (reaper): %w", err)
	}
	if st < 200 || st >= 300 {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions returned HTTP %d: %s", st, truncateStr(string(sraw), 200))
	}
	var sessionID string
	if inner, ok := sdoc["session"].(map[string]any); ok {
		sessionID = asString(inner["id"])
	} else {
		sessionID = asString(sdoc["id"])
	}
	if sessionID == "" {
		return ProbeResult{}, errors.New("POST /api/v1/sessions did not return session id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), operator, nil, nil)
	}()

	deadline := time.Now().Add(20 * time.Second)
	var finalStatus string
	for time.Now().Before(deadline) {
		gst, gdoc, _, gerr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), operator, nil, nil)
		if gerr == nil && gst == http.StatusOK {
			sess, _ := gdoc["session"].(map[string]any)
			if sess == nil {
				sess = gdoc
			}
			statusVal := strings.ToLower(asString(sess["status"]))
			if statusVal == "hibernated" || statusVal == "stopped" || statusVal == "expired" || statusVal == "ended" || statusVal == "reaped" {
				finalStatus = statusVal
				break
			}
		}
		select {
		case <-ctx.Done():
			return ProbeResult{}, ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}
	if finalStatus == "" {
		return ProbeResult{}, fmt.Errorf("session %s (idle_timeout_seconds=2) was not reaped within 20s", sessionID)
	}

	return ProbeResult{
		Detail: fmt.Sprintf("auth/mode local_auth=%v fail-closed ok; session=%s reaped to status=%q", localAuth, sessionID, finalStatus),
		Artifacts: map[string]any{
			"session_id":   sessionID,
			"final_status": finalStatus,
			"local_auth":   localAuth,
		},
	}, nil
}

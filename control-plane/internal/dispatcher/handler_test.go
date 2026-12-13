package dispatcher

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHandler_AuthAndDispatchRoutes(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "control.token")
	if err := os.WriteFile(tokenFile, []byte("file-control-secret\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	s1 := validStory("ENG-701")
	s2 := validStory("ENG-702")
	s2.Approval = nil // unauthorized story in ledger

	ledger := &memoryLedger{stories: []StoryRecord{s1, s2}}
	minter := newSpyTokenMinter(t)
	hatchet := &spyHatchetTrigger{}

	disp, err := New(Config{
		DeployEnv: "prod",
		Catalog:   mustPresets(t),
		Ledger:    ledger,
		Tokens:    minter,
		Hatchet:   hatchet,
	})
	if err != nil {
		t.Fatalf("New dispatcher: %v", err)
	}

	// Fails closed when no control tokens are configured.
	if _, err := NewHandler(HandlerConfig{Dispatcher: disp}); err == nil {
		t.Fatalf("expected NewHandler without tokens to fail closed")
	}

	h, err := NewHandler(HandlerConfig{
		Dispatcher:       disp,
		ControlTokens:    []string{"inline-control-secret"},
		ControlTokenFile: tokenFile,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	t.Run("unauthenticated requests rejected with 401", func(t *testing.T) {
		for _, tc := range []struct {
			path string
			auth string
		}{
			{PathTick, ""},
			{PathTick, "Bearer wrong-token"},
			{PathStoriesPrefix + "ENG-701", ""},
			{PathStoriesPrefix + "ENG-701", "Basic dXNlcjpwYXNz"},
		} {
			req := httptest.NewRequest(http.MethodPost, tc.path, nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, req)
			if rr.Code != http.StatusUnauthorized {
				t.Fatalf("POST %s (auth=%q) status = %d, want 401", tc.path, tc.auth, rr.Code)
			}
			if !strings.Contains(rr.Header().Get("WWW-Authenticate"), "Bearer") {
				t.Fatalf("expected WWW-Authenticate Bearer header")
			}
		}
		if minter.mintCount() != 0 || hatchet.count() != 0 {
			t.Fatalf("unauthenticated requests must not mint or trigger")
		}
	})

	t.Run("non-POST rejected with 405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, PathTick, nil)
		req.Header.Set("Authorization", "Bearer inline-control-secret")
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusMethodNotAllowed {
			t.Fatalf("GET %s status = %d, want 405", PathTick, rr.Code)
		}
	})

	t.Run("invalid story id and untrusted body rejected with 400", func(t *testing.T) {
		for _, path := range []string{
			PathStoriesPrefix + "..%2Fetc",
			PathStoriesPrefix + "bad/nested",
			PathStoriesPrefix + "-leading-dash",
		} {
			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Header.Set("Authorization", "Bearer inline-control-secret")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("POST %s status = %d, want 400", path, rr.Code)
			}
		}

		req := httptest.NewRequest(http.MethodPost, PathStoriesPrefix+"ENG-701", strings.NewReader(`{"approval":{"status":"approved"}}`))
		req.Header.Set("Authorization", "Bearer inline-control-secret")
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("POST with untrusted body status = %d, want 400", rr.Code)
		}
	})

	t.Run("authenticated story dispatch succeeds with file token", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, PathStoriesPrefix+"ENG-701", nil)
		req.Header.Set("Authorization", "Bearer file-control-secret")
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("POST ENG-701 status = %d, body=%s", rr.Code, rr.Body.String())
		}
		var out DispatchOutcome
		if err := json.NewDecoder(rr.Body).Decode(&out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if !out.Dispatched || out.StoryID != "ENG-701" || out.WorkflowRunID != "wf-run-ENG-701" {
			t.Fatalf("unexpected outcome: %+v", out)
		}

		// Duplicate dispatch while in-flight returns 409 Conflict.
		reqDup := httptest.NewRequest(http.MethodPost, PathStoriesPrefix+"ENG-701", nil)
		reqDup.Header.Set("Authorization", "Bearer inline-control-secret")
		rrDup := httptest.NewRecorder()
		mux.ServeHTTP(rrDup, reqDup)
		if rrDup.Code != http.StatusConflict {
			t.Fatalf("duplicate POST ENG-701 status = %d, want 409", rrDup.Code)
		}
	})

	t.Run("unapproved story returns 403 and missing story returns 404", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, PathStoriesPrefix+"ENG-702", nil)
		req.Header.Set("Authorization", "Bearer inline-control-secret")
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusForbidden {
			t.Fatalf("POST unapproved ENG-702 status = %d, want 403 (body=%s)", rr.Code, rr.Body.String())
		}

		reqMissing := httptest.NewRequest(http.MethodPost, PathStoriesPrefix+"ENG-999", nil)
		reqMissing.Header.Set("Authorization", "Bearer inline-control-secret")
		rrMissing := httptest.NewRecorder()
		mux.ServeHTTP(rrMissing, reqMissing)
		if rrMissing.Code != http.StatusNotFound {
			t.Fatalf("POST missing ENG-999 status = %d, want 404", rrMissing.Code)
		}
	})

	t.Run("authenticated tick endpoint dispatches new ready story", func(t *testing.T) {
		s3 := validStory("ENG-703")
		ledger.mu.Lock()
		ledger.stories = []StoryRecord{s3}
		ledger.mu.Unlock()

		req := httptest.NewRequest(http.MethodPost, PathTick, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer inline-control-secret")
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("POST %s status = %d, body=%s", PathTick, rr.Code, rr.Body.String())
		}
		var tickRes TickResult
		if err := json.NewDecoder(rr.Body).Decode(&tickRes); err != nil {
			t.Fatalf("decode tick response: %v", err)
		}
		if tickRes.Evaluated != 1 || tickRes.Dispatched != 1 || tickRes.Refused != 0 {
			t.Fatalf("unexpected tick response: %+v", tickRes)
		}
	})
}

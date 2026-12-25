package webui

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
)

func testFS() fstest.MapFS {
	return fstest.MapFS{
		"index.html": {
			Data: []byte(`<!doctype html><html><body><div id="app">spa</div></body></html>`),
		},
		"assets/app-abc123.js": {
			Data: []byte(`console.log("ao-control");`),
		},
		"assets/app-abc123.css": {
			Data: []byte(`body { margin: 0; }`),
		},
		"favicon.svg": {
			Data: []byte(`<svg xmlns="http://www.w3.org/2000/svg"></svg>`),
		},
	}
}

func TestEmbeddedHandlerServesStubIndex(t *testing.T) {
	h, err := NewEmbeddedHandler()
	if err != nil {
		t.Fatalf("NewEmbeddedHandler() error = %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("Cache-Control = %q, want no-cache", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Fatalf("X-Frame-Options = %q, want DENY", got)
	}
	if got := rec.Header().Get("Referrer-Policy"); got != "strict-origin-when-cross-origin" {
		t.Fatalf("Referrer-Policy = %q, want strict-origin-when-cross-origin", got)
	}
	csp := rec.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "frame-ancestors 'none'") {
		t.Fatalf("Content-Security-Policy = %q, want frame-ancestors 'none'", csp)
	}
	if !strings.Contains(csp, "script-src 'self'") {
		t.Fatalf("Content-Security-Policy = %q, want script-src 'self'", csp)
	}
	if !strings.Contains(rec.Body.String(), `<div id="app">`) {
		t.Fatalf("unexpected embedded index.html body: %q", rec.Body.String())
	}
}

func TestStaticAssetsAndCacheHeaders(t *testing.T) {
	h := NewHandler(testFS())

	cases := []struct {
		name      string
		path      string
		wantCache string
		wantBody  string
	}{
		{
			name:      "hashed js asset",
			path:      "/assets/app-abc123.js",
			wantCache: "public, max-age=31536000, immutable",
			wantBody:  `console.log("ao-control");`,
		},
		{
			name:      "hashed css asset",
			path:      "/assets/app-abc123.css",
			wantCache: "public, max-age=31536000, immutable",
			wantBody:  `body { margin: 0; }`,
		},
		{
			name:      "root static icon",
			path:      "/favicon.svg",
			wantCache: "public, max-age=300",
			wantBody:  `<svg xmlns="http://www.w3.org/2000/svg"></svg>`,
		},
		{
			name:      "explicit index.html",
			path:      "/index.html",
			wantCache: "no-cache",
			wantBody:  `<div id="app">spa</div>`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.path, rec.Code)
			}
			if got := rec.Header().Get("Cache-Control"); got != tc.wantCache {
				t.Fatalf("GET %s Cache-Control = %q, want %q", tc.path, got, tc.wantCache)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("GET %s X-Content-Type-Options = %q, want nosniff", tc.path, got)
			}
			if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
				t.Fatalf("GET %s X-Frame-Options = %q, want DENY", tc.path, got)
			}
			if got := rec.Header().Get("Referrer-Policy"); got != "strict-origin-when-cross-origin" {
				t.Fatalf("GET %s Referrer-Policy = %q, want strict-origin-when-cross-origin", tc.path, got)
			}
			if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "frame-ancestors 'none'") {
				t.Fatalf("GET %s Content-Security-Policy = %q, want frame-ancestors 'none'", tc.path, csp)
			}
			if !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("GET %s body = %q, want substring %q", tc.path, rec.Body.String(), tc.wantBody)
			}
		})
	}
}

func TestSPAFallbackAndHeadRequests(t *testing.T) {
	h := NewHandler(testFS())

	spaRoutes := []string{
		"/",
		"/projects",
		"/p/example-app",
		"/p/example-app/graph",
		"/p/example-app/workers",
		"/p/team.alpha/graph",
	}
	for _, route := range spaRoutes {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			req := httptest.NewRequest(method, route, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("%s %s status = %d, want 200", method, route, rec.Code)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
				t.Fatalf("%s %s Cache-Control = %q, want no-cache", method, route, got)
			}
			if method == http.MethodGet && !strings.Contains(rec.Body.String(), `<div id="app">spa</div>`) {
				t.Fatalf("GET %s expected index.html fallback, got %q", route, rec.Body.String())
			}
			if method == http.MethodHead && rec.Body.Len() != 0 {
				t.Fatalf("HEAD %s expected empty body, got %d bytes", route, rec.Body.Len())
			}
		}
	}
}

func TestReservedPrefixesAndMissingAssetsReturn404(t *testing.T) {
	h := NewHandler(testFS())

	notFoundPaths := []string{
		"/api",
		"/api/",
		"/api/me",
		"/api/v1/stories/foo/approve",
		"/mcp",
		"/mcp/remote",
		"/mcp/workstream",
		"/v1",
		"/v1/events/intake",
		"/ws",
		"/ws/",
		"/ws/acp/sess-1",
		"/healthz",
		"/healthz/live",
		"/readyz",
		"/metrics",
		"/assets",
		"/assets/",
		"/assets/nonexistent.js",
		"/missing-bundle.css",
		"/missing.wasm",
	}

	for _, p := range notFoundPaths {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404 (body=%q)", p, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), `<div id="app">`) {
			t.Fatalf("GET %s leaked SPA HTML to non-SPA caller", p)
		}
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Fatalf("GET %s X-Content-Type-Options = %q, want nosniff", p, got)
		}
	}
}

func TestPathTraversalAndUnsafePathsRejected(t *testing.T) {
	h := NewHandler(testFS())

	unsafePaths := []string{
		"/../etc/passwd",
		"/assets/../../etc/passwd",
		"/api/../index.html",
		"/%2e%2e/index.html",
		"/assets/%2e%2e/%2e%2e/secret",
		"/foo%00bar",
		"/assets/foo%5cbar.js",
	}

	for _, raw := range unsafePaths {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.URL.Path = raw
		req.URL.RawPath = raw
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %q status = %d, want 400", raw, rec.Code)
		}
	}

	// Null byte in decoded URL.Path is also rejected.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.URL.Path = "/index\x00.html"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("null byte path status = %d, want 400", rec.Code)
	}
}

func TestNonReadMethodsReturn405(t *testing.T) {
	h := NewHandler(testFS())

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		req := httptest.NewRequest(method, "/", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s / status = %d, want 405", method, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
			t.Fatalf("%s / Allow = %q, want GET, HEAD", method, got)
		}
	}
}

func TestMissingIndexReturns404(t *testing.T) {
	h := NewHandler(fstest.MapFS{})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing index.html status = %d, want 404", rec.Code)
	}
}

func TestConcurrentRequestsRaceFree(t *testing.T) {
	h := NewHandler(testFS())
	srv := httptest.NewServer(h)
	defer srv.Close()

	paths := []string{"/", "/assets/app-abc123.js", "/p/example-app/graph", "/api/me", "/ws/acp/sess-1", "/favicon.svg"}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := paths[idx%len(paths)]
			resp, err := srv.Client().Get(srv.URL + p)
			if err != nil {
				t.Errorf("GET %s error = %v", p, err)
				return
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}(i)
	}
	wg.Wait()
}

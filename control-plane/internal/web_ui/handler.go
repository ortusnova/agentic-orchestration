// Package webui serves the embedded Svelte single-page application for ao-control.
package webui

import (
	"bytes"
	"embed"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"
)

// embeddedDist holds the built SPA bundle from workbench/frontend/dist.
// A minimal dist/index.html stub is tracked in Git so offline `go test` and
// `go build` work out of the box; container builds overwrite dist/ with the
// compiled Vite output immediately before building ao-control.
//
//go:embed all:dist
var embeddedDist embed.FS

// reservedPrefixes are control-plane API, MCP, WebSocket, and probe routes that
// must never receive an SPA index.html fallback.
var reservedPrefixes = []string{
	"/api",
	"/mcp",
	"/v1",
	"/ws",
	"/healthz",
	"/readyz",
	"/metrics",
}

// contentSecurityPolicy enforces strict script/framing isolation while remaining
// compatible with Vite/Svelte ES module bundles, inline style bindings, and WS/SSE.
const contentSecurityPolicy = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; connect-src 'self' ws: wss:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'"

// staticExtensions are file extensions treated as missing static assets (404)
// rather than client-side SPA routes when not found in the filesystem.
var staticExtensions = map[string]struct{}{
	".js":          {},
	".mjs":         {},
	".cjs":         {},
	".css":         {},
	".map":         {},
	".png":         {},
	".jpg":         {},
	".jpeg":        {},
	".gif":         {},
	".webp":        {},
	".svg":         {},
	".ico":         {},
	".woff":        {},
	".woff2":       {},
	".ttf":         {},
	".eot":         {},
	".wasm":        {},
	".json":        {},
	".xml":         {},
	".txt":         {},
	".webmanifest": {},
}

// EmbeddedFS returns the embedded dist/ subtree containing the SPA bundle.
func EmbeddedFS() (fs.FS, error) {
	return fs.Sub(embeddedDist, "dist")
}

// NewEmbeddedHandler constructs an http.Handler backed by the embedded SPA assets.
func NewEmbeddedHandler() (http.Handler, error) {
	fsys, err := EmbeddedFS()
	if err != nil {
		return nil, err
	}
	return NewHandler(fsys), nil
}

// NewHandler constructs an HTTP handler serving static files from fsys with
// SPA fallback to index.html, cache-control policies, reserved-prefix isolation,
// path traversal protection, and standard security headers.
func NewHandler(fsys fs.FS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setSecurityHeaders(w)

		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}

		if hasUnsafePath(r.URL.Path) || hasUnsafeRawPath(r.URL.RawPath) {
			http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
			return
		}

		normalized := path.Clean("/" + r.URL.Path)
		if isReservedPath(normalized) {
			http.NotFound(w, r)
			return
		}

		rel := strings.TrimPrefix(normalized, "/")
		if rel == "" || rel == "index.html" {
			serveIndex(w, r, fsys)
			return
		}

		if serveStaticFile(w, r, fsys, rel) {
			return
		}

		if isAssetOrFileRequest(rel) {
			http.NotFound(w, r)
			return
		}

		serveIndex(w, r, fsys)
	})
}

func setSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
	w.Header().Set("Content-Security-Policy", contentSecurityPolicy)
}

func hasUnsafePath(p string) bool {
	if strings.ContainsRune(p, 0) || strings.Contains(p, "\\") {
		return true
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func hasUnsafeRawPath(raw string) bool {
	if raw == "" {
		return false
	}
	lower := strings.ToLower(raw)
	if strings.Contains(lower, "%00") || strings.Contains(lower, "%5c") || strings.Contains(lower, "\\") {
		return true
	}
	for seg := range strings.SplitSeq(lower, "/") {
		if seg == ".." || seg == "%2e%2e" || seg == ".%2e" || seg == "%2e." {
			return true
		}
	}
	return false
}

func isReservedPath(normalized string) bool {
	for _, prefix := range reservedPrefixes {
		if normalized == prefix || strings.HasPrefix(normalized, prefix+"/") {
			return true
		}
	}
	return false
}

func isAssetOrFileRequest(rel string) bool {
	if rel == "assets" || strings.HasPrefix(rel, "assets/") {
		return true
	}
	ext := strings.ToLower(path.Ext(rel))
	_, ok := staticExtensions[ext]
	return ok
}

func serveStaticFile(w http.ResponseWriter, r *http.Request, fsys fs.FS, rel string) bool {
	if fsys == nil || !fs.ValidPath(rel) {
		return false
	}
	f, err := fsys.Open(rel)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil || info.IsDir() {
		return false
	}

	switch {
	case strings.HasPrefix(rel, "assets/"):
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	case strings.HasSuffix(strings.ToLower(rel), ".html"):
		w.Header().Set("Cache-Control", "no-cache")
	default:
		w.Header().Set("Cache-Control", "public, max-age=300")
	}

	serveFileContent(w, r, info.Name(), info.ModTime(), f)
	return true
}

func serveIndex(w http.ResponseWriter, r *http.Request, fsys fs.FS) {
	if fsys == nil {
		http.NotFound(w, r)
		return
	}
	f, err := fsys.Open("index.html")
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	serveFileContent(w, r, "index.html", info.ModTime(), f)
}

func serveFileContent(w http.ResponseWriter, r *http.Request, name string, modTime time.Time, f fs.File) {
	if rs, ok := f.(io.ReadSeeker); ok {
		http.ServeContent(w, r, name, modTime, rs)
		return
	}
	data, err := io.ReadAll(f)
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	http.ServeContent(w, r, name, modTime, bytes.NewReader(data))
}

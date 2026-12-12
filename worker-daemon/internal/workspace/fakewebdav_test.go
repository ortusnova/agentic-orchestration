package workspace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type recordedReq struct {
	Method      string
	Path        string
	IfMatch     string
	IfNoneMatch string
}

type fakeDAVFile struct {
	Data    []byte
	ETag    string
	ModTime time.Time
}

// fakeWebDAVServer is an in-memory RFC 4918 WebDAV server for offline testing.
type fakeWebDAVServer struct {
	srv *httptest.Server

	mu                 sync.Mutex
	expectedToken      string
	dirs               map[string]bool
	files              map[string]*fakeDAVFile
	requests           []recordedReq
	etagSeq            int
	injectBadPropHref  string
	omitContentLengths bool
}

func newFakeWebDAVServer(expectedToken string) *fakeWebDAVServer {
	f := &fakeWebDAVServer{
		expectedToken: expectedToken,
		dirs:          map[string]bool{"/": true},
		files:         make(map[string]*fakeDAVFile),
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	return f
}

func (f *fakeWebDAVServer) Close() {
	f.srv.Close()
}

func (f *fakeWebDAVServer) URL() string {
	return f.srv.URL
}

func (f *fakeWebDAVServer) SeedFile(davPath string, data []byte) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	norm := "/" + strings.Trim(davPath, "/")
	f.ensureParentsLocked(path.Dir(norm))
	f.etagSeq++
	sum := sha256.Sum256(data)
	etag := fmt.Sprintf(`"v%d-%s"`, f.etagSeq, hex.EncodeToString(sum[:4]))
	cp := make([]byte, len(data))
	copy(cp, data)
	f.files[norm] = &fakeDAVFile{
		Data:    cp,
		ETag:    etag,
		ModTime: time.Date(2026, 12, 12, 20, 0, f.etagSeq%60, 0, time.UTC),
	}
	return etag
}

func (f *fakeWebDAVServer) GetFile(davPath string) ([]byte, string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	norm := "/" + strings.Trim(davPath, "/")
	entry, ok := f.files[norm]
	if !ok {
		return nil, "", false
	}
	cp := make([]byte, len(entry.Data))
	copy(cp, entry.Data)
	return cp, entry.ETag, true
}

func (f *fakeWebDAVServer) Requests() []recordedReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedReq, len(f.requests))
	copy(out, f.requests)
	return out
}

func (f *fakeWebDAVServer) ResetRequests() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = nil
}

func (f *fakeWebDAVServer) ensureParentsLocked(dir string) {
	dir = "/" + strings.Trim(dir, "/")
	if dir == "/" {
		f.dirs["/"] = true
		return
	}
	parts := strings.Split(strings.TrimPrefix(dir, "/"), "/")
	cur := ""
	for _, p := range parts {
		cur += "/" + p
		f.dirs[cur] = true
	}
}

func (f *fakeWebDAVServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	expected := f.expectedToken
	f.requests = append(f.requests, recordedReq{
		Method:      r.Method,
		Path:        r.URL.Path,
		IfMatch:     r.Header.Get("If-Match"),
		IfNoneMatch: r.Header.Get("If-None-Match"),
	})
	f.mu.Unlock()

	if expected != "" {
		if r.Header.Get("Authorization") != "Bearer "+expected {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	switch r.Method {
	case "PROPFIND":
		f.handlePropfind(w, r)
	case http.MethodGet:
		f.handleGet(w, r)
	case http.MethodHead:
		f.handleHead(w, r)
	case "MKCOL":
		f.handleMkcol(w, r)
	case http.MethodPut:
		f.handlePut(w, r)
	case http.MethodDelete:
		f.handleDelete(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (f *fakeWebDAVServer) handlePropfind(w http.ResponseWriter, r *http.Request) {
	norm := "/" + strings.Trim(r.URL.Path, "/")
	depth := r.Header.Get("Depth")
	if depth == "" {
		depth = "1"
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	isDir := f.dirs[norm]
	file, isFile := f.files[norm]
	if !isDir && !isFile {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`)

	writeDir := func(p string) {
		href := p
		if !strings.HasSuffix(href, "/") {
			href += "/"
		}
		b.WriteString("<D:response><D:href>")
		_ = xml.EscapeText(&b, []byte(href))
		b.WriteString("</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>")
	}
	writeFile := func(p string, entry *fakeDAVFile) {
		b.WriteString("<D:response><D:href>")
		_ = xml.EscapeText(&b, []byte(p))
		b.WriteString("</D:href><D:propstat><D:prop><D:resourcetype/>")
		b.WriteString("<D:getetag>")
		_ = xml.EscapeText(&b, []byte(entry.ETag))
		b.WriteString("</D:getetag>")
		if !f.omitContentLengths {
			b.WriteString("<D:getcontentlength>")
			b.WriteString(strconv.Itoa(len(entry.Data)))
			b.WriteString("</D:getcontentlength>")
		}
		b.WriteString("<D:getlastmodified>")
		b.WriteString(entry.ModTime.UTC().Format(http.TimeFormat))
		b.WriteString("</D:getlastmodified></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>")
	}

	if isFile {
		writeFile(norm, file)
	} else {
		writeDir(norm)
		if depth != "0" {
			prefix := norm + "/"
			if norm == "/" {
				prefix = "/"
			}
			var childDirs []string
			for d := range f.dirs {
				if d == norm || !strings.HasPrefix(d, prefix) {
					continue
				}
				rest := strings.TrimPrefix(d, prefix)
				if !strings.Contains(rest, "/") {
					childDirs = append(childDirs, d)
				}
			}
			sort.Strings(childDirs)
			for _, d := range childDirs {
				writeDir(d)
			}

			var childFiles []string
			for p := range f.files {
				if !strings.HasPrefix(p, prefix) {
					continue
				}
				rest := strings.TrimPrefix(p, prefix)
				if !strings.Contains(rest, "/") {
					childFiles = append(childFiles, p)
				}
			}
			sort.Strings(childFiles)
			for _, p := range childFiles {
				writeFile(p, f.files[p])
			}

			if f.injectBadPropHref != "" {
				b.WriteString("<D:response><D:href>")
				_ = xml.EscapeText(&b, []byte(f.injectBadPropHref))
				b.WriteString("</D:href><D:propstat><D:prop><D:resourcetype/><D:getetag>\"evil\"</D:getetag><D:getcontentlength>5</D:getcontentlength></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>")
			}
		}
	}

	b.WriteString("</D:multistatus>")
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = w.Write([]byte(b.String()))
}

func (f *fakeWebDAVServer) handleGet(w http.ResponseWriter, r *http.Request) {
	norm := "/" + strings.Trim(r.URL.Path, "/")
	f.mu.Lock()
	entry, ok := f.files[norm]
	omitCL := f.omitContentLengths
	var data []byte
	var etag string
	if ok {
		data = make([]byte, len(entry.Data))
		copy(data, entry.Data)
		etag = entry.ETag
	}
	f.mu.Unlock()
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", etag)
	if omitCL {
		// Force chunked transfer without Content-Length to test streaming guards.
		w.Header().Set("Transfer-Encoding", "chunked")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for i := 0; i < len(data); i += 4096 {
			end := min(i+4096, len(data))
			_, _ = w.Write(data[i:end])
			if flusher != nil {
				flusher.Flush()
			}
		}
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (f *fakeWebDAVServer) handleHead(w http.ResponseWriter, r *http.Request) {
	norm := "/" + strings.Trim(r.URL.Path, "/")
	f.mu.Lock()
	entry, ok := f.files[norm]
	var etag string
	if ok {
		etag = entry.ETag
	}
	f.mu.Unlock()
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeWebDAVServer) handleMkcol(w http.ResponseWriter, r *http.Request) {
	norm := "/" + strings.Trim(r.URL.Path, "/")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dirs[norm] {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	f.ensureParentsLocked(norm)
	w.WriteHeader(http.StatusCreated)
}

func (f *fakeWebDAVServer) handlePut(w http.ResponseWriter, r *http.Request) {
	norm := "/" + strings.Trim(r.URL.Path, "/")
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))

	f.mu.Lock()
	defer f.mu.Unlock()

	existing, exists := f.files[norm]
	if ifNoneMatch == "*" && exists {
		w.Header().Set("ETag", existing.ETag)
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
		return
	}
	if ifMatch != "" {
		if !exists {
			http.Error(w, "precondition failed", http.StatusPreconditionFailed)
			return
		}
		if existing.ETag != ifMatch {
			w.Header().Set("ETag", existing.ETag)
			http.Error(w, "precondition failed", http.StatusPreconditionFailed)
			return
		}
	}

	f.ensureParentsLocked(path.Dir(norm))
	f.etagSeq++
	sum := sha256.Sum256(body)
	newETag := fmt.Sprintf(`"v%d-%s"`, f.etagSeq, hex.EncodeToString(sum[:4]))
	f.files[norm] = &fakeDAVFile{
		Data:    body,
		ETag:    newETag,
		ModTime: time.Now().UTC(),
	}
	w.Header().Set("ETag", newETag)
	if exists {
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
}

func (f *fakeWebDAVServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	norm := "/" + strings.Trim(r.URL.Path, "/")
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))

	f.mu.Lock()
	defer f.mu.Unlock()

	existing, exists := f.files[norm]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if ifMatch != "" && existing.ETag != ifMatch {
		w.Header().Set("ETag", existing.ETag)
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
		return
	}
	delete(f.files, norm)
	w.WriteHeader(http.StatusNoContent)
}

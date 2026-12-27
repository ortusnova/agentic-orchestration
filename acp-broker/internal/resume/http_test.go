package resume

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// snapshotAPI is the shared object store the HTTPSnapshotStore talks to in
// tests: a FileSnapshotStore behind bearer authentication, keeping every
// request it saw.
type snapshotAPI struct {
	t        *testing.T
	token    string
	backing  *FileSnapshotStore
	mu       sync.Mutex
	requests []string
	onPut    func()
}

func newSnapshotAPI(t *testing.T, token string) (*snapshotAPI, *httptest.Server) {
	t.Helper()
	backing, err := NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	api := &snapshotAPI{t: t, token: token, backing: backing}
	srv := httptest.NewServer(http.HandlerFunc(api.serve))
	t.Cleanup(srv.Close)
	return api, srv
}

func (a *snapshotAPI) serve(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.requests = append(a.requests, r.Method+" "+r.URL.Path)
	a.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+a.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshots":
		if err := r.ParseMultipartForm(64 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var snap Snapshot
		rawMeta, _ := readFormFile(r, "metadata")
		if err := json.Unmarshal(rawMeta, &snap); err != nil {
			http.Error(w, "metadata: "+err.Error(), http.StatusBadRequest)
			return
		}
		bundle, _ := readFormFile(r, "bundle")
		dirty, _ := readFormFile(r, "dirty")
		ref, err := a.backing.Put(r.Context(), snap, bundle, dirty)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if a.onPut != nil {
			a.onPut()
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"ref": ref})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/snapshots/"):
		ref := strings.TrimPrefix(r.URL.Path, "/v1/snapshots/")
		snap, bundle, dirty, err := a.backing.Get(r.Context(), ref)
		if errors.Is(err, ErrSnapshotNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"snapshot": snap, "bundle": bundle, "dirty": dirty})
	default:
		http.NotFound(w, r)
	}
}

func readFormFile(r *http.Request, name string) ([]byte, error) {
	file, _, err := r.FormFile(name)
	if err != nil {
		return nil, err
	}
	defer file.Close() //nolint:errcheck // test fixture
	return io.ReadAll(file)
}

func (a *snapshotAPI) saw(methodAndPath string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return strings.Contains(strings.Join(a.requests, "\n"), methodAndPath)
}

func TestHTTPSnapshotStore_RoundTripsBundleDiffAndMetadata(t *testing.T) {
	const token = "shared-store-token"
	_, srv := newSnapshotAPI(t, token)
	store := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New(token), Client: srv.Client()}
	ctx := context.Background()

	snap := Snapshot{
		WorkstreamID: "ws-http", SessionID: "sess-1", WorkerID: "worker-a",
		Branch: "feat/x", HeadSHA: "abc123", DiffSummary: "M feature.txt",
	}
	ref, err := store.Put(ctx, snap, []byte("BUNDLE-BYTES"), []byte("DIRTY-PATCH"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if parts := strings.Split(ref, "/"); len(parts) != 3 || parts[0] != "ws-http" || parts[1] != "sess-1" {
		t.Fatalf("ref = %q, want ws-http/sess-1/<id>", ref)
	}
	got, bundle, dirty, err := store.Get(ctx, ref)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(bundle) != "BUNDLE-BYTES" || string(dirty) != "DIRTY-PATCH" || !got.HasDirtyDiff {
		t.Fatalf("got bundle %q dirty %q meta %+v", bundle, dirty, got)
	}
	if got.Ref != ref || got.WorkstreamID != "ws-http" || got.WorkerID != "worker-a" || got.Branch != "feat/x" ||
		got.HeadSHA != "abc123" || got.DiffSummary != "M feature.txt" || got.CreatedAt.IsZero() {
		t.Fatalf("metadata lost in transit: %+v", got)
	}

	// A clean snapshot carries no diff.
	cleanRef, err := store.Put(ctx, Snapshot{WorkstreamID: "ws-http", SessionID: "sess-1", WorkerID: "worker-a"}, []byte("B2"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, dirty, err := store.Get(ctx, cleanRef); err != nil || len(dirty) != 0 {
		t.Fatalf("clean snapshot dirty = %q, err = %v", dirty, err)
	}

	if _, _, _, err := store.Get(ctx, "ws-http/sess-1/missing"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("missing ref err = %v, want ErrSnapshotNotFound", err)
	}
	if _, err := store.Put(ctx, Snapshot{WorkstreamID: "ws-http", SessionID: "sess-1"}, nil, nil); err == nil {
		t.Fatal("Put accepted an empty git bundle")
	}
}

func TestHTTPSnapshotStore_RejectsRefsThatCouldEscapeTheNamespace(t *testing.T) {
	_, srv := newSnapshotAPI(t, "tok")
	store := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New("tok"), Client: srv.Client()}
	for _, ref := range []string{
		"",
		"ws",
		"ws/sess",
		"ws/sess/snap/extra",
		"../etc/passwd",
		"ws/../sess",
		"ws/sess/..",
		"ws/sess/.",
		"ws//snap",
		"/ws/sess/snap",
		"ws/sess/snap?x=1",
		"ws/sess/a b",
		"ws/sess/%2e%2e",
	} {
		if _, _, _, err := store.Get(context.Background(), ref); err == nil {
			t.Errorf("Get(%q) succeeded; want a validation error", ref)
		}
	}
}

func TestHTTPSnapshotStore_RequiresTheBearerToken(t *testing.T) {
	api, srv := newSnapshotAPI(t, "right-token")
	wrong := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New("wrong-token"), Client: srv.Client()}
	_, err := wrong.Put(context.Background(), Snapshot{WorkstreamID: "ws", SessionID: "sess"}, []byte("b"), nil)
	var status *ErrStatus
	if !errors.As(err, &status) || status.StatusCode != http.StatusUnauthorized {
		t.Fatalf("Put with a wrong token: %v, want HTTP 401", err)
	}
	if api.saw("POST /v1/snapshots") != true {
		t.Fatal("the request never reached the store")
	}
	if _, _, _, err := wrong.Get(context.Background(), "ws/sess/snap-1"); !errors.As(err, &status) || status.StatusCode != http.StatusUnauthorized {
		t.Fatalf("Get with a wrong token: %v, want HTTP 401", err)
	}
}

// testCerts returns a server certificate for 127.0.0.1 and a client
// certificate from the same throwaway authority.
func testCerts(t *testing.T) (serverCert tls.Certificate, clientCert tls.Certificate, roots *x509.CertPool) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	mk := func(serial int64, cn string, server bool) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature,
		}
		if server {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(
			pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		)
		if err != nil {
			t.Fatal(err)
		}
		return pair
	}
	roots = x509.NewCertPool()
	roots.AddCert(ca)
	return mk(2, "store", true), mk(3, "worker", false), roots
}

func TestHTTPSnapshotStore_CustomClientPresentsMTLS(t *testing.T) {
	const token = "mtls-token"
	// The store records every request it serves.
	seen := make(chan string, 16)
	inner, err := NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	serverCert, clientCert, roots := testCerts(t)
	handler := (&snapshotAPI{t: t, token: token, backing: inner}).serve
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("Authorization")
		handler(w, r)
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    roots,
		MinVersion:   tls.VersionTLS12,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	client := srv.Client()
	client.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	client.Transport.(*http.Transport).TLSClientConfig.Certificates = []tls.Certificate{clientCert}
	store := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New(token), Client: client}

	ref, err := store.Put(context.Background(), Snapshot{WorkstreamID: "ws", SessionID: "sess"}, []byte("bundle"), nil)
	if err != nil {
		t.Fatalf("Put over mTLS: %v", err)
	}
	if _, bundle, _, err := store.Get(context.Background(), ref); err != nil || string(bundle) != "bundle" {
		t.Fatalf("Get over mTLS: %q, %v", bundle, err)
	}
	if got := <-seen; got != "Bearer "+token {
		t.Fatalf("store saw authorization %q, want the bearer token", got)
	}

	// A challenge naming the store's host, as a proxy would send, is not
	// answered: a client without a certificate fails rather than start a
	// second, unauthenticated handshake that the store would refuse.
	challenge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Mutual realm="`+srv.Listener.Addr().String()+`"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(challenge.Close)
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ref":"ws/sess/snap-1"}`)
	}))
	t.Cleanup(plain.Close)
	noCert := &HTTPSnapshotStore{BaseURL: plain.URL, Token: secret.New(token), Client: &http.Client{Transport: &http.Transport{
		Proxy: http.ProxyURL(mustURL(t, challenge.URL)),
	}}}
	if _, err := noCert.Put(context.Background(), Snapshot{WorkstreamID: "ws", SessionID: "sess"}, []byte("b"), nil); err == nil {
		t.Fatal("a client without a certificate stored a snapshot past the authentication challenge")
	}
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestHTTPSnapshotStore_DoesNotSendTheTokenAcrossARedirect(t *testing.T) {
	const token = "redirect-token"
	var leaked bool
	var mu sync.Mutex
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		leaked = leaked || r.Header.Get("Authorization") != ""
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"snapshot": Snapshot{}, "bundle": "b"})
	}))
	t.Cleanup(target.Close)
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirector.Close)

	store := &HTTPSnapshotStore{BaseURL: redirector.URL, Token: secret.New(token), Client: redirector.Client()}
	if _, _, _, err := store.Get(context.Background(), "ws/sess/snap-1"); err == nil {
		t.Fatal("Get followed a redirect to another host")
	}
	mu.Lock()
	defer mu.Unlock()
	if leaked {
		t.Fatal("the bearer token reached the redirect target")
	}
}

func TestHTTPSnapshotStore_RefusesSchemeDowngradeRedirect(t *testing.T) {
	serverCert, _, roots := testCerts(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downgrade := "http://" + r.Host + r.URL.Path
		http.Redirect(w, r, downgrade, http.StatusFound)
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	defer srv.Close()

	client := srv.Client()
	client.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	store := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New("downgrade-token"), Client: client}
	_, _, _, err := store.Get(context.Background(), "ws/sess/snap-1")
	if err == nil || !strings.Contains(err.Error(), "refusing to follow a redirect") {
		t.Fatalf("Get across scheme downgrade = %v, want redirect refusal", err)
	}
}

// startSnapshotAPIWithTranscripts serves both the transcript and the
// snapshot APIs of the central store over one authenticated HTTP server.
func startCentralStore(t *testing.T, token string) (*transcriptStoreAPI, *httptest.Server) {
	t.Helper()
	snapshots, err := NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	space, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	central := &centralStore{token: token, snapshots: &snapshotAPI{t: t, token: token, backing: snapshots}, transcripts: space}
	srv := httptest.NewServer(http.HandlerFunc(central.serve))
	t.Cleanup(srv.Close)
	return &transcriptStoreAPI{t: t, backing: space}, srv
}

// centralStore routes the transcript and snapshot endpoints of the central
// store through one bearer check.
type centralStore struct {
	token       string
	snapshots   *snapshotAPI
	transcripts *transcript.FileStore
}

func (c *centralStore) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+c.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/snapshots") {
		r.Header.Set("Authorization", "Bearer "+c.token)
		c.snapshots.serve(w, r)
		return
	}
	serveTranscriptAPI(c.transcripts, w, r)
}

// transcriptStoreAPI exposes a FileStore over the transcript HTTP wire.
type transcriptStoreAPI struct {
	t       *testing.T
	backing *transcript.FileStore
}

// serveTranscriptAPI implements the endpoints transcript.HTTPStore calls.
func serveTranscriptAPI(backing *transcript.FileStore, w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 4 || parts[0] != "v1" || parts[1] != "workstreams" || parts[3] != "sessions" {
		http.NotFound(w, r)
		return
	}
	wsID := parts[2]
	if len(parts) == 4 && r.Method == http.MethodGet {
		list, err := backing.ListByWorkstream(r.Context(), wsID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"sessions": list})
		return
	}
	if len(parts) < 5 {
		http.NotFound(w, r)
		return
	}
	sessID := parts[4]
	switch {
	case len(parts) == 6 && parts[5] == "metadata" && r.Method == http.MethodPut:
		var meta transcript.Metadata
		if err := json.NewDecoder(r.Body).Decode(&meta); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := backing.SaveMetadata(r.Context(), meta); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 6 && parts[5] == "events" && r.Method == http.MethodPost:
		var body struct {
			Events []transcript.Event `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := backing.Append(r.Context(), wsID, sessID, body.Events...); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 5 && r.Method == http.MethodGet:
		s, err := backing.Load(r.Context(), wsID, sessID)
		if errors.Is(err, transcript.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	default:
		http.NotFound(w, r)
	}
}

// TestTwoWorkerCrossHostThroughHTTPStore migrates a session from worker A to
// worker B with every byte of state, transcript and snapshot, crossing the
// shared store over HTTP.
func TestTwoWorkerCrossHostThroughHTTPStore(t *testing.T) {
	for _, tc := range []struct {
		name         string
		supportsLoad bool
		mode         string
	}{
		{"acp_session_load", true, ModeSessionLoad},
		{"canonical_handoff_replay", false, ModeHandoffReplay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const token = "central-token"
			trAPI, srv := startCentralStore(t, token)
			transcripts := &transcript.HTTPStore{BaseURL: srv.URL, Token: secret.New(token), Client: srv.Client()}
			snapshots := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New(token), Client: srv.Client()}

			workerADir := initTestRepo(ctx, t)
			if err := transcripts.SaveMetadata(ctx, transcript.Metadata{
				WorkstreamID: "ws-http-move", SessionID: "sess-h1", Harness: "fake",
				SupportsSessionLoad: tc.supportsLoad, LastWorkerID: "worker-a",
			}); err != nil {
				t.Fatal(err)
			}
			if err := transcripts.Append(ctx, "ws-http-move", "sess-h1",
				transcript.Event{Kind: transcript.KindPrompt, WorkerID: "worker-a", Summary: "Add feature.txt"},
				transcript.Event{Kind: transcript.KindDecision, WorkerID: "worker-a", Summary: "Keep the HTTP store multipart"},
			); err != nil {
				t.Fatal(err)
			}
			snap, err := Checkpoint(ctx, transcripts, snapshots, "ws-http-move", "sess-h1", "worker-a", workerADir)
			if err != nil {
				t.Fatalf("Checkpoint on worker-a: %v", err)
			}

			// Worker A's host and local disk are gone.
			if err := os.RemoveAll(workerADir); err != nil {
				t.Fatal(err)
			}

			workerBDir := filepath.Join(t.TempDir(), "worker-b-repo")
			driver := &fakeHarness{supportsLoad: tc.supportsLoad}
			res, err := Rehydrate(ctx, transcripts, snapshots, "ws-http-move", "sess-h1", "worker-b", snap.Ref, workerBDir, driver)
			if err != nil {
				t.Fatalf("Rehydrate on worker-b: %v", err)
			}
			if res.Mode != tc.mode || res.PreviousWorkerID != "worker-a" || res.SnapshotRef != snap.Ref {
				t.Fatalf("unexpected rehydrate result: %+v", res)
			}
			content, err := os.ReadFile(filepath.Join(workerBDir, "feature.txt"))
			if err != nil {
				t.Fatal(err)
			}
			if string(content) != "committed step 1\nwip edit from worker A\n" {
				t.Fatalf("restored workspace content mismatch: %q", content)
			}

			// The transcript on the central store holds both workers' history.
			got, err := trAPI.backing.Load(ctx, "ws-http-move", "sess-h1")
			if err != nil {
				t.Fatal(err)
			}
			if got.Metadata.LastWorkerID != "worker-b" || got.Metadata.WorkspaceSnapshotRef != snap.Ref {
				t.Fatalf("central metadata after handoff: %+v", got.Metadata)
			}
			if tc.mode == ModeHandoffReplay && !strings.Contains(driver.handoffPrompt, "Keep the HTTP store multipart") {
				t.Fatalf("handoff prompt lost the prior decision:\n%s", driver.handoffPrompt)
			}
		})
	}
}

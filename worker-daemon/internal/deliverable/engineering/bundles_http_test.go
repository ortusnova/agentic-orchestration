package engineering

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestControlPlaneBundles_SeedSiblingAndSnapshotRoundTrip(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		objects = map[string][]byte{
			"bundles/ws-9/seed.bundle":                  []byte("seed-bytes"),
			"bundles/ws-9/siblings/acme/homelab.bundle": []byte("sibling-bytes"),
			"checkpoints/ws-9-turn1.bundle":             []byte("checkpoint-bytes"),
		}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer worker-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var fullKey string
		switch {
		case strings.HasPrefix(r.URL.Path, cp.BundlesPrefix):
			fullKey = "bundles/" + strings.TrimPrefix(r.URL.Path, cp.BundlesPrefix)
		case strings.HasPrefix(r.URL.Path, cp.CheckpointsPrefix):
			fullKey = "checkpoints/" + strings.TrimPrefix(r.URL.Path, cp.CheckpointsPrefix)
		default:
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			sum := sha256.Sum256(body)
			digest := hex.EncodeToString(sum[:])
			mu.Lock()
			objects[fullKey] = body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(cp.HeaderContentSHA256, digest)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(cp.BundleObjectMeta{
				Namespace: cp.BundleNamespaceBundles,
				Key:       strings.TrimPrefix(fullKey, "bundles/"),
				Size:      int64(len(body)),
				SHA256:    digest,
			})
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[fullKey]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			sum := sha256.Sum256(data)
			w.Header().Set(cp.HeaderContentSHA256, hex.EncodeToString(sum[:]))
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	bundles := &ControlPlaneBundles{
		Client: &cp.BundleClient{BaseURL: srv.URL, HTTP: srv.Client(), BearerToken: secret.New("worker-tok")},
	}
	ctx := context.Background()
	ws := WorkstreamKey{WorkstreamID: "ws-9", RunID: "run-1", Branch: "feat/x"}

	// Seed bundle fetch.
	var seedBuf bytes.Buffer
	if err := bundles.FetchBundle(ctx, ws, "", &seedBuf); err != nil {
		t.Fatalf("FetchBundle(seed): %v", err)
	}
	if seedBuf.String() != "seed-bytes" {
		t.Fatalf("seed = %q, want seed-bytes", seedBuf.String())
	}

	// Sibling bundle fetch.
	var sibBuf bytes.Buffer
	if err := bundles.FetchSiblingBundle(ctx, ws, protocol.RunRepository{Repo: "acme/homelab", Access: protocol.RepoAccessRead}, &sibBuf); err != nil {
		t.Fatalf("FetchSiblingBundle: %v", err)
	}
	if sibBuf.String() != "sibling-bytes" {
		t.Fatalf("sibling = %q, want sibling-bytes", sibBuf.String())
	}

	// Cross-namespace checkpoint snapshot fetch.
	var ckptBuf bytes.Buffer
	if err := bundles.FetchBundle(ctx, ws, "checkpoints/ws-9-turn1.bundle", &ckptBuf); err != nil {
		t.Fatalf("FetchBundle(checkpoint): %v", err)
	}
	if ckptBuf.String() != "checkpoint-bytes" {
		t.Fatalf("checkpoint = %q, want checkpoint-bytes", ckptBuf.String())
	}

	// Upload exported snapshot and fetch it back via returned key.
	snapPath := filepath.Join(t.TempDir(), "snap.bundle")
	if err := os.WriteFile(snapPath, []byte("uploaded-snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	ref, err := bundles.UploadSnapshot(ctx, ws, "turn-2", snapPath)
	if err != nil {
		t.Fatalf("UploadSnapshot: %v", err)
	}
	var snapBuf bytes.Buffer
	if err := bundles.FetchBundle(ctx, ws, ref, &snapBuf); err != nil {
		t.Fatalf("FetchBundle(uploaded snapshot): %v", err)
	}
	if snapBuf.String() != "uploaded-snapshot" {
		t.Fatalf("uploaded snapshot = %q, want uploaded-snapshot", snapBuf.String())
	}
}

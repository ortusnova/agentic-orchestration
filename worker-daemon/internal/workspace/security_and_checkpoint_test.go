package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

func buildMaliciousGitCheckpoint(t *testing.T, manifest gitCheckpointManifest, bundleBytes []byte) []byte {
	t.Helper()
	manBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, entry := range []struct {
		name string
		data []byte
	}{
		{"manifest.json", manBytes},
		{"repo.bundle", bundleBytes},
	} {
		if err := tw.WriteHeader(&tar.Header{Name: entry.name, Mode: 0o600, Size: int64(len(entry.data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(entry.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestRestoreGitCheckpointRejectsArgumentInjectionAndEmptyRefs(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		manifest gitCheckpointManifest
	}{
		{
			name: "upload-pack flag injection in branch",
			manifest: gitCheckpointManifest{
				URI:       "git://github.com/org/repo",
				Branch:    "--upload-pack=touch /tmp/pwned",
				HeadSHA:   "0123456789abcdef0123456789abcdef01234567",
				HasBundle: true,
			},
		},
		{
			name: "leading dash branch",
			manifest: gitCheckpointManifest{
				URI:       "git://github.com/org/repo",
				Branch:    "-c core.sshCommand=evil",
				HeadSHA:   "0123456789abcdef0123456789abcdef01234567",
				HasBundle: true,
			},
		},
		{
			name: "branch with path traversal",
			manifest: gitCheckpointManifest{
				URI:       "git://github.com/org/repo",
				Branch:    "main/../evil",
				HeadSHA:   "0123456789abcdef0123456789abcdef01234567",
				HasBundle: true,
			},
		},
		{
			name: "empty branch and empty head_sha",
			manifest: gitCheckpointManifest{
				URI:       "git://github.com/org/repo",
				Branch:    "",
				HeadSHA:   "",
				HasBundle: true,
			},
		},
		{
			name: "leading dash head_sha",
			manifest: gitCheckpointManifest{
				URI:       "git://github.com/org/repo",
				Branch:    "",
				HeadSHA:   "--exec=evil",
				HasBundle: true,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			blob := buildMaliciousGitCheckpoint(t, tc.manifest, []byte("# v2 git bundle\n"))
			err := restoreGitCheckpoint(context.Background(), filepath.Join(t.TempDir(), "ws"), blob, 8<<20)
			if err == nil {
				t.Fatalf("expected restoreGitCheckpoint to reject %s", tc.name)
			}
			if !errors.Is(err, ErrInvalidURI) {
				t.Fatalf("expected ErrInvalidURI for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestGitProviderMaterializeStripsBindingTokenAndEnforcesEgress(t *testing.T) {
	t.Parallel()

	// Create a local git repo to clone.
	origin := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", origin}, args...)...)
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
			"GIT_CONFIG_NOSYSTEM=1",
			"HOME=" + t.TempDir(),
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(origin, "README.md"), []byte("hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	prov := NewGitProvider(GitProviderConfig{
		ResolveCloneURL: func(GitSpec) (string, error) { return origin, nil },
	})
	ws, err := prov.Materialize(context.Background(), Binding{
		URI:      "git://git.example.test/org/repo@main",
		Mode:     ModeReadWrite,
		TenantID: "tenant-1",
		Token:    secret.New("super-secret-token-must-be-stripped"),
	}, filepath.Join(t.TempDir(), "checkout"))
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	if !ws.Binding.Token.IsEmpty() {
		t.Fatal("MaterializedWorkspace.Binding.Token MUST be stripped before returning")
	}
	for k, v := range ws.SandboxEnv {
		if strings.Contains(v, "super-secret-token") {
			t.Fatalf("secret leaked into SandboxEnv[%q]", k)
		}
	}

	// RequireEgress fails closed when cloning a remote HTTPS URL without SeedBundleFetcher or EgressProxyURL.
	strictProv := NewGitProvider(GitProviderConfig{
		RequireEgress: true,
	})
	_, err = strictProv.Materialize(context.Background(), Binding{
		URI:   "git://git.example.test/org/repo@main",
		Mode:  ModeReadOnly,
		Token: secret.New("raw-pat-not-allowed"),
	}, filepath.Join(t.TempDir(), "blocked"))
	if err == nil || !strings.Contains(err.Error(), "EgressProxyURL") {
		t.Fatalf("expected RequireEgress fail-closed error, got %v", err)
	}
}

func TestHTTPCheckpointStoreSecurityIntegrityLimitsAndErrors(t *testing.T) {
	t.Parallel()

	payload := []byte("checkpoint-payload-bytes-0123456789")
	goodSum := sha256.Sum256(payload)
	goodHex := hex.EncodeToString(goodSum[:])

	t.Run("sha256_mismatch_fails_closed", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(cp.HeaderContentSHA256, strings.Repeat("a", 64))
			_, _ = w.Write(payload)
		}))
		defer srv.Close()

		store := &HTTPCheckpointStore{
			Client: &cp.BundleClient{BaseURL: srv.URL, HTTP: srv.Client(), BearerToken: secret.New("tok")},
		}
		if _, err := store.Get(context.Background(), "ckpt-badsum"); !errors.Is(err, cp.ErrBundleIntegrity) {
			t.Fatalf("err = %v, want ErrBundleIntegrity", err)
		}
	})

	t.Run("max_bytes_enforced", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(cp.HeaderContentSHA256, goodHex)
			_, _ = w.Write(payload)
		}))
		defer srv.Close()

		store := &HTTPCheckpointStore{
			Client:   &cp.BundleClient{BaseURL: srv.URL, HTTP: srv.Client(), BearerToken: secret.New("tok")},
			MaxBytes: 8,
		}
		if _, err := store.Get(context.Background(), "ckpt-oversize"); err == nil || !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("expected MaxBytes error, got %v", err)
		}
	})

	t.Run("http_status_errors_and_tenant_header", func(t *testing.T) {
		t.Parallel()
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusInternalServerError} {
			var gotTenant string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotTenant = r.Header.Get(cp.HeaderTenantID)
				http.Error(w, "denied", status)
			}))
			store := &HTTPCheckpointStore{
				Client:   &cp.BundleClient{BaseURL: srv.URL, HTTP: srv.Client(), BearerToken: secret.New("tok")},
				TenantID: "tenant-ckpt",
			}
			_, err := store.Get(context.Background(), "ckpt-err")
			srv.Close()
			if err == nil {
				t.Fatalf("HTTP %d should fail closed", status)
			}
			if gotTenant != "tenant-ckpt" {
				t.Fatalf("X-Tenant-ID = %q, want tenant-ckpt", gotTenant)
			}
		}
	})

	t.Run("context_cancellation_aborts", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		store := &HTTPCheckpointStore{
			Client: &cp.BundleClient{BaseURL: "http://127.0.0.1:1", BearerToken: secret.New("tok")},
		}
		if _, err := store.Put(ctx, "k", payload); !errors.Is(err, context.Canceled) {
			t.Fatalf("Put cancelled err = %v, want context.Canceled", err)
		}
		if _, err := store.Get(ctx, "ckpt-1"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Get cancelled err = %v, want context.Canceled", err)
		}
	})
}

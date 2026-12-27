package fabric

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestNewHTTPJobClientValidation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		cfg  HTTPJobClientConfig
	}{
		{name: "empty base url", cfg: HTTPJobClientConfig{}},
		{name: "unsupported scheme", cfg: HTTPJobClientConfig{BaseURL: "ftp://fabric.example"}},
		{name: "missing host", cfg: HTTPJobClientConfig{BaseURL: "https:///v1"}},
		{name: "query disallowed", cfg: HTTPJobClientConfig{BaseURL: "https://fabric.example?a=1"}},
		{name: "fragment disallowed", cfg: HTTPJobClientConfig{BaseURL: "https://fabric.example#frag"}},
		{name: "negative max response bytes", cfg: HTTPJobClientConfig{BaseURL: "https://fabric.example", MaxResponseBytes: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := NewHTTPJobClient(tc.cfg); err == nil {
				t.Fatalf("expected error for config %+v", tc.cfg)
			}
		})
	}

	c, err := NewHTTPJobClient(HTTPJobClientConfig{BaseURL: "https://fabric.example///", BearerToken: secret.New("  tok-123  ")})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.baseURL != "https://fabric.example" {
		t.Fatalf("baseURL = %q, want %q", c.baseURL, "https://fabric.example")
	}
	if c.bearerToken.Expose() != "tok-123" {
		t.Fatalf("bearerToken = %q, want %q", c.bearerToken.Expose(), "tok-123")
	}
	if c.maxResponseBytes != DefaultMaxResponseBytes {
		t.Fatalf("maxResponseBytes = %d, want %d", c.maxResponseBytes, DefaultMaxResponseBytes)
	}
}

func TestHTTPJobClientSubmitStatusCancelLifecycle(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	startedAt := createdAt.Add(time.Second)
	finishedAt := startedAt.Add(2 * time.Second)

	var cancelReason string
	var submittedSpec ComputeJobSpec

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-attempt-token" {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q, want application/json", got)
		}

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/jobs":
			if got := r.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			if err := json.NewDecoder(r.Body).Decode(&submittedSpec); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(JobReceipt{
				JobID:     "job-42",
				State:     JobStateQueued,
				WorkerID:  "worker-a",
				Backend:   string(BackendSmolVM),
				CreatedAt: createdAt,
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/jobs/job-42":
			_ = json.NewEncoder(w).Encode(JobStatus{
				JobID:      "job-42",
				State:      JobStateSucceeded,
				WorkerID:   "worker-a",
				Backend:    string(BackendSmolVM),
				ExitCode:   0,
				StdoutTail: "all tests passed\n",
				StderrTail: "warning: none\n",
				StartedAt:  &startedAt,
				FinishedAt: &finishedAt,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/jobs/job-42/cancel":
			var req cancelJobRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			cancelReason = req.Reason
			w.WriteHeader(http.StatusNoContent)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client, err := NewHTTPJobClient(HTTPJobClientConfig{
		BaseURL:     srv.URL + "/",
		BearerToken: secret.New("secret-attempt-token"),
		HTTPClient:  srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPJobClient: %v", err)
	}

	spec := ComputeJobSpec{
		WorkstreamID:         "ws-123",
		TenantID:             "tenant-alpha",
		Backend:              BackendSmolVM,
		PackOrImage:          "go-1.27",
		Command:              []string{"go", "test", "./..."},
		RequiredCapabilities: []string{"nested_kvm", "pack_go"},
		Resources:            ComputeResources{VCPUs: 2, MemoryMiB: 2048, TimeoutSecs: 120},
	}

	ctx := context.Background()
	receipt, err := client.SubmitJob(ctx, spec)
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	if receipt.JobID != "job-42" || receipt.State != JobStateQueued || !receipt.CreatedAt.Equal(createdAt) {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	if submittedSpec.WorkstreamID != "ws-123" || submittedSpec.TenantID != "tenant-alpha" {
		t.Fatalf("unexpected submitted spec: %+v", submittedSpec)
	}

	status, err := client.GetJobStatus(ctx, "job-42")
	if err != nil {
		t.Fatalf("GetJobStatus: %v", err)
	}
	if status.State != JobStateSucceeded || status.StdoutTail != "all tests passed\n" || status.StderrTail != "warning: none\n" {
		t.Fatalf("unexpected status: %+v", status)
	}

	if err := client.CancelJob(ctx, "job-42", "  superseded by newer commit  "); err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	if cancelReason != "superseded by newer commit" {
		t.Fatalf("cancelReason = %q, want %q", cancelReason, "superseded by newer commit")
	}
}

func TestHTTPJobClientFailClosedValidationBeforeNetwork(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, err := NewHTTPJobClient(HTTPJobClientConfig{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPJobClient: %v", err)
	}

	ctx := context.Background()
	if _, err := client.SubmitJob(ctx, ComputeJobSpec{WorkstreamID: "ws-1"}); err == nil {
		t.Fatal("expected SubmitJob to reject invalid spec")
	}

	badIDs := []string{
		"",
		" ",
		" job-1",
		"job-1 ",
		".",
		"..",
		"../secret",
		"a..b",
		"a/b",
		`a\b`,
		"job-1?admin=true",
		"job-1#frag",
		"job-1%2f..",
		"job\n1",
		strings.Repeat("x", 129),
	}
	for _, id := range badIDs {
		if _, err := client.GetJobStatus(ctx, id); err == nil {
			t.Fatalf("GetJobStatus(%q) succeeded, want error", id)
		}
		if err := client.CancelJob(ctx, id, "reason"); err == nil {
			t.Fatalf("CancelJob(%q) succeeded, want error", id)
		}
	}

	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests on invalid inputs, got %d", hits.Load())
	}
}

func TestHTTPJobClientStructuredErrorsAndResponseValidation(t *testing.T) {
	t.Parallel()

	t.Run("json error envelope", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"quota exceeded for tenant"}`))
		}))
		defer srv.Close()

		client, err := NewHTTPJobClient(HTTPJobClientConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
		if err != nil {
			t.Fatalf("NewHTTPJobClient: %v", err)
		}

		_, err = client.GetJobStatus(context.Background(), "job-99")
		var httpErr *HTTPJobError
		if !errors.As(err, &httpErr) {
			t.Fatalf("expected *HTTPJobError, got %T (%v)", err, err)
		}
		if httpErr.Operation != "get_job_status" || httpErr.StatusCode != http.StatusTooManyRequests || httpErr.Message != "quota exceeded for tenant" {
			t.Fatalf("unexpected HTTPJobError: %+v", httpErr)
		}
	})

	t.Run("plain text error body", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("upstream worker unavailable"))
		}))
		defer srv.Close()

		client, err := NewHTTPJobClient(HTTPJobClientConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
		if err != nil {
			t.Fatalf("NewHTTPJobClient: %v", err)
		}

		err = client.CancelJob(context.Background(), "job-99", "stop")
		var httpErr *HTTPJobError
		if !errors.As(err, &httpErr) {
			t.Fatalf("expected *HTTPJobError, got %T (%v)", err, err)
		}
		if httpErr.StatusCode != http.StatusBadGateway || httpErr.Message != "upstream worker unavailable" {
			t.Fatalf("unexpected HTTPJobError: %+v", httpErr)
		}
	})

	t.Run("bounded response read fails closed", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Repeat("a", 512)))
		}))
		defer srv.Close()

		client, err := NewHTTPJobClient(HTTPJobClientConfig{
			BaseURL:          srv.URL,
			HTTPClient:       srv.Client(),
			MaxResponseBytes: 128,
		})
		if err != nil {
			t.Fatalf("NewHTTPJobClient: %v", err)
		}

		_, err = client.GetJobStatus(context.Background(), "job-1")
		if err == nil || !strings.Contains(err.Error(), "max_response_bytes") {
			t.Fatalf("expected max_response_bytes error, got %v", err)
		}
	})

	t.Run("empty job_id in submit response fails closed", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"state":"queued"}`))
		}))
		defer srv.Close()

		client, err := NewHTTPJobClient(HTTPJobClientConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
		if err != nil {
			t.Fatalf("NewHTTPJobClient: %v", err)
		}

		_, err = client.SubmitJob(context.Background(), ComputeJobSpec{
			WorkstreamID: "ws-1",
			PackOrImage:  "go",
			Command:      []string{"true"},
		})
		if err == nil || !strings.Contains(err.Error(), "empty job_id") {
			t.Fatalf("expected empty job_id error, got %v", err)
		}
	})
}

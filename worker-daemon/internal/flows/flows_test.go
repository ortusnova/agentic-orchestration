package flows_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func newTestJob(t *testing.T, baseURL string) *flows.Job {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	return &flows.Job{
		ID:      "ONS-7",
		Attempt: 1,
		Flows:   map[string]flows.Access{protocol.FlowBundles: {URL: u}},
		HTTP:    &http.Client{},
	}
}

func readParts(t *testing.T, r *http.Request) map[string][]byte {
	t.Helper()
	mr, err := r.MultipartReader()
	if err != nil {
		t.Fatalf("MultipartReader: %v", err)
	}
	got := map[string][]byte{}
	for {
		p, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("NextPart: %v", err)
		}
		b, err := io.ReadAll(p)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		got[p.FormName()] = b
	}
	return got
}

func TestUploadResultWithWIPPatchAnd400Fallback(t *testing.T) {
	t.Run("accepts wip_patch part", func(t *testing.T) {
		var got map[string][]byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = readParts(t, r)
			w.WriteHeader(http.StatusNoContent)
		}))
		defer srv.Close()

		j := newTestJob(t, srv.URL)
		out, err := j.UploadResultWithOutcome(context.Background(), flows.Result{
			Bundle:   bytes.NewReader([]byte("bundle-bytes")),
			PR:       []byte(`{"title":"t"}`),
			WIPPatch: []byte("diff --git a/a.txt b/a.txt\n"),
		})
		if err != nil {
			t.Fatal(err)
		}
		if !out.WIPPatchUploaded || out.WIPPatchFallback {
			t.Errorf("outcome = %+v, want uploaded=true fallback=false", out)
		}
		if string(got[protocol.ResultBundlePart]) != "bundle-bytes" ||
			string(got[protocol.ResultPRPart]) != `{"title":"t"}` ||
			string(got[protocol.ResultWIPPatchPart]) != "diff --git a/a.txt b/a.txt\n" {
			t.Errorf("parts = %q", got)
		}
	})

	t.Run("retries without wip_patch on HTTP 400 and rewinds seekable bundle", func(t *testing.T) {
		var attempts []map[string][]byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			parts := readParts(t, r)
			attempts = append(attempts, parts)
			if _, hasWIP := parts[protocol.ResultWIPPatchPart]; hasWIP {
				http.Error(w, `unknown result part "wip_patch"`, http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		defer srv.Close()

		j := newTestJob(t, srv.URL)
		out, err := j.UploadResultWithOutcome(context.Background(), flows.Result{
			Bundle:   bytes.NewReader([]byte("bundle-bytes")),
			PR:       []byte(`{"title":"t"}`),
			Status:   []byte("blocked\n"),
			WIPPatch: []byte("diff --git a/a.txt b/a.txt\n"),
		})
		if err != nil {
			t.Fatal(err)
		}
		if out.WIPPatchUploaded || !out.WIPPatchFallback {
			t.Errorf("outcome = %+v, want uploaded=false fallback=true", out)
		}
		if len(attempts) != 2 {
			t.Fatalf("attempts = %d, want 2", len(attempts))
		}
		if _, ok := attempts[0][protocol.ResultWIPPatchPart]; !ok {
			t.Error("first attempt missing wip_patch part")
		}
		if _, ok := attempts[1][protocol.ResultWIPPatchPart]; ok {
			t.Error("second attempt still sent wip_patch part")
		}
		if string(attempts[1][protocol.ResultBundlePart]) != "bundle-bytes" {
			t.Errorf("second attempt bundle = %q, want rewound bundle-bytes", attempts[1][protocol.ResultBundlePart])
		}
		if string(attempts[1][protocol.ResultPRPart]) != `{"title":"t"}` || string(attempts[1][protocol.ResultStatusPart]) != "blocked\n" {
			t.Errorf("second attempt metadata parts = %q", attempts[1])
		}
	})

	t.Run("omits empty wip_patch and does not retry on non-400", func(t *testing.T) {
		calls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			parts := readParts(t, r)
			if _, ok := parts[protocol.ResultWIPPatchPart]; ok && calls == 1 {
				http.Error(w, "upstream down", http.StatusBadGateway)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		defer srv.Close()

		j := newTestJob(t, srv.URL)
		_, err := j.UploadResultWithOutcome(context.Background(), flows.Result{
			Bundle:   bytes.NewReader([]byte("bundle")),
			WIPPatch: []byte("diff"),
		})
		var se *flows.StatusError
		if !errors.As(err, &se) || se.Status != http.StatusBadGateway {
			t.Fatalf("err = %v, want 502", err)
		}
		if calls != 1 {
			t.Errorf("calls = %d, want 1 (no fallback on 502)", calls)
		}
	})
}

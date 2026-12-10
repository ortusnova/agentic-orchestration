package resume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/secrets"
)

// Defaults for the HTTP snapshot store.
const (
	// DefaultSnapshotTimeout bounds one upload or download.
	DefaultSnapshotTimeout = 2 * time.Minute

	// maxSnapshotBytes bounds the upload or download of one snapshot part.
	maxSnapshotBytes = 1 << 30

	// maxMetadataBytes bounds the JSON metadata of a snapshot.
	maxMetadataBytes = 1 << 20

	// maxMultipartParts bounds the parts of one multipart snapshot response.
	maxMultipartParts = 16

	// maxMultipartBodyBytes bounds the total multipart response body.
	maxMultipartBodyBytes = 2*maxSnapshotBytes + 4*maxMetadataBytes

	// maxJSONBodyBytes bounds a base64-encoded JSON snapshot response.
	maxJSONBodyBytes = (2*maxSnapshotBytes*4)/3 + 4*maxMetadataBytes
)

// ErrStatus is returned when the HTTP snapshot endpoint answers with a
// status other than success or 404.
type ErrStatus struct {
	Method     string
	Ref        string
	StatusCode int
	Body       string
}

func (e *ErrStatus) Error() string {
	return fmt.Sprintf("resume: %s %s: HTTP %d: %s", e.Method, e.Ref, e.StatusCode, e.Body)
}

// HTTPSnapshotStore implements SnapshotStore against a shared object store
// reached over HTTP, such as the control-plane snapshot API backed by
// MinIO. One snapshot is one multipart/form-data body holding the JSON
// metadata, the Git bundle, and the optional dirty diff patch:
//
//	POST {BaseURL}/v1/snapshots
//	GET  {BaseURL}/v1/snapshots/{workstreamID}/{sessionID}/{snapshotID}
//
// Every request carries Token as a bearer credential. Client may hold a
// custom transport, such as one presenting an mTLS certificate.
type HTTPSnapshotStore struct {
	BaseURL string
	Token   string
	Client  *http.Client
}

func (h *HTTPSnapshotStore) httpClient() *http.Client {
	if h.Client != nil {
		return h.Client
	}
	return &http.Client{Timeout: DefaultSnapshotTimeout}
}

// validateRef checks a snapshot ref strictly before it reaches a URL or a
// path: three segments of safe IDs, so no segment can step outside the
// store's namespace.
func validateRef(ref string) ([]string, error) {
	parts := strings.Split(ref, "/")
	if len(parts) != 3 {
		return nil, fmt.Errorf("resume: invalid snapshot ref %q", ref)
	}
	for i, p := range parts {
		if err := checkID(fmt.Sprintf("ref[%d]", i), p); err != nil {
			return nil, err
		}
	}
	return parts, nil
}

// refURL builds the endpoint of one snapshot from its validated ref.
func (h *HTTPSnapshotStore) refURL(ref string) (string, []string, error) {
	parts, err := validateRef(ref)
	if err != nil {
		return "", nil, err
	}
	escaped := make([]string, len(parts))
	for i, p := range parts {
		escaped[i] = url.PathEscape(p)
	}
	return strings.TrimRight(h.BaseURL, "/") + "/v1/snapshots/" + strings.Join(escaped, "/"), parts, nil
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	return u.Redacted()
}

// A store's HTTP client also must not answer an authentication challenge:
// a request without a bearer token has none to leak, and a client holding
// an mTLS certificate is not asked. Both rules keep Token from ever
// reaching a third party. See fetch.

// fetch sends req and returns its response. A redirect to another origin,
// scheme downgrade, or any redirect for a non-idempotent request, is reported
// rather than followed, so the bearer token never leaves the store's origin.
func (h *HTTPSnapshotStore) fetch(req *http.Request) (*http.Response, error) {
	if req.URL == nil || (req.URL.Scheme != "http" && req.URL.Scheme != "https") || req.URL.Host == "" {
		return nil, fmt.Errorf("resume: invalid snapshot store URL %q", redactURL(req.URL.String()))
	}
	client := *h.httpClient()
	if client.Timeout <= 0 {
		client.Timeout = DefaultSnapshotTimeout
	}
	client.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		if len(via) > 0 && (next.Method != http.MethodGet || next.URL.Scheme != via[0].URL.Scheme || next.URL.Host != via[0].URL.Host) {
			return fmt.Errorf("resume: refusing to follow a redirect to %s", next.URL.Redacted())
		}
		if len(via) >= 10 {
			return errors.New("resume: stopped after 10 redirects")
		}
		return nil
	}
	return client.Do(req) //nolint:gosec // the operator names the snapshot store's URL
}

// Put uploads snap with its Git bundle and optional dirty diff patch, and
// returns the ref the store assigned it.
func (h *HTTPSnapshotStore) Put(ctx context.Context, snap Snapshot, bundleBytes, dirtyPatch []byte) (string, error) {
	if err := checkID("workstream_id", snap.WorkstreamID); err != nil {
		return "", err
	}
	if err := checkID("session_id", snap.SessionID); err != nil {
		return "", err
	}
	if len(bundleBytes) == 0 {
		return "", errors.New("resume: empty git bundle")
	}
	if len(bundleBytes) > maxSnapshotBytes || len(dirtyPatch) > maxSnapshotBytes {
		return "", fmt.Errorf("resume: snapshot part exceeds %d bytes", maxSnapshotBytes)
	}
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC()
	}
	snap.Ref = ""
	snap.HasDirtyDiff = len(dirtyPatch) > 0

	meta, err := json.Marshal(snap)
	if err != nil {
		return "", err
	}
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for _, part := range []struct {
		name string
		data []byte
	}{
		{"metadata", meta},
		{"bundle", bundleBytes},
		{"dirty", dirtyPatch},
	} {
		if len(part.data) == 0 && part.name == "dirty" {
			continue
		}
		w, err := mw.CreateFormFile(part.name, part.name)
		if err != nil {
			return "", err
		}
		if _, err := w.Write(part.data); err != nil {
			return "", err
		}
	}
	if err := mw.Close(); err != nil {
		return "", err
	}

	endpoint := strings.TrimRight(h.BaseURL, "/") + "/v1/snapshots"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	resp, err := h.fetch(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxMetadataBytes))
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", &ErrStatus{Method: http.MethodPost, Ref: redactURL(endpoint), StatusCode: resp.StatusCode, Body: secrets.Mask(strings.TrimSpace(string(raw)))}
	}
	var created struct {
		Ref string `json:"ref"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &created); err != nil {
			return "", fmt.Errorf("resume: decode snapshot response: %w", err)
		}
	}
	if created.Ref != "" {
		parts, err := validateRef(created.Ref)
		if err != nil {
			return "", err
		}
		if parts[0] != snap.WorkstreamID || parts[1] != snap.SessionID {
			return "", fmt.Errorf("resume: store returned ref %q outside %s/%s", created.Ref, snap.WorkstreamID, snap.SessionID)
		}
		return created.Ref, nil
	}
	return fmt.Sprintf("%s/%s/%s", snap.WorkstreamID, snap.SessionID, fmt.Sprintf("snap-%d", snap.CreatedAt.UnixNano())), nil
}

// Get downloads the snapshot named by ref: its metadata, Git bundle, and
// dirty diff patch. A ref outside the store's namespace, or one that could
// step outside it, is refused before any request is made.
func (h *HTTPSnapshotStore) Get(ctx context.Context, ref string) (Snapshot, []byte, []byte, error) {
	endpoint, parts, err := h.refURL(ref)
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	if h.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.Token)
	}
	resp, err := h.fetch(req)
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return Snapshot{}, nil, nil, ErrSnapshotNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxMetadataBytes))
		return Snapshot{}, nil, nil, &ErrStatus{Method: http.MethodGet, Ref: ref, StatusCode: resp.StatusCode, Body: secrets.Mask(strings.TrimSpace(string(raw)))}
	}
	return readSnapshotBody(resp, ref, parts, maxSnapshotBytes)
}

func readBounded(r io.Reader, limit int64, name string) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("resume: snapshot %s exceeds %d bytes", name, limit)
	}
	return data, nil
}

func validateReturnedSnapshot(snap *Snapshot, ref string, refParts []string) error {
	if snap.Ref == "" {
		snap.Ref = ref
	} else if snap.Ref != ref {
		return fmt.Errorf("resume: snapshot metadata ref %q does not match %q", snap.Ref, ref)
	}
	if snap.WorkstreamID != "" && snap.WorkstreamID != refParts[0] {
		return fmt.Errorf("resume: snapshot metadata workstream %q does not match %q", snap.WorkstreamID, refParts[0])
	}
	if snap.SessionID != "" && snap.SessionID != refParts[1] {
		return fmt.Errorf("resume: snapshot metadata session %q does not match %q", snap.SessionID, refParts[1])
	}
	return nil
}

// readSnapshotBody reads the parts of a downloaded snapshot: form-data when
// the server sends it, one JSON object otherwise, whose fields carry the
// files base64-encoded.
func readSnapshotBody(resp *http.Response, ref string, refParts []string, partLimit int64) (Snapshot, []byte, []byte, error) {
	mediaType, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	if !strings.HasPrefix(mediaType, "multipart/") {
		jsonLimit := (2*partLimit*4)/3 + 4*maxMetadataBytes
		lr := &io.LimitedReader{R: resp.Body, N: jsonLimit + 1}
		var body struct {
			Snapshot Snapshot `json:"snapshot"`
			Bundle   []byte   `json:"bundle"`
			Dirty    []byte   `json:"dirty,omitempty"`
		}
		if err := json.NewDecoder(lr).Decode(&body); err != nil {
			if lr.N == 0 {
				return Snapshot{}, nil, nil, fmt.Errorf("resume: snapshot body exceeds %d bytes", jsonLimit)
			}
			return Snapshot{}, nil, nil, fmt.Errorf("resume: decode snapshot: %w", err)
		}
		if len(body.Bundle) == 0 {
			return Snapshot{}, nil, nil, errors.New("resume: snapshot has no git bundle")
		}
		if int64(len(body.Bundle)) > partLimit || int64(len(body.Dirty)) > partLimit {
			return Snapshot{}, nil, nil, fmt.Errorf("resume: snapshot part exceeds %d bytes", partLimit)
		}
		snap := body.Snapshot
		if err := validateReturnedSnapshot(&snap, ref, refParts); err != nil {
			return Snapshot{}, nil, nil, err
		}
		snap.HasDirtyDiff = len(body.Dirty) > 0
		return snap, body.Bundle, body.Dirty, nil
	}
	bodyLimit := 2*partLimit + 4*maxMetadataBytes
	lr := &io.LimitedReader{R: resp.Body, N: bodyLimit + 1}
	mr := multipart.NewReader(lr, params["boundary"])
	var snap Snapshot
	var bundle, dirty []byte
	var seenMeta, seenBundle, seenDirty bool
	for partCount := 0; ; partCount++ {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if lr.N == 0 {
				return Snapshot{}, nil, nil, fmt.Errorf("resume: multipart snapshot body exceeds %d bytes", bodyLimit)
			}
			return Snapshot{}, nil, nil, err
		}
		if partCount >= maxMultipartParts {
			_ = part.Close()
			return Snapshot{}, nil, nil, fmt.Errorf("resume: multipart snapshot exceeds %d parts", maxMultipartParts)
		}
		name := part.FormName()
		var data []byte
		switch name {
		case "metadata":
			if seenMeta {
				_ = part.Close()
				return Snapshot{}, nil, nil, errors.New("resume: duplicate metadata part")
			}
			seenMeta = true
			data, err = readBounded(part, maxMetadataBytes, "metadata")
			_ = part.Close()
			if err != nil {
				return Snapshot{}, nil, nil, err
			}
			if err := json.Unmarshal(data, &snap); err != nil {
				return Snapshot{}, nil, nil, fmt.Errorf("resume: decode snapshot metadata: %w", err)
			}
		case "bundle":
			if seenBundle {
				_ = part.Close()
				return Snapshot{}, nil, nil, errors.New("resume: duplicate bundle part")
			}
			seenBundle = true
			data, err = readBounded(part, partLimit, "bundle")
			_ = part.Close()
			if err != nil {
				return Snapshot{}, nil, nil, err
			}
			bundle = data
		case "dirty":
			if seenDirty {
				_ = part.Close()
				return Snapshot{}, nil, nil, errors.New("resume: duplicate dirty part")
			}
			seenDirty = true
			data, err = readBounded(part, partLimit, "dirty")
			_ = part.Close()
			if err != nil {
				return Snapshot{}, nil, nil, err
			}
			dirty = data
		default:
			_, err = io.Copy(io.Discard, part)
			_ = part.Close()
			if err != nil {
				return Snapshot{}, nil, nil, err
			}
		}
	}
	if lr.N == 0 {
		return Snapshot{}, nil, nil, fmt.Errorf("resume: multipart snapshot body exceeds %d bytes", bodyLimit)
	}
	if len(bundle) == 0 {
		return Snapshot{}, nil, nil, errors.New("resume: snapshot has no git bundle")
	}
	if err := validateReturnedSnapshot(&snap, ref, refParts); err != nil {
		return Snapshot{}, nil, nil, err
	}
	snap.HasDirtyDiff = len(dirty) > 0
	return snap, bundle, dirty, nil
}

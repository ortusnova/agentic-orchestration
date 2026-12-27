// Package transcript persists canonical acp-broker session transcripts keyed by
// workstream.id and session.id for cross-machine session resumption
// (openspec hatchet-durable-deliverable-layer, design D4).
package transcript

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// SchemaVersion identifies the canonical transcript wire and storage format.
const SchemaVersion = 1

// Canonical event kinds recorded across ACP turns.
const (
	KindPrompt     = "prompt"
	KindAssistant  = "assistant"
	KindToolCall   = "tool_call"
	KindToolResult = "tool_result"
	KindDecision   = "decision"
	KindCheckpoint = "checkpoint"
	KindStop       = "stop"

	// KindCheckpointInterrupted records the workspace checkpoint taken
	// when the session stops on a signal rather than finishing, so a
	// reader can tell a graceful interrupt from a turn boundary.
	KindCheckpointInterrupted = "checkpoint_interrupted"
)

// ErrNotFound is returned when no transcript exists for the given keys.
var ErrNotFound = errors.New("transcript: session not found")

var safeIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func validateID(field, value string) error {
	if !safeIDPattern.MatchString(value) {
		return fmt.Errorf("transcript: invalid %s %q", field, value)
	}
	return nil
}

// Event is one canonical ACP session event stored in sequence order.
type Event struct {
	Seq       int64           `json:"seq"`
	Timestamp time.Time       `json:"timestamp"`
	Kind      string          `json:"kind"`
	WorkerID  string          `json:"worker_id,omitempty"`
	Summary   string          `json:"summary,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// Metadata holds session-level resumption metadata keyed by workstream.id and
// session.id (stored in CNPG PostgreSQL or object metadata).
type Metadata struct {
	SchemaVersion        int       `json:"schema_version"`
	WorkstreamID         string    `json:"workstream_id"`
	SessionID            string    `json:"session_id"`
	Harness              string    `json:"harness"`
	SupportsSessionLoad  bool      `json:"supports_session_load"`
	LastWorkerID         string    `json:"last_worker_id,omitempty"`
	WorkspaceSnapshotRef string    `json:"workspace_snapshot_ref,omitempty"`
	WorkspaceHeadSHA     string    `json:"workspace_head_sha,omitempty"`
	EventCount           int       `json:"event_count"`
	LastSeq              int64     `json:"last_seq"`
	CreatedAt            time.Time `json:"created_at"`
	UpdatedAt            time.Time `json:"updated_at"`
}

// Session combines session metadata with its ordered canonical event log.
type Session struct {
	Metadata Metadata `json:"metadata"`
	Events   []Event  `json:"events"`
}

// Digest returns the deterministic SHA-256 hex digest of the canonical session.
func (s Session) Digest() (string, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// EncodeNDJSON writes canonical events as newline-delimited JSON.
func EncodeNDJSON(w io.Writer, events []Event) error {
	enc := json.NewEncoder(w)
	for _, ev := range events {
		if err := enc.Encode(ev); err != nil {
			return err
		}
	}
	return nil
}

// DecodeNDJSON reads newline-delimited canonical events in order.
func DecodeNDJSON(r io.Reader) ([]Event, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 16<<20)
	var events []Event
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var ev Event
		if err := json.Unmarshal(line, &ev); err != nil {
			return nil, fmt.Errorf("transcript: decode ndjson event: %w", err)
		}
		events = append(events, ev)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return events, nil
}

// RenderHandoffPrompt produces a deterministic handoff context summary for
// harnesses that do not support portable ACP session/load across machines.
func RenderHandoffPrompt(s Session, diffSummary string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Cross-Machine Session Handoff\n")
	fmt.Fprintf(&b, "- workstream.id: %s\n", s.Metadata.WorkstreamID)
	fmt.Fprintf(&b, "- session.id: %s\n", s.Metadata.SessionID)
	if s.Metadata.LastWorkerID != "" {
		fmt.Fprintf(&b, "- previous_worker: %s\n", s.Metadata.LastWorkerID)
	}
	if s.Metadata.WorkspaceSnapshotRef != "" {
		fmt.Fprintf(&b, "- workspace_snapshot: %s\n", s.Metadata.WorkspaceSnapshotRef)
	}
	if s.Metadata.WorkspaceHeadSHA != "" {
		fmt.Fprintf(&b, "- workspace_head_sha: %s\n", s.Metadata.WorkspaceHeadSHA)
	}

	var decisions, timeline []string
	for _, ev := range s.Events {
		line := strings.TrimSpace(ev.Summary)
		if line == "" {
			line = string(ev.Payload)
		}
		if line == "" {
			continue
		}
		entry := fmt.Sprintf("[%d %s] %s", ev.Seq, ev.Kind, line)
		if ev.Kind == KindDecision {
			decisions = append(decisions, entry)
		}
		timeline = append(timeline, entry)
	}
	if len(decisions) > 0 {
		fmt.Fprintf(&b, "\n## Prior Decisions\n")
		for _, d := range decisions {
			fmt.Fprintf(&b, "- %s\n", d)
		}
	}
	if len(timeline) > 0 {
		fmt.Fprintf(&b, "\n## Canonical Transcript Timeline\n")
		for _, t := range timeline {
			fmt.Fprintf(&b, "- %s\n", t)
		}
	}
	if strings.TrimSpace(diffSummary) != "" {
		fmt.Fprintf(&b, "\n## Restored Workspace Diff\n%s\n", strings.TrimSpace(diffSummary))
	}
	return b.String()
}

// Store persists and retrieves canonical session transcripts keyed by
// workstream.id and session.id (backed by CNPG Postgres / MinIO or local disk).
type Store interface {
	SaveMetadata(ctx context.Context, meta Metadata) error
	Append(ctx context.Context, workstreamID, sessionID string, events ...Event) error
	Load(ctx context.Context, workstreamID, sessionID string) (Session, error)
	ListByWorkstream(ctx context.Context, workstreamID string) ([]Metadata, error)
}

// FileStore is a crash-safe local/shared filesystem Store used by tests and
// single-host dev environments.
type FileStore struct {
	root string
	mu   sync.Mutex
}

// NewFileStore creates a FileStore rooted at dir.
func NewFileStore(dir string) (*FileStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &FileStore{root: dir}, nil
}

func (f *FileStore) sessionDir(workstreamID, sessionID string) (string, error) {
	if err := validateID("workstream_id", workstreamID); err != nil {
		return "", err
	}
	if err := validateID("session_id", sessionID); err != nil {
		return "", err
	}
	return filepath.Join(f.root, workstreamID, sessionID), nil
}

func atomicWriteFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil { // #nosec G703 -- path validated by sessionDir
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName) // #nosec G703 -- temp file created in validated dir
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName) // #nosec G703 -- temp file created in validated dir
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil { // #nosec G703 -- temp file created in validated dir
		_ = os.Remove(tmpName) // #nosec G703 -- temp file created in validated dir
		return err
	}
	return os.Rename(tmpName, path) // #nosec G703 -- path validated by sessionDir
}

// SaveMetadata atomically writes session metadata.
func (f *FileStore) SaveMetadata(_ context.Context, meta Metadata) error {
	dir, err := f.sessionDir(meta.WorkstreamID, meta.SessionID)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if meta.SchemaVersion == 0 {
		meta.SchemaVersion = SchemaVersion
	}
	now := time.Now().UTC()
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = now
	}
	meta.UpdatedAt = now
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(filepath.Join(dir, "meta.json"), b)
}

// Append appends ordered canonical events to the session NDJSON log and
// updates metadata counts.
func (f *FileStore) Append(_ context.Context, workstreamID, sessionID string, events ...Event) error {
	dir, err := f.sessionDir(workstreamID, sessionID)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if err := os.MkdirAll(dir, 0o700); err != nil { // #nosec G703 -- validated safe IDs under f.root
		return err
	}
	metaPath := filepath.Join(dir, "meta.json")
	var meta Metadata
	if raw, err := os.ReadFile(metaPath); err == nil { // #nosec G304,G703 -- validated safe IDs under f.root
		_ = json.Unmarshal(raw, &meta)
	} else {
		meta = Metadata{
			SchemaVersion: SchemaVersion,
			WorkstreamID:  workstreamID,
			SessionID:     sessionID,
			CreatedAt:     time.Now().UTC(),
		}
	}

	var buf bytes.Buffer
	for i := range events {
		ev := events[i]
		if ev.Seq <= meta.LastSeq {
			ev.Seq = meta.LastSeq + 1
		}
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now().UTC()
		}
		meta.LastSeq = ev.Seq
		meta.EventCount++
		if ev.WorkerID != "" {
			meta.LastWorkerID = ev.WorkerID
		}
		if err := EncodeNDJSON(&buf, []Event{ev}); err != nil {
			return err
		}
	}
	logPath := filepath.Join(dir, "events.ndjson")
	fh, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) // #nosec G304,G703 -- validated path
	if err != nil {
		return err
	}
	if _, err := fh.Write(buf.Bytes()); err != nil {
		_ = fh.Close()
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	meta.UpdatedAt = time.Now().UTC()
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(metaPath, b)
}

// Load retrieves session metadata and all persisted canonical events.
func (f *FileStore) Load(_ context.Context, workstreamID, sessionID string) (Session, error) {
	dir, err := f.sessionDir(workstreamID, sessionID)
	if err != nil {
		return Session{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	rawMeta, err := os.ReadFile(filepath.Join(dir, "meta.json")) // #nosec G304,G703 -- validated path
	if errors.Is(err, os.ErrNotExist) {
		return Session{}, ErrNotFound
	}
	if err != nil {
		return Session{}, err
	}
	var meta Metadata
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		return Session{}, err
	}
	var events []Event
	if rawLog, err := os.ReadFile(filepath.Join(dir, "events.ndjson")); err == nil { // #nosec G304,G703 -- validated path
		events, err = DecodeNDJSON(bytes.NewReader(rawLog))
		if err != nil {
			return Session{}, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Session{}, err
	}
	return Session{Metadata: meta, Events: events}, nil
}

// ListByWorkstream lists all sessions belonging to workstreamID sorted by SessionID.
func (f *FileStore) ListByWorkstream(_ context.Context, workstreamID string) ([]Metadata, error) {
	if err := validateID("workstream_id", workstreamID); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	wsDir := filepath.Join(f.root, workstreamID)
	entries, err := os.ReadDir(wsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var list []Metadata
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(wsDir, e.Name(), "meta.json")) // #nosec G304,G703 -- validated path
		if err != nil {
			continue
		}
		var meta Metadata
		if err := json.Unmarshal(raw, &meta); err == nil {
			list = append(list, meta)
		}
	}
	slices.SortFunc(list, func(a, b Metadata) int {
		return strings.Compare(a.SessionID, b.SessionID)
	})
	return list, nil
}

// HTTPStore persists transcripts to a central control-plane API (backed by
// CNPG PostgreSQL / MinIO) using bearer authentication over Pomerium mTLS.
type HTTPStore struct {
	BaseURL  string
	Token    secret.Secret
	Client   *http.Client
	Redactor *secret.Redactor
}

func (h *HTTPStore) scrub(s string) string {
	if h != nil && h.Redactor != nil {
		return h.Redactor.Scrub(s)
	}
	if h != nil && !h.Token.IsEmpty() {
		return secret.Scrub(s, h.Token.Expose())
	}
	return secret.Scrub(s)
}

const (
	defaultHTTPTimeout    = 30 * time.Second
	maxHTTPResponseBytes  = 16 << 20
	maxHTTPErrorBodyBytes = 1 << 20
)

func (h *HTTPStore) httpClient() *http.Client {
	if h.Client != nil {
		return h.Client
	}
	return &http.Client{Timeout: defaultHTTPTimeout}
}

func redactEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	return u.Redacted()
}

func (h *HTTPStore) sessionURL(workstreamID, sessionID, suffix string) (string, error) {
	if err := validateID("workstream_id", workstreamID); err != nil {
		return "", err
	}
	if err := validateID("session_id", sessionID); err != nil {
		return "", err
	}
	base := strings.TrimRight(h.BaseURL, "/")
	return fmt.Sprintf("%s/v1/workstreams/%s/sessions/%s%s", base, url.PathEscape(workstreamID), url.PathEscape(sessionID), suffix), nil
}

func (h *HTTPStore) do(ctx context.Context, method, endpoint string, body any, out any) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("transcript: invalid endpoint URL %q", redactEndpoint(endpoint))
	}
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if !h.Token.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+h.Token.Expose())
	}
	client := *h.httpClient()
	if client.Timeout <= 0 {
		client.Timeout = defaultHTTPTimeout
	}
	client.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		if len(via) > 0 && (next.Method != http.MethodGet || next.URL.Scheme != via[0].URL.Scheme || next.URL.Host != via[0].URL.Host) {
			return fmt.Errorf("transcript: refusing to follow a redirect to %s", next.URL.Redacted())
		}
		if len(via) >= 10 {
			return errors.New("transcript: stopped after 10 redirects")
		}
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		return fmt.Errorf("transcript: %s %s: HTTP %d: %s", method, redactEndpoint(endpoint), resp.StatusCode, h.scrub(strings.TrimSpace(string(raw))))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxHTTPResponseBytes {
		return fmt.Errorf("transcript: response from %s %s exceeds %d bytes", method, redactEndpoint(endpoint), maxHTTPResponseBytes)
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// SaveMetadata sends session metadata to the central transcript endpoint.
func (h *HTTPStore) SaveMetadata(ctx context.Context, meta Metadata) error {
	u, err := h.sessionURL(meta.WorkstreamID, meta.SessionID, "/metadata")
	if err != nil {
		return err
	}
	return h.do(ctx, http.MethodPut, u, meta, nil)
}

// Append sends a batch of canonical events to the central transcript endpoint.
func (h *HTTPStore) Append(ctx context.Context, workstreamID, sessionID string, events ...Event) error {
	u, err := h.sessionURL(workstreamID, sessionID, "/events")
	if err != nil {
		return err
	}
	if len(events) == 0 {
		return nil
	}
	return h.do(ctx, http.MethodPost, u, map[string]any{"events": events}, nil)
}

// Load retrieves a full canonical session transcript from the central endpoint.
func (h *HTTPStore) Load(ctx context.Context, workstreamID, sessionID string) (Session, error) {
	u, err := h.sessionURL(workstreamID, sessionID, "")
	if err != nil {
		return Session{}, err
	}
	var s Session
	if err := h.do(ctx, http.MethodGet, u, nil, &s); err != nil {
		return Session{}, err
	}
	return s, nil
}

// ListByWorkstream lists all sessions under workstreamID from the central endpoint.
func (h *HTTPStore) ListByWorkstream(ctx context.Context, workstreamID string) ([]Metadata, error) {
	if err := validateID("workstream_id", workstreamID); err != nil {
		return nil, err
	}
	u := fmt.Sprintf("%s/v1/workstreams/%s/sessions", strings.TrimRight(h.BaseURL, "/"), url.PathEscape(workstreamID))
	var resp struct {
		Sessions []Metadata `json:"sessions"`
	}
	if err := h.do(ctx, http.MethodGet, u, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Sessions, nil
}

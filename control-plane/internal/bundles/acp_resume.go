package bundles

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"sort"
	"strings"
	"time"
)

const (
	maxTranscriptJSONBytes = 16 << 20 // 16 MiB
	maxSnapshotMetaBytes   = 1 << 20  // 1 MiB
)

// RegisterACPRoutes mounts the tenant-scoped acp-broker cross-worker
// transcript and workspace-snapshot HTTP endpoints backed by h.store:
//   - GET  /v1/workstreams/{ws}/sessions
//   - GET  /v1/workstreams/{ws}/sessions/{sess}
//   - PUT  /v1/workstreams/{ws}/sessions/{sess}/metadata
//   - POST /v1/workstreams/{ws}/sessions/{sess}/events
//   - POST /v1/snapshots
//   - GET  /v1/snapshots/{ws}/{sess}/{snap}
func (h *Handler) RegisterACPRoutes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET /v1/workstreams/{ws}/sessions", h.withTenantAuth(h.handleListTranscriptSessions))
	mux.HandleFunc("GET /v1/workstreams/{ws}/sessions/{sess}", h.withTenantAuth(h.handleGetTranscriptSession))
	mux.HandleFunc("PUT /v1/workstreams/{ws}/sessions/{sess}/metadata", h.withTenantAuth(h.handlePutTranscriptMetadata))
	mux.HandleFunc("POST /v1/workstreams/{ws}/sessions/{sess}/events", h.withTenantAuth(h.handleAppendTranscriptEvents))
	mux.HandleFunc("POST /v1/snapshots", h.withTenantAuth(h.handlePostSnapshot))
	mux.HandleFunc("GET /v1/snapshots/{ws}/{sess}/{snap}", h.withTenantAuth(h.handleGetSnapshot))
}

func (h *Handler) withTenantAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, ok := h.authenticate(w, r)
		if !ok {
			return
		}
		next(w, r.WithContext(ContextWithTenant(r.Context(), tenantID)))
	}
}

func (h *Handler) lockScopedKey(key string) func() {
	h.txLocksMu.Lock()
	entry := h.txLocks[key]
	if entry == nil {
		entry = &refCountedMutex{}
		h.txLocks[key] = entry
	}
	entry.refs++
	h.txLocksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		h.txLocksMu.Lock()
		entry.refs--
		if entry.refs <= 0 {
			delete(h.txLocks, key)
		}
		h.txLocksMu.Unlock()
	}
}

func sanitizeSingleSegment(name, raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, `/\%`) || strings.Contains(raw, "..") {
		return "", fmt.Errorf("%w: invalid %s %q", ErrInvalidKey, name, raw)
	}
	if !keySegmentRe.MatchString(raw) {
		return "", fmt.Errorf("%w: invalid %s %q", ErrInvalidKey, name, raw)
	}
	return raw, nil
}

func (h *Handler) readTranscriptJSON(ctx context.Context, key string, dst any) (bool, error) {
	rc, _, err := h.store.Get(ctx, NamespaceTranscripts, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(io.LimitReader(rc, maxTranscriptJSONBytes+1))
	if err != nil {
		return false, err
	}
	if int64(len(raw)) > maxTranscriptJSONBytes {
		return false, ErrTooLarge
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, fmt.Errorf("decode %s/%s: %w", NamespaceTranscripts, key, err)
	}
	return true, nil
}

func (h *Handler) writeTranscriptJSON(ctx context.Context, key string, val any) error {
	raw, err := json.Marshal(val)
	if err != nil {
		return err
	}
	_, err = h.store.Put(ctx, NamespaceTranscripts, key, bytes.NewReader(raw), PutOptions{
		ContentType: "application/json",
		MaxBytes:    maxTranscriptJSONBytes,
	})
	return err
}

func (h *Handler) handlePutTranscriptMetadata(w http.ResponseWriter, r *http.Request) {
	ws, err := sanitizeSingleSegment("workstream_id", r.PathValue("ws"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	sess, err := sanitizeSingleSegment("session_id", r.PathValue("sess"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxSnapshotMetaBytes+1))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "bad_request", "failed to read metadata")
		return
	}
	if int64(len(raw)) > maxSnapshotMetaBytes {
		writeHandlerError(w, http.StatusRequestEntityTooLarge, "too_large", "metadata payload too large")
		return
	}
	var meta map[string]any
	if err := json.Unmarshal(raw, &meta); err != nil || meta == nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_json", "metadata must be a JSON object")
		return
	}
	meta["workstream_id"] = ws
	meta["session_id"] = sess

	tid, _ := TenantFromContext(r.Context())
	unlock := h.lockScopedKey("tx:" + tid + ":" + ws)
	defer unlock()

	metaKey := ws + "/" + sess + "/metadata.json"
	if err := h.writeTranscriptJSON(r.Context(), metaKey, meta); err != nil {
		h.writeStoreError(w, err)
		return
	}

	// Update per-workstream session index so GET /v1/workstreams/{ws}/sessions works cleanly.
	indexKey := ws + "/index.json"
	var index map[string]map[string]any
	found, err := h.readTranscriptJSON(r.Context(), indexKey, &index)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	if !found || index == nil {
		index = make(map[string]map[string]any)
	}
	index[sess] = meta
	if err := h.writeTranscriptJSON(r.Context(), indexKey, index); err != nil {
		h.writeStoreError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "saved", "workstream_id": ws, "session_id": sess})
}

func (h *Handler) handleAppendTranscriptEvents(w http.ResponseWriter, r *http.Request) {
	ws, err := sanitizeSingleSegment("workstream_id", r.PathValue("ws"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	sess, err := sanitizeSingleSegment("session_id", r.PathValue("sess"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxTranscriptJSONBytes+1))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "bad_request", "failed to read events")
		return
	}
	if int64(len(raw)) > maxTranscriptJSONBytes {
		writeHandlerError(w, http.StatusRequestEntityTooLarge, "too_large", "events payload too large")
		return
	}
	var payload struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_json", "events payload must be JSON object with events array")
		return
	}
	if len(payload.Events) == 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"appended": 0})
		return
	}

	tid, _ := TenantFromContext(r.Context())
	unlock := h.lockScopedKey("txev:" + tid + ":" + ws + "/" + sess)
	defer unlock()

	eventsKey := ws + "/" + sess + "/events.json"
	var existing []json.RawMessage
	if _, err := h.readTranscriptJSON(r.Context(), eventsKey, &existing); err != nil {
		h.writeStoreError(w, err)
		return
	}
	existing = append(existing, payload.Events...)
	if err := h.writeTranscriptJSON(r.Context(), eventsKey, existing); err != nil {
		h.writeStoreError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"appended": len(payload.Events), "total": len(existing)})
}

func (h *Handler) handleGetTranscriptSession(w http.ResponseWriter, r *http.Request) {
	ws, err := sanitizeSingleSegment("workstream_id", r.PathValue("ws"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	sess, err := sanitizeSingleSegment("session_id", r.PathValue("sess"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}

	var meta map[string]any
	metaFound, err := h.readTranscriptJSON(r.Context(), ws+"/"+sess+"/metadata.json", &meta)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	var events []json.RawMessage
	eventsFound, err := h.readTranscriptJSON(r.Context(), ws+"/"+sess+"/events.json", &events)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	if !metaFound && !eventsFound {
		writeHandlerError(w, http.StatusNotFound, "not_found", "transcript session not found")
		return
	}
	if meta == nil {
		meta = map[string]any{"workstream_id": ws, "session_id": sess}
	}
	if events == nil {
		events = []json.RawMessage{}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"metadata": meta,
		"events":   events,
	})
}

func (h *Handler) handleListTranscriptSessions(w http.ResponseWriter, r *http.Request) {
	ws, err := sanitizeSingleSegment("workstream_id", r.PathValue("ws"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	var index map[string]map[string]any
	found, err := h.readTranscriptJSON(r.Context(), ws+"/index.json", &index)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	sessions := make([]map[string]any, 0, len(index))
	if found && len(index) > 0 {
		keys := make([]string, 0, len(index))
		for k := range index {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			sessions = append(sessions, index[k])
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"sessions": sessions})
}

func (h *Handler) handlePostSnapshot(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxUploadBytes+maxSnapshotMetaBytes)
	mr, err := r.MultipartReader()
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_multipart", "multipart/form-data body required")
		return
	}

	var (
		metaBytes   []byte
		bundleBytes []byte
		dirtyBytes  []byte
	)
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				writeHandlerError(w, http.StatusRequestEntityTooLarge, "too_large", "snapshot exceeds maximum upload size")
				return
			}
			writeHandlerError(w, http.StatusBadRequest, "invalid_multipart", "failed reading multipart part")
			return
		}
		name := part.FormName()
		limit := h.maxUploadBytes
		if name == "metadata" {
			limit = maxSnapshotMetaBytes
		}
		data, readErr := io.ReadAll(io.LimitReader(part, limit+1))
		_ = part.Close()
		if readErr != nil {
			writeHandlerError(w, http.StatusBadRequest, "bad_request", "failed reading snapshot part")
			return
		}
		if int64(len(data)) > limit {
			writeHandlerError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("snapshot part %q exceeds maximum size", name))
			return
		}
		switch name {
		case "metadata":
			metaBytes = data
		case "bundle":
			bundleBytes = data
		case "dirty":
			dirtyBytes = data
		}
	}
	if len(metaBytes) == 0 || len(bundleBytes) == 0 {
		writeHandlerError(w, http.StatusBadRequest, "invalid_snapshot", "metadata and bundle parts are required")
		return
	}

	var meta map[string]any
	if err := json.Unmarshal(metaBytes, &meta); err != nil || meta == nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_json", "metadata part must be a JSON object")
		return
	}
	wsRaw, _ := meta["workstream_id"].(string)
	sessRaw, _ := meta["session_id"].(string)
	ws, err := sanitizeSingleSegment("workstream_id", wsRaw)
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	sess, err := sanitizeSingleSegment("session_id", sessRaw)
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}

	var randBuf [8]byte
	if _, err := rand.Read(randBuf[:]); err != nil {
		writeHandlerError(w, http.StatusInternalServerError, "rng_error", "failed to generate snapshot id")
		return
	}
	snapID := fmt.Sprintf("snap-%d-%s", time.Now().UTC().UnixNano(), hex.EncodeToString(randBuf[:]))
	ref := ws + "/" + sess + "/" + snapID
	meta["ref"] = ref
	meta["has_dirty_diff"] = len(dirtyBytes) > 0
	updatedMeta, err := json.Marshal(meta)
	if err != nil {
		writeHandlerError(w, http.StatusInternalServerError, "marshal_error", "failed encoding snapshot metadata")
		return
	}

	baseKey := ws + "/" + sess + "/" + snapID
	if _, err := h.store.Put(r.Context(), NamespaceSnapshots, baseKey+"/bundle.bin", bytes.NewReader(bundleBytes), PutOptions{
		ContentType: "application/octet-stream",
		MaxBytes:    h.maxUploadBytes,
	}); err != nil {
		h.writeStoreError(w, err)
		return
	}
	if len(dirtyBytes) > 0 {
		if _, err := h.store.Put(r.Context(), NamespaceSnapshots, baseKey+"/dirty.patch", bytes.NewReader(dirtyBytes), PutOptions{
			ContentType: "text/plain",
			MaxBytes:    h.maxUploadBytes,
		}); err != nil {
			h.writeStoreError(w, err)
			return
		}
	}
	if _, err := h.store.Put(r.Context(), NamespaceSnapshots, baseKey+"/metadata.json", bytes.NewReader(updatedMeta), PutOptions{
		ContentType: "application/json",
		MaxBytes:    maxSnapshotMetaBytes,
	}); err != nil {
		h.writeStoreError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{"ref": ref})
}

func (h *Handler) handleGetSnapshot(w http.ResponseWriter, r *http.Request) {
	ws, err := sanitizeSingleSegment("workstream_id", r.PathValue("ws"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	sess, err := sanitizeSingleSegment("session_id", r.PathValue("sess"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	snap, err := sanitizeSingleSegment("snapshot_id", r.PathValue("snap"))
	if err != nil {
		writeHandlerError(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}

	baseKey := ws + "/" + sess + "/" + snap
	readObj := func(ctx context.Context, sub string, limit int64) ([]byte, bool, error) {
		rc, _, gerr := h.store.Get(ctx, NamespaceSnapshots, baseKey+"/"+sub)
		if errors.Is(gerr, ErrNotFound) {
			return nil, false, nil
		}
		if gerr != nil {
			return nil, false, gerr
		}
		defer func() { _ = rc.Close() }()
		b, rerr := io.ReadAll(io.LimitReader(rc, limit+1))
		if rerr != nil {
			return nil, false, rerr
		}
		if int64(len(b)) > limit {
			return nil, false, ErrTooLarge
		}
		return b, true, nil
	}

	metaBytes, metaOK, err := readObj(r.Context(), "metadata.json", maxSnapshotMetaBytes)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	bundleBytes, bundleOK, err := readObj(r.Context(), "bundle.bin", h.maxUploadBytes)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}
	if !metaOK || !bundleOK {
		writeHandlerError(w, http.StatusNotFound, "not_found", "snapshot not found")
		return
	}
	dirtyBytes, dirtyOK, err := readObj(r.Context(), "dirty.patch", h.maxUploadBytes)
	if err != nil {
		h.writeStoreError(w, err)
		return
	}

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	parts := []struct {
		name string
		data []byte
	}{
		{"metadata", metaBytes},
		{"bundle", bundleBytes},
	}
	if dirtyOK && len(dirtyBytes) > 0 {
		parts = append(parts, struct {
			name string
			data []byte
		}{"dirty", dirtyBytes})
	}
	for _, p := range parts {
		pw, perr := mw.CreateFormFile(p.name, p.name)
		if perr != nil {
			writeHandlerError(w, http.StatusInternalServerError, "multipart_error", "failed building snapshot response")
			return
		}
		if _, werr := pw.Write(p.data); werr != nil {
			writeHandlerError(w, http.StatusInternalServerError, "multipart_error", "failed writing snapshot part")
			return
		}
	}
	if err := mw.Close(); err != nil {
		writeHandlerError(w, http.StatusInternalServerError, "multipart_error", "failed closing snapshot response")
		return
	}

	w.Header().Set("Content-Type", mw.FormDataContentType())
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

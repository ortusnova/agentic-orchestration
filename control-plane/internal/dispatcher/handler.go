package dispatcher

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
)

// Authenticated internal HTTP routes ready to mount in ao-control --role=control.
const (
	PathTick          = "/api/v1/dispatcher/tick"
	PathStoriesPrefix = "/api/v1/dispatcher/stories/"

	maxHandlerBodyBytes = 4 << 10
)

// HandlerConfig configures the authenticated HTTP [Handler] serving
// POST /api/v1/dispatcher/tick and POST /api/v1/dispatcher/stories/{id}.
type HandlerConfig struct {
	Dispatcher       *Dispatcher
	ControlTokens    []string
	ControlTokenFile string
	Logger           *slog.Logger
}

// Handler exposes authenticated internal trigger endpoints for the story
// dispatcher using constant-time SHA-256 bearer authentication.
type Handler struct {
	dispatcher     *Dispatcher
	controlDigests [][sha256.Size]byte
	log            *slog.Logger
}

// NewHandler validates cfg and constructs a ready Handler. Fails closed when
// Dispatcher is nil or no control bearer secret is configured.
func NewHandler(cfg HandlerConfig) (*Handler, error) {
	if cfg.Dispatcher == nil {
		return nil, errors.New("dispatcher: handler requires a non-nil Dispatcher")
	}
	var digests [][sha256.Size]byte
	for _, raw := range cfg.ControlTokens {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			digests = append(digests, sha256.Sum256([]byte(trimmed)))
		}
	}
	if path := strings.TrimSpace(cfg.ControlTokenFile); path != "" {
		b, err := os.ReadFile(path) // #nosec G304 -- operator-configured control token file
		if err != nil {
			return nil, fmt.Errorf("dispatcher: read control token file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return nil, fmt.Errorf("dispatcher: control token file %s is empty", path)
		}
		digests = append(digests, sha256.Sum256([]byte(tok)))
	}
	if len(digests) == 0 {
		return nil, errors.New("dispatcher: at least one control token or control_token_file is required")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Handler{
		dispatcher:     cfg.Dispatcher,
		controlDigests: digests,
		log:            log,
	}, nil
}

// RegisterRoutes mounts the dispatcher endpoints on mux (ready for ao-control --role=control).
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle(PathTick, h.AuthMiddleware(http.HandlerFunc(h.handleTick)))
	mux.Handle(PathStoriesPrefix, h.AuthMiddleware(http.HandlerFunc(h.handleDispatchStory)))
}

// ServeHTTP authenticates and dispatches requests to /api/v1/dispatcher/tick
// and /api/v1/dispatcher/stories/{id}.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == PathTick:
		h.AuthMiddleware(http.HandlerFunc(h.handleTick)).ServeHTTP(w, r)
	case strings.HasPrefix(r.URL.Path, PathStoriesPrefix):
		h.AuthMiddleware(http.HandlerFunc(h.handleDispatchStory)).ServeHTTP(w, r)
	default:
		http.NotFound(w, r)
	}
}

// AuthMiddleware enforces constant-time SHA-256 internal bearer authentication.
func (h *Handler) AuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := parseBearer(r.Header.Get("Authorization"))
		if !h.authorized(tok) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane"`)
			writeJSONError(w, http.StatusUnauthorized, "unauthorized", "control bearer token required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) authorized(tok string) bool {
	if tok == "" {
		return false
	}
	got := sha256.Sum256([]byte(tok))
	matched := 0
	for _, want := range h.controlDigests {
		matched |= subtle.ConstantTimeCompare(got[:], want[:])
	}
	return matched == 1
}

func (h *Handler) handleTick(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST only")
		return
	}
	if err := rejectNonEmptyBody(w, r); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	res, err := h.dispatcher.Tick(r.Context())
	if err != nil {
		h.log.Warn("dispatcher tick HTTP handler failed", slog.String("error", err.Error()))
		writeJSONError(w, http.StatusInternalServerError, "tick_failed", "failed to execute dispatch tick")
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *Handler) handleDispatchStory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST only")
		return
	}
	storyID, ok := parseStoryRouteID(r)
	if !ok {
		writeJSONError(w, http.StatusBadRequest, "invalid_story_id", "invalid story id in path")
		return
	}
	if err := rejectNonEmptyBody(w, r); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	outcome, err := h.dispatcher.DispatchStoryByID(r.Context(), storyID)
	if err != nil {
		h.writeDispatchError(w, outcome, err)
		return
	}
	writeJSON(w, http.StatusOK, outcome)
}

func (h *Handler) writeDispatchError(w http.ResponseWriter, outcome DispatchOutcome, err error) {
	var (
		status int
		code   string
	)
	switch {
	case errors.Is(err, ErrInvalidStory):
		status, code = http.StatusBadRequest, "invalid_story"
	case errors.Is(err, ErrNotAuthorized):
		status, code = http.StatusForbidden, "not_authorized"
	case errors.Is(err, ErrConcurrencyLimited):
		status, code = http.StatusTooManyRequests, "concurrency_limited"
	case errors.Is(err, ErrPolicyDenied):
		status, code = http.StatusForbidden, "policy_denied"
	case errors.Is(err, ErrStoryNotFound):
		status, code = http.StatusNotFound, "story_not_found"
	case errors.Is(err, ErrAlreadyInFlight):
		status, code = http.StatusConflict, "already_in_flight"
	case errors.Is(err, ErrDependenciesUnmet):
		status, code = http.StatusConflict, "dependencies_unmet"
	case errors.Is(err, ErrTriggerFailed):
		status, code = http.StatusBadGateway, "trigger_failed"
	default:
		h.log.Warn("story dispatch HTTP handler failed",
			slog.String("story_id", outcome.StoryID),
			slog.String("error", err.Error()),
		)
		writeJSONError(w, http.StatusInternalServerError, "dispatch_failed", "failed to dispatch story")
		return
	}
	writeJSON(w, status, map[string]any{
		"error":   code,
		"message": err.Error(),
		"outcome": outcome,
	})
}

func parseStoryRouteID(r *http.Request) (string, bool) {
	rawEscaped := r.URL.EscapedPath()
	lower := strings.ToLower(rawEscaped)
	if strings.Contains(lower, "%2e") || strings.Contains(lower, "%2f") ||
		strings.Contains(lower, "%5c") || strings.Contains(lower, "%00") ||
		strings.Contains(rawEscaped, "//") || strings.Contains(rawEscaped, `\`) ||
		strings.Contains(rawEscaped, "..") {
		return "", false
	}
	if !strings.HasPrefix(r.URL.Path, PathStoriesPrefix) {
		return "", false
	}
	id := strings.TrimPrefix(r.URL.Path, PathStoriesPrefix)
	if id == "" || strings.Contains(id, "/") || !validStoryID(id) {
		return "", false
	}
	return id, true
}

// rejectNonEmptyBody ensures callers do not supply untrusted story or approval
// overrides over HTTP; authoritative story and RBAC approval records are always
// loaded from StoryLedger. Empty bodies and empty JSON objects ("{}") are accepted.
func rejectNonEmptyBody(w http.ResponseWriter, r *http.Request) error {
	if r.Body == nil {
		return nil
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxHandlerBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("{}")) {
		return nil
	}
	return errors.New("request body must be empty; story state and approvals are loaded from StoryLedger")
}

func parseBearer(header string) string {
	const prefix = "Bearer "
	if len(header) > len(prefix) && strings.EqualFold(header[:len(prefix)], prefix) {
		return strings.TrimSpace(header[len(prefix):])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{
		"error":   code,
		"message": msg,
	})
}

package filespolicy

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
)

const maxGrantHTTPBodyBytes = 64 << 10

// CallerExtractor extracts the authenticated [Caller] from an incoming HTTP
// request. Returning a [*PolicyError] controls the exact HTTP status and error
// code (for example 401 unauthenticated or 403 forbidden).
type CallerExtractor func(r *http.Request) (Caller, error)

// HTTPHandler serves POST /api/v1/sessions/validate-bindings and
// POST /api/v1/sessions/capability-grants with exact wire parity to
// workbench/src/workbench/v1_routes.py, ready to mount in ao-control --role=control.
type HTTPHandler struct {
	engine  *Engine
	extract CallerExtractor
	log     *slog.Logger
}

// NewHTTPHandler constructs a reusable HTTPHandler for filespolicy routes.
// A nil engine is permitted and fails closed with 403 files_policy_unconfigured.
func NewHTTPHandler(engine *Engine, extract CallerExtractor, log *slog.Logger) *HTTPHandler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &HTTPHandler{
		engine:  engine,
		extract: extract,
		log:     log,
	}
}

// RegisterRoutes mounts the filespolicy session routes on mux.
func (h *HTTPHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc(PathValidateBindings, h.HandleValidateBindings)
	mux.HandleFunc(PathCapabilityGrants, h.HandleMintCapabilityGrant)
}

type sessionGrantHTTPRequest struct {
	Profile   string           `json:"profile"`
	Bindings  []BindingRequest `json:"bindings"`
	SessionID string           `json:"session_id"`
}

// HandleValidateBindings serves POST /api/v1/sessions/validate-bindings.
func (h *HTTPHandler) HandleValidateBindings(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writePolicyError(w, newPolicyError(http.StatusMethodNotAllowed, "method_not_allowed", "POST only"))
		return
	}
	caller, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	if h.engine == nil {
		writePolicyError(w, newPolicyError(http.StatusForbidden, "files_policy_unconfigured", "files:// workspace policy is not configured"))
		return
	}
	body, ok := decodeGrantHTTPRequest(w, r)
	if !ok {
		return
	}

	res, err := h.engine.ValidateBindings(ValidateBindingsRequest{
		Caller:    caller,
		Profile:   body.Profile,
		Bindings:  body.Bindings,
		FilesOnly: true,
	})
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":     true,
		"profile":   res.Profile,
		"principal": res.Principal,
		"groups":    res.Groups,
		"bindings":  res.Bindings,
	})
}

// HandleMintCapabilityGrant serves POST /api/v1/sessions/capability-grants.
func (h *HTTPHandler) HandleMintCapabilityGrant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writePolicyError(w, newPolicyError(http.StatusMethodNotAllowed, "method_not_allowed", "POST only"))
		return
	}
	caller, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	if h.engine == nil {
		writePolicyError(w, newPolicyError(http.StatusForbidden, "files_policy_unconfigured", "files:// workspace policy is not configured"))
		return
	}
	body, ok := decodeGrantHTTPRequest(w, r)
	if !ok {
		return
	}

	grant, err := h.engine.MintCapabilityGrant(MintGrantRequest{
		Caller:    caller,
		Profile:   body.Profile,
		SessionID: body.SessionID,
		Bindings:  body.Bindings,
		FilesOnly: true,
	})
	if err != nil {
		writeErr(w, err)
		return
	}

	h.log.Info("filespolicy: minted session capability grant",
		slog.String("principal", grant.Principal),
		slog.String("grant_id", grant.GrantID),
		slog.String("profile", grant.Profile),
		slog.Int("bindings", len(grant.Bindings)),
	)
	writeJSON(w, http.StatusCreated, grant)
}

func (h *HTTPHandler) authenticate(w http.ResponseWriter, r *http.Request) (Caller, bool) {
	if h.extract == nil {
		writePolicyError(w, newPolicyError(http.StatusUnauthorized, "unauthenticated", "authenticated identity is required"))
		return Caller{}, false
	}
	caller, err := h.extract(r)
	if err != nil {
		if pe, ok := errors.AsType[*PolicyError](err); ok {
			writePolicyError(w, pe)
		} else {
			writePolicyError(w, newPolicyError(http.StatusUnauthorized, "unauthenticated", "authenticated identity is required"))
		}
		return Caller{}, false
	}
	return caller, true
}

func decodeGrantHTTPRequest(w http.ResponseWriter, r *http.Request) (sessionGrantHTTPRequest, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxGrantHTTPBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var body sessionGrantHTTPRequest
	if err := dec.Decode(&body); err != nil {
		writePolicyError(w, newPolicyError(http.StatusBadRequest, "invalid_request", "invalid JSON request body"))
		return sessionGrantHTTPRequest{}, false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writePolicyError(w, newPolicyError(http.StatusBadRequest, "invalid_request", "trailing data in JSON request body"))
		return sessionGrantHTTPRequest{}, false
	}
	return body, true
}

func writeErr(w http.ResponseWriter, err error) {
	if pe, ok := errors.AsType[*PolicyError](err); ok {
		writePolicyError(w, pe)
		return
	}
	writePolicyError(w, newPolicyError(http.StatusInternalServerError, "internal_error", "internal policy error"))
}

func writePolicyError(w http.ResponseWriter, pe *PolicyError) {
	status := pe.Status
	if status == 0 {
		status = http.StatusForbidden
	}
	writeJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    pe.Code,
			"message": pe.Message,
		},
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

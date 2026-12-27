package apihttp

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// MaxWebhookBodyBytes caps incoming GitHub/Forgejo webhook bodies at 2 MiB.
const MaxWebhookBodyBytes = 2 << 20

// RegisterForgeSyncRoutes mounts the forge sync and webhook endpoints on mux:
//   - POST /api/v1/forge/sync
//   - POST /api/v1/webhooks/forge
//   - POST /api/v1/webhooks/{forge}
func RegisterForgeSyncRoutes(mux *http.ServeMux, auth *Authenticator, svc *ForgeSyncService) {
	if svc == nil {
		return
	}
	if auth != nil {
		mux.Handle("POST /api/v1/forge/sync", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handleTriggerForgeSync(w, r, svc)
		}))))
	}
	mux.Handle("POST /api/v1/webhooks/forge", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handleForgeWebhook(w, r, svc, "")
	}))
	mux.Handle("POST /api/v1/webhooks/{forge}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forgeKind := strings.ToLower(strings.TrimSpace(r.PathValue("forge")))
		if forgeKind != string(domain.ForgeKindGitHub) && forgeKind != string(domain.ForgeKindForgejo) {
			writeError(w, http.StatusNotFound, "unknown_forge", fmt.Sprintf("unsupported forge %q", forgeKind))
			return
		}
		handleForgeWebhook(w, r, svc, forgeKind)
	}))
}

func handleTriggerForgeSync(w http.ResponseWriter, r *http.Request, svc *ForgeSyncService) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var body struct {
		Repositories []string `json:"repositories"`
	}
	if err := decodeBoundedJSON(r.Body, maxDecisionBodyBytes, &body, true); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	results, err := svc.PollAll(r.Context(), body.Repositories)
	if err != nil {
		if _, isForge := errors.AsType[*ForgeError](err); isForge {
			slog.Error("forge sync upstream failed", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
			writeError(w, http.StatusBadGateway, "forge_error", "upstream forge request failed")
			return
		}
		writeDomainError(w, err)
		return
	}
	var states []domain.ForgeSyncState
	err = svc.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var listErr error
		states, listErr = repos.Forge.ListForgeSyncStates(r.Context(), "", "")
		return listErr
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	stateDTOs := make([]ForgeSyncStateDTO, 0, len(states))
	for _, st := range states {
		stateDTOs = append(stateDTOs, toForgeSyncStateDTO(st))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"results":    results,
		"sync_state": stateDTOs,
	})
}

func handleForgeWebhook(w http.ResponseWriter, r *http.Request, svc *ForgeSyncService, forgeHint string) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxWebhookBodyBytes+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "failed to read webhook body")
		return
	}
	if len(raw) > MaxWebhookBodyBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("webhook body exceeds %d bytes", MaxWebhookBodyBytes))
		return
	}
	res, err := svc.HandleWebhook(r.Context(), raw, r.Header, forgeHint)
	if err != nil {
		if authErr, ok := errors.AsType[*WebhookAuthError](err); ok {
			writeError(w, http.StatusUnauthorized, authErr.Code, authErr.Message)
			return
		}
		if payloadErr, ok := errors.AsType[*WebhookPayloadError](err); ok {
			writeError(w, http.StatusBadRequest, "invalid_payload", payloadErr.Message)
			return
		}
		writeDomainError(w, err)
		return
	}
	code := http.StatusOK
	if res.CreatedCount > 0 {
		code = http.StatusAccepted
	}
	writeJSON(w, code, res)
}

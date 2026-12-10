package egress

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
)

// gatewayErrorBody is the OpenAI-compatible error envelope.
type gatewayErrorBody struct {
	Error gatewayErrorDetail `json:"error"`
}

type gatewayErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

// writeGatewayError answers err as an OpenAI-compatible JSON error: a
// *GatewayError's status (400 for an unknown alias), else 500.
func writeGatewayError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	detail := gatewayErrorDetail{Message: "the gateway failed to answer", Type: "server_error"}
	if ge, ok := errors.AsType[*GatewayError](err); ok {
		status = ge.Status
		detail = gatewayErrorDetail{Message: ge.Message, Type: ge.Type, Code: ge.Code}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(gatewayErrorBody{Error: detail})
}

// serveGatewayModels serves GET /v1/llm/models: the OpenAI-compatible catalog of// the configured logical aliases only, in deterministic sorted order, never
// fetching an upstream catalog or naming an upstream URL, host or vendor.
func (g *Gate) serveGatewayModels(w http.ResponseWriter, r *http.Request) {
	if g.cfg.LLMGateway == nil {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusMethodNotAllowed,
			Type:    "invalid_request_error",
			Message: "GET only",
		})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(g.cfg.LLMGateway.gatewayModels())
}

// gatewayRefusal resolves a gateway request's model against the configured
// aliases, failing closed with an OpenAI-compatible 400 JSON error on any
// undeclared alias or raw upstream model ID before an upstream or nono is
// dialed. An unconfigured gateway refuses every model the same way.
func (g *Gate) gatewayRefusal(w http.ResponseWriter, r *http.Request, model string) (*GatewayAlias, *GatewayTarget, bool) {
	refuse := func(err *GatewayError) (*GatewayAlias, *GatewayTarget, bool) {
		g.log.Info("egress gateway refused",
			slog.String("worker", r.Header.Get(g.identityHeader)),
			slog.String("path", r.URL.Path),
			slog.String("model", model),
			slog.String("reason", err.Message))
		writeGatewayError(w, err)
		return nil, nil, false
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return refuse(&GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: "the gateway request names no model: name a configured alias",
		})
	}
	if g.cfg.LLMGateway == nil {
		return refuse(&GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: fmt.Sprintf("the model %q is not a configured alias: the gateway has no aliases configured", model),
		})
	}
	alias, target, err := g.cfg.LLMGateway.Resolve(model)
	if err != nil {
		ge := &GatewayError{Status: http.StatusInternalServerError, Type: "server_error", Message: err.Error()}
		if asGe, ok := errors.AsType[*GatewayError](err); ok {
			ge = asGe
		}
		return refuse(ge)
	}
	return &alias, &target, true
}

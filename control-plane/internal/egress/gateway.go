package egress

import (
	"crypto/subtle"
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

type gatewayCaller struct {
	worker   string
	grant    Grant
	internal bool
}

func (g *Gate) matchesInternalGatewayToken(token string) bool {
	if token == "" {
		return false
	}
	matched := subtle.ConstantTimeCompare([]byte(token), []byte(g.controlToken)) == 1
	for _, expected := range g.gatewayInternalTokens {
		if subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1 {
			matched = true
		}
	}
	return matched
}

// authenticateGateway verifies Pomerium's worker identity header and a live
// Sortie job token admitting the llm or egress flow before serving any /v1/llm/* route,
// or (strictly when the worker identity header is absent) an internal control-plane
// bearer token for cluster-internal services such as org-context.
func (g *Gate) authenticateGateway(w http.ResponseWriter, r *http.Request) (gatewayCaller, bool) {
	worker := strings.TrimSpace(r.Header.Get(g.identityHeader))
	if worker == "" {
		authVals := r.Header.Values("Authorization")
		if len(authVals) == 1 {
			if token := bearer(authVals[0]); g.matchesInternalGatewayToken(token) {
				return gatewayCaller{
					worker:   "control-plane",
					grant:    Grant{Job: "control-plane", Attempt: 1, Flow: GatewayFlow, WorkstreamID: "control-plane"},
					internal: true,
				}, true
			}
		}
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusUnauthorized,
			Type:    "invalid_request_error",
			Message: "the gateway needs Pomerium's worker identity: the identity header is missing or empty",
		})
		return gatewayCaller{}, false
	}
	token := bearer(r.Header.Get("Authorization"))
	if token == "" {
		token = proxyToken(r)
	}
	grant, ok, err := g.admitGateway(r.Context(), token)
	if err != nil {
		unavailable(w)
		return gatewayCaller{}, false
	}
	if !ok {
		g.log.Info("egress gateway refused",
			slog.String("worker", worker),
			slog.String("path", r.URL.Path),
			slog.String("reason", "no live llm or egress token"))
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusUnauthorized,
			Type:    "invalid_request_error",
			Message: "the job token does not admit the llm or egress flow",
		})
		return gatewayCaller{}, false
	}
	return gatewayCaller{worker: worker, grant: grant}, true
}

// serveGatewayModels serves GET /v1/llm/models: the OpenAI-compatible catalog of
// the configured logical aliases only, in deterministic sorted order, never
// fetching an upstream catalog or naming an upstream URL, host or vendor.
func (g *Gate) serveGatewayModels(w http.ResponseWriter, r *http.Request) {
	if g.cfg.LLMGateway == nil {
		http.NotFound(w, r)
		return
	}
	if _, ok := g.authenticateGateway(w, r); !ok {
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

// rewriteGatewayModel rewrites a gateway request body's model to the upstream
// model ID the alias's target declares, leaving every other field (stream,
// messages, stream_options, ...) as it was. It never invents a field.
func rewriteGatewayModel(body []byte, upstreamModel string) ([]byte, error) {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("the gateway request body is not a JSON object: %w", err)
	}
	obj["model"] = upstreamModel
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("the gateway request body cannot be rewritten: %w", err)
	}
	return out, nil
}

// gatewayAliasReroute is the error a gateway target of another transport or
// backend than the one the CONNECT reached: resolution succeeds — the alias is
// configured — but the forwarding that follows is a later story's, so the
// gateway fails closed instead of sending the request to the wrong upstream.
type gatewayAliasReroute struct {
	// Alias is the requested logical alias.
	Alias string
	// Target is its first declared target.
	Target GatewayTarget
	// Host is the host the CONNECT reached.
	Host string
}

func (e *gatewayAliasReroute) Error() string {
	return fmt.Sprintf("the alias %q resolves to backend %q, which cp-egress cannot forward to from the host %q", e.Alias, e.Target.Backend, e.Host)
}

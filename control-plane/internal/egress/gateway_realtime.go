package egress

import (
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

// GatewayRealtimePath serves WebSocket GET /v1/llm/realtime?model=<alias> for
// OpenAI Realtime-compatible speech-to-speech backends (such as llama-server
// serving LFM3-Audio-2B).
const GatewayRealtimePath = "/v1/llm/realtime"

func isWebSocketUpgrade(r *http.Request) bool {
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		return false
	}
	for tok := range strings.SplitSeq(r.Header.Get("Connection"), ",") {
		if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
			return true
		}
	}
	return false
}

// serveGatewayRealtime authenticates a caller, resolves the requested logical
// alias from ?model=<alias>, rewrites it to the backend's upstream model ID,
// and reverse-proxies the RFC 6455 WebSocket upgrade bidirectionally to the
// backend's /realtime endpoint.
func (g *Gate) serveGatewayRealtime(w http.ResponseWriter, r *http.Request) {
	if g.cfg.LLMGateway == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusNotFound,
			Type:    "invalid_request_error",
			Message: "the gateway has no aliases configured",
		})
		return
	}
	caller, ok := g.authenticateGateway(w, r)
	if !ok {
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
	if !isWebSocketUpgrade(r) {
		w.Header().Set("Upgrade", "websocket")
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusUpgradeRequired,
			Type:    "invalid_request_error",
			Message: "WebSocket upgrade required on /v1/llm/realtime",
		})
		return
	}

	aliasName := strings.TrimSpace(r.URL.Query().Get("model"))
	if aliasName == "" {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: "query parameter model=<alias> is required",
		})
		return
	}
	alias, _, resolveErr := g.cfg.LLMGateway.Resolve(aliasName)
	if resolveErr != nil || len(alias.Targets) == 0 {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: "unknown model alias",
		})
		return
	}

	var (
		chosenBackend GatewayBackend
		chosenTarget  GatewayTarget
		picked        bool
	)
	for _, target := range alias.Targets {
		be, ok := g.cfg.LLMGateway.Lookup(target.Backend)
		if !ok || be.Auth() != GatewayTransportKindDirect {
			continue
		}
		chosenBackend = be
		chosenTarget = target
		picked = true
		break
	}
	if !picked {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "unsupported_route",
			Message: "alias has no direct WebSocket-capable backend for /v1/llm/realtime",
		})
		return
	}

	base, err := url.Parse(chosenBackend.BaseURL)
	if err != nil {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadGateway,
			Type:    "api_error",
			Message: "invalid realtime backend base_url",
		})
		return
	}

	g.log.Info("egress gateway realtime",
		slog.String("worker", caller.worker),
		slog.String("job", caller.grant.EffectiveJob()),
		slog.String("alias", aliasName),
		slog.String("backend", chosenBackend.Name),
		slog.String("model", chosenTarget.Model),
	)

	targetPath := strings.TrimRight(base.Path, "/") + "/realtime"
	proxy := &httputil.ReverseProxy{
		Transport:     g.directTransport(),
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = base.Scheme
			pr.Out.URL.Host = base.Host
			pr.Out.URL.Path = targetPath
			pr.Out.URL.RawPath = ""
			q := pr.In.URL.Query()
			q.Set("model", chosenTarget.Model)
			pr.Out.URL.RawQuery = q.Encode()
			pr.Out.Host = base.Host
			// Strip caller/gateway auth headers before forwarding upstream.
			pr.Out.Header.Del("Authorization")
			pr.Out.Header.Del("Proxy-Authorization")
			pr.Out.Header.Del(g.IdentityHeader())
			pr.Out.Header.Del(JobHeader)
			for k, v := range chosenBackend.Headers {
				pr.Out.Header.Set(k, v)
			}
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, _ error) {
			writeGatewayError(rw, &GatewayError{
				Status:  http.StatusBadGateway,
				Type:    "api_error",
				Message: "realtime upstream unavailable",
			})
		},
	}
	proxy.ServeHTTP(w, r)
}

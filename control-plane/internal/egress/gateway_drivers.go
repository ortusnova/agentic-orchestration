package egress

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// openAIChatDriver is the protocol driver of the OpenAI chat completions API,
// which Story 2 forwarded by hand: the body's model is rewritten to the
// serving target's upstream model and the backend's answer reaches the worker
// as it is.
type openAIChatDriver struct{}

// openAIResponsesDriver is the protocol driver of the OpenAI responses API.
type openAIResponsesDriver struct{}

func (d openAIChatDriver) Protocol() GatewayProtocol { return GatewayProtocolOpenAIChat }

func (d openAIChatDriver) DefaultCapabilities() BackendCapabilities {
	return driverDefaultCapabilities()
}

// ServicePath keeps the gateway's path: an OpenAI backend serves it at its
// own base URL's prefix.
func (d openAIChatDriver) ServicePath(gatewayPath string) (string, error) {
	return gatewayPath, nil
}

// EncodeRequest rewrites the body's model and nothing else, exactly as Story 2
// did: the worker's stream, messages, tools and every other field stay.
func (d openAIChatDriver) EncodeRequest(req *CanonicalRequest, model string) ([]byte, error) {
	return rewriteGatewayModel(req.Body, model)
}

func (d openAIChatDriver) DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error) {
	return []CanonicalStreamEvent{{Data: resp.Body}}, nil
}

func (d openAIResponsesDriver) Protocol() GatewayProtocol { return GatewayProtocolOpenAIResponses }

func (d openAIResponsesDriver) DefaultCapabilities() BackendCapabilities {
	return driverDefaultCapabilities()
}

func (d openAIResponsesDriver) ServicePath(gatewayPath string) (string, error) {
	return gatewayPath, nil
}

func (d openAIResponsesDriver) EncodeRequest(req *CanonicalRequest, model string) ([]byte, error) {
	return rewriteGatewayModel(req.Body, model)
}

func (d openAIResponsesDriver) DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error) {
	return []CanonicalStreamEvent{{Data: resp.Body}}, nil
}

// nonoTransport sends a backend's requests through unmodified nono, which
// holds and injects the backend's real credential: cp-egress sends only the
// config's non-secret placeholder headers.
type nonoTransport struct{}

func (nonoTransport) Kind() GatewayTransportKind { return GatewayTransportKindNono }

func (nonoTransport) RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error) {
	return g.gatewayRoundTrip(be).RoundTrip(out)
}

// directTransport reaches a backend at its own base URL from the gate itself,
// for a declared internal endpoint that needs no credential of the gate's.
type directTransport struct{}

func (directTransport) Kind() GatewayTransportKind { return GatewayTransportKindDirect }

func (directTransport) RoundTrip(ctx context.Context, g *Gate, be GatewayBackend, out *http.Request) (*http.Response, error) {
	return g.gatewayRoundTrip(be).RoundTrip(out)
}

// gatewayServiceTarget is where one target's request goes: the driver's
// endpoint path on its backend, and the protocol the request travels.
func gatewayServiceTarget(be GatewayBackend, driver OutwardDriver, gatewayPath string) (*url.URL, GatewayProtocol, error) {
	path, err := driver.ServicePath(gatewayPath)
	if err != nil {
		return nil, "", &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "unsupported_route",
			Message: fmt.Sprintf("backend %q cannot serve %s: %s", be.Name, gatewayPath, err),
		}
	}
	u, err := gatewayTargetURL(be, path)
	if err != nil {
		return nil, "", &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "unsupported_route",
			Message: fmt.Sprintf("backend %q has no route for %s: %s", be.Name, gatewayPath, err),
		}
	}
	return u, driver.Protocol(), nil
}

// gatewayAuthMode is the llm.gateway.auth_mode telemetry value of a backend:
// the kind of its auth/transport.
func gatewayAuthMode(be GatewayBackend) string {
	return string(be.Auth())
}

// gatewayOutwardCapabilities is the capability profile a target advertises:
// its driver's defaults, folded over by the config's declared fields. A
// backend no registered driver answers advertises nothing: nothing may be
// routed to it.
func gatewayOutwardCapabilities(r *protocolRegistry, be GatewayBackend) BackendCapabilities {
	driver, ok := gatewayDriver(r, be)
	if !ok {
		return BackendCapabilities{}
	}
	return be.DeclaredCapabilities.Normalize(driver.DefaultCapabilities())
}

// drainBody reads, bounded, a body the gateway will not translate.
func drainBody(r io.Reader) []byte {
	if r == nil {
		return nil
	}
	b, _ := io.ReadAll(io.LimitReader(r, maxNonStreamParseBytes))
	return b
}

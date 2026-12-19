package egress

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// openAIChatDriver is the protocol driver of the OpenAI chat completions API:
// the body's model is rewritten to the serving target's upstream model and the
// backend's answer reaches the caller natively without flattening.
type openAIChatDriver struct{}

// openAIResponsesDriver is the protocol driver of the OpenAI responses API.
type openAIResponsesDriver struct{}

// anthropicMessagesDriver is the protocol-native passthrough driver for
// Anthropic's Messages API (/v1/messages): preserves system prompt caching
// (cache_control), extended thinking (thinking/budget_tokens), tools, and
// anthropic-beta/anthropic-version headers without flattening to OpenAI chat.
type anthropicMessagesDriver struct{}

// bedrockConverseDriver is the protocol-native passthrough driver for Amazon
// Bedrock Runtime's Converse and ConverseStream APIs (/model/{modelId}/converse
// and /converse-stream): preserves system cachePoint, extended thinking
// additionalModelRequestFields, toolConfig, and raw EventStream framing.
type bedrockConverseDriver struct{}

func (d openAIChatDriver) Protocol() GatewayProtocol { return GatewayProtocolOpenAIChat }

func (d openAIChatDriver) DefaultCapabilities() BackendCapabilities {
	return driverDefaultCapabilities()
}

func (d openAIChatDriver) SupportsGatewayPath(gatewayPath string) bool {
	return strings.HasSuffix(gatewayPath, "/chat/completions") ||
		strings.HasSuffix(gatewayPath, "/embeddings") ||
		strings.HasSuffix(gatewayPath, "/rerank") ||
		strings.HasSuffix(gatewayPath, "/responses")
}

// ServicePath keeps the gateway's path: an OpenAI backend serves it at its
// own base URL's prefix.
func (d openAIChatDriver) ServicePath(gatewayPath string) (string, error) {
	if !d.SupportsGatewayPath(gatewayPath) {
		return "", fmt.Errorf("openai-chat backend does not serve %q", gatewayPath)
	}
	return gatewayPath, nil
}

// EncodeRequest rewrites the body's model and nothing else, preserving stream,
// messages, tools, reasoning, and every other field.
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

func (d openAIResponsesDriver) SupportsGatewayPath(gatewayPath string) bool {
	return strings.HasSuffix(gatewayPath, "/responses")
}

func (d openAIResponsesDriver) ServicePath(gatewayPath string) (string, error) {
	if !d.SupportsGatewayPath(gatewayPath) {
		return "", fmt.Errorf("openai-responses backend does not serve %q", gatewayPath)
	}
	return gatewayPath, nil
}

func (d openAIResponsesDriver) EncodeRequest(req *CanonicalRequest, model string) ([]byte, error) {
	return rewriteGatewayModel(req.Body, model)
}

func (d openAIResponsesDriver) DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error) {
	return []CanonicalStreamEvent{{Data: resp.Body}}, nil
}

func (d anthropicMessagesDriver) Protocol() GatewayProtocol {
	return GatewayProtocolAnthropicMessages
}

func (d anthropicMessagesDriver) DefaultCapabilities() BackendCapabilities {
	return BackendCapabilities{
		SupportsStreaming:         true,
		SupportsStreamOptions:     false,
		SupportsResponsesAPI:      false,
		SupportsClientTools:       true,
		SupportsUsageReporting:    true,
		SupportsAnthropicMessages: true,
	}
}

func (d anthropicMessagesDriver) SupportsGatewayPath(gatewayPath string) bool {
	return isAnthropicMessagesPath(gatewayPath)
}

func (d anthropicMessagesDriver) ServicePath(gatewayPath string) (string, error) {
	if !d.SupportsGatewayPath(gatewayPath) {
		return "", fmt.Errorf("anthropic-messages backend does not serve %q", gatewayPath)
	}
	return "/messages", nil
}

// EncodeRequest rewrites only the top-level model field to the resolved
// upstream model ID, preserving prompt caching (cache_control), extended
// thinking, tools, and all Anthropic Messages fields natively.
func (d anthropicMessagesDriver) EncodeRequest(req *CanonicalRequest, model string) ([]byte, error) {
	return rewriteGatewayModel(req.Body, model)
}

func (d anthropicMessagesDriver) DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error) {
	return []CanonicalStreamEvent{{Data: resp.Body}}, nil
}

func (d bedrockConverseDriver) Protocol() GatewayProtocol {
	return GatewayProtocolBedrockConverse
}

func (d bedrockConverseDriver) DefaultCapabilities() BackendCapabilities {
	return BackendCapabilities{
		SupportsStreaming:       true,
		SupportsStreamOptions:   false,
		SupportsResponsesAPI:    false,
		SupportsClientTools:     true,
		SupportsUsageReporting:  true,
		SupportsBedrockConverse: true,
	}
}

func (d bedrockConverseDriver) SupportsGatewayPath(gatewayPath string) bool {
	return isBedrockConversePath(gatewayPath)
}

func (d bedrockConverseDriver) ServicePath(gatewayPath string) (string, error) {
	if !d.SupportsGatewayPath(gatewayPath) {
		return "", fmt.Errorf("bedrock-converse backend does not serve %q", gatewayPath)
	}
	return gatewayPath, nil
}

// TargetPath embeds the resolved upstream Bedrock model ID into the native
// /model/{modelId}/converse or /model/{modelId}/converse-stream path, setting
// RawPath with percent-encoding so colons and ARN slashes survive HTTP framing
// and AWS SigV4 canonical URI signing intact.
func (d bedrockConverseDriver) TargetPath(gatewayPath, model string) (path, rawPath string, err error) {
	if !d.SupportsGatewayPath(gatewayPath) {
		return "", "", fmt.Errorf("bedrock-converse backend does not serve %q", gatewayPath)
	}
	op := "converse"
	if isBedrockConverseStreamPath(gatewayPath) {
		op = "converse-stream"
	}
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return "", "", fmt.Errorf("bedrock-converse target model is empty")
	}
	return "/model/" + trimmed + "/" + op, "/model/" + sigV4EncodeComponent(trimmed) + "/" + op, nil
}

// EncodeRequest passes the native Bedrock Converse JSON body through untouched
// (Bedrock identifies the model in the URL path, preserving system cachePoint,
// additionalModelRequestFields thinking config, and toolConfig byte-for-byte).
func (d bedrockConverseDriver) EncodeRequest(req *CanonicalRequest, _ string) ([]byte, error) {
	return req.Body, nil
}

func (d bedrockConverseDriver) DecodeResponse(resp *OutwardResponse) ([]CanonicalStreamEvent, error) {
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
func gatewayServiceTarget(be GatewayBackend, driver OutwardDriver, gatewayPath, model string) (*url.URL, GatewayProtocol, error) {
	var (
		path    string
		rawPath string
		err     error
	)
	if targetDriver, ok := driver.(OutwardTargetPathDriver); ok {
		path, rawPath, err = targetDriver.TargetPath(gatewayPath, model)
	} else {
		path, err = driver.ServicePath(gatewayPath)
	}
	if err != nil {
		return nil, "", &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "unsupported_route",
			Message: fmt.Sprintf("backend %q cannot serve %s: %s", be.Name, gatewayPath, err),
		}
	}
	u, err := gatewayTargetURLWithRawPath(be, path, rawPath)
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

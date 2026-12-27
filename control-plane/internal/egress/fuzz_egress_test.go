package egress

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"hash/crc32"
	"strings"
	"testing"
)

const maxFuzzEgressBytes = 64 << 10

func makeValidEventStreamSeed(eventType string, payload []byte) []byte {
	var hdr bytes.Buffer
	name := ":event-type"
	hdr.WriteByte(byte(len(name)))
	hdr.WriteString(name)
	hdr.WriteByte(eventStreamTypeString)
	_ = binary.Write(&hdr, binary.BigEndian, uint16(len(eventType))) // #nosec G115 -- test seed small string
	hdr.WriteString(eventType)

	headersBytes := hdr.Bytes()
	totalLen := uint32(eventStreamPreludeLen + len(headersBytes) + len(payload) + eventStreamMessageCRCLen) // #nosec G115 -- test seed small frame
	headersLen := uint32(len(headersBytes))                                                                 // #nosec G115 -- test seed small frame

	var prelude [eventStreamPreludeLen]byte
	binary.BigEndian.PutUint32(prelude[0:4], totalLen)
	binary.BigEndian.PutUint32(prelude[4:8], headersLen)
	binary.BigEndian.PutUint32(prelude[8:12], crc32.ChecksumIEEE(prelude[0:8]))

	var frame bytes.Buffer
	frame.Write(prelude[:])
	frame.Write(headersBytes)
	frame.Write(payload)
	msgCRC := crc32.ChecksumIEEE(frame.Bytes())
	_ = binary.Write(&frame, binary.BigEndian, msgCRC)
	return frame.Bytes()
}

func makeGzipSeed(raw []byte) []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, _ = gz.Write(raw)
	_ = gz.Close()
	return buf.Bytes()
}

func FuzzEgressUsageAndRouteParsing(f *testing.F) {
	openaiJSON := []byte(`{"id":"chat-1","model":"gpt-4o","usage":{"prompt_tokens":120,"completion_tokens":45,"prompt_tokens_details":{"cached_tokens":20}}}`)
	anthropicSSE := []byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-sonnet-4\",\"usage\":{\"input_tokens\":50,\"cache_read_input_tokens\":10}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":25}}\n\n")
	openaiSSE := []byte("data: {\"model\":\"gpt-4o\",\"usage\":{\"prompt_tokens\":30,\"completion_tokens\":12}}\n\ndata: [DONE]\n\n")
	bedrockJSON := []byte(`{"usage":{"inputTokens":90,"outputTokens":33,"cacheReadInputTokens":15,"cacheWriteInputTokens":5}}`)
	bedrockEvent := makeValidEventStreamSeed("metadata", []byte(`{"usage":{"inputTokens":12,"outputTokens":7}}`))
	bedrockErrEvent := makeValidEventStreamSeed("throttlingException", []byte(`{"message":"rate limit exceeded"}`))

	type seed struct {
		payload         []byte
		contentType     string
		contentEncoding string
		connectHost     string
		allowedPatterns string
		gatewayJSON     string
	}
	seeds := []seed{
		{
			payload:         openaiJSON,
			contentType:     "application/json",
			contentEncoding: "identity",
			connectHost:     "api.openai.com:443",
			allowedPatterns: "api.openai.com,*.anthropic.com",
			gatewayJSON:     `{"backends":{"be":{"base_url":"https://api.openai.com/v1","transport":"direct","billing_mode":"api"}},"aliases":{"smart":{"targets":[{"backend":"be","model":"gpt-4o"}]}}}`,
		},
		{
			payload:         anthropicSSE,
			contentType:     "text/event-stream",
			contentEncoding: "",
			connectHost:     "sub.anthropic.com:443",
			allowedPatterns: "*.anthropic.com",
			gatewayJSON:     `{}`,
		},
		{
			payload:         openaiSSE,
			contentType:     "text/event-stream; charset=utf-8",
			contentEncoding: "identity",
			connectHost:     "evil-anthropic.com:443",
			allowedPatterns: "*.anthropic.com",
			gatewayJSON:     `{"backends":{"bad":{"base_url":"http://127.0.0.1/v1"}}}`,
		},
		{
			payload:         makeGzipSeed(openaiJSON),
			contentType:     "application/json",
			contentEncoding: "gzip",
			connectHost:     "[::1]:443",
			allowedPatterns: "api.example.com.",
			gatewayJSON:     `not json`,
		},
		{
			payload:         bedrockJSON,
			contentType:     "application/json",
			contentEncoding: "",
			connectHost:     "API.EXAMPLE.COM.:443",
			allowedPatterns: "api.example.com",
			gatewayJSON:     ``,
		},
		{
			payload:         bedrockEvent,
			contentType:     "application/vnd.amazon.eventstream",
			contentEncoding: "",
			connectHost:     "",
			allowedPatterns: "api.openai.com",
			gatewayJSON:     `{"backends":{}}`,
		},
		{
			payload:         bedrockErrEvent,
			contentType:     "application/vnd.amazon.eventstream",
			contentEncoding: "gzip",
			connectHost:     "   ",
			allowedPatterns: "*.example.com",
			gatewayJSON:     `{"aliases":{"a":{"targets":[]}}}`,
		},
	}
	for _, s := range seeds {
		f.Add(s.payload, s.contentType, s.contentEncoding, s.connectHost, s.allowedPatterns, s.gatewayJSON)
	}

	capStr := func(s string, maxLen int) string {
		if len(s) > maxLen {
			return s[:maxLen]
		}
		return s
	}

	f.Fuzz(func(
		t *testing.T,
		payload []byte,
		contentType, contentEncoding, connectHost, allowedPatterns, gatewayJSON string,
	) {
		if len(payload) > maxFuzzEgressBytes {
			payload = payload[:maxFuzzEgressBytes]
		}
		contentType = capStr(contentType, 256)
		contentEncoding = capStr(contentEncoding, 256)
		connectHost = capStr(connectHost, 512)
		allowedPatterns = capStr(allowedPatterns, 1024)
		gatewayJSON = capStr(gatewayJSON, maxFuzzEgressBytes)

		// 1. Response usage parsers (SSE, JSON, gzip, Bedrock EventStream, error snippet).
		_, _ = parseResponseUsage(bytes.NewReader(payload), contentType, contentEncoding, 200)
		_, _ = parseResponseUsage(bytes.NewReader(payload), contentType, contentEncoding, 429)
		_ = parseSSEUsage(bytes.NewReader(payload))
		_ = parseJSONUsage(payload)
		_, _ = parseEventStreamUsage(bytes.NewReader(payload))
		_, _ = DecodeEventStreamFrame(bytes.NewReader(payload))

		// 2. Request inspection & header normalization.
		_, _ = prepareLLMRequest(connectHost, "/v1/chat/completions", payload)
		_ = genAISystem(connectHost)
		enc := normalizeAcceptEncoding(contentEncoding)
		if enc != "gzip" && enc != "identity" {
			t.Fatalf("normalizeAcceptEncoding(%q) = %q, want gzip or identity", contentEncoding, enc)
		}
		_ = bearer(contentType)

		// 3. CONNECT target allowlist & wildcard suffix-bypass invariants.
		var patterns []string
		for part := range strings.SplitSeq(allowedPatterns, ",") {
			if p := strings.TrimSpace(part); p != "" {
				patterns = append(patterns, p)
			}
		}
		gate := &Gate{
			cfg: Config{
				AllowedConnectHosts: patterns,
			},
		}
		_ = gate.isConnectHostAllowed(connectHost)

		// Non-empty allowlist MUST reject empty/whitespace targets and evil suffix bypasses.
		strictGate := &Gate{
			cfg: Config{
				AllowedConnectHosts: []string{"*.example.com"},
			},
		}
		if strictGate.isConnectHostAllowed("") || strictGate.isConnectHostAllowed("   ") {
			t.Fatalf("isConnectHostAllowed allowed empty target")
		}
		if strictGate.isConnectHostAllowed("evil-example.com:443") || strictGate.isConnectHostAllowed("example.com:443") {
			t.Fatalf("isConnectHostAllowed allowed wildcard suffix bypass")
		}

		// 4. Gateway route/backend config parser & validators.
		_, _ = ParseLLMGatewayConfig([]byte(gatewayJSON))
		_ = validGatewayHostPort(connectHost)
		_, _ = ValidateAccountLabel(connectHost)
	})
}

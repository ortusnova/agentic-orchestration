package egress

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"hash/crc32"
	"math"
	"net"
	"net/netip"
	"strings"
	"testing"
)

const maxFuzzEgressBytes = 64 << 10

func makeValidEventStreamSeed(eventType string, payload []byte) []byte {
	const name = ":event-type"
	if len(eventType) > math.MaxUint16 {
		panic("eventType seed too large")
	}
	var hdr bytes.Buffer
	hdr.WriteByte(byte(len(name)))
	hdr.WriteString(name)
	hdr.WriteByte(eventStreamTypeString)
	_ = binary.Write(&hdr, binary.BigEndian, uint16(len(eventType)))
	hdr.WriteString(eventType)

	headersBytes := hdr.Bytes()
	totalInt := eventStreamPreludeLen + len(headersBytes) + len(payload) + eventStreamMessageCRCLen
	if totalInt < 0 || totalInt > math.MaxUint32 || len(headersBytes) > math.MaxUint32 {
		panic("eventstream seed frame too large")
	}
	totalLen := uint32(totalInt)
	headersLen := uint32(len(headersBytes))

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

func assertNonNegativeUsage(t *testing.T, label string, u UsageTokens) {
	t.Helper()
	if u.InputTokens < 0 || u.OutputTokens < 0 || u.CacheReadTokens < 0 || u.CacheWriteTokens < 0 {
		t.Fatalf("%s returned negative token counts: %+v", label, u)
	}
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
			connectHost:     "evil-example.com:443",
			allowedPatterns: "*.example.com",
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
			connectHost:     "sub.example.com.:443",
			allowedPatterns: "*.example.com",
			gatewayJSON:     ``,
		},
		{
			payload:         bedrockEvent,
			contentType:     "application/vnd.amazon.eventstream",
			contentEncoding: "",
			connectHost:     ".example.com:443",
			allowedPatterns: "*.example.com",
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

	strictGate := &Gate{
		cfg: Config{
			AllowedConnectHosts: []string{"*.example.com"},
		},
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

		// 1. Response usage parsers: non-negative token counts & bounded error snippets.
		u200, _ := parseResponseUsage(bytes.NewReader(payload), contentType, contentEncoding, 200)
		assertNonNegativeUsage(t, "parseResponseUsage(200)", u200)

		u429, snippet429 := parseResponseUsage(bytes.NewReader(payload), contentType, contentEncoding, 429)
		assertNonNegativeUsage(t, "parseResponseUsage(429)", u429)
		if len(snippet429) > 4<<10 {
			t.Fatalf("parseResponseUsage(429) snippet exceeded 4 KiB: %d", len(snippet429))
		}

		assertNonNegativeUsage(t, "parseSSEUsage", parseSSEUsage(bytes.NewReader(payload)))
		assertNonNegativeUsage(t, "parseJSONUsage", parseJSONUsage(payload))

		uES, _ := parseEventStreamUsage(bytes.NewReader(payload))
		assertNonNegativeUsage(t, "parseEventStreamUsage", uES)

		if frame, err := DecodeEventStreamFrame(bytes.NewReader(payload)); err == nil && frame == nil {
			t.Fatalf("DecodeEventStreamFrame returned nil frame with nil error")
		}

		// 2. Request inspection & header normalization.
		_, _ = prepareLLMRequest(connectHost, "/v1/chat/completions", payload)
		_ = genAISystem(connectHost)
		enc := normalizeAcceptEncoding(contentEncoding)
		if enc != "gzip" && enc != "identity" {
			t.Fatalf("normalizeAcceptEncoding(%q) = %q, want gzip or identity", contentEncoding, enc)
		}
		_ = bearer(contentType)

		// 3. CONNECT target allowlist invariants on the fuzzed connectHost itself.
		var patterns []string
		for part := range strings.SplitSeq(allowedPatterns, ",") {
			if p := strings.TrimSpace(part); p != "" {
				patterns = append(patterns, p)
			}
		}
		dynGate := &Gate{cfg: Config{AllowedConnectHosts: patterns}}
		_ = dynGate.isConnectHostAllowed(connectHost)

		if strictGate.isConnectHostAllowed(connectHost) {
			raw := strings.ToLower(strings.TrimSpace(connectHost))
			host := raw
			if h, _, err := net.SplitHostPort(raw); err == nil {
				host = h
			}
			host = strings.TrimSuffix(strings.TrimSpace(host), ".")
			if host == "" || !strings.HasSuffix(host, ".example.com") || len(host) <= len(".example.com") {
				t.Fatalf("strictGate(*.example.com) allowed non-subdomain host %q (norm=%q)", connectHost, host)
			}
			if _, ipErr := netip.ParseAddr(host); ipErr == nil {
				t.Fatalf("strictGate(*.example.com) allowed IP literal %q", connectHost)
			}
			if host == "localhost" {
				t.Fatalf("strictGate(*.example.com) allowed localhost %q", connectHost)
			}
		}

		// 4. Gateway route/backend config parser & validator invariants.
		if cfg, err := ParseLLMGatewayConfig([]byte(gatewayJSON)); err == nil {
			if cfg == nil {
				t.Fatalf("ParseLLMGatewayConfig returned nil config with nil error")
			}
			for _, alias := range cfg.Aliases() {
				for _, target := range alias.Targets {
					if _, ok := cfg.Lookup(target.Backend); !ok {
						t.Fatalf("ParseLLMGatewayConfig alias %q references missing backend %q", alias.Name, target.Backend)
					}
				}
			}
		}
		_ = validGatewayHostPort(connectHost)
		if label, err := ValidateAccountLabel(connectHost); err == nil {
			if len(label) > 128 || strings.TrimSpace(label) != label {
				t.Fatalf("ValidateAccountLabel(%q) returned invalid label %q (len=%d)", connectHost, label, len(label))
			}
			for _, r := range label {
				if r < 0x20 || r == 0x7f {
					t.Fatalf("ValidateAccountLabel(%q) allowed control rune %q in %q", connectHost, r, label)
				}
			}
		}
	})
}

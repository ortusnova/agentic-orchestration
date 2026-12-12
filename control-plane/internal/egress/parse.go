package egress

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net"
	"strings"
)

// maxNonStreamParseBytes bounds how many bytes we buffer for non-streaming
// JSON usage extraction so a huge unexpected body never exhausts memory.
const maxNonStreamParseBytes = 16 << 20

// genAISystem is the OpenTelemetry gen_ai.system value of a declared LLM
// host or gateway backend: its name as it is, lower-cased and without a port.
// It assumes nothing about the vendor behind a name, so no provider is
// hardcoded here.
func genAISystem(host string) string {
	h := strings.ToLower(strings.TrimSpace(host))
	if hostOnly, _, err := net.SplitHostPort(h); err == nil && hostOnly != "" {
		h = hostOnly
	}
	return strings.TrimSuffix(h, ".")
}

// normalizeAcceptEncoding returns a parseable Accept-Encoding header value:
// "gzip" when the client advertised gzip support, otherwise "identity".
// This avoids unsupported encodings like br or zstd while ensuring we never
// forward gzipped bytes to a client that did not advertise gzip.
func normalizeAcceptEncoding(clientHeader string) string {
	for part := range strings.SplitSeq(strings.ToLower(clientHeader), ",") {
		enc, _, _ := strings.Cut(strings.TrimSpace(part), ";")
		if strings.TrimSpace(enc) == "gzip" {
			return "gzip"
		}
	}
	return "identity"
}

// prepareLLMRequest inspects a JSON LLM request body to extract the requested
// model name and, for OpenAI-compatible streaming chat/completions requests
// that omit stream_options, injects {"include_usage": true} so usage chunks
// are returned. Non-JSON or Anthropic requests are returned unmodified.
func prepareLLMRequest(host, path string, body []byte) (model string, out []byte) {
	out = body
	if len(body) == 0 {
		return "", out
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return "", out
	}
	if m, ok := obj["model"].(string); ok {
		model = strings.TrimSpace(m)
	}
	if genAISystem(host) == "anthropic" {
		return model, out
	}
	stream, _ := obj["stream"].(bool)
	if !stream || !strings.Contains(path, "/chat/completions") {
		return model, out
	}
	if _, hasOpts := obj["stream_options"]; !hasOpts {
		obj["stream_options"] = map[string]any{"include_usage": true}
		if rewritten, err := json.Marshal(obj); err == nil {
			out = rewritten
		}
	}
	return model, out
}

// parseResponseUsage parses token usage from an LLM HTTP response body r,
// transparently decompressing gzip when contentEncoding indicates gzip,
// and choosing SSE vs non-streaming JSON parsing based on contentType.
// It also returns a bounded error snippet when statusCode >= 400.
func parseResponseUsage(r io.Reader, contentType, contentEncoding string, statusCode int) (UsageTokens, string) {
	src := r
	var gz *gzip.Reader
	if isGzipEncoding(contentEncoding) {
		var err error
		gz, err = gzip.NewReader(r)
		if err != nil {
			_, _ = io.Copy(io.Discard, r)
			return UsageTokens{}, ""
		}
		defer func() { _ = gz.Close() }()
		src = gz
	}
	if statusCode >= 400 {
		snippet, _ := io.ReadAll(io.LimitReader(src, 4<<10))
		_, _ = io.Copy(io.Discard, src)
		return UsageTokens{}, strings.TrimSpace(string(snippet))
	}
	if strings.Contains(strings.ToLower(contentType), "application/vnd.amazon.eventstream") {
		return parseEventStreamUsage(src)
	}
	if strings.Contains(strings.ToLower(contentType), "text/event-stream") {
		return parseSSEUsage(src), ""
	}
	raw, _ := io.ReadAll(io.LimitReader(src, maxNonStreamParseBytes))
	_, _ = io.Copy(io.Discard, src)
	trimmed := bytes.TrimSpace(raw)
	if bytes.HasPrefix(trimmed, []byte("event:")) || bytes.HasPrefix(trimmed, []byte("data:")) {
		return parseSSEUsage(bytes.NewReader(trimmed)), ""
	}
	return parseJSONUsage(trimmed), ""
}

func isGzipEncoding(ce string) bool {
	for part := range strings.SplitSeq(strings.ToLower(ce), ",") {
		if strings.TrimSpace(part) == "gzip" {
			return true
		}
	}
	return false
}

// parseSSEUsage incrementally parses Anthropic and OpenAI SSE streams.
// Malformed JSON lines are skipped gracefully without failing the stream.
func parseSSEUsage(r io.Reader) UsageTokens {
	br := bufio.NewReaderSize(r, 16<<10)
	var out UsageTokens
	var dataBuf bytes.Buffer
	flushEvent := func() {
		if dataBuf.Len() == 0 {
			return
		}
		payload := bytes.TrimSpace(dataBuf.Bytes())
		dataBuf.Reset()
		if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
			return
		}
		mergeUsageJSON(&out, payload)
	}
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			switch {
			case len(trimmed) == 0:
				flushEvent()
			case bytes.HasPrefix(trimmed, []byte("data:")):
				chunk := bytes.TrimSpace(trimmed[len("data:"):])
				if dataBuf.Len()+len(chunk) >= maxNonStreamParseBytes {
					continue
				}
				if dataBuf.Len() > 0 {
					dataBuf.WriteByte('\n')
				}
				dataBuf.Write(chunk)
			}
		}
		if err != nil {
			flushEvent()
			break
		}
	}
	return out
}

// parseJSONUsage parses a non-streaming Anthropic or OpenAI JSON response.
func parseJSONUsage(b []byte) UsageTokens {
	var out UsageTokens
	if len(b) == 0 {
		return out
	}
	mergeUsageJSON(&out, b)
	return out
}

type usagePayload struct {
	InputTokens              int64 `json:"input_tokens"`
	OutputTokens             int64 `json:"output_tokens"`
	CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
	PromptTokens             int64 `json:"prompt_tokens"`
	CompletionTokens         int64 `json:"completion_tokens"`
	TotalTokens              int64 `json:"total_tokens"`
	// Amazon Bedrock Converse / ConverseStream camelCase TokenUsage fields.
	BedrockInputTokens      int64 `json:"inputTokens"`
	BedrockOutputTokens     int64 `json:"outputTokens"`
	BedrockTotalTokens      int64 `json:"totalTokens"`
	BedrockCacheReadTokens  int64 `json:"cacheReadInputTokens"`
	BedrockCacheWriteTokens int64 `json:"cacheWriteInputTokens"`
	PromptTokensDetails     *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	InputTokensDetails *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
}

type llmJSONEnvelope struct {
	Type    string        `json:"type"`
	Model   string        `json:"model"`
	Usage   *usagePayload `json:"usage"`
	Message *struct {
		Model string        `json:"model"`
		Usage *usagePayload `json:"usage"`
	} `json:"message"`
	Response *struct {
		Model string        `json:"model"`
		Usage *usagePayload `json:"usage"`
	} `json:"response"`
	Metadata *struct {
		Usage *usagePayload `json:"usage"`
	} `json:"metadata"`
}

func mergeUsageJSON(dst *UsageTokens, payload []byte) {
	var env llmJSONEnvelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return
	}
	if env.Model != "" && dst.Model == "" {
		dst.Model = env.Model
	}
	if env.Message != nil {
		if env.Message.Model != "" {
			dst.Model = env.Message.Model
		}
		if env.Message.Usage != nil {
			applyUsagePayload(dst, env.Message.Usage)
		}
	}
	if env.Response != nil {
		if env.Response.Model != "" {
			dst.Model = env.Response.Model
		}
		if env.Response.Usage != nil {
			applyUsagePayload(dst, env.Response.Usage)
		}
	}
	if env.Metadata != nil && env.Metadata.Usage != nil {
		applyUsagePayload(dst, env.Metadata.Usage)
	}
	if env.Usage != nil {
		applyUsagePayload(dst, env.Usage)
	}
}

func applyUsagePayload(dst *UsageTokens, u *usagePayload) {
	// Amazon Bedrock Converse / ConverseStream camelCase token fields.
	// Bedrock reports inputTokens separately from cacheReadInputTokens and
	// cacheWriteInputTokens, matching Anthropic's accounting without double-counting.
	if u.BedrockInputTokens > 0 || u.BedrockOutputTokens > 0 || u.BedrockCacheReadTokens > 0 || u.BedrockCacheWriteTokens > 0 || u.BedrockTotalTokens > 0 {
		if u.BedrockInputTokens == 0 && u.BedrockOutputTokens == 0 && u.BedrockCacheReadTokens == 0 && u.BedrockCacheWriteTokens == 0 && u.BedrockTotalTokens > dst.InputTokens {
			dst.InputTokens = u.BedrockTotalTokens
			return
		}
		if u.BedrockInputTokens > dst.InputTokens {
			dst.InputTokens = u.BedrockInputTokens
		}
		if u.BedrockOutputTokens > dst.OutputTokens {
			dst.OutputTokens = u.BedrockOutputTokens
		}
		if u.BedrockCacheReadTokens > dst.CacheReadTokens {
			dst.CacheReadTokens = u.BedrockCacheReadTokens
		}
		if u.BedrockCacheWriteTokens > dst.CacheWriteTokens {
			dst.CacheWriteTokens = u.BedrockCacheWriteTokens
		}
		return
	}
	// OpenAI prompt_tokens includes cached_tokens; split non-cached input vs
	// cached read tokens so double-counting does not occur.
	if u.PromptTokens > 0 || u.CompletionTokens > 0 {
		var cached int64
		if u.PromptTokensDetails != nil && u.PromptTokensDetails.CachedTokens > 0 {
			cached = min(u.PromptTokensDetails.CachedTokens, u.PromptTokens)
		}
		nonCached := max(u.PromptTokens-cached, 0)
		if nonCached > dst.InputTokens {
			dst.InputTokens = nonCached
		}
		if cached > dst.CacheReadTokens {
			dst.CacheReadTokens = cached
		}
		if u.CompletionTokens > dst.OutputTokens {
			dst.OutputTokens = u.CompletionTokens
		}
		return
	}
	if u.InputTokens == 0 && u.OutputTokens == 0 && u.CacheReadInputTokens == 0 && u.CacheCreationInputTokens == 0 && u.TotalTokens > dst.InputTokens {
		dst.InputTokens = u.TotalTokens
		return
	}
	// Anthropic / OpenAI Responses API style fields.
	var cached int64
	if u.CacheReadInputTokens > 0 {
		cached = u.CacheReadInputTokens
	} else if u.InputTokensDetails != nil && u.InputTokensDetails.CachedTokens > 0 {
		cached = min(u.InputTokensDetails.CachedTokens, u.InputTokens)
	}
	inTokens := u.InputTokens
	// For OpenAI Responses API (input_tokens_details.cached_tokens without
	// Anthropic's separate cache_read_input_tokens), cached tokens are a
	// subset of input_tokens.
	if u.CacheReadInputTokens == 0 && u.InputTokensDetails != nil && u.InputTokensDetails.CachedTokens > 0 {
		inTokens = max(u.InputTokens-cached, 0)
	}
	if inTokens > dst.InputTokens {
		dst.InputTokens = inTokens
	}
	if u.OutputTokens > dst.OutputTokens {
		dst.OutputTokens = u.OutputTokens
	}
	if cached > dst.CacheReadTokens {
		dst.CacheReadTokens = cached
	}
	if u.CacheCreationInputTokens > dst.CacheWriteTokens {
		dst.CacheWriteTokens = u.CacheCreationInputTokens
	}
}

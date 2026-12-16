package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	maxRequestBodyBytes = 8 << 20
	maxRecordedRequests = 500
	defaultEmbeddingDim = 1536
	maxEmbeddingDim     = 16384
	defaultModelID      = "dev-default"
	defaultEmbedModelID = "dev-embed"
	faultPrimaryModel   = "fault-primary"
	faultAuthModel      = "fault-auth"
)

var (
	reEditFileMarker   = regexp.MustCompile(`\[e2e:edit-file(?::([^\]]+))?\]`)
	reReadFileMarker   = regexp.MustCompile(`\[e2e:read-file(?::([^\]]+))?\]`)
	reRunCommandMarker = regexp.MustCompile(`\[e2e:run-command(?::([^\]]+))?\]`)
	reRunScopedID      = regexp.MustCompile(`\b(?:e2e-[0-9a-f]{8}|story-[0-9a-f]{8,16})\b`)
)

// Server implements a deterministic offline OpenAI- and Anthropic-compatible
// LLM fixture with SSE streaming, embeddings, scripted tool calls, fault
// injection, and sanitized admin inspection.
type Server struct {
	log   *slog.Logger
	nowFn func() time.Time
	seq   atomic.Uint64

	mu       sync.Mutex
	requests []RequestRecord
	faults   []FaultRule
}

// RequestRecord stores sanitized metadata for one inference request.
type RequestRecord struct {
	ID               uint64            `json:"id"`
	Timestamp        string            `json:"timestamp"`
	Method           string            `json:"method"`
	Path             string            `json:"path"`
	Model            string            `json:"model"`
	Stream           bool              `json:"stream"`
	Status           int               `json:"status"`
	PromptSnippet    string            `json:"prompt_snippet,omitempty"`
	ToolCalls        []string          `json:"tool_calls,omitempty"`
	PromptTokens     int               `json:"prompt_tokens"`
	CompletionTokens int               `json:"completion_tokens"`
	TotalTokens      int               `json:"total_tokens"`
	Headers          map[string]string `json:"headers,omitempty"`
}

// FaultRule configures deterministic HTTP error injection for matching requests.
type FaultRule struct {
	Model     string `json:"model"`
	Path      string `json:"path,omitempty"`
	Status    int    `json:"status"`
	Type      string `json:"type,omitempty"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Remaining int    `json:"remaining,omitempty"`
}

// NewServer constructs a deterministic fake-llm server.
func NewServer(log *slog.Logger) *Server {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Server{
		log:   log,
		nowFn: time.Now,
	}
}

// Handler returns the HTTP handler serving health, LLM, and admin endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("GET /models", s.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	mux.HandleFunc("POST /chat/completions", s.handleChatCompletions)
	mux.HandleFunc("POST /v1/embeddings", s.handleEmbeddings)
	mux.HandleFunc("POST /embeddings", s.handleEmbeddings)
	mux.HandleFunc("POST /v1/messages", s.handleMessages)
	mux.HandleFunc("POST /messages", s.handleMessages)
	mux.HandleFunc("GET /__admin/requests", s.handleAdminRequests)
	mux.HandleFunc("POST /__admin/reset", s.handleAdminReset)
	mux.HandleFunc("GET /__admin/fault", s.handleAdminFaultList)
	mux.HandleFunc("POST /__admin/fault", s.handleAdminFaultSet)
	mux.HandleFunc("DELETE /__admin/fault", s.handleAdminFaultClear)
	return mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleModels(w http.ResponseWriter, _ *http.Request) {
	models := []map[string]any{
		{"id": "dev-default", "object": "model", "created": 1700000000, "owned_by": "fake-llm"},
		{"id": "dev-fallback", "object": "model", "created": 1700000000, "owned_by": "fake-llm"},
		{"id": "fault-primary", "object": "model", "created": 1700000000, "owned_by": "fake-llm"},
		{"id": "dev-embed", "object": "model", "created": 1700000000, "owned_by": "fake-llm"},
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   models,
	})
}

// --- OpenAI Chat Completions -------------------------------------------------

type chatCompletionRequest struct {
	Model         string            `json:"model"`
	Messages      []openAIMessage   `json:"messages"`
	Stream        bool              `json:"stream"`
	StreamOptions *chatStreamOpts   `json:"stream_options"`
	Tools         []openAIToolParam `json:"tools"`
}

type chatStreamOpts struct {
	IncludeUsage bool `json:"include_usage"`
}

type openAIMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	Name       string          `json:"name,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
}

type openAIToolParam struct {
	Type     string `json:"type"`
	Function struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	} `json:"function"`
}

type plannedToolCall struct {
	ID        string
	Name      string
	Arguments string
	Input     map[string]any
}

type plannedTurn struct {
	Content   string
	ToolCalls []plannedToolCall
}

func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var req chatCompletionRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = defaultModelID
	}

	userTexts, systemText, toolResults := extractOpenAIConversation(req.Messages)
	lastUser := ""
	if len(userTexts) > 0 {
		lastUser = userTexts[len(userTexts)-1]
	}

	if fault, triggered := s.matchFault(model, r.URL.Path); triggered {
		s.recordRequest(RequestRecord{
			Method:        r.Method,
			Path:          r.URL.Path,
			Model:         model,
			Stream:        req.Stream,
			Status:        fault.Status,
			PromptSnippet: truncateSnippet(lastUser, 200),
			Headers:       sanitizeHeaders(r.Header),
		})
		if fault.Status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeOpenAIError(w, fault.Status, fault.Type, fault.Code, fault.Message)
		return
	}

	toolNames := make([]string, 0, len(req.Tools))
	for _, t := range req.Tools {
		if n := strings.TrimSpace(t.Function.Name); n != "" {
			toolNames = append(toolNames, n)
		}
	}

	turn := s.planTurn(model, systemText, userTexts, toolResults, toolNames)
	promptTokens := estimateTokens(string(raw))
	completionTokens := estimateCompletionTokens(turn)
	totalTokens := promptTokens + completionTokens

	emittedTools := make([]string, 0, len(turn.ToolCalls))
	for _, tc := range turn.ToolCalls {
		emittedTools = append(emittedTools, tc.Name)
	}

	s.recordRequest(RequestRecord{
		Method:           r.Method,
		Path:             r.URL.Path,
		Model:            model,
		Stream:           req.Stream,
		Status:           http.StatusOK,
		PromptSnippet:    truncateSnippet(lastUser, 200),
		ToolCalls:        emittedTools,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		TotalTokens:      totalTokens,
		Headers:          sanitizeHeaders(r.Header),
	})

	id := fmt.Sprintf("chatcmpl-%012d", s.seq.Add(1))
	created := s.nowFn().UTC().Unix()
	finishReason := "stop"
	if len(turn.ToolCalls) > 0 {
		finishReason = "tool_calls"
	}

	if !req.Stream {
		msg := map[string]any{
			"role": "assistant",
		}
		if len(turn.ToolCalls) > 0 {
			if turn.Content == "" {
				msg["content"] = nil
			} else {
				msg["content"] = turn.Content
			}
			msg["tool_calls"] = formatOpenAIToolCalls(turn.ToolCalls)
		} else {
			msg["content"] = turn.Content
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":      id,
			"object":  "chat.completion",
			"created": created,
			"model":   model,
			"choices": []map[string]any{
				{
					"index":         0,
					"message":       msg,
					"finish_reason": finishReason,
				},
			},
			"usage": map[string]int{
				"prompt_tokens":     promptTokens,
				"completion_tokens": completionTokens,
				"total_tokens":      totalTokens,
			},
		})
		return
	}

	// SSE streaming mode.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	writeChunk := func(payload map[string]any) {
		b, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}

	// Initial assistant role chunk.
	initialDelta := map[string]any{"role": "assistant"}
	if len(turn.ToolCalls) == 0 {
		initialDelta["content"] = ""
	}
	writeChunk(map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   model,
		"choices": []map[string]any{
			{"index": 0, "delta": initialDelta, "finish_reason": nil},
		},
	})

	if len(turn.ToolCalls) > 0 {
		for idx, tc := range turn.ToolCalls {
			writeChunk(map[string]any{
				"id":      id,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   model,
				"choices": []map[string]any{
					{
						"index": 0,
						"delta": map[string]any{
							"tool_calls": []map[string]any{
								{
									"index": idx,
									"id":    tc.ID,
									"type":  "function",
									"function": map[string]any{
										"name":      tc.Name,
										"arguments": "",
									},
								},
							},
						},
						"finish_reason": nil,
					},
				},
			})
			for _, part := range splitStreamChunks(tc.Arguments, 32) {
				writeChunk(map[string]any{
					"id":      id,
					"object":  "chat.completion.chunk",
					"created": created,
					"model":   model,
					"choices": []map[string]any{
						{
							"index": 0,
							"delta": map[string]any{
								"tool_calls": []map[string]any{
									{
										"index": idx,
										"function": map[string]any{
											"arguments": part,
										},
									},
								},
							},
							"finish_reason": nil,
						},
					},
				})
			}
		}
	} else {
		for _, part := range splitStreamChunks(turn.Content, 24) {
			writeChunk(map[string]any{
				"id":      id,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   model,
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"content": part}, "finish_reason": nil},
				},
			})
		}
	}

	// Finish reason chunk.
	writeChunk(map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   model,
		"choices": []map[string]any{
			{"index": 0, "delta": map[string]any{}, "finish_reason": finishReason},
		},
	})

	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		writeChunk(map[string]any{
			"id":      id,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   model,
			"choices": []map[string]any{},
			"usage": map[string]int{
				"prompt_tokens":     promptTokens,
				"completion_tokens": completionTokens,
				"total_tokens":      totalTokens,
			},
		})
	}

	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func formatOpenAIToolCalls(calls []plannedToolCall) []map[string]any {
	out := make([]map[string]any, 0, len(calls))
	for _, tc := range calls {
		out = append(out, map[string]any{
			"id":   tc.ID,
			"type": "function",
			"function": map[string]string{
				"name":      tc.Name,
				"arguments": tc.Arguments,
			},
		})
	}
	return out
}

// --- OpenAI Embeddings -------------------------------------------------------

type embeddingsRequest struct {
	Model          string          `json:"model"`
	Input          json.RawMessage `json:"input"`
	Dimensions     *int            `json:"dimensions"`
	EncodingFormat string          `json:"encoding_format"`
}

func (s *Server) handleEmbeddings(w http.ResponseWriter, r *http.Request) {
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var req embeddingsRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = defaultEmbedModelID
	}

	dim := defaultEmbeddingDim
	if req.Dimensions != nil {
		if *req.Dimensions < 1 || *req.Dimensions > maxEmbeddingDim {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_dimensions",
				fmt.Sprintf("dimensions must be between 1 and %d", maxEmbeddingDim))
			return
		}
		dim = *req.Dimensions
	}

	inputs, err := parseEmbeddingInputs(req.Input)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_input", err.Error())
		return
	}

	snippet := ""
	if len(inputs) > 0 {
		snippet = truncateSnippet(inputs[0], 200)
	}

	if fault, triggered := s.matchFault(model, r.URL.Path); triggered {
		s.recordRequest(RequestRecord{
			Method:        r.Method,
			Path:          r.URL.Path,
			Model:         model,
			Stream:        false,
			Status:        fault.Status,
			PromptSnippet: snippet,
			Headers:       sanitizeHeaders(r.Header),
		})
		if fault.Status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeOpenAIError(w, fault.Status, fault.Type, fault.Code, fault.Message)
		return
	}

	data := make([]map[string]any, 0, len(inputs))
	totalPromptTokens := 0
	for idx, text := range inputs {
		totalPromptTokens += estimateTokens(text)
		data = append(data, map[string]any{
			"object":    "embedding",
			"index":     idx,
			"embedding": deterministicEmbedding(text, dim),
		})
	}

	s.recordRequest(RequestRecord{
		Method:        r.Method,
		Path:          r.URL.Path,
		Model:         model,
		Stream:        false,
		Status:        http.StatusOK,
		PromptSnippet: snippet,
		PromptTokens:  totalPromptTokens,
		TotalTokens:   totalPromptTokens,
		Headers:       sanitizeHeaders(r.Header),
	})

	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   data,
		"model":  model,
		"usage": map[string]int{
			"prompt_tokens": totalPromptTokens,
			"total_tokens":  totalPromptTokens,
		},
	})
}

func parseEmbeddingInputs(raw json.RawMessage) ([]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, fmt.Errorf("input is required")
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return []string{single}, nil
	}
	var multi []string
	if err := json.Unmarshal(raw, &multi); err == nil {
		if len(multi) == 0 {
			return nil, fmt.Errorf("input list must not be empty")
		}
		return multi, nil
	}
	var tokenLists [][]int
	if err := json.Unmarshal(raw, &tokenLists); err == nil && len(tokenLists) > 0 {
		out := make([]string, 0, len(tokenLists))
		for _, tl := range tokenLists {
			parts := make([]string, 0, len(tl))
			for _, tok := range tl {
				parts = append(parts, strconv.Itoa(tok))
			}
			out = append(out, strings.Join(parts, ","))
		}
		return out, nil
	}
	return nil, fmt.Errorf("input must be a string or array of strings")
}

// deterministicEmbedding generates a reproducible, unit-normalized SHA-256
// seeded vector of length dim.
func deterministicEmbedding(text string, dim int) []float64 {
	vec := make([]float64, dim)
	var sumSq float64
	blockIdx := 0
	for i := 0; i < dim; {
		h := sha256.New()
		_, _ = h.Write([]byte(text))
		_, _ = h.Write([]byte{0})
		var idxBuf [4]byte
		binary.BigEndian.PutUint32(idxBuf[:], uint32(blockIdx)) // #nosec G115 -- blockIdx is small non-negative counter
		_, _ = h.Write(idxBuf[:])
		sum := h.Sum(nil)
		blockIdx++
		for off := 0; off+4 <= len(sum) && i < dim; off += 4 {
			u := binary.BigEndian.Uint32(sum[off : off+4])
			// Map uint32 uniformly into [-1.0, 1.0].
			val := (float64(u)/float64(math.MaxUint32))*2.0 - 1.0
			vec[i] = val
			sumSq += val * val
			i++
		}
	}
	norm := math.Sqrt(sumSq)
	if norm == 0 {
		vec[0] = 1.0
		return vec
	}
	for i := range vec {
		vec[i] = vec[i] / norm
	}
	return vec
}

// --- Anthropic Messages API --------------------------------------------------

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    json.RawMessage    `json:"system"`
	Messages  []anthropicMessage `json:"messages"`
	Tools     []anthropicTool    `json:"tools"`
	Stream    bool               `json:"stream"`
}

type anthropicMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type anthropicTool struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var req anthropicRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeAnthropicError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON request body")
		return
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = defaultModelID
	}

	systemText := extractRawText(req.System)
	userTexts, toolResults := extractAnthropicConversation(req.Messages)
	lastUser := ""
	if len(userTexts) > 0 {
		lastUser = userTexts[len(userTexts)-1]
	}

	if fault, triggered := s.matchFault(model, r.URL.Path); triggered {
		s.recordRequest(RequestRecord{
			Method:        r.Method,
			Path:          r.URL.Path,
			Model:         model,
			Stream:        req.Stream,
			Status:        fault.Status,
			PromptSnippet: truncateSnippet(lastUser, 200),
			Headers:       sanitizeHeaders(r.Header),
		})
		if fault.Status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeAnthropicError(w, fault.Status, fault.Type, fault.Message)
		return
	}

	toolNames := make([]string, 0, len(req.Tools))
	for _, t := range req.Tools {
		if n := strings.TrimSpace(t.Name); n != "" {
			toolNames = append(toolNames, n)
		}
	}

	turn := s.planTurn(model, systemText, userTexts, toolResults, toolNames)
	inputTokens := estimateTokens(string(raw))
	outputTokens := estimateCompletionTokens(turn)

	emittedTools := make([]string, 0, len(turn.ToolCalls))
	for _, tc := range turn.ToolCalls {
		emittedTools = append(emittedTools, tc.Name)
	}

	s.recordRequest(RequestRecord{
		Method:           r.Method,
		Path:             r.URL.Path,
		Model:            model,
		Stream:           req.Stream,
		Status:           http.StatusOK,
		PromptSnippet:    truncateSnippet(lastUser, 200),
		ToolCalls:        emittedTools,
		PromptTokens:     inputTokens,
		CompletionTokens: outputTokens,
		TotalTokens:      inputTokens + outputTokens,
		Headers:          sanitizeHeaders(r.Header),
	})

	msgID := fmt.Sprintf("msg_%012d", s.seq.Add(1))
	stopReason := "end_turn"
	if len(turn.ToolCalls) > 0 {
		stopReason = "tool_use"
	}

	if !req.Stream {
		blocks := make([]map[string]any, 0, len(turn.ToolCalls)+1)
		if turn.Content != "" || len(turn.ToolCalls) == 0 {
			blocks = append(blocks, map[string]any{
				"type": "text",
				"text": turn.Content,
			})
		}
		for _, tc := range turn.ToolCalls {
			blocks = append(blocks, map[string]any{
				"type":  "tool_use",
				"id":    tc.ID,
				"name":  tc.Name,
				"input": tc.Input,
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":            msgID,
			"type":          "message",
			"role":          "assistant",
			"model":         model,
			"content":       blocks,
			"stop_reason":   stopReason,
			"stop_sequence": nil,
			"usage": map[string]int{
				"input_tokens":  inputTokens,
				"output_tokens": outputTokens,
			},
		})
		return
	}

	// Anthropic SSE stream.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	writeEvent := func(event string, payload map[string]any) {
		b, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		if flusher != nil {
			flusher.Flush()
		}
	}

	writeEvent("message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id":            msgID,
			"type":          "message",
			"role":          "assistant",
			"content":       []any{},
			"model":         model,
			"stop_reason":   nil,
			"stop_sequence": nil,
			"usage": map[string]int{
				"input_tokens":  inputTokens,
				"output_tokens": 0,
			},
		},
	})

	blockIdx := 0
	if turn.Content != "" || len(turn.ToolCalls) == 0 {
		writeEvent("content_block_start", map[string]any{
			"type":          "content_block_start",
			"index":         blockIdx,
			"content_block": map[string]any{"type": "text", "text": ""},
		})
		for _, part := range splitStreamChunks(turn.Content, 24) {
			writeEvent("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": blockIdx,
				"delta": map[string]any{"type": "text_delta", "text": part},
			})
		}
		writeEvent("content_block_stop", map[string]any{
			"type":  "content_block_stop",
			"index": blockIdx,
		})
		blockIdx++
	}

	for _, tc := range turn.ToolCalls {
		writeEvent("content_block_start", map[string]any{
			"type":  "content_block_start",
			"index": blockIdx,
			"content_block": map[string]any{
				"type":  "tool_use",
				"id":    tc.ID,
				"name":  tc.Name,
				"input": map[string]any{},
			},
		})
		for _, part := range splitStreamChunks(tc.Arguments, 32) {
			writeEvent("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": blockIdx,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": part},
			})
		}
		writeEvent("content_block_stop", map[string]any{
			"type":  "content_block_stop",
			"index": blockIdx,
		})
		blockIdx++
	}

	writeEvent("message_delta", map[string]any{
		"type": "message_delta",
		"delta": map[string]any{
			"stop_reason":   stopReason,
			"stop_sequence": nil,
		},
		"usage": map[string]int{
			"output_tokens": outputTokens,
		},
	})
	writeEvent("message_stop", map[string]any{
		"type": "message_stop",
	})
}

// --- Turn Planning & Deterministic Tool Calls --------------------------------

func (s *Server) planTurn(model, systemText string, userTexts, toolResults, offeredTools []string) plannedTurn {
	joinedUser := strings.Join(userTexts, "\n")
	lastUser := ""
	if len(userTexts) > 0 {
		lastUser = strings.TrimSpace(userTexts[len(userTexts)-1])
	}
	lowerUser := strings.ToLower(joinedUser)
	lowerAll := strings.ToLower(systemText + "\n" + joinedUser)

	// If tool results are already present, finish cleanly with a concise summary.
	if len(toolResults) > 0 {
		lastRes := truncateSnippet(strings.TrimSpace(toolResults[len(toolResults)-1]), 160)
		summary := fmt.Sprintf("Completed workspace actions using %d tool call result(s).", len(toolResults))
		if lastRes != "" {
			summary = fmt.Sprintf("%s Latest tool output: %s", summary, lastRes)
		}
		return plannedTurn{Content: summary}
	}

	// Deterministic JSON verdict for cross-model adversarial review prompts.
	if len(offeredTools) == 0 && strings.Contains(lowerAll, `"findings"`) && strings.Contains(lowerAll, `"passed"`) {
		return plannedTurn{
			Content: `{"passed":true,"summary":"Deterministic offline adversarial review passed with zero blocking findings.","findings":[]}`,
		}
	}

	// First turn with tools offered: check explicit E2E markers and engineering prompts.
	if len(offeredTools) > 0 {
		readTool := findOfferedTool(offeredTools, "read_file")
		writeTool := findOfferedTool(offeredTools, "write_file")
		listTool := findOfferedTool(offeredTools, "list_files")
		runTool := findOfferedTool(offeredTools, "run_command")

		var calls []plannedToolCall
		nextCallID := func(seed string) string {
			sum := sha256.Sum256([]byte(model + ":" + seed + ":" + strconv.Itoa(len(calls))))
			return "call_" + hex.EncodeToString(sum[:8])
		}
		addCall := func(name string, input map[string]any) {
			b, _ := json.Marshal(input)
			calls = append(calls, plannedToolCall{
				ID:        nextCallID(name + string(b)),
				Name:      name,
				Arguments: string(b),
				Input:     input,
			})
		}

		// Explicit scripted markers take highest priority.
		if m := reReadFileMarker.FindStringSubmatch(joinedUser); m != nil && readTool != "" {
			target := strings.TrimSpace(m[1])
			if target == "" {
				target = "README.md"
			}
			addCall(readTool, map[string]any{"path": target})
		}
		if m := reEditFileMarker.FindStringSubmatch(joinedUser); m != nil && writeTool != "" {
			target := strings.TrimSpace(m[1])
			if target == "" {
				target = "e2e-change.txt"
			}
			addCall(writeTool, map[string]any{
				"path":    target,
				"content": "Deterministic change generated by fake-llm.\n",
			})
			if strings.Contains(lowerAll, ".sortie/status") {
				addCall(writeTool, map[string]any{
					"path":    ".sortie/status",
					"content": "done\n",
				})
			}
		}
		if m := reRunCommandMarker.FindStringSubmatch(joinedUser); m != nil && runTool != "" {
			cmd := strings.TrimSpace(m[1])
			if cmd == "" {
				cmd = "go test ./..."
			}
			addCall(runTool, map[string]any{"command": cmd})
		}
		if len(calls) > 0 {
			return plannedTurn{ToolCalls: calls}
		}

		// Engineering story / workstream prompts (e.g. from ao-control dispatcher or demo-greeting).
		isEngineeringStory := strings.Contains(lowerAll, ".sortie/status") ||
			strings.Contains(lowerUser, "acceptance criteria") ||
			strings.Contains(lowerUser, "demo-greeting") ||
			strings.Contains(lowerUser, "add-greeting")
		if isEngineeringStory && writeTool != "" {
			if readTool != "" {
				addCall(readTool, map[string]any{"path": "README.md"})
			}
			targetFile := "ao-story-output.txt"
			targetContent := "Deterministic deliverable produced by fake-llm.\n"
			if runTag := reRunScopedID.FindString(joinedUser); runTag != "" {
				targetFile = fmt.Sprintf("ao-story-%s.txt", runTag)
				targetContent = fmt.Sprintf("Deterministic deliverable produced by fake-llm for %s.\n", runTag)
			} else if strings.Contains(lowerUser, "greeting") {
				targetFile = "greeting_note.md"
				targetContent = "# Personalized Greeting\n\nImplemented deterministic demo greeting output.\n"
			}
			addCall(writeTool, map[string]any{
				"path":    targetFile,
				"content": targetContent,
			})
			if strings.Contains(lowerAll, ".sortie/status") {
				addCall(writeTool, map[string]any{
					"path":    ".sortie/status",
					"content": "done\n",
				})
			}
			if runTool != "" && strings.Contains(lowerUser, "go test") {
				addCall(runTool, map[string]any{"command": "go test ./..."})
			}
			return plannedTurn{ToolCalls: calls}
		}

		// Interactive workspace inspection prompts when tools are available.
		switch {
		case readTool != "" && (strings.Contains(lowerUser, "readme") || strings.Contains(lowerUser, "read_file") || strings.Contains(lowerUser, "read file")):
			addCall(readTool, map[string]any{"path": "README.md"})
		case listTool != "" && (strings.Contains(lowerUser, "list files") || strings.Contains(lowerUser, "list_files")):
			addCall(listTool, map[string]any{"path": "."})
		case runTool != "" && (strings.Contains(lowerUser, "run tests") || strings.Contains(lowerUser, "go test")):
			addCall(runTool, map[string]any{"command": "go test ./..."})
		}
		if len(calls) > 0 {
			return plannedTurn{ToolCalls: calls}
		}
	}

	// Sensible, helpful deterministic conversational reply for interactive prompts.
	if lastUser == "" {
		return plannedTurn{
			Content: fmt.Sprintf("Ready to assist on model %s. Share a goal, file, or question to get started.", model),
		}
	}
	snippet := truncateSnippet(collapseLineWhitespace(lastUser), 120)
	return plannedTurn{
		Content: fmt.Sprintf("Understood (%s): %s. Let me know if you would like me to inspect workspace files, edit code, or run tests.", model, snippet),
	}
}

func findOfferedTool(offered []string, suffix string) string {
	for _, name := range offered {
		if name == suffix || strings.HasSuffix(name, "__"+suffix) {
			return name
		}
	}
	return ""
}

// --- Admin Endpoints ---------------------------------------------------------

func (s *Server) handleAdminRequests(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filterModel := strings.TrimSpace(q.Get("model"))
	filterPath := strings.TrimSpace(q.Get("path"))
	limit := 0
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		if n, err := strconv.Atoi(rawLimit); err == nil && n > 0 {
			limit = n
		}
	}

	s.mu.Lock()
	matched := make([]RequestRecord, 0, len(s.requests))
	for _, rec := range s.requests {
		if filterModel != "" && rec.Model != filterModel {
			continue
		}
		if filterPath != "" && rec.Path != filterPath {
			continue
		}
		matched = append(matched, rec)
	}
	s.mu.Unlock()

	if limit > 0 && len(matched) > limit {
		matched = matched[len(matched)-limit:]
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"requests": matched,
		"count":    len(matched),
	})
}

func (s *Server) handleAdminReset(w http.ResponseWriter, r *http.Request) {
	scope := strings.TrimSpace(r.URL.Query().Get("scope"))
	model := strings.TrimSpace(r.URL.Query().Get("model"))

	if r.Body != nil {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if err == nil && len(strings.TrimSpace(string(raw))) > 0 {
			var body struct {
				Scope string `json:"scope"`
				Model string `json:"model"`
			}
			if json.Unmarshal(raw, &body) == nil {
				if body.Scope != "" {
					scope = strings.TrimSpace(body.Scope)
				}
				if body.Model != "" {
					model = strings.TrimSpace(body.Model)
				}
			}
		}
	}
	if scope == "" {
		scope = "all"
	}

	s.mu.Lock()
	if scope == "all" || scope == "requests" {
		if model == "" {
			s.requests = nil
		} else {
			kept := s.requests[:0]
			for _, rec := range s.requests {
				if rec.Model != model {
					kept = append(kept, rec)
				}
			}
			s.requests = kept
		}
	}
	if scope == "all" || scope == "faults" {
		if model == "" {
			s.faults = nil
		} else {
			kept := s.faults[:0]
			for _, f := range s.faults {
				if f.Model != model {
					kept = append(kept, f)
				}
			}
			s.faults = kept
		}
	}
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"status": "reset",
		"scope":  scope,
		"model":  model,
	})
}

func (s *Server) handleAdminFaultList(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	rules := make([]FaultRule, len(s.faults))
	copy(rules, s.faults)
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"faults": rules})
}

func (s *Server) handleAdminFaultSet(w http.ResponseWriter, r *http.Request) {
	raw, ok := readBoundedBody(w, r)
	if !ok {
		return
	}
	var rule FaultRule
	if err := json.Unmarshal(raw, &rule); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid fault rule JSON")
		return
	}
	rule.Model = strings.TrimSpace(rule.Model)
	rule.Path = strings.TrimSpace(rule.Path)
	if rule.Status == 0 {
		rule.Status = http.StatusTooManyRequests
	}
	if rule.Status < 400 || rule.Status > 599 {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_status", "fault status must be 400-599")
		return
	}
	fillDefaultFaultMetadata(&rule)

	s.mu.Lock()
	replaced := false
	for i := range s.faults {
		if s.faults[i].Model == rule.Model && s.faults[i].Path == rule.Path {
			s.faults[i] = rule
			replaced = true
			break
		}
	}
	if !replaced {
		s.faults = append(s.faults, rule)
	}
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"status": "configured",
		"fault":  rule,
	})
}

func (s *Server) handleAdminFaultClear(w http.ResponseWriter, r *http.Request) {
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	s.mu.Lock()
	if model == "" {
		s.faults = nil
	} else {
		kept := s.faults[:0]
		for _, f := range s.faults {
			if f.Model != model {
				kept = append(kept, f)
			}
		}
		s.faults = kept
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"status": "cleared", "model": model})
}

// --- Fault Matching & Request Recording --------------------------------------

func (s *Server) matchFault(model, path string) (FaultRule, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < len(s.faults); i++ {
		f := s.faults[i]
		modelMatch := f.Model == "" || f.Model == "*" || f.Model == model
		pathMatch := f.Path == "" || f.Path == path
		if !modelMatch || !pathMatch {
			continue
		}
		if f.Remaining > 0 {
			f.Remaining--
			if f.Remaining == 0 {
				s.faults = append(s.faults[:i], s.faults[i+1:]...)
			} else {
				s.faults[i] = f
			}
		}
		return f, true
	}

	// Built-in deterministic fault aliases.
	switch {
	case model == faultPrimaryModel || strings.HasPrefix(model, faultPrimaryModel+":"):
		rule := FaultRule{Model: model, Status: http.StatusTooManyRequests}
		fillDefaultFaultMetadata(&rule)
		return rule, true
	case model == faultAuthModel || strings.HasPrefix(model, faultAuthModel+":"):
		rule := FaultRule{Model: model, Status: http.StatusUnauthorized}
		fillDefaultFaultMetadata(&rule)
		return rule, true
	default:
		return FaultRule{}, false
	}
}

func fillDefaultFaultMetadata(rule *FaultRule) {
	switch rule.Status {
	case http.StatusTooManyRequests:
		if rule.Type == "" {
			rule.Type = "rate_limit_error"
		}
		if rule.Code == "" {
			rule.Code = "rate_limit_exceeded"
		}
		if rule.Message == "" {
			rule.Message = "rate limit exceeded"
		}
	case http.StatusUnauthorized:
		if rule.Type == "" {
			rule.Type = "authentication_error"
		}
		if rule.Code == "" {
			rule.Code = "invalid_api_key"
		}
		if rule.Message == "" {
			rule.Message = "invalid authentication credentials"
		}
	default:
		if rule.Type == "" {
			rule.Type = "api_error"
		}
		if rule.Code == "" {
			rule.Code = "injected_fault"
		}
		if rule.Message == "" {
			rule.Message = fmt.Sprintf("injected HTTP %d fault", rule.Status)
		}
	}
}

func (s *Server) recordRequest(rec RequestRecord) {
	rec.ID = s.seq.Add(1)
	rec.Timestamp = s.nowFn().UTC().Format(time.RFC3339Nano)
	s.mu.Lock()
	if len(s.requests) >= maxRecordedRequests {
		s.requests = append(s.requests[1:], rec)
	} else {
		s.requests = append(s.requests, rec)
	}
	s.mu.Unlock()
}

// --- Helpers -----------------------------------------------------------------

func extractOpenAIConversation(msgs []openAIMessage) (userTexts []string, systemText string, toolResults []string) {
	var sysParts []string
	for _, m := range msgs {
		txt := extractRawText(m.Content)
		switch strings.ToLower(strings.TrimSpace(m.Role)) {
		case "system", "developer":
			if txt != "" {
				sysParts = append(sysParts, txt)
			}
		case "user":
			if txt != "" {
				userTexts = append(userTexts, txt)
			}
		case "tool":
			toolResults = append(toolResults, txt)
		}
	}
	return userTexts, strings.Join(sysParts, "\n"), toolResults
}

func extractAnthropicConversation(msgs []anthropicMessage) (userTexts []string, toolResults []string) {
	for _, m := range msgs {
		if strings.ToLower(strings.TrimSpace(m.Role)) != "user" {
			continue
		}
		// Check for structured content blocks containing tool_result entries.
		var blocks []struct {
			Type    string          `json:"type"`
			Text    string          `json:"text"`
			Content json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal(m.Content, &blocks); err == nil {
			for _, b := range blocks {
				switch b.Type {
				case "tool_result":
					toolResults = append(toolResults, extractRawText(b.Content))
				case "text":
					if b.Text != "" {
						userTexts = append(userTexts, b.Text)
					}
				}
			}
			continue
		}
		if txt := extractRawText(m.Content); txt != "" {
			userTexts = append(userTexts, txt)
		}
	}
	return userTexts, toolResults
}

func extractRawText(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &blocks); err == nil {
		parts := make([]string, 0, len(blocks))
		for _, b := range blocks {
			if b.Text != "" {
				parts = append(parts, b.Text)
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func sanitizeHeaders(h http.Header) map[string]string {
	if len(h) == 0 {
		return nil
	}
	out := make(map[string]string)
	for k, vals := range h {
		lk := strings.ToLower(k)
		if isSensitiveHeader(lk) {
			continue
		}
		if len(vals) > 0 {
			out[k] = vals[0]
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isSensitiveHeader(lowerName string) bool {
	for _, forbidden := range []string{"auth", "token", "secret", "key", "cookie", "credential", "password"} {
		if strings.Contains(lowerName, forbidden) {
			return true
		}
	}
	return false
}

func estimateTokens(text string) int {
	n := utf8.RuneCountInString(text) / 4
	if n < 8 {
		return 8
	}
	return n
}

func estimateCompletionTokens(turn plannedTurn) int {
	chars := utf8.RuneCountInString(turn.Content)
	for _, tc := range turn.ToolCalls {
		chars += utf8.RuneCountInString(tc.Name) + utf8.RuneCountInString(tc.Arguments)
	}
	n := chars / 4
	if n < 4 {
		return 4
	}
	return n
}

func splitStreamChunks(s string, maxRunes int) []string {
	if s == "" {
		return nil
	}
	runes := []rune(s)
	if maxRunes <= 0 || len(runes) <= maxRunes {
		return []string{s}
	}
	out := make([]string, 0, (len(runes)+maxRunes-1)/maxRunes)
	for i := 0; i < len(runes); i += maxRunes {
		end := min(i+maxRunes, len(runes))
		out = append(out, string(runes[i:end]))
	}
	return out
}

func truncateSnippet(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "..."
}

func collapseLineWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func readBoundedBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Body == nil {
		return nil, true
	}
	defer func() { _ = r.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "read_error", "failed to read request body")
		return nil, false
	}
	if len(raw) > maxRequestBodyBytes {
		writeOpenAIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "body_too_large", "request body exceeds limit")
		return nil, false
	}
	return raw, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeOpenAIError(w http.ResponseWriter, status int, errType, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    errType,
			"code":    code,
		},
	})
}

func writeAnthropicError(w http.ResponseWriter, status int, errType, msg string) {
	writeJSON(w, status, map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errType,
			"message": msg,
		},
	})
}

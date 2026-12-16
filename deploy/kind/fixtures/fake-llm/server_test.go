package main

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHealthzAndModels(t *testing.T) {
	srv := NewServer(nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var health map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&health); err != nil {
		t.Fatalf("decode healthz: %v", err)
	}
	if health["status"] != "ok" {
		t.Fatalf("health status = %q, want ok", health["status"])
	}

	mresp, err := http.Get(ts.URL + "/v1/models")
	if err != nil {
		t.Fatalf("GET /v1/models: %v", err)
	}
	defer func() { _ = mresp.Body.Close() }()
	if mresp.StatusCode != http.StatusOK {
		t.Fatalf("models status = %d, want 200", mresp.StatusCode)
	}
	var models struct {
		Object string `json:"object"`
		Data   []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(mresp.Body).Decode(&models); err != nil {
		t.Fatalf("decode models: %v", err)
	}
	wantIDs := map[string]bool{
		"dev-default":   false,
		"dev-fallback":  false,
		"fault-primary": false,
		"dev-embed":     false,
	}
	for _, m := range models.Data {
		if _, ok := wantIDs[m.ID]; ok {
			wantIDs[m.ID] = true
		}
	}
	for id, seen := range wantIDs {
		if !seen {
			t.Errorf("model %q missing from /v1/models", id)
		}
	}
}

func TestChatCompletionsNonStreamingAndStreaming(t *testing.T) {
	srv := NewServer(nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Non-streaming JSON
	body := `{"model":"dev-default","messages":[{"role":"user","content":"Hello interactive test"}],"stream":false}`
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST chat: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var parsed struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Model   string `json:"model"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		t.Fatalf("decode chat response: %v", err)
	}
	if parsed.Object != "chat.completion" || parsed.Model != "dev-default" {
		t.Fatalf("unexpected metadata: %+v", parsed)
	}
	if len(parsed.Choices) != 1 || parsed.Choices[0].FinishReason != "stop" {
		t.Fatalf("unexpected choices: %+v", parsed.Choices)
	}
	if !strings.Contains(parsed.Choices[0].Message.Content, "Hello interactive test") {
		t.Fatalf("content = %q, expected context reference", parsed.Choices[0].Message.Content)
	}
	if parsed.Usage.PromptTokens <= 0 || parsed.Usage.CompletionTokens <= 0 ||
		parsed.Usage.TotalTokens != parsed.Usage.PromptTokens+parsed.Usage.CompletionTokens {
		t.Fatalf("invalid usage: %+v", parsed.Usage)
	}

	// Streaming SSE with stream_options.include_usage
	streamBody := `{"model":"dev-default","messages":[{"role":"user","content":"Stream please"}],"stream":true,"stream_options":{"include_usage":true}}`
	sresp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatalf("POST stream chat: %v", err)
	}
	defer func() { _ = sresp.Body.Close() }()
	if ct := sresp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	var (
		assembled  strings.Builder
		sawDone    bool
		sawUsage   bool
		finishStop bool
	)
	sc := bufio.NewScanner(sresp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			sawDone = true
			continue
		}
		var chunk struct {
			Choices []struct {
				FinishReason *string `json:"finish_reason"`
				Delta        struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
				TotalTokens      int `json:"total_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("decode SSE chunk %q: %v", payload, err)
		}
		for _, ch := range chunk.Choices {
			assembled.WriteString(ch.Delta.Content)
			if ch.FinishReason != nil && *ch.FinishReason == "stop" {
				finishStop = true
			}
		}
		if chunk.Usage != nil && chunk.Usage.TotalTokens > 0 {
			sawUsage = true
		}
	}
	if !sawDone || !sawUsage || !finishStop {
		t.Fatalf("stream invariants failed: done=%v usage=%v stop=%v", sawDone, sawUsage, finishStop)
	}
	if !strings.Contains(assembled.String(), "Stream please") {
		t.Fatalf("assembled stream content = %q", assembled.String())
	}
}

func TestChatCompletionsMultiTurnToolCalls(t *testing.T) {
	srv := NewServer(nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	toolsJSON := `[
		{"type":"function","function":{"name":"sandbox__read_file","description":"Read file"}},
		{"type":"function","function":{"name":"sandbox__write_file","description":"Write file"}},
		{"type":"function","function":{"name":"sandbox__run_command","description":"Run command"}}
	]`

	// Turn 1: non-streaming tool call with [e2e:edit-file:hello.txt] + .sortie/status hint
	turn1Req := `{"model":"dev-default","messages":[{"role":"system","content":"Write .sortie/status when done."},{"role":"user","content":"[e2e:edit-file:hello.txt] please update"}],"tools":` + toolsJSON + `}`
	resp1, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(turn1Req))
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	defer func() { _ = resp1.Body.Close() }()
	var out1 struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				ToolCalls []struct {
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp1.Body).Decode(&out1); err != nil {
		t.Fatalf("decode turn 1: %v", err)
	}
	if len(out1.Choices) != 1 || out1.Choices[0].FinishReason != "tool_calls" {
		t.Fatalf("expected finish_reason=tool_calls, got %+v", out1.Choices)
	}
	tcs := out1.Choices[0].Message.ToolCalls
	if len(tcs) != 2 {
		t.Fatalf("expected 2 tool calls (hello.txt + .sortie/status), got %d: %+v", len(tcs), tcs)
	}
	if tcs[0].Function.Name != "sandbox__write_file" || !strings.Contains(tcs[0].Function.Arguments, `"hello.txt"`) {
		t.Fatalf("unexpected first tool call: %+v", tcs[0])
	}
	if tcs[1].Function.Name != "sandbox__write_file" || !strings.Contains(tcs[1].Function.Arguments, `".sortie/status"`) {
		t.Fatalf("unexpected second tool call: %+v", tcs[1])
	}

	// Turn 1 streaming tool calls
	streamTurn1Req := `{"model":"dev-default","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"[e2e:read-file:README.md]"}],"tools":` + toolsJSON + `}`
	sresp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(streamTurn1Req))
	if err != nil {
		t.Fatalf("stream turn 1: %v", err)
	}
	defer func() { _ = sresp.Body.Close() }()
	var toolName string
	var toolArgs strings.Builder
	var sawToolFinish bool
	sc := bufio.NewScanner(sresp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				FinishReason *string `json:"finish_reason"`
				Delta        struct {
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("decode stream tool chunk: %v", err)
		}
		for _, ch := range chunk.Choices {
			for _, tc := range ch.Delta.ToolCalls {
				if tc.Function.Name != "" {
					toolName = tc.Function.Name
				}
				toolArgs.WriteString(tc.Function.Arguments)
			}
			if ch.FinishReason != nil && *ch.FinishReason == "tool_calls" {
				sawToolFinish = true
			}
		}
	}
	if toolName != "sandbox__read_file" || !strings.Contains(toolArgs.String(), `"README.md"`) || !sawToolFinish {
		t.Fatalf("stream tool call mismatch: name=%q args=%q finish=%v", toolName, toolArgs.String(), sawToolFinish)
	}

	// Turn 2: after role=tool result, returns clean completion without more tool calls.
	turn2Req := `{"model":"dev-default","messages":[
		{"role":"user","content":"[e2e:edit-file:hello.txt]"},
		{"role":"assistant","content":""},
		{"role":"tool","tool_call_id":"` + tcs[0].ID + `","name":"sandbox__write_file","content":"wrote hello.txt"}
	],"tools":` + toolsJSON + `}`
	resp2, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(turn2Req))
	if err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	defer func() { _ = resp2.Body.Close() }()
	var out2 struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content   string `json:"content"`
				ToolCalls []any  `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&out2); err != nil {
		t.Fatalf("decode turn 2: %v", err)
	}
	if out2.Choices[0].FinishReason != "stop" || len(out2.Choices[0].Message.ToolCalls) != 0 {
		t.Fatalf("expected clean stop on turn 2, got %+v", out2.Choices[0])
	}
	if !strings.Contains(out2.Choices[0].Message.Content, "wrote hello.txt") {
		t.Fatalf("turn 2 content = %q", out2.Choices[0].Message.Content)
	}
}

func TestEmbeddingsDeterministicAndDimensions(t *testing.T) {
	srv := NewServer(nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Default 1536 dimensions, single string input
	resp, err := http.Post(ts.URL+"/v1/embeddings", "application/json", strings.NewReader(`{"model":"dev-embed","input":"hello world"}`))
	if err != nil {
		t.Fatalf("POST embeddings: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var e1 struct {
		Object string `json:"object"`
		Data   []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
		Usage struct {
			PromptTokens int `json:"prompt_tokens"`
			TotalTokens  int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&e1); err != nil {
		t.Fatalf("decode embeddings: %v", err)
	}
	if len(e1.Data) != 1 || len(e1.Data[0].Embedding) != 1536 {
		t.Fatalf("expected 1x1536 embedding, got %d items of len %d", len(e1.Data), len(e1.Data[0].Embedding))
	}
	var normSq float64
	for _, v := range e1.Data[0].Embedding {
		normSq += v * v
	}
	if math.Abs(math.Sqrt(normSq)-1.0) > 1e-6 {
		t.Fatalf("vector not unit normalized: norm=%f", math.Sqrt(normSq))
	}

	// Custom dimensions & array input, determinism + distinctness check
	reqBody := `{"model":"dev-embed","input":["alpha","beta","alpha"],"dimensions":64}`
	resp2, err := http.Post(ts.URL+"/v1/embeddings", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("POST embeddings batch: %v", err)
	}
	defer func() { _ = resp2.Body.Close() }()
	var e2 struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&e2); err != nil {
		t.Fatalf("decode batch embeddings: %v", err)
	}
	if len(e2.Data) != 3 {
		t.Fatalf("expected 3 embeddings, got %d", len(e2.Data))
	}
	for i, item := range e2.Data {
		if item.Index != i || len(item.Embedding) != 64 {
			t.Fatalf("item %d: idx=%d len=%d", i, item.Index, len(item.Embedding))
		}
	}
	for i := range 64 {
		if e2.Data[0].Embedding[i] != e2.Data[2].Embedding[i] {
			t.Fatalf("non-deterministic embedding at dim %d", i)
		}
	}
	same := true
	for i := range 64 {
		if e2.Data[0].Embedding[i] != e2.Data[1].Embedding[i] {
			same = false
			break
		}
	}
	if same {
		t.Fatalf("distinct inputs produced identical embeddings")
	}

	// Invalid dimensions rejected with 400
	badResp, err := http.Post(ts.URL+"/v1/embeddings", "application/json", strings.NewReader(`{"model":"dev-embed","input":"x","dimensions":0}`))
	if err != nil {
		t.Fatalf("POST invalid dims: %v", err)
	}
	defer func() { _ = badResp.Body.Close() }()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad dimensions status = %d, want 400", badResp.StatusCode)
	}
}

func TestAnthropicMessagesAndStreaming(t *testing.T) {
	srv := NewServer(nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Non-streaming JSON
	body := `{"model":"dev-default","max_tokens":256,"messages":[{"role":"user","content":"Hello Claude API"}]}`
	resp, err := http.Post(ts.URL+"/v1/messages", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST /v1/messages: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var msg struct {
		Type       string `json:"type"`
		Role       string `json:"role"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&msg); err != nil {
		t.Fatalf("decode anthropic response: %v", err)
	}
	if msg.Type != "message" || msg.StopReason != "end_turn" || len(msg.Content) == 0 {
		t.Fatalf("unexpected anthropic message: %+v", msg)
	}
	if msg.Usage.InputTokens <= 0 || msg.Usage.OutputTokens <= 0 {
		t.Fatalf("unexpected usage: %+v", msg.Usage)
	}

	// Streaming SSE
	streamBody := `{"model":"dev-default","max_tokens":256,"stream":true,"messages":[{"role":"user","content":"Stream anthropic"}]}`
	sresp, err := http.Post(ts.URL+"/v1/messages", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatalf("POST stream /v1/messages: %v", err)
	}
	defer func() { _ = sresp.Body.Close() }()
	raw, _ := io.ReadAll(sresp.Body)
	s := string(raw)
	for _, wantEvent := range []string{"event: message_start", "event: content_block_start", "event: content_block_delta", "event: content_block_stop", "event: message_delta", "event: message_stop"} {
		if !strings.Contains(s, wantEvent) {
			t.Errorf("missing SSE event %q in:\n%s", wantEvent, s)
		}
	}

	// Built-in fault-primary on Anthropic endpoint
	fresp, err := http.Post(ts.URL+"/v1/messages", "application/json", strings.NewReader(`{"model":"fault-primary","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("POST fault /v1/messages: %v", err)
	}
	defer func() { _ = fresp.Body.Close() }()
	if fresp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("fault-primary status = %d, want 429", fresp.StatusCode)
	}
}

func TestFaultInjectionAndAdminEndpoints(t *testing.T) {
	srv := NewServer(nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Built-in fault-primary -> 429
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(`{"model":"fault-primary","messages":[{"role":"user","content":"trigger 429"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer super-secret-token")
	req.Header.Set("X-Api-Key", "sk-secret-key")
	req.Header.Set("X-Trace-Id", "trace-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("fault-primary request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	var errBody struct {
		Error struct {
			Type string `json:"type"`
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&errBody); err != nil {
		t.Fatalf("decode 429 body: %v", err)
	}
	if errBody.Error.Type != "rate_limit_error" || errBody.Error.Code != "rate_limit_exceeded" {
		t.Fatalf("unexpected 429 body: %+v", errBody)
	}

	// Dynamic fault with remaining=1 returning 401
	fResp, err := http.Post(ts.URL+"/__admin/fault", "application/json", strings.NewReader(`{"model":"dev-default","status":401,"remaining":1}`))
	if err != nil {
		t.Fatalf("POST /__admin/fault: %v", err)
	}
	_ = fResp.Body.Close()
	if fResp.StatusCode != http.StatusOK {
		t.Fatalf("fault config status = %d, want 200", fResp.StatusCode)
	}

	// First call returns 401
	r1, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"dev-default","messages":[{"role":"user","content":"one"}]}`))
	if err != nil {
		t.Fatalf("r1: %v", err)
	}
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusUnauthorized {
		t.Fatalf("first injected fault status = %d, want 401", r1.StatusCode)
	}

	// Second call succeeds (remaining decremented to 0)
	r2, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"dev-default","messages":[{"role":"user","content":"two"}]}`))
	if err != nil {
		t.Fatalf("r2: %v", err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusOK {
		t.Fatalf("second call after 1-shot fault = %d, want 200", r2.StatusCode)
	}

	// Verify /__admin/requests strips Authorization & X-Api-Key while keeping safe headers
	logResp, err := http.Get(ts.URL + "/__admin/requests")
	if err != nil {
		t.Fatalf("GET /__admin/requests: %v", err)
	}
	defer func() { _ = logResp.Body.Close() }()
	rawLog, _ := io.ReadAll(logResp.Body)
	if strings.Contains(string(rawLog), "super-secret-token") || strings.Contains(string(rawLog), "sk-secret-key") {
		t.Fatalf("sensitive credential leaked into /__admin/requests: %s", string(rawLog))
	}
	var logDoc struct {
		Count    int             `json:"count"`
		Requests []RequestRecord `json:"requests"`
	}
	if err := json.Unmarshal(rawLog, &logDoc); err != nil {
		t.Fatalf("decode admin requests: %v", err)
	}
	if logDoc.Count != 3 {
		t.Fatalf("recorded count = %d, want 3", logDoc.Count)
	}
	if logDoc.Requests[0].Headers["X-Trace-Id"] != "trace-123" {
		t.Fatalf("expected safe header X-Trace-Id preserved, got %+v", logDoc.Requests[0].Headers)
	}

	// Scoped reset by model
	resetResp, err := http.Post(ts.URL+"/__admin/reset?model=fault-primary", "application/json", nil)
	if err != nil {
		t.Fatalf("POST scoped reset: %v", err)
	}
	_ = resetResp.Body.Close()
	afterScoped, _ := http.Get(ts.URL + "/__admin/requests")
	var scopedDoc struct {
		Count int `json:"count"`
	}
	_ = json.NewDecoder(afterScoped.Body).Decode(&scopedDoc)
	_ = afterScoped.Body.Close()
	if scopedDoc.Count != 2 {
		t.Fatalf("count after scoped reset = %d, want 2", scopedDoc.Count)
	}

	// Full reset
	fullReset, err := http.Post(ts.URL+"/__admin/reset", "application/json", nil)
	if err != nil {
		t.Fatalf("POST full reset: %v", err)
	}
	_ = fullReset.Body.Close()
	afterFull, _ := http.Get(ts.URL + "/__admin/requests")
	var fullDoc struct {
		Count int `json:"count"`
	}
	_ = json.NewDecoder(afterFull.Body).Decode(&fullDoc)
	_ = afterFull.Body.Close()
	if fullDoc.Count != 0 {
		t.Fatalf("count after full reset = %d, want 0", fullDoc.Count)
	}
}

func TestTLSDevCAHandshakeAndConcurrentRace(t *testing.T) {
	caCert, leafTLS := generateTestCerts(t)
	srv := NewServer(nil)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tlsLn := tls.NewListener(ln, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{leafTLS},
	})
	httpSrv := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = httpSrv.Serve(tlsLn) }()
	defer func() { _ = httpSrv.Close() }()

	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				ServerName: "fake-llm.localhost",
				MinVersion: tls.VersionTLS12,
			},
		},
	}

	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := bytes.NewBufferString(`{"model":"dev-default","messages":[{"role":"user","content":"concurrent turn"}]}`)
			if idx%3 == 0 {
				payload = bytes.NewBufferString(`{"model":"dev-default","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"stream"}]}`)
			}
			resp, err := client.Post("https://"+ln.Addr().String()+"/v1/chat/completions", "application/json", payload)
			if err != nil {
				t.Errorf("worker %d POST failed: %v", idx, err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("worker %d status = %d, want 200", idx, resp.StatusCode)
			}
		}(i)
	}
	wg.Wait()
	client.CloseIdleConnections()
}

func generateTestCerts(t *testing.T) (*x509.Certificate, tls.Certificate) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Dev Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "fake-llm.localhost"},
		DNSNames:     []string{"fake-llm", "fake-llm.localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load x509 keypair: %v", err)
	}
	return caCert, tlsCert
}

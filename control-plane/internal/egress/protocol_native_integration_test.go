package egress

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
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// startCATLSServer launches an HTTPS httptest server whose leaf certificate is
// signed by ca for 127.0.0.1 so cp-egress's directTransport verifies TLS cleanly.
func startCATLSServer(t *testing.T, ca *testCA, h http.Handler) *httptest.Server {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func mintGrant(sortie *fakeSortie, token string, grant Grant) string {
	if strings.TrimSpace(grant.TenantID) == "" {
		grant.TenantID = "tenant-test"
	}
	sortie.mu.Lock()
	sortie.grants[token] = grant
	sortie.mu.Unlock()
	return token
}

// TestProtocolNativeMultiProviderPassthroughAndTelemetry proves the core
// scenario end to end under -race:
//   - Anthropic Messages streaming via unmodified nono (preserves cache_control,
//     thinking budget, anthropic-version/beta headers, x-api-key session token stripped).
//   - OpenAI Responses streaming via OpenBao-backed oauth-refresh with reactive
//     401 refresh + OpenBao writeback, billing_mode="subscription" (cost_usd=null).
//   - Bedrock ConverseStream binary EventStream via Go-stdlib AWS SigV4 with
//     server-side SigV4 verification, preserving cachePoint + extended thinking,
//     extracting wire-observed EventStream usage.
//   - OpenAI Chat local via direct transport, billing_mode="local" (cost_usd=null).
//   - OpenObserve OTLP spans & metrics carry principal, delegated_by, session.mode,
//     session.id, billing_mode, wire-observed tokens, and cost_usd (omitted for
//     subscription/local), with zero credential leakage anywhere.
func TestProtocolNativeMultiProviderPassthroughAndTelemetry(t *testing.T) {
	const (
		realNonoKey     = "sk-ant-real-key-never-exposed"
		awsAccessKey    = "ASIABEDROCKTESTKEY"
		awsSecretKey    = "aws-secret-key-never-exposed"
		awsSessionToken = "aws-sts-session-token-never-exposed"
		oauthInitialAT  = "oauth-at-stale-never-exposed"
		oauthFreshAT    = "oauth-at-fresh-never-exposed"
		oauthInitialRT  = "oauth-rt-initial-never-exposed"
		oauthRotatedRT  = "oauth-rt-rotated-never-exposed"
		baoSecretToken  = "s.openbao-token-never-exposed"
	)

	now := time.Date(2026, 12, 12, 15, 30, 0, 0, time.UTC)
	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	sortie := newFakeSortie(t)
	collectorURL, collected := newOTLPCollector(t)

	// 1. Anthropic Messages upstream behind unmodified nono.
	var anthropicSaw map[string]any
	var anthropicHeaders http.Header
	nono := startMockLLMNono(t, ca, realNonoKey, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/messages":
			anthropicHeaders = r.Header.Clone()
			dec := json.NewDecoder(r.Body)
			dec.UseNumber()
			_ = dec.Decode(&anthropicSaw)
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-sonnet-4-20250514\",\"usage\":{\"input_tokens\":1000,\"cache_creation_input_tokens\":400,\"cache_read_input_tokens\":600,\"output_tokens\":1}}}\n\n")
			fl.Flush()
			_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"analyzing...\"}}\n\n")
			fl.Flush()
			_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"done\"}}\n\n")
			fl.Flush()
			_, _ = io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":250}}\n\n")
			fl.Flush()
			_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		case strings.HasPrefix(r.URL.Path, "/model/") && strings.HasSuffix(r.URL.Path, "/converse"):
			// Bedrock API-key path via nono!
			if r.Header.Get("Authorization") != "Bearer "+realNonoKey {
				http.Error(w, "missing bedrock api key", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"output":{"message":{"role":"assistant","content":[{"text":"bedrock-api-key-ok"}]}},"stopReason":"end_turn","usage":{"inputTokens":100,"outputTokens":40,"totalTokens":140}}`)
		default:
			http.Error(w, "unexpected nono path "+r.URL.Path, http.StatusNotFound)
		}
	}))

	// 2. OpenAI Responses upstream over TLS using OpenBao-backed OAuth refresh
	//    (rejects initial stale token with 401 once, accepts refreshed token).
	var responsesSaw map[string]any
	var responsesAttempts atomic.Int64
	responsesSrv := startCATLSServer(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" {
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
			return
		}
		responsesAttempts.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+oauthFreshAT {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"token revoked"}`)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&responsesSaw)
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = io.WriteString(w, "event: response.reasoning_summary_text.delta\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"plan\"}\n\n")
		fl.Flush()
		_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\n")
		fl.Flush()
		_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-5-codex\",\"usage\":{\"input_tokens\":500,\"input_tokens_details\":{\"cached_tokens\":200},\"output_tokens\":100}}}\n\n")
	}))

	// OpenBao KV + OAuth token endpoint for oauth-refresh.
	oauthTokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(b))
		if vals.Get("grant_type") != "refresh_token" || vals.Get("refresh_token") != oauthInitialRT {
			http.Error(w, "invalid_grant", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  oauthFreshAT,
			"refresh_token": oauthRotatedRT,
			"expires_in":    3600,
		})
	}))
	defer oauthTokenSrv.Close()

	bao := newFakeOpenBaoKV(t, baoSecretToken, map[string]any{
		"access_token":  oauthInitialAT,
		"refresh_token": oauthInitialRT,
		"expires_at":    now.Add(time.Hour).Format(time.RFC3339),
		"client_id":     "pi-sub-client",
		"token_url":     oauthTokenSrv.URL + "/oauth/token",
	})
	baoTokenFile := writeSecret(t, "bao-token", baoSecretToken)

	// 3. Amazon Bedrock ConverseStream upstream over TLS with full server-side
	//    AWS SigV4 signature verification!
	var bedrockSawBody []byte
	var bedrockSawEscapedPath string
	var bedrockSawSigV4OK atomic.Bool
	bedrockCreds := AWSCredentials{
		AccessKeyID:     awsAccessKey,
		SecretAccessKey: secret.New(awsSecretKey),
		SessionToken:    secret.New(awsSessionToken),
		Expiration:      now.Add(time.Hour),
	}
	bedrockCredFile := filepath.Join(t.TempDir(), "bedrock-creds.json")
	credJSON, _ := json.Marshal(map[string]string{
		"access_key_id":     bedrockCreds.AccessKeyID,
		"secret_access_key": bedrockCreds.SecretAccessKey.Expose(),
		"session_token":     bedrockCreds.SessionToken.Expose(),
		"expiration":        bedrockCreds.Expiration.Format(time.RFC3339),
	})
	if err := os.WriteFile(bedrockCredFile, credJSON, 0o600); err != nil {
		t.Fatal(err)
	}

	bedrockSrv := startCATLSServer(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bedrockSawBody = body
		bedrockSawEscapedPath = r.URL.EscapedPath()

		// Re-sign incoming request with expected credentials & timestamp to verify SigV4!
		amzDate := r.Header.Get("X-Amz-Date")
		parsedTime, err := time.Parse("20060102T150405Z", amzDate)
		if err != nil {
			http.Error(w, "bad X-Amz-Date", http.StatusForbidden)
			return
		}
		verifyReq := r.Clone(r.Context())
		verifyReq.URL.Scheme = "https"
		verifyReq.URL.Host = r.Host
		verifyReq.Header = r.Header.Clone()
		if err := SignAWSV4(verifyReq, body, bedrockCreds, "us-east-1", "bedrock", parsedTime); err != nil {
			http.Error(w, "sign error", http.StatusInternalServerError)
			return
		}
		if r.Header.Get("Authorization") != verifyReq.Header.Get("Authorization") {
			http.Error(w, fmt.Sprintf("sigv4 mismatch:\ngot:  %s\nwant: %s", r.Header.Get("Authorization"), verifyReq.Header.Get("Authorization")), http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Amz-Security-Token") != awsSessionToken {
			http.Error(w, "missing sts security token", http.StatusForbidden)
			return
		}
		bedrockSawSigV4OK.Store(true)

		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		fl := w.(http.Flusher)
		frames := [][]byte{
			mustBedrockEventFrame(t, "messageStart", `{"role":"assistant"}`),
			mustBedrockEventFrame(t, "contentBlockDelta", `{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"extended bedrock reasoning"}}}`),
			mustBedrockEventFrame(t, "contentBlockDelta", `{"contentBlockIndex":1,"delta":{"text":"bedrock stream ok"}}`),
			mustBedrockEventFrame(t, "messageStop", `{"stopReason":"end_turn"}`),
			mustBedrockEventFrame(t, "metadata", `{"usage":{"inputTokens":2000,"outputTokens":500,"totalTokens":3500,"cacheReadInputTokens":800,"cacheWriteInputTokens":200},"metrics":{"latencyMs":215}}`),
		}
		for _, f := range frames {
			_, _ = w.Write(f)
			fl.Flush()
		}
	}))

	// 4. Local OpenAI-chat upstream (billing_mode: local).
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
			return
		}
		gatewayStreamHandler("qwen3-coder", "300", "100")(w, r)
	}))
	defer localSrv.Close()

	cfgJSON := `{
	  "backends": {
	    "anthropic": {
	      "base_url": "https://api.anthropic.com/v1",
	      "protocol": "anthropic-messages",
	      "transport": "nono",
	      "billing_mode": "api"
	    },
	    "openai-sub": {
	      "base_url": "` + responsesSrv.URL + `/v1",
	      "protocol": "openai-responses",
	      "transport": "oauth-refresh",
	      "billing_mode": "subscription",
	      "account": "alice-sub",
	      "subscription_window": "5h",
	      "oauth": {
	        "openbao_addr": "` + bao.srv.URL + `",
	        "openbao_token_file": "` + baoTokenFile + `",
	        "openbao_secret_path": "secret/data/llm/openai-sub",
	        "allow_http_openbao": true,
	        "allow_http_token_url": true
	      }
	    },
	    "bedrock-iam": {
	      "base_url": "` + bedrockSrv.URL + `",
	      "protocol": "bedrock-converse",
	      "transport": "aws-sigv4",
	      "billing_mode": "api",
	      "sigv4": {
	        "region": "us-east-1",
	        "service": "bedrock",
	        "credentials_file": "` + bedrockCredFile + `"
	      }
	    },
	    "bedrock-apikey": {
	      "base_url": "https://bedrock-runtime.us-east-1.amazonaws.com",
	      "protocol": "bedrock-converse",
	      "transport": "nono",
	      "billing_mode": "api"
	    },
	    "local-chat": {
	      "base_url": "` + localSrv.URL + `/v1",
	      "protocol": "openai-chat",
	      "transport": "direct",
	      "allow_http": true,
	      "billing_mode": "local"
	    }
	  },
	  "aliases": {
	    "claude": [
	      {"backend": "anthropic", "model": "claude-sonnet-4-20250514"},
	      {"backend": "bedrock-iam", "model": "us.anthropic.claude-sonnet-4-20250514-v1:0"}
	    ],
	    "bedrock-key": [
	      {"backend": "bedrock-apikey", "model": "us.anthropic.claude-sonnet-4-20250514-v1:0"}
	    ],
	    "codex": [
	      {"backend": "openai-sub", "model": "gpt-5-codex"}
	    ],
	    "local": [
	      {"backend": "local-chat", "model": "qwen3-coder"}
	    ]
	  }
	}`
	gwCfg := mustParseGateway(t, cfgJSON)
	pricingFile := writePricing(t, `{
	  "version": "proto-native-v1",
	  "default": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0, "cache_read_per_mtok": 0.30, "cache_write_per_mtok": 3.75},
	  "models": {
	    "claude-sonnet-4": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0, "cache_read_per_mtok": 0.30, "cache_write_per_mtok": 3.75},
	    "qwen3-coder": {"billing_mode": "local"}
	  }
	}`)

	logBuf := &syncBuffer{}
	g, err := New(Config{
		ControlPlane:       sortie.URL,
		ControlTokenFile:   writeSecret(t, "control-token", controlToken),
		Nono:               nono.addr,
		NonoPassFile:       writeSecret(t, "nono-pass", nono.pass),
		AllowSessionTokens: true,
		LLMMetering: &LLMMetering{
			CACert:       certFile,
			CAKey:        keyFile,
			PricingFile:  pricingFile,
			OTLPEndpoint: collectorURL,
			DeployEnv:    "prod",
			Gateway:      gwCfg,
			Now:          func() time.Time { return now },
		},
	}, slog.New(slog.NewTextHandler(logBuf, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	gateSrv := httptest.NewServer(g)
	t.Cleanup(gateSrv.Close)

	// Mint verified interactive session token (pi-http carries only this token,
	// never any real provider API key, AWS key, or OAuth token).
	sessToken := mintGrant(sortie, "sess-tok-alice-1", Grant{
		Flow:        SessionFlow,
		Attempt:     1,
		Principal:   "alice@example.com",
		DelegatedBy: "workstream-steward",
		SessionID:   "sess-interactive-1",
		SessionMode: "interactive",
	})

	// A. Anthropic Messages streaming via /v1/llm/v1/messages authenticated with
	//    Anthropic SDK's x-api-key header carrying ONLY the session token.
	antBody := `{
	  "model": "claude",
	  "max_tokens": 2048,
	  "stream": true,
	  "thinking": {"type": "enabled", "budget_tokens": 16000},
	  "system": [{"type": "text", "text": "System prompt", "cache_control": {"type": "ephemeral"}}],
	  "messages": [{"role": "user", "content": "Review the architecture"}]
	}`
	antReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+GatewayAnthropicMessagesV1Path, strings.NewReader(antBody))
	antReq.Header.Set("Content-Type", "application/json")
	antReq.Header.Set("X-Api-Key", sessToken)
	antReq.Header.Set("Anthropic-Version", "2023-06-01")
	antReq.Header.Set("Anthropic-Beta", "prompt-caching-2024-07-31,interleaved-thinking-2025-05-14")
	antResp, err := http.DefaultClient.Do(antReq)
	if err != nil {
		t.Fatal(err)
	}
	antRaw, _ := io.ReadAll(antResp.Body)
	_ = antResp.Body.Close()
	if antResp.StatusCode != http.StatusOK {
		t.Fatalf("Anthropic Messages status = %d, body = %s", antResp.StatusCode, antRaw)
	}
	if !strings.Contains(string(antRaw), "thinking_delta") {
		t.Fatalf("Anthropic response lost thinking_delta: %s", antRaw)
	}
	if anthropicSaw["model"] != "claude-sonnet-4-20250514" {
		t.Fatalf("Anthropic upstream model = %v", anthropicSaw["model"])
	}
	thinkingObj, _ := anthropicSaw["thinking"].(map[string]any)
	if thinkingObj["type"] != "enabled" || fmt.Sprint(thinkingObj["budget_tokens"]) != "16000" {
		t.Fatalf("Anthropic extended thinking lost/corrupted: %#v", anthropicSaw["thinking"])
	}
	if anthropicHeaders.Get("X-Api-Key") != realNonoKey {
		t.Fatalf("Anthropic upstream x-api-key = %q, want nono-injected key", anthropicHeaders.Get("X-Api-Key"))
	}
	if anthropicHeaders.Get("Anthropic-Beta") != "prompt-caching-2024-07-31,interleaved-thinking-2025-05-14" {
		t.Fatalf("Anthropic-Beta header lost: %q", anthropicHeaders.Get("Anthropic-Beta"))
	}
	if _, hasStreamOpts := anthropicSaw["stream_options"]; hasStreamOpts {
		t.Fatalf("gateway must not inject stream_options on anthropic-messages: %#v", anthropicSaw)
	}

	// B. OpenAI Responses streaming via OpenBao-backed OAuth refresh (with
	//    reactive 401 refresh + OpenBao writeback, billing_mode="subscription").
	respBody := `{
	  "model": "codex",
	  "stream": true,
	  "prompt_cache_key": "repo-main-v1",
	  "reasoning": {"effort": "high", "summary": "detailed"},
	  "input": "Design the schema"
	}`
	respReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+GatewayResponsesPath, strings.NewReader(respBody))
	respReq.Header.Set("Content-Type", "application/json")
	respReq.Header.Set("Authorization", "Bearer "+sessToken)
	respReply, err := http.DefaultClient.Do(respReq)
	if err != nil {
		t.Fatal(err)
	}
	respRaw, _ := io.ReadAll(respReply.Body)
	_ = respReply.Body.Close()
	if respReply.StatusCode != http.StatusOK {
		t.Fatalf("OpenAI Responses status = %d, body = %s", respReply.StatusCode, respRaw)
	}
	if responsesAttempts.Load() != 2 {
		t.Fatalf("OpenAI Responses attempts = %d, want 2 (401 trigger + refreshed retry)", responsesAttempts.Load())
	}
	if bao.writes.Load() != 1 {
		t.Fatalf("OpenBao writeback count = %d, want 1", bao.writes.Load())
	}
	if responsesSaw["model"] != "gpt-5-codex" || responsesSaw["prompt_cache_key"] != "repo-main-v1" {
		t.Fatalf("OpenAI Responses upstream body lost native fields: %#v", responsesSaw)
	}
	if !strings.Contains(string(respRaw), "response.reasoning_summary_text.delta") {
		t.Fatalf("OpenAI Responses stream lost reasoning summary delta: %s", respRaw)
	}

	// C. Amazon Bedrock ConverseStream via Go-stdlib AWS SigV4 (using the same
	//    multi-protocol "claude" alias — routes directly to bedrock-iam!).
	bedrockBody := `{"system":[{"text":"You are helpful"},{"cachePoint":{"type":"default"}}],"messages":[{"role":"user","content":[{"text":"Explain EventStream"}]}],"additionalModelRequestFields":{"thinking":{"type":"enabled","budget_tokens":8192}}}`
	brReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+"/v1/llm/model/claude/converse-stream", strings.NewReader(bedrockBody))
	brReq.Header.Set("Content-Type", "application/json")
	brReq.Header.Set("Authorization", "Bearer "+sessToken)
	brResp, err := http.DefaultClient.Do(brReq)
	if err != nil {
		t.Fatal(err)
	}
	brRaw, _ := io.ReadAll(brResp.Body)
	_ = brResp.Body.Close()
	if brResp.StatusCode != http.StatusOK {
		t.Fatalf("Bedrock ConverseStream status = %d, body = %s", brResp.StatusCode, brRaw)
	}
	if !bedrockSawSigV4OK.Load() {
		t.Fatal("Bedrock upstream did not validate SigV4 signature")
	}
	if bedrockSawEscapedPath != "/model/us.anthropic.claude-sonnet-4-20250514-v1%3A0/converse-stream" {
		t.Fatalf("Bedrock upstream escaped path = %q", bedrockSawEscapedPath)
	}
	if string(bedrockSawBody) != bedrockBody {
		t.Fatalf("Bedrock body modified:\ngot:  %s\nwant: %s", bedrockSawBody, bedrockBody)
	}
	// Verify client received valid EventStream binary frames unmodified.
	clientUsage, _ := parseEventStreamUsage(bytes.NewReader(brRaw))
	if clientUsage.InputTokens != 2000 || clientUsage.OutputTokens != 500 || clientUsage.CacheReadTokens != 800 || clientUsage.CacheWriteTokens != 200 {
		t.Fatalf("client EventStream frames usage = %+v", clientUsage)
	}

	// D. Bedrock Converse (non-streaming) via unmodified nono (Bedrock API key).
	brKeyReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+"/v1/llm/bedrock/model/bedrock-key/converse", strings.NewReader(`{"messages":[{"role":"user","content":[{"text":"ping"}]}]}`))
	brKeyReq.Header.Set("Content-Type", "application/json")
	brKeyReq.Header.Set("X-Session-Token", sessToken)
	brKeyResp, err := http.DefaultClient.Do(brKeyReq)
	if err != nil {
		t.Fatal(err)
	}
	brKeyRaw, _ := io.ReadAll(brKeyResp.Body)
	_ = brKeyResp.Body.Close()
	if brKeyResp.StatusCode != http.StatusOK || !strings.Contains(string(brKeyRaw), "bedrock-api-key-ok") {
		t.Fatalf("Bedrock API key converse = %d %s", brKeyResp.StatusCode, brKeyRaw)
	}

	// E. Local OpenAI-chat streaming (billing_mode="local").
	localReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+GatewayChatPath, strings.NewReader(`{"model":"local","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	localReq.Header.Set("Content-Type", "application/json")
	localReq.Header.Set("Authorization", "Bearer "+sessToken)
	localResp, err := http.DefaultClient.Do(localReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(localResp.Body)
	_ = localResp.Body.Close()
	if localResp.StatusCode != http.StatusOK {
		t.Fatalf("Local chat status = %d", localResp.StatusCode)
	}

	// F. Protocol mismatch fails closed without flattening: sending /chat/completions
	//    to "claude" (only anthropic-messages + bedrock-converse targets) returns 400.
	mismatchReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+GatewayChatPath, strings.NewReader(`{"model":"claude","messages":[{"role":"user","content":"no flatten"}]}`))
	mismatchReq.Header.Set("Content-Type", "application/json")
	mismatchReq.Header.Set("Authorization", "Bearer "+sessToken)
	mismatchResp, err := http.DefaultClient.Do(mismatchReq)
	if err != nil {
		t.Fatal(err)
	}
	mismatchRaw, _ := io.ReadAll(mismatchResp.Body)
	_ = mismatchResp.Body.Close()
	if mismatchResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(mismatchRaw), "unsupported_capability") {
		t.Fatalf("protocol mismatch = %d %s, want 400 unsupported_capability", mismatchResp.StatusCode, mismatchRaw)
	}

	// G. Session token must be refused on blind CONNECT tunnels.
	conn, err := net.Dial("tcp", strings.TrimPrefix(gateSrv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, _ = fmt.Fprintf(conn, "CONNECT api.anthropic.com:443 HTTP/1.1\r\nHost: api.anthropic.com:443\r\nProxy-Authorization: Bearer %s\r\n\r\n", sessToken)
	connectResp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	_ = connectResp.Body.Close()
	if connectResp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("CONNECT with session token = %d, want 407", connectResp.StatusCode)
	}

	// H. Inspect GET /v1/usage filtered by principal & session_id.
	usageReq, _ := http.NewRequest(http.MethodGet, gateSrv.URL+UsagePath+"?tenant_id=tenant-test&principal=alice@example.com&session_id=sess-interactive-1", nil)
	usageReq.Header.Set("Authorization", "Bearer "+controlToken)
	usageResp, err := http.DefaultClient.Do(usageReq)
	if err != nil {
		t.Fatal(err)
	}
	usageBytes, _ := io.ReadAll(usageResp.Body)
	_ = usageResp.Body.Close()
	if usageResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/usage = %d %s", usageResp.StatusCode, usageBytes)
	}
	var snap UsageSnapshot
	if err := json.Unmarshal(usageBytes, &snap); err != nil {
		t.Fatal(err)
	}
	pUsage, ok := snap.Principals["alice@example.com"]
	if !ok {
		t.Fatalf("missing principal usage in snapshot: %+v", snap)
	}
	sUsage, ok := snap.Sessions["sess-interactive-1"]
	if !ok {
		t.Fatalf("missing session usage in snapshot: %+v", snap)
	}
	// Total tokens across all 5 calls:
	// Anthropic: 1000+250+600+400 = 2250
	// OpenAI Responses (sub): 300+100+200 = 600
	// Bedrock SigV4 (api): 2000+500+800+200 = 3500
	// Bedrock API key (api): 100+40 = 140
	// Local chat (local): 300+100 = 400
	// Sum = 6890 tokens!
	if pUsage.TotalTokens != 6890 || sUsage.TotalTokens != 6890 {
		t.Fatalf("tokens principal=%d session=%d, want 6890", pUsage.TotalTokens, sUsage.TotalTokens)
	}
	// API USD cost only (subscription + local contribute NULL, never $0):
	// Anthropic: (1000*3 + 250*15 + 600*0.30 + 400*3.75)/1e6 = (3000+3750+180+1500)/1e6 = 0.00843
	// Bedrock SigV4: (2000*3 + 500*15 + 800*0.30 + 200*3.75)/1e6 = (6000+7500+240+750)/1e6 = 0.01449
	// Bedrock API key: (100*3 + 40*15)/1e6 = 900/1e6 = 0.00090
	// Total API USD = 0.02382
	const wantUSD = 0.02382
	if pUsage.CostUSD == nil || math.Abs(*pUsage.CostUSD-wantUSD) > 1e-9 {
		t.Fatalf("principal cost_usd = %v, want %f", pUsage.CostUSD, wantUSD)
	}
	if snap.BillingModes["subscription"].CostUSD != nil || snap.BillingModes["local"].CostUSD != nil {
		t.Fatalf("subscription/local billing_modes must have nil CostUSD: %+v", snap.BillingModes)
	}

	// I. Verify OpenObserve OTLP spans and metrics!
	g.Close()
	allOTLP := collected.all()
	for _, secret := range []string{realNonoKey, awsSecretKey, awsSessionToken, oauthInitialAT, oauthFreshAT, oauthInitialRT, oauthRotatedRT, baoSecretToken} {
		if strings.Contains(allOTLP, secret) || strings.Contains(logBuf.String(), secret) || strings.Contains(string(usageBytes), secret) {
			t.Fatalf("credential leaked %q", secret)
		}
	}
	// Verify all 4 protocols + auth modes + principal/delegated_by/session.mode tags appear in OTLP.
	for _, wants := range [][]string{
		{"anthropic-messages", `"nono"`, `"api"`, `"alice@example.com"`, `"workstream-steward"`, `"session.mode"`, `"interactive"`, `"egress.llm.cost.usd"`},
		{"openai-responses", `"oauth-refresh"`, `"subscription"`, `"alice@example.com"`, `"workstream-steward"`, `"session.mode"`, `"interactive"`},
		{"bedrock-converse", `"aws-sigv4"`, `"api"`, `"alice@example.com"`, `"workstream-steward"`, `"session.mode"`, `"interactive"`, `"egress.llm.cost.usd"`},
		{"openai-chat", `"direct"`, `"local"`, `"alice@example.com"`, `"workstream-steward"`, `"session.mode"`, `"interactive"`},
	} {
		if !collected.hasOneWith(wants...) {
			t.Fatalf("OTLP missing payload with %v:\n%s", wants, allOTLP)
		}
	}
	// Verify subscription and local OTLP payloads NEVER emit egress.llm.cost.usd or cost_usd.
	collected.mu.Lock()
	allPayloads := append(append([]string(nil), collected.metrics...), collected.traces...)
	collected.mu.Unlock()
	for _, p := range allPayloads {
		if strings.Contains(p, `"subscription"`) || strings.Contains(p, `"local"`) {
			if strings.Contains(p, `"egress.llm.cost.usd"`) || strings.Contains(p, `"cost_usd"`) {
				t.Fatalf("subscription/local OTLP payload must omit cost_usd:\n%s", p)
			}
		}
		if strings.Contains(p, `"bedrock-converse"`) && strings.Contains(p, `"resourceSpans"`) {
			if !strings.Contains(p, `"cost_usd"`) {
				t.Fatalf("api trace span missing cost_usd:\n%s", p)
			}
		}
	}
}

// TestPerPrincipalAndPerSessionBudgetsFailClosed proves per-session and
// per-principal USD and token caps enforce fail-closed before dialing upstream,
// aggregate across multiple sessions of the same principal, isolate distinct
// principals, emit OTLP breach telemetry tagged with principal/delegated_by/
// session.mode, and honor operator overrides and restart persistence.
func TestPerPrincipalAndPerSessionBudgetsFailClosed(t *testing.T) {
	var upstreamHits atomic.Int64
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		gatewayStreamHandler("expensive-model", "500000", "0")(w, r)
	}))
	defer localSrv.Close()

	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	sortie := newFakeSortie(t)
	collectorURL, collected := newOTLPCollector(t)
	stateFile := filepath.Join(t.TempDir(), "quota-state.json")

	// Price expensive-model at $2.00/MTok input -> 500k tokens = $1.00 per call.
	pricingFile := writePricing(t, `{
	  "version": "budget-test",
	  "default": {"billing_mode": "api", "input_per_mtok": 2.0, "output_per_mtok": 2.0},
	  "models": {
	    "expensive-model": {"billing_mode": "api", "input_per_mtok": 2.0, "output_per_mtok": 2.0},
	    "sub-model": {"billing_mode": "subscription"}
	  }
	}`)
	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "api-local": {"base_url": "`+localSrv.URL+`/v1", "protocol": "openai-chat", "transport": "direct", "allow_http": true, "billing_mode": "api"},
	    "sub-local": {"base_url": "`+localSrv.URL+`/v1", "protocol": "openai-chat", "transport": "direct", "allow_http": true, "billing_mode": "subscription"}
	  },
	  "aliases": {
	    "api": [{"backend": "api-local", "model": "expensive-model"}],
	    "sub": [{"backend": "sub-local", "model": "sub-model"}]
	  }
	}`)

	g, err := New(Config{
		ControlPlane:       sortie.URL,
		ControlTokenFile:   writeSecret(t, "control-token", controlToken),
		Nono:               "127.0.0.1:7690",
		NonoPassFile:       writeSecret(t, "nono-pass", "pass"),
		AllowSessionTokens: true,
		LLMMetering: &LLMMetering{
			CACert:       certFile,
			CAKey:        keyFile,
			PricingFile:  pricingFile,
			StateFile:    stateFile,
			OTLPEndpoint: collectorURL,
			DeployEnv:    "prod",
			Gateway:      gwCfg,
			Limits: QuotaLimits{
				PrincipalMaxUSD:    1.50,
				SessionMaxUSD:      1.00,
				SessionMaxTokens:   1_000_000,
				PrincipalMaxTokens: 2_000_000,
			},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	gateSrv := httptest.NewServer(g)
	t.Cleanup(gateSrv.Close)

	postCall := func(tok, alias string) (int, http.Header, string) {
		req, _ := http.NewRequest(http.MethodPost, gateSrv.URL+GatewayChatPath, strings.NewReader(`{"model":"`+alias+`","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Header, string(b)
	}

	aliceSess1 := mintGrant(sortie, "tok-alice-s1", Grant{
		Flow: SessionFlow, Principal: "alice@example.com", DelegatedBy: "lead", SessionID: "sess-a1", SessionMode: "interactive",
	})
	aliceSess2 := mintGrant(sortie, "tok-alice-s2", Grant{
		Flow: SessionFlow, Principal: "alice@example.com", DelegatedBy: "lead", SessionID: "sess-a2", SessionMode: "interactive",
	})
	bobSess1 := mintGrant(sortie, "tok-bob-s1", Grant{
		Flow: SessionFlow, Principal: "bob@example.com", SessionID: "sess-b1", SessionMode: "interactive",
	})

	// 1. Alice session 1 spends $1.00 (500k tokens) -> reaches SessionMaxUSD ($1.00).
	if st, _, body := postCall(aliceSess1, "api"); st != http.StatusOK {
		t.Fatalf("alice sess-a1 call 1 = %d %s", st, body)
	}
	// Second call on sess-a1 MUST be refused fail-closed with scope="session" without dialing upstream!
	hitsBefore := upstreamHits.Load()
	st, hdr, body := postCall(aliceSess1, "api")
	if st != http.StatusTooManyRequests || hdr.Get(StopReasonHeader) != StopReasonQuotaExceeded || !strings.Contains(body, `"scope":"session"`) {
		t.Fatalf("alice sess-a1 call 2 = %d hdr=%q body=%s, want 429 session quota_exceeded", st, hdr.Get(StopReasonHeader), body)
	}
	if upstreamHits.Load() != hitsBefore {
		t.Fatal("upstream was dialed despite session budget breach")
	}

	// 2. Alice opens session 2: principal spend is $1.00 < $1.50, so first call
	//    succeeds and pushes principal total to $2.00 >= $1.50.
	if st, _, body := postCall(aliceSess2, "api"); st != http.StatusOK {
		t.Fatalf("alice sess-a2 call 1 = %d %s", st, body)
	}
	// A brand new session 3 for Alice MUST be refused fail-closed with scope="principal"!
	aliceSess3 := mintGrant(sortie, "tok-alice-s3", Grant{
		Flow: SessionFlow, Principal: "alice@example.com", SessionID: "sess-a3", SessionMode: "interactive",
	})
	hitsBefore = upstreamHits.Load()
	st, hdr, body = postCall(aliceSess3, "api")
	if st != http.StatusTooManyRequests || hdr.Get(StopReasonHeader) != StopReasonQuotaExceeded || !strings.Contains(body, `"scope":"principal"`) {
		t.Fatalf("alice sess-a3 call 1 = %d hdr=%q body=%s, want 429 principal quota_exceeded", st, hdr.Get(StopReasonHeader), body)
	}
	if upstreamHits.Load() != hitsBefore {
		t.Fatal("upstream was dialed despite principal budget breach")
	}

	// 3. Bob is a separate principal and is NOT blocked by Alice's exhaustion;
	//    verify subscription token cap enforces fail-closed on Bob's session even
	//    when cost_usd is null!
	bobSubSess := mintGrant(sortie, "tok-bob-sub", Grant{
		Flow: SessionFlow, Principal: "bob@example.com", SessionID: "sess-b-sub", SessionMode: "interactive",
		SessionMaxTokens: 400_000, // stricter per-token grant cap than gate default
	})
	if st, _, body := postCall(bobSubSess, "sub"); st != http.StatusOK {
		t.Fatalf("bob sub call 1 = %d %s", st, body)
	}
	// Call 1 used 500k tokens >= 400k grant cap -> call 2 refused 429 even though cost_usd is null!
	hitsBefore = upstreamHits.Load()
	st, hdr, body = postCall(bobSubSess, "sub")
	if st != http.StatusTooManyRequests || hdr.Get(StopReasonHeader) != StopReasonQuotaExceeded || !strings.Contains(body, `"scope":"session"`) {
		t.Fatalf("bob sub call 2 = %d hdr=%q body=%s, want 429 session token quota_exceeded", st, hdr.Get(StopReasonHeader), body)
	}
	if upstreamHits.Load() != hitsBefore {
		t.Fatal("upstream was dialed despite subscription session token cap breach")
	}
	// Bob's other session (sess-b1) still succeeds.
	if st, _, body := postCall(bobSess1, "api"); st != http.StatusOK {
		t.Fatalf("bob sess-b1 call 1 = %d %s", st, body)
	}

	// 4. Operator grants principal override for Alice -> Alice sess-a3 unblocks!
	ovBody, _ := json.Marshal(BudgetOverrideRequest{
		Principal: "alice@example.com",
		AddUSD:    2.00,
		Operator:  "sre@example.com",
		Reason:    "approved interactive extension",
	})
	ovReq, _ := http.NewRequest(http.MethodPost, gateSrv.URL+BudgetOverridePath, bytes.NewReader(ovBody))
	ovReq.Header.Set("X-Tenant-ID", "tenant-test")
	ovReq.Header.Set("Authorization", "Bearer "+controlToken)
	ovReq.Header.Set("Content-Type", "application/json")
	ovResp, err := http.DefaultClient.Do(ovReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/budget-override principal = %d, want 200", ovResp.StatusCode)
	}
	if st, _, body := postCall(aliceSess3, "api"); st != http.StatusOK {
		t.Fatalf("alice sess-a3 after override = %d %s, want 200", st, body)
	}

	// 5. Verify OTLP breach event carries principal, delegated_by, session.mode, and stop_reason.
	g.Close()
	if !collected.hasOneWith(`"egress.quota.breaches"`, `"quota_exceeded"`, `"alice@example.com"`, `"lead"`, `"session.mode"`, `"interactive"`) {
		t.Fatalf("OTLP missing tagged breach telemetry:\n%s", collected.all())
	}

	// 6. Verify persisted state reloads principal & session spend across restarts.
	reloaded, err := newQuotaStore(QuotaLimits{PrincipalMaxUSD: 1.50, SessionMaxUSD: 1.00}, stateFile, "budget-test", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rsnap := reloaded.snapshotForTenant("tenant-test", "", "", "alice@example.com", "")
	if got := rsnap.Principals["alice@example.com"]; got.TotalTokens != 1_500_000 || got.OverrideUSD != 2.00 {
		t.Fatalf("reloaded principal state = %+v, want 1500000 tokens and 2.00 override", got)
	}
}

// TestSessionFlowRequiresVerifiedPrincipalAndSessionID proves that a session-flow
// grant missing principal or session_id fails closed on /v1/llm/* both with and
// without Pomerium's worker identity header.
func TestSessionFlowRequiresVerifiedPrincipalAndSessionID(t *testing.T) {
	var upstreamHits atomic.Int64
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		gatewayStreamHandler("local-model", "10", "5")(w, r)
	}))
	defer localSrv.Close()

	ca := newTestCA(t)
	certFile, keyFile := writeTestCAPEM(t, ca)
	sortie := newFakeSortie(t)
	gwCfg := mustParseGateway(t, `{
	  "backends": {
	    "local-chat": {"base_url": "`+localSrv.URL+`/v1", "protocol": "openai-chat", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "local": [{"backend": "local-chat", "model": "local-model"}]
	  }
	}`)

	g, err := New(Config{
		ControlPlane:       sortie.URL,
		ControlTokenFile:   writeSecret(t, "control-token", controlToken),
		Nono:               "127.0.0.1:7690",
		NonoPassFile:       writeSecret(t, "nono-pass", "pass"),
		AllowSessionTokens: true,
		LLMMetering: &LLMMetering{
			CACert:  certFile,
			CAKey:   keyFile,
			Gateway: gwCfg,
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	gateSrv := httptest.NewServer(g)
	t.Cleanup(gateSrv.Close)

	noPrincipal := mintGrant(sortie, "tok-sess-no-principal", Grant{Flow: SessionFlow, SessionID: "sess-1"})
	noSessionID := mintGrant(sortie, "tok-sess-no-id", Grant{Flow: SessionFlow, Principal: "alice@example.com"})

	for _, tc := range []struct {
		name          string
		token         string
		withWorkerHdr bool
	}{
		{"missing_principal_direct", noPrincipal, false},
		{"missing_principal_pomerium", noPrincipal, true},
		{"missing_session_id_direct", noSessionID, false},
		{"missing_session_id_pomerium", noSessionID, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPost, gateSrv.URL+GatewayChatPath, strings.NewReader(`{"model":"local","messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+tc.token)
			if tc.withWorkerHdr {
				req.Header.Set(DefaultIdentityHeader, "worker-1")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", resp.StatusCode)
			}
		})
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("upstream dialed %d times for unverified session tokens, want 0", upstreamHits.Load())
	}
}

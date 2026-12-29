package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func buildFilesPolicyEngine(cfg Config, catalog *workclass.Catalog, resolvedControlToken string) (*filespolicy.Engine, error) {
	var pol filespolicy.PolicyConfig
	if path := strings.TrimSpace(cfg.FilesPolicyFile); path != "" {
		loaded, err := filespolicy.LoadPolicyFile(path)
		if err != nil {
			return nil, err
		}
		pol = loaded
	}
	if len(pol.SessionProfiles) == 0 {
		pol.SessionProfiles = filespolicy.DefaultSessionProfiles()
	}
	signingSecret := firstNonEmpty(cfg.FilesSigningSecret.Expose(), resolvedControlToken)
	if signingSecret == "" {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			return nil, fmt.Errorf("generate ephemeral files signing secret: %w", err)
		}
		signingSecret = hex.EncodeToString(buf)
	}
	return filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy:        pol,
		Catalog:       catalog,
		SigningSecret: signingSecret,
	})
}

func buildEscalationEmitter(cfg Config, log *slog.Logger) (*apihttp.EscalationEmitter, error) {
	var backend apihttp.EscalationBackend
	var err error
	switch {
	case strings.TrimSpace(cfg.EscalationWebhookURL) != "":
		backend, err = apihttp.NewWebhookEscalationBackend(cfg.EscalationWebhookURL, cfg.EscalationToken.Expose(), nil)
	case strings.TrimSpace(cfg.EscalationNtfyURL) != "":
		backend, err = apihttp.NewNtfyEscalationBackend(cfg.EscalationNtfyURL, cfg.EscalationToken.Expose(), nil)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return apihttp.NewEscalationEmitter(apihttp.EscalationEmitterConfig{
		Backend: backend,
		Logger:  log,
	})
}

// buildInteractivePromptRunner wires live interactive prompt execution so
// ExecutePrompt forwards to the session's registered acp-broker when available
// and executes real LLM inference through ao-egress (/v1/llm/chat/completions)
// with verified tenant/session/principal/traceparent headers, QuotaWindow
// enforcement, and durable UsageRecord metering.
func buildInteractivePromptRunner(
	cfg Config,
	st *store.Store,
	resolvedControlToken string,
	egressGate *egress.Gate,
	sessMgr *apihttp.InteractiveSessionManager,
) (apihttp.PromptRunner, error) {
	egressBase := strings.TrimRight(strings.TrimSpace(cfg.SplitEgressURL), "/")
	if egressGate == nil && egressBase == "" {
		return nil, nil
	}
	egressTok := resolvedControlToken
	if egressGate == nil && strings.TrimSpace(cfg.SplitEgressTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.SplitEgressTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read egress token file: %w", err)
		}
		egressTok = s
	}
	httpClient := &http.Client{Timeout: 2 * time.Minute}

	return func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error) {
		tenantIDStr, terr := resolveEgressTenant(ctx, "")
		if terr != nil {
			return nil, terr
		}
		tenantID := domain.TenantID(tenantIDStr)

		// Enforce DB QuotaWindow caps fail-closed before issuing LLM inference.
		if st != nil {
			var snap workstream.BudgetSnapshot
			if qErr := applyQuotaWindowsToBudget(ctx, st, tenantID, firstNonEmpty(sess.WorkstreamID.String(), sess.ID.String()), sess.ID.String(), &snap); qErr != nil {
				return nil, fmt.Errorf("interactive prompt quota check failed: %w", qErr)
			}
			if snap.Blocked {
				return nil, fmt.Errorf("quota_exceeded: active quota window exceeded (%s)", snap.StopReason)
			}
		}

		if strings.TrimSpace(sess.BrokerURL) != "" && sessMgr != nil {
			brokerRes, brokerErr := sessMgr.ForwardPromptToBroker(ctx, sess, promptText, onUpdate)
			if brokerErr == nil && hasPositiveUsage(brokerRes["usage"]) {
				return brokerRes, nil
			}
			// If the broker itself returned a prompt error (not merely missing
			// egress config inside an offline broker), propagate it fail-closed.
			if brokerErr != nil && !strings.Contains(brokerErr.Error(), "broker_unreachable") {
				return nil, brokerErr
			}
		}

		model := strings.TrimSpace(sess.Model)
		if model == "" {
			model = strings.TrimSpace(cfg.DefaultInteractiveModel)
		}
		if model == "" {
			model = "default"
		}
		reqBody, err := json.Marshal(map[string]any{
			"model": model,
			"messages": []map[string]string{
				{"role": "user", "content": promptText},
			},
			"stream": false,
		})
		if err != nil {
			return nil, err
		}

		traceparent := ""
		if sess.Metadata != nil {
			if tp, ok := sess.Metadata["traceparent"].(string); ok {
				traceparent = strings.TrimSpace(tp)
			}
		}
		if traceparent == "" {
			traceparent = apihttp.ResolveTraceContext("", sess.ID.String(), sess.ID.String()).Traceparent()
		}

		applyHeaders := func(req *http.Request) {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json")
			modeStr := string(sess.Mode)
			if modeStr == "" {
				modeStr = apihttp.SessionModeInteractive
			}
			req.Header.Set("X-Ortus-Session-Mode", modeStr)
			if tenantIDStr != "" {
				req.Header.Set("X-Tenant-ID", tenantIDStr)
				req.Header.Set("X-Ortus-Tenant-ID", tenantIDStr)
			}
			if sid := sess.ID.Normalized().String(); sid != "" {
				req.Header.Set("X-Ortus-Session-ID", sid)
			}
			if strings.TrimSpace(sess.OwnerPrincipal) != "" {
				req.Header.Set("X-Ortus-Principal", strings.TrimSpace(sess.OwnerPrincipal))
			}
			if traceparent != "" {
				req.Header.Set("traceparent", traceparent)
			}
			if egressTok != "" {
				req.Header.Set("Authorization", "Bearer "+egressTok)
			}
		}

		var statusCode int
		var rawResp []byte
		if egressGate != nil {
			httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://in-process"+egress.GatewayChatPath, bytes.NewReader(reqBody))
			if err != nil {
				return nil, err
			}
			applyHeaders(httpReq)
			rec := newInProcessResponseRecorder()
			egressGate.ServeHTTP(rec, httpReq)
			statusCode = rec.status
			rawResp = rec.body.Bytes()
		} else {
			endpoint := egressBase + egress.GatewayChatPath
			if strings.HasSuffix(egressBase, "/v1/llm") {
				endpoint = egressBase + "/chat/completions"
			}
			httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody)) // #nosec G704 -- operator-configured split egress URL
			if err != nil {
				return nil, err
			}
			applyHeaders(httpReq)
			resp, err := httpClient.Do(httpReq) // #nosec G704 -- operator-configured split egress URL
			if err != nil {
				return nil, fmt.Errorf("interactive prompt egress request failed: %w", err)
			}
			defer func() { _ = resp.Body.Close() }()
			statusCode = resp.StatusCode
			rawResp, err = io.ReadAll(io.LimitReader(resp.Body, 4<<20))
			if err != nil {
				return nil, fmt.Errorf("interactive prompt read egress response: %w", err)
			}
		}

		if statusCode < 200 || statusCode >= 300 {
			return nil, fmt.Errorf("interactive prompt egress HTTP %d: %s", statusCode, strings.TrimSpace(string(rawResp)))
		}
		var parsed struct {
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Message      struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
					Reasoning        string `json:"reasoning"`
				} `json:"message"`
			} `json:"choices"`
			Usage struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(rawResp, &parsed); err != nil {
			return nil, fmt.Errorf("interactive prompt decode egress response: %w", err)
		}
		reply, thinking := "", ""
		if len(parsed.Choices) > 0 {
			m := parsed.Choices[0].Message
			reply, thinking = extractAssistantContentAndThinking(m.Content, m.ReasoningContent, m.Reasoning)
		}
		totalTok := parsed.Usage.PromptTokens + parsed.Usage.CompletionTokens
		if st != nil && totalTok > 0 {
			prov := firstNonEmpty(strings.TrimSpace(sess.Provider), "egress")
			if p, _, ok := strings.Cut(model, "/"); ok && p != "" {
				prov = p
			}
			_ = st.WithTx(ctx, tenantID, func(repos store.Repos) error {
				_, recErr := repos.Metering.RecordUsage(ctx, domain.UsageRecord{
					WorkstreamID: sess.WorkstreamID,
					SessionID:    sess.ID,
					Provider:     prov,
					Model:        model,
					BillingMode:  "api",
					InputTokens:  parsed.Usage.PromptTokens,
					OutputTokens: parsed.Usage.CompletionTokens,
					RecordedAt:   time.Now().UTC(),
				})
				if recErr != nil {
					return recErr
				}
				now := time.Now().UTC()
				if windows, wErr := repos.Metering.ListQuotaWindows(ctx, store.QuotaWindowFilter{}); wErr == nil {
					for _, qw := range windows {
						if !qw.WindowEnd.IsZero() && now.After(qw.WindowEnd) {
							continue
						}
						if (qw.Scope == "tenant" && (qw.ScopeID == "" || qw.ScopeID == tenantIDStr)) ||
							(qw.Scope == "workstream" && sess.WorkstreamID != "" && qw.ScopeID == sess.WorkstreamID.String()) ||
							(qw.Scope == "session" && qw.ScopeID == sess.ID.String()) {
							qw.SpentTokens += totalTok
							_, _ = repos.Metering.UpsertQuotaWindow(ctx, qw)
						}
					}
				}
				return nil
			})
		}
		usageMap := map[string]any{
			"inputTokens":  parsed.Usage.PromptTokens,
			"outputTokens": parsed.Usage.CompletionTokens,
			"totalTokens":  totalTok,
		}
		if onUpdate != nil {
			if thinking != "" {
				onUpdate(map[string]any{
					"sessionUpdate": "agent_thought_chunk",
					"content":       map[string]any{"type": "text", "text": thinking},
				})
			}
			onUpdate(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": reply},
				"usage": map[string]any{
					"input_tokens":  parsed.Usage.PromptTokens,
					"output_tokens": parsed.Usage.CompletionTokens,
				},
			})
		}
		out := map[string]any{
			"stopReason": "end_turn",
			"output":     reply,
			"usage":      usageMap,
		}
		if thinking != "" {
			out["thinking"] = thinking
		}
		return out, nil
	}, nil
}

// extractAssistantContentAndThinking extracts visible assistant text and
// optional reasoning/thinking traces from OpenAI-compatible chat responses
// (supporting reasoning_content, reasoning, and inline <think>...</think> blocks).
func extractAssistantContentAndThinking(content, reasoningContent, reasoning string) (reply, thinking string) {
	thinking = strings.TrimSpace(firstNonEmpty(reasoningContent, reasoning))
	reply = content
	if thinking == "" {
		trimmed := strings.TrimSpace(content)
		if rest, ok := strings.CutPrefix(trimmed, "<think>"); ok {
			if thinkBody, after, found := strings.Cut(rest, "</think>"); found {
				thinking = strings.TrimSpace(thinkBody)
				reply = strings.TrimSpace(after)
			}
		}
	}
	return reply, thinking
}

func hasPositiveUsage(v any) bool {
	u, ok := v.(map[string]any)
	if !ok || len(u) == 0 {
		return false
	}
	for _, k := range []string{"inputTokens", "outputTokens", "totalTokens", "input_tokens", "output_tokens"} {
		switch n := u[k].(type) {
		case int:
			if n > 0 {
				return true
			}
		case int64:
			if n > 0 {
				return true
			}
		case float64:
			if n > 0 {
				return true
			}
		}
	}
	return false
}

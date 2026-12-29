package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	interactiveBrokerReadyTimeout = 30 * time.Second
	interactiveBrokerPollInterval = 250 * time.Millisecond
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

func sessionLeaseFailureError(sess domain.Session) error {
	switch sess.Status {
	case domain.SessionStatusFailed:
		reason := ""
		if sess.Metadata != nil {
			if raw, ok := sess.Metadata["lease_reason"].(string); ok {
				reason = strings.TrimSpace(raw)
			}
		}
		if reason != "" {
			return domain.NewError(domain.ErrCodeFailedPrecondition, "interactive sandbox failed to start: "+reason)
		}
		return domain.NewError(domain.ErrCodeFailedPrecondition, "interactive sandbox failed to start")
	case domain.SessionStatusStopped, domain.SessionStatusHibernated:
		return domain.NewError(domain.ErrCodeFailedPrecondition, fmt.Sprintf("interactive sandbox is %s", sess.Status))
	default:
		return nil
	}
}

// buildInteractivePromptRunner wires fail-closed interactive prompt execution.
// Prompts MUST execute through the session's live sandbox acp-broker; if the
// sandbox fails to start, never attaches, or becomes unreachable, the real
// failure is surfaced immediately instead of falling back to a stateless LLM call.
func buildInteractivePromptRunner(
	st *store.Store,
	sessMgr *apihttp.InteractiveSessionManager,
) apihttp.PromptRunner {
	return func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error) {
		tenantIDStr, terr := resolveEgressTenant(ctx, "")
		if terr != nil {
			return nil, terr
		}
		tenantID := domain.TenantID(tenantIDStr)

		// Enforce DB QuotaWindow caps fail-closed before running a turn.
		if st != nil {
			var snap workstream.BudgetSnapshot
			if qErr := applyQuotaWindowsToBudget(ctx, st, tenantID, firstNonEmpty(sess.WorkstreamID.String(), sess.ID.String()), sess.ID.String(), &snap); qErr != nil {
				return nil, fmt.Errorf("interactive prompt quota check failed: %w", qErr)
			}
			if snap.Blocked {
				return nil, domain.NewError(domain.ErrCodeForbidden, fmt.Sprintf("quota_exceeded: active quota window exceeded (%s)", snap.StopReason))
			}
		}

		if err := sessionLeaseFailureError(sess); err != nil {
			return nil, err
		}

		// When a sandbox lease was dispatched asynchronously via Hatchet, wait
		// briefly for worker-daemon to attach BrokerURL or report failure.
		if strings.TrimSpace(sess.BrokerURL) == "" && st != nil && strings.TrimSpace(sess.HatchetRunID) != "" {
			waitCtx, cancel := context.WithTimeout(ctx, interactiveBrokerReadyTimeout)
			defer cancel()
			ticker := time.NewTicker(interactiveBrokerPollInterval)
			defer ticker.Stop()

			for strings.TrimSpace(sess.BrokerURL) == "" {
				var latest domain.Session
				if readErr := st.Read(waitCtx, tenantID, func(repos store.Repos) error {
					var getErr error
					latest, getErr = repos.Sessions.GetSession(waitCtx, sess.ID.String())
					return getErr
				}); readErr == nil {
					sess = latest
					if err := sessionLeaseFailureError(sess); err != nil {
						return nil, err
					}
					if strings.TrimSpace(sess.BrokerURL) != "" {
						break
					}
				}
				select {
				case <-waitCtx.Done():
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					return nil, domain.NewError(
						domain.ErrCodeFailedPrecondition,
						fmt.Sprintf("interactive sandbox did not become ready within %s (hatchet_run_id=%s)", interactiveBrokerReadyTimeout, sess.HatchetRunID),
					)
				case <-ticker.C:
				}
			}
		}

		if strings.TrimSpace(sess.BrokerURL) == "" || sessMgr == nil {
			return nil, domain.NewError(domain.ErrCodeFailedPrecondition, "interactive sandbox broker is unavailable: no live sandbox is attached to this session")
		}

		brokerRes, brokerErr := sessMgr.ForwardPromptToBroker(ctx, sess, promptText, onUpdate)
		if brokerErr != nil {
			if strings.Contains(brokerErr.Error(), "broker_unreachable") {
				return nil, domain.NewError(domain.ErrCodeFailedPrecondition, "interactive sandbox broker is unreachable; check sandbox pod status")
			}
			return nil, brokerErr
		}

		if st != nil {
			inTok, outTok := extractBrokerUsageTokens(brokerRes["usage"])
			totalTok := inTok + outTok
			if totalTok > 0 {
				model := strings.TrimSpace(sess.Model)
				prov := firstNonEmpty(strings.TrimSpace(sess.Provider), "egress")
				if p, _, ok := strings.Cut(model, "/"); ok && p != "" {
					prov = p
				}
				if txErr := st.WithTx(ctx, tenantID, func(repos store.Repos) error {
					_, recErr := repos.Metering.RecordUsage(ctx, domain.UsageRecord{
						WorkstreamID: sess.WorkstreamID,
						SessionID:    sess.ID,
						Provider:     prov,
						Model:        model,
						BillingMode:  "api",
						InputTokens:  inTok,
						OutputTokens: outTok,
						RecordedAt:   time.Now().UTC(),
					})
					if recErr != nil {
						return recErr
					}
					now := time.Now().UTC()
					windows, wErr := repos.Metering.ListQuotaWindows(ctx, store.QuotaWindowFilter{})
					if wErr != nil {
						return wErr
					}
					for _, qw := range windows {
						if !qw.WindowEnd.IsZero() && now.After(qw.WindowEnd) {
							continue
						}
						if (qw.Scope == "tenant" && (qw.ScopeID == "" || qw.ScopeID == tenantIDStr)) ||
							(qw.Scope == "workstream" && sess.WorkstreamID != "" && qw.ScopeID == sess.WorkstreamID.String()) ||
							(qw.Scope == "session" && qw.ScopeID == sess.ID.String()) {
							qw.SpentTokens += totalTok
							if _, uErr := repos.Metering.UpsertQuotaWindow(ctx, qw); uErr != nil {
								return uErr
							}
						}
					}
					return nil
				}); txErr != nil {
					slog.Error("interactive session metering/quota persistence failed",
						slog.String("tenant_id", tenantIDStr),
						slog.String("session_id", sess.ID.String()),
						slog.String("error", txErr.Error()),
					)
				}
			}
		}

		return brokerRes, nil
	}
}

func extractBrokerUsageTokens(v any) (inTok, outTok int64) {
	u, ok := v.(map[string]any)
	if !ok || len(u) == 0 {
		return 0, 0
	}
	readInt64 := func(keys ...string) int64 {
		for _, k := range keys {
			switch n := u[k].(type) {
			case float64:
				if n > 0 {
					return int64(n)
				}
			case int64:
				if n > 0 {
					return n
				}
			case int:
				if n > 0 {
					return int64(n)
				}
			}
		}
		return 0
	}
	return readInt64("inputTokens", "input_tokens", "prompt_tokens"),
		readInt64("outputTokens", "output_tokens", "completion_tokens")
}

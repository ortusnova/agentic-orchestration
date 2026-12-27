package releasesteward

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// CanaryCooldownRequest describes a per-fingerprint canary auto-promotion
// cooldown and anti-thrash check-and-reserve request, idempotent per
// PromotionID across worker restarts.
type CanaryCooldownRequest struct {
	Fingerprint          string        `json:"fingerprint"`
	PromotionID          string        `json:"promotion_id,omitempty"`
	Now                  time.Time     `json:"now"`
	Cooldown             time.Duration `json:"cooldown"`
	AntiThrashWindow     time.Duration `json:"anti_thrash_window"`
	MaxAttemptsPerWindow int           `json:"max_attempts_per_window"`
}

// CanaryCooldownStore persists per-fingerprint anti-thrash cooldown and
// idempotent PromotionID reservation state across worker restarts (backed by
// Control Plane / FactoryState in production).
type CanaryCooldownStore interface {
	CheckAndReserve(ctx context.Context, req CanaryCooldownRequest) error
}

// MCPCanaryCooldownStore persists canary cooldown and PromotionID reservation
// state through the Control Plane / factory-state MCP server
// (check_and_reserve_canary_cooldown) so anti-thrash limits survive worker
// restarts and horizontal worker scaling.
type MCPCanaryCooldownStore struct {
	Client *MCPClient
}

var _ CanaryCooldownStore = (*MCPCanaryCooldownStore)(nil)

// NewMCPCanaryCooldownStore constructs a durable MCPCanaryCooldownStore backed
// by ep (typically cfg.FactoryState).
func NewMCPCanaryCooldownStore(ep MCPEndpoint, httpClient *http.Client) *MCPCanaryCooldownStore {
	return &MCPCanaryCooldownStore{
		Client: newMCPClient(ep, httpClient),
	}
}

// CheckAndReserve delegates cooldown evaluation and idempotent PromotionID
// reservation to the factory-state MCP tool check_and_reserve_canary_cooldown,
// failing closed on transport errors or denied responses.
func (s *MCPCanaryCooldownStore) CheckAndReserve(ctx context.Context, req CanaryCooldownRequest) error {
	if s == nil || s.Client == nil {
		return errors.New("release-steward: canary cooldown MCP client is not configured")
	}
	fp := strings.TrimSpace(req.Fingerprint)
	if fp == "" {
		return errors.New("release-steward: canary cooldown fingerprint is required")
	}
	var resp struct {
		Allowed bool   `json:"allowed"`
		Reason  string `json:"reason,omitempty"`
	}
	err := s.Client.CallTool(ctx, "check_and_reserve_canary_cooldown", map[string]any{
		"fingerprint":                fp,
		"promotion_id":               strings.TrimSpace(req.PromotionID),
		"now":                        req.Now.UTC().Format(time.RFC3339Nano),
		"cooldown_seconds":           int64(req.Cooldown / time.Second),
		"anti_thrash_window_seconds": int64(req.AntiThrashWindow / time.Second),
		"max_attempts_per_window":    req.MaxAttemptsPerWindow,
	}, &resp)
	if err != nil {
		return fmt.Errorf("durable canary cooldown check failed: %w", err)
	}
	if !resp.Allowed {
		reason := strings.TrimSpace(resp.Reason)
		if reason == "" {
			reason = fmt.Sprintf("fingerprint %q is within cooldown or anti-thrash window", fp)
		}
		return errors.New(reason)
	}
	return nil
}

// G4LowRiskCanaryPolicy implements CanaryAutoPromoteEvaluator for the
// g4-low-risk-canary-prod-autopromote policy contract.
//
// It enforces:
//   - Hard-blocking (deliverable.ErrHumanWait) any pin targeting auth, signing,
//     NetworkPolicy, cp-egress/quotas, workclasses.*, BOUNDARIES.md, or any
//     configured workclasses.json protected_paths entry, even when Enabled=true
//     and dev/ENV=vm checks pass.
//   - Opt-in gating (Enabled defaults to false).
//   - Component allowlist and MaxBlastRadius bounds.
//   - Mandatory signed zot digests and passing dev/ENV=vm checks.
//   - Optional clean canary soak requirement.
//   - Per-fingerprint anti-thrash cooldowns persisted via CanaryCooldownStore
//     (idempotent per PromotionID; fails closed when CooldownStore is nil).
type G4LowRiskCanaryPolicy struct {
	CooldownStore CanaryCooldownStore
	Clock         func() time.Time
}

// NewG4LowRiskCanaryPolicyWithStore constructs a G4LowRiskCanaryPolicy backed
// by a durable CanaryCooldownStore. It fails closed if store is nil.
func NewG4LowRiskCanaryPolicyWithStore(store CanaryCooldownStore) (*G4LowRiskCanaryPolicy, error) {
	if store == nil {
		return nil, errors.New("release-steward: canary cooldown store is required")
	}
	return &G4LowRiskCanaryPolicy{
		CooldownStore: store,
	}, nil
}

func (p *G4LowRiskCanaryPolicy) now() time.Time {
	if p != nil && p.Clock != nil {
		return p.Clock().UTC()
	}
	return time.Now().UTC()
}

// Evaluate enforces g4-low-risk-canary-prod-autopromote fail-closed.
func (p *G4LowRiskCanaryPolicy) Evaluate(ctx context.Context, req PromotionPolicyRequest) (PromotionPolicyDecision, error) {
	if err := ctx.Err(); err != nil {
		return PromotionPolicyDecision{}, err
	}
	policyID := req.Policy.PolicyID
	if policyID == "" {
		policyID = DefaultCanaryPolicyID
	}

	// 1. Unconditional fail-closed security-boundary & workclasses.json
	// protected_paths check — enforced BEFORE Enabled so boundary mutations
	// always return ErrHumanWait even when opted in and dev/ENV=vm passed.
	if blocked, rules, reason := checkCanarySecurityBoundaries(req); len(blocked) > 0 {
		dec := PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			HardBlocked:      true,
			BlockedPaths:     blocked,
			MatchedRules:     rules,
			Reason:           reason,
		}
		return dec, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
	}

	// 2. Strict opt-in flag (enabled: false default).
	if !req.Policy.Enabled {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("human Flux approval required (%s disabled: enabled=false)", policyID),
		}, nil
	}

	if len(req.Pins) == 0 {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s refused: promotion batch contains zero pins", policyID),
		}, nil
	}

	// 3. Target environment allowlist (when configured).
	if len(req.Policy.AllowedEnvironments) > 0 && !slices.Contains(req.Policy.AllowedEnvironments, req.TargetEnvironment) {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s refused: target_environment %q is not in allowed_environments", policyID, req.TargetEnvironment),
		}, nil
	}

	// 4. Allowed components allowlist (fail-closed if empty when Enabled=true).
	if len(req.Policy.AllowedComponents) == 0 {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s refused: allowed_components must be explicitly configured when enabled=true", policyID),
		}, nil
	}
	for _, pin := range req.Pins {
		if !slices.Contains(req.Policy.AllowedComponents, pin.Component) {
			return PromotionPolicyDecision{
				PolicyID:         policyID,
				AllowAutoPromote: false,
				RequireHumanGate: true,
				Reason:           fmt.Sprintf("%s refused: component %q is not in allowed_components", policyID, pin.Component),
			}, nil
		}
	}

	// 5. Blast radius bound.
	maxBlast := req.Policy.MaxBlastRadius
	if maxBlast <= 0 {
		maxBlast = 1
	}
	if len(req.Pins) > maxBlast {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s refused: %d pinned component(s) exceed max_blast_radius %d", policyID, len(req.Pins), maxBlast),
		}, nil
	}

	// 6. Mandatory signed digest verification.
	if req.Policy.RequireSignatures() {
		for _, pin := range req.Pins {
			if !ValidDigest(pin.Digest) || strings.TrimSpace(pin.SignatureRef) == "" {
				return PromotionPolicyDecision{
					PolicyID:         policyID,
					AllowAutoPromote: false,
					RequireHumanGate: true,
					Reason:           fmt.Sprintf("%s refused: component %q is missing verified signed digest metadata", policyID, pin.Component),
				}, nil
			}
		}
	}

	// 7. Mandatory dev / ENV=vm verification evidence.
	if req.Policy.RequireDevVM() {
		if len(req.CheckResults) == 0 {
			return PromotionPolicyDecision{
				PolicyID:         policyID,
				AllowAutoPromote: false,
				RequireHumanGate: true,
				Reason:           fmt.Sprintf("%s refused: missing dev/ENV=vm verification evidence", policyID),
			}, nil
		}
		for buildID, checks := range req.CheckResults {
			checkMap := make(map[string]CheckResult, len(checks))
			for _, c := range checks {
				checkMap[c.Name] = c
			}
			if code, reason := verifyRequiredChecks(DefaultRequiredChecks, checkMap); code != "" {
				return PromotionPolicyDecision{
					PolicyID:         policyID,
					AllowAutoPromote: false,
					RequireHumanGate: true,
					Reason:           fmt.Sprintf("%s refused for build %s: %s", policyID, buildID, reason),
				}, nil
			}
		}
	}

	// 8. Optional clean canary soak requirement.
	if req.Policy.RequireCleanCanarySoak && !req.CanarySoakPassed {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s refused: clean canary soak proof is required before auto-promotion", policyID),
		}, nil
	}

	// 9. Per-fingerprint anti-thrash cooldown enforcement persisted via
	// CanaryCooldownStore (idempotent across repeated evaluations of the same
	// PromotionID, e.g. StagePromotion -> EvaluateHumanGate). Fails closed when
	// no cooldown store is configured.
	if p == nil || p.CooldownStore == nil {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s refused: durable canary cooldown store is not configured (fail-closed)", policyID),
		}, nil
	}
	fp := canaryFingerprint(req)
	if err := p.CooldownStore.CheckAndReserve(ctx, CanaryCooldownRequest{
		Fingerprint:          fp,
		PromotionID:          strings.TrimSpace(req.PromotionID),
		Now:                  p.now(),
		Cooldown:             req.Policy.Cooldown,
		AntiThrashWindow:     req.Policy.AntiThrashWindow,
		MaxAttemptsPerWindow: req.Policy.MaxAttemptsPerWindow,
	}); err != nil {
		return PromotionPolicyDecision{
			PolicyID:         policyID,
			AllowAutoPromote: false,
			RequireHumanGate: true,
			Reason:           fmt.Sprintf("%s cooldown/anti-thrash enforced: %v", policyID, err),
		}, nil
	}

	return PromotionPolicyDecision{
		PolicyID:         policyID,
		AllowAutoPromote: true,
		RequireHumanGate: false,
		Reason:           fmt.Sprintf("%s approved low-risk canary auto-promotion (%d component(s), signed digests and dev/ENV=vm checks verified)", policyID, len(req.Pins)),
	}, nil
}

func checkCanarySecurityBoundaries(req PromotionPolicyRequest) (blocked, rules []string, reason string) {
	hardBlocked := workclass.HardBlockedSecurityComponents()
	paths := make([]string, 0, len(req.Pins))
	for _, pin := range req.Pins {
		if strings.TrimSpace(pin.ManifestPath) != "" {
			paths = append(paths, pin.ManifestPath)
		}
		compLower := strings.ToLower(strings.TrimSpace(pin.Component))
		imgLower := strings.ToLower(strings.TrimSpace(pin.Image))
		for _, bad := range hardBlocked {
			if strings.Contains(compLower, bad) || strings.Contains(imgLower, bad) {
				blocked = append(blocked, pin.Component)
				rules = append(rules, "security_boundary:component:"+bad)
			}
		}
	}

	if len(paths) > 0 {
		secBlocked, secRules := workclass.CheckSecurityBoundaries(paths)
		blocked = append(blocked, secBlocked...)
		rules = append(rules, secRules...)

		if len(req.Policy.ProtectedPaths) > 0 {
			for _, rawPath := range paths {
				pat, clean, matched, err := workclass.MatchAnyProtectedPath(req.Policy.ProtectedPaths, rawPath)
				if err != nil {
					if pat != "" {
						blocked = append(blocked, clean)
						rules = append(rules, "protected_paths:invalid_rule:"+pat)
					} else {
						blocked = append(blocked, rawPath)
						rules = append(rules, "protected_paths:invalid_path:"+err.Error())
					}
					continue
				}
				if matched {
					blocked = append(blocked, clean)
					rules = append(rules, pat)
				}
			}
		}
	}

	if len(blocked) == 0 {
		return nil, nil, ""
	}
	slices.Sort(blocked)
	blocked = slices.Compact(blocked)
	slices.Sort(rules)
	rules = slices.Compact(rules)
	return blocked, rules, fmt.Sprintf("hard-blocked security-boundary or protected_paths promotion target(s) %s (%s); signed human approval required",
		strings.Join(blocked, ", "), strings.Join(rules, ", "))
}

func canaryFingerprint(req PromotionPolicyRequest) string {
	if fp := strings.TrimSpace(req.Fingerprint); fp != "" {
		return fp
	}
	comps := make([]string, 0, len(req.Pins))
	for _, pin := range req.Pins {
		comps = append(comps, pin.Component)
	}
	slices.Sort(comps)
	return fmt.Sprintf("canary:%s:%s:%s", req.DeployEnv, req.TargetEnvironment, strings.Join(comps, ","))
}

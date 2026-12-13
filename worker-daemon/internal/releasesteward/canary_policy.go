package releasesteward

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
)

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
//   - Per-fingerprint anti-thrash cooldowns (idempotent per PromotionID).
type G4LowRiskCanaryPolicy struct {
	Cooldown ops.CooldownTracker
	Clock    func() time.Time

	mu       sync.Mutex
	reserved map[string]struct{}
}

// NewG4LowRiskCanaryPolicy constructs a G4LowRiskCanaryPolicy with an in-memory
// concurrency-safe per-fingerprint cooldown tracker.
func NewG4LowRiskCanaryPolicy() *G4LowRiskCanaryPolicy {
	return &G4LowRiskCanaryPolicy{
		Cooldown: ops.NewMemoryCooldownTracker(),
		reserved: make(map[string]struct{}),
	}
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

	// 9. Per-fingerprint anti-thrash cooldown enforcement (idempotent across
	// repeated evaluations of the same PromotionID, e.g. StagePromotion ->
	// EvaluateHumanGate).
	if p != nil && p.Cooldown != nil {
		fp := canaryFingerprint(req)
		pol := ops.BoundedRemediationPolicy{
			Enabled:              true,
			Cooldown:             req.Policy.Cooldown,
			AntiThrashWindow:     req.Policy.AntiThrashWindow,
			MaxAttemptsPerWindow: req.Policy.MaxAttemptsPerWindow,
		}
		if err := p.checkAndReserveCooldown(fp, req.PromotionID, pol); err != nil {
			return PromotionPolicyDecision{
				PolicyID:         policyID,
				AllowAutoPromote: false,
				RequireHumanGate: true,
				Reason:           fmt.Sprintf("%s cooldown/anti-thrash enforced: %v", policyID, err),
			}, nil
		}
	}

	return PromotionPolicyDecision{
		PolicyID:         policyID,
		AllowAutoPromote: true,
		RequireHumanGate: false,
		Reason:           fmt.Sprintf("%s approved low-risk canary auto-promotion (%d component(s), signed digests and dev/ENV=vm checks verified)", policyID, len(req.Pins)),
	}, nil
}

func (p *G4LowRiskCanaryPolicy) checkAndReserveCooldown(fp, promotionID string, pol ops.BoundedRemediationPolicy) error {
	promoID := strings.TrimSpace(promotionID)
	if promoID == "" {
		return p.Cooldown.CheckAndRecord(fp, p.now(), pol)
	}
	resKey := fp + "\x00" + promoID
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.reserved == nil {
		p.reserved = make(map[string]struct{})
	}
	if _, already := p.reserved[resKey]; already {
		return nil
	}
	if err := p.Cooldown.CheckAndRecord(fp, p.now(), pol); err != nil {
		return err
	}
	p.reserved[resKey] = struct{}{}
	return nil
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

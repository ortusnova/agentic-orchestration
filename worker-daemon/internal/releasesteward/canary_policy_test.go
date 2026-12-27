package releasesteward

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
)

// memoryCanaryCooldownStore is a test-only in-memory CanaryCooldownStore.
// Production release-steward persists cooldown/reservation state durably via
// MCPCanaryCooldownStore backed by Control Plane / FactoryState.
type memoryCanaryCooldownStore struct {
	cooldown ops.CooldownTracker
	mu       sync.Mutex
	reserved map[string]struct{}
}

func newMemoryCanaryCooldownStore() *memoryCanaryCooldownStore {
	return &memoryCanaryCooldownStore{
		cooldown: ops.NewMemoryCooldownTracker(),
		reserved: make(map[string]struct{}),
	}
}

func (s *memoryCanaryCooldownStore) CheckAndReserve(_ context.Context, req CanaryCooldownRequest) error {
	pol := ops.BoundedRemediationPolicy{
		Enabled:              true,
		Cooldown:             req.Cooldown,
		AntiThrashWindow:     req.AntiThrashWindow,
		MaxAttemptsPerWindow: req.MaxAttemptsPerWindow,
	}
	promoID := strings.TrimSpace(req.PromotionID)
	if promoID == "" {
		return s.cooldown.CheckAndRecord(req.Fingerprint, req.Now, pol)
	}
	resKey := req.Fingerprint + "\x00" + promoID
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, already := s.reserved[resKey]; already {
		return nil
	}
	if err := s.cooldown.CheckAndRecord(req.Fingerprint, req.Now, pol); err != nil {
		return err
	}
	s.reserved[resKey] = struct{}{}
	return nil
}

func newTestG4CanaryPolicy(t *testing.T) *G4LowRiskCanaryPolicy {
	t.Helper()
	pol, err := NewG4LowRiskCanaryPolicyWithStore(newMemoryCanaryCooldownStore())
	if err != nil {
		t.Fatalf("NewG4LowRiskCanaryPolicyWithStore: %v", err)
	}
	return pol
}

func TestCanaryAutoPromoteConfigHooksParsingAndDefaults(t *testing.T) {
	// Default JSON omitting canary_auto_promote must default Enabled=false and RequireDevVM/RequireSignatures=true.
	rawDefault := []byte(`{
		"deploy_env": "prod",
		"target_environment": "canary-prod",
		"fleet": {"repository": "acme/fleet"}
	}`)
	cfgDef, err := LoadConfig(rawDefault)
	if err != nil {
		t.Fatalf("LoadConfig default failed: %v", err)
	}
	if cfgDef.CanaryAutoPromote.Enabled {
		t.Fatal("canary_auto_promote.enabled must default to false")
	}
	if cfgDef.CanaryAutoPromote.PolicyID != DefaultCanaryPolicyID {
		t.Fatalf("policy_id = %q, want %q", cfgDef.CanaryAutoPromote.PolicyID, DefaultCanaryPolicyID)
	}
	if !cfgDef.CanaryAutoPromote.RequireDevVM() || !cfgDef.CanaryAutoPromote.RequireSignatures() {
		t.Fatal("require_dev_vm_checks and require_signed_digests must default to true")
	}

	// Explicit g4-low-risk-canary-prod-autopromote config with durations and protected_paths.
	rawOptIn := []byte(`{
		"deploy_env": "prod",
		"target_environment": "canary-prod",
		"fleet": {"repository": "acme/fleet"},
		"canary_auto_promote": {
			"enabled": true,
			"policy_id": "g4-low-risk-canary-prod-autopromote",
			"allowed_components": ["workbench"],
			"allowed_environments": ["canary-prod"],
			"max_blast_radius": 1,
			"require_clean_canary_soak": true,
			"cooldown": "20m",
			"anti_thrash_window": "2h",
			"max_attempts_per_window": 2,
			"protected_paths": ["clusters/prod/core/**"]
		}
	}`)
	cfgOpt, err := LoadConfig(rawOptIn)
	if err != nil {
		t.Fatalf("LoadConfig opt-in failed: %v", err)
	}
	if !cfgOpt.CanaryAutoPromote.Enabled || cfgOpt.CanaryAutoPromote.Cooldown != 20*time.Minute || cfgOpt.CanaryAutoPromote.AntiThrashWindow != 2*time.Hour {
		t.Fatalf("unexpected parsed canary policy: %+v", cfgOpt.CanaryAutoPromote)
	}
	if len(cfgOpt.CanaryAutoPromote.ProtectedPaths) != 1 || cfgOpt.CanaryAutoPromote.ProtectedPaths[0] != "clusters/prod/core/**" {
		t.Fatalf("unexpected protected_paths: %+v", cfgOpt.CanaryAutoPromote)
	}
}

func TestG4LowRiskCanaryPolicyEvaluationAndCooldown(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)
	pol := newTestG4CanaryPolicy(t)
	pol.Clock = func() time.Time { return now }

	validPin := DigestPin{
		Component:      "workbench",
		ManifestPath:   "apps/canary/workbench.yaml",
		Image:          "zot.example.internal/acme/workbench",
		Digest:         digestAPIv1,
		SignatureRef:   digestSigRef1,
		SignerIdentity: "forgejo-buildkit@acme.example",
	}
	passing := map[string][]CheckResult{
		"b1": {
			{Name: "dev", Status: "passed"},
			{Name: "ENV=vm", Status: "passed"},
		},
	}

	// 1. Disabled by default (enabled: false) -> pauses on human gate without error.
	decDisabled, err := pol.Evaluate(ctx, PromotionPolicyRequest{
		DeployEnv:         "prod",
		TargetEnvironment: "canary-prod",
		Policy: CanaryAutoPromotePolicy{
			Enabled:           false,
			AllowedComponents: []string{"workbench"},
		},
		Pins:         []DigestPin{validPin},
		CheckResults: passing,
	})
	if err != nil {
		t.Fatalf("disabled evaluation returned unexpected error: %v", err)
	}
	if decDisabled.AllowAutoPromote || !decDisabled.RequireHumanGate {
		t.Fatalf("disabled policy must require human gate, got %+v", decDisabled)
	}

	// 2. Missing dev/ENV=vm checks -> refuses auto-promote.
	decNoChecks, err := pol.Evaluate(ctx, PromotionPolicyRequest{
		DeployEnv:         "prod",
		TargetEnvironment: "canary-prod",
		Policy: CanaryAutoPromotePolicy{
			Enabled:           true,
			AllowedComponents: []string{"workbench"},
			MaxBlastRadius:    1,
		},
		Pins: []DigestPin{validPin},
	})
	if err != nil || decNoChecks.AllowAutoPromote || !decNoChecks.RequireHumanGate {
		t.Fatalf("missing dev/ENV=vm checks must refuse auto-promote: dec=%+v err=%v", decNoChecks, err)
	}

	// 3. Enabled + clean soak + signed digest + dev/ENV=vm checks + allowed component -> approved!
	optInPolicy := CanaryAutoPromotePolicy{
		Enabled:                true,
		AllowedComponents:      []string{"workbench"},
		AllowedEnvironments:    []string{"canary-prod"},
		MaxBlastRadius:         1,
		RequireCleanCanarySoak: true,
		Cooldown:               15 * time.Minute,
		AntiThrashWindow:       1 * time.Hour,
		MaxAttemptsPerWindow:   2,
	}
	reqOK := PromotionPolicyRequest{
		DeployEnv:         "prod",
		TargetEnvironment: "canary-prod",
		Fingerprint:       "canary-workbench-1",
		Policy:            optInPolicy,
		Pins:              []DigestPin{validPin},
		CheckResults:      passing,
		CanarySoakPassed:  true,
	}

	// Race 8 goroutines concurrently under -race: strictly 1 approves, 7 hit cooldown!
	var approved atomic.Int32
	var cooled atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			dec, e := pol.Evaluate(ctx, reqOK)
			if e != nil {
				t.Errorf("unexpected error: %v", e)
				return
			}
			if dec.AllowAutoPromote && !dec.RequireHumanGate {
				approved.Add(1)
			} else if dec.RequireHumanGate {
				cooled.Add(1)
			}
		})
	}
	wg.Wait()
	if approved.Load() != 1 || cooled.Load() != 7 {
		t.Fatalf("concurrent g4 policy: approved=%d cooled=%d, want 1 and 7", approved.Load(), cooled.Load())
	}

	// 4. Same PromotionID re-evaluation (StagePromotion -> EvaluateHumanGate)
	// must be idempotent on cooldown, while a distinct PromotionID hits cooldown.
	reqPromo1 := reqOK
	reqPromo1.Fingerprint = "canary-workbench-promo-idempotency"
	reqPromo1.PromotionID = "promo-1"
	dec1, err := pol.Evaluate(ctx, reqPromo1)
	if err != nil || !dec1.AllowAutoPromote || dec1.RequireHumanGate {
		t.Fatalf("first promo-1 evaluation must approve: dec=%+v err=%v", dec1, err)
	}
	dec1Again, err := pol.Evaluate(ctx, reqPromo1)
	if err != nil || !dec1Again.AllowAutoPromote || dec1Again.RequireHumanGate {
		t.Fatalf("repeat promo-1 evaluation (EvaluateHumanGate) must remain approved: dec=%+v err=%v", dec1Again, err)
	}
	reqPromo2 := reqPromo1
	reqPromo2.PromotionID = "promo-2"
	dec2, err := pol.Evaluate(ctx, reqPromo2)
	if err != nil || dec2.AllowAutoPromote || !dec2.RequireHumanGate {
		t.Fatalf("distinct promo-2 on same fingerprint must hit cooldown: dec=%+v err=%v", dec2, err)
	}
}

func TestG4LowRiskCanaryPolicyFailClosedWithoutStoreAndMCPStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, err := NewG4LowRiskCanaryPolicyWithStore(nil); err == nil {
		t.Fatal("NewG4LowRiskCanaryPolicyWithStore(nil) must fail closed")
	}

	validPin := DigestPin{
		Component:      "workbench",
		ManifestPath:   "apps/canary/workbench.yaml",
		Image:          "zot.example.internal/acme/workbench",
		Digest:         digestAPIv1,
		SignatureRef:   digestSigRef1,
		SignerIdentity: "forgejo-buildkit@acme.example",
	}
	req := PromotionPolicyRequest{
		DeployEnv:         "prod",
		TargetEnvironment: "canary-prod",
		Fingerprint:       "canary-mcp-1",
		PromotionID:       "promo-mcp-1",
		Policy: CanaryAutoPromotePolicy{
			Enabled:              true,
			AllowedComponents:    []string{"workbench"},
			MaxBlastRadius:       1,
			Cooldown:             15 * time.Minute,
			AntiThrashWindow:     1 * time.Hour,
			MaxAttemptsPerWindow: 2,
		},
		Pins: []DigestPin{validPin},
		CheckResults: map[string][]CheckResult{
			"b1": {{Name: "dev", Status: "passed"}, {Name: "ENV=vm", Status: "passed"}},
		},
	}

	// Zero-value policy with nil CooldownStore MUST fail closed.
	nilStorePol := &G4LowRiskCanaryPolicy{}
	decNil, err := nilStorePol.Evaluate(ctx, req)
	if err != nil || decNil.AllowAutoPromote || !decNil.RequireHumanGate {
		t.Fatalf("nil CooldownStore must fail closed, got dec=%+v err=%v", decNil, err)
	}

	// Durable MCPCanaryCooldownStore round-trip via FactoryState MCP endpoint.
	var mu sync.Mutex
	allowed := true
	reason := ""
	failHTTP := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rpcReq struct {
			ID     any `json:"id"`
			Params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&rpcReq); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		isFail := failHTTP
		isAllowed := allowed
		denyReason := reason
		mu.Unlock()
		if isFail {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if rpcReq.Params.Name != "check_and_reserve_canary_cooldown" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		payload, _ := json.Marshal(map[string]any{"allowed": isAllowed, "reason": denyReason})
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcReq.ID,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": string(payload)}},
			},
		})
	}))
	t.Cleanup(srv.Close)

	store := NewMCPCanaryCooldownStore(MCPEndpoint{URL: srv.URL}, srv.Client())
	pol, err := NewG4LowRiskCanaryPolicyWithStore(store)
	if err != nil {
		t.Fatalf("NewG4LowRiskCanaryPolicyWithStore: %v", err)
	}

	decOK, err := pol.Evaluate(ctx, req)
	if err != nil || !decOK.AllowAutoPromote || decOK.RequireHumanGate {
		t.Fatalf("MCP allowed response must approve auto-promote, got dec=%+v err=%v", decOK, err)
	}

	mu.Lock()
	allowed = false
	reason = "cooldown active in factory-state"
	mu.Unlock()
	decDenied, err := pol.Evaluate(ctx, req)
	if err != nil || decDenied.AllowAutoPromote || !decDenied.RequireHumanGate || !strings.Contains(decDenied.Reason, "cooldown active in factory-state") {
		t.Fatalf("MCP denied response must require human gate, got dec=%+v err=%v", decDenied, err)
	}

	mu.Lock()
	failHTTP = true
	mu.Unlock()
	decErr, err := pol.Evaluate(ctx, req)
	if err != nil || decErr.AllowAutoPromote || !decErr.RequireHumanGate {
		t.Fatalf("MCP transport error must fail closed to human gate, got dec=%+v err=%v", decErr, err)
	}
}

func TestG4LowRiskCanaryPolicyHardBlocksSecurityBoundariesFailClosed(t *testing.T) {
	ctx := context.Background()
	pol := newTestG4CanaryPolicy(t)
	passing := map[string][]CheckResult{
		"b1": {
			{Name: "dev", Status: "passed"},
			{Name: "ENV=vm", Status: "passed"},
		},
	}

	cases := []struct {
		name      string
		component string
		image     string
		manifest  string
	}{
		{"auth_manifest", "workbench", "zot/acme/workbench", "deploy/auth/oidc.yaml"},
		{"signing_keys", "workbench", "zot/acme/workbench", "openspec/keys.yaml"},
		{"networkpolicy", "workbench", "zot/acme/workbench", "k8s/canary/NetworkPolicy.yaml"},
		{"cp_egress_component", "cp-egress", "zot/acme/cp-egress", "apps/canary/egress.yaml"},
		{"ao_control_component", "ao-control", "zot/acme/ao-control", "apps/canary/control.yaml"},
		{"codeowners_manifest", "workbench", "zot/acme/workbench", ".github/CODEOWNERS"},
		{"secrets_age_manifest", "workbench", "zot/acme/workbench", "secrets/prod.age"},
		{"quota_component", "quota-enforcer", "zot/acme/quota-enforcer", "apps/canary/service.yaml"},
		{"quotas_manifest", "workbench", "zot/acme/workbench", "deploy/canary/quotas.yaml"},
		{"workclasses_json", "workbench", "zot/acme/workbench", "workclasses.json"},
		{"boundaries_md", "workbench", "zot/acme/workbench", "BOUNDARIES.md"},
		{"custom_protected_path", "workbench", "zot/acme/workbench", "clusters/prod/core/workbench.yaml"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dec, err := pol.Evaluate(ctx, PromotionPolicyRequest{
				DeployEnv:         "prod",
				TargetEnvironment: "canary-prod",
				Policy: CanaryAutoPromotePolicy{
					Enabled:           true,
					AllowedComponents: []string{tc.component},
					MaxBlastRadius:    1,
					ProtectedPaths:    []string{"clusters/prod/core/**"},
				},
				Pins: []DigestPin{
					{
						Component:    tc.component,
						ManifestPath: tc.manifest,
						Image:        tc.image,
						Digest:       digestAPIv1,
						SignatureRef: digestSigRef1,
					},
				},
				CheckResults:     passing,
				CanarySoakPassed: true,
			})
			if !errors.Is(err, deliverable.ErrHumanWait) {
				t.Fatalf("case %s MUST hard-block with ErrHumanWait even when enabled=true and ENV=vm passed, got err=%v dec=%+v", tc.name, err, dec)
			}
			if dec.AllowAutoPromote || !dec.RequireHumanGate || !dec.HardBlocked {
				t.Fatalf("case %s decision must set HardBlocked=true and RequireHumanGate=true, got %+v", tc.name, dec)
			}
		})
	}
}

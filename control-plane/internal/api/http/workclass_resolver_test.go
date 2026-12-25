package apihttp

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func TestTenantWorkClassResolverPreservesBaseOverlayAndBlocksWeakening(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "acme", Slug: "acme", Name: "Acme", Status: domain.TenantStatusActive})
		return err
	}); err != nil {
		t.Fatalf("UpsertTenant: %v", err)
	}

	// Operator -workclass-config base overlay:
	// - global protected_paths ("estate/secrets/**")
	// - custom operator workclass ("estate-custom")
	// - tightened defaults on autonomous-feature (max_usd=10, concurrency=2, extra protected path "estate/core/**")
	baseOverlayJSON := `{
		"version": "v1",
		"node": "prod-west",
		"planning_store": {"repo": "org/specs", "branch": "main"},
		"protected_paths": ["estate/secrets/**"],
		"workclasses": {
			"autonomous-feature": {
				"budget": {"max_usd": 10.0, "concurrency": 2},
				"scope": {"add_protected_paths": ["estate/core/**"]}
			},
			"estate-custom": {
				"description": "Operator custom workclass",
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {"pre_execute": "auto", "ship": "pr_review"},
				"verification_bar": {"require_tests": true},
				"scope": {"repos": ["org/app"]},
				"budget": {"max_usd": 8.0, "max_wall_clock": "30m", "max_retries": 1, "max_open_prs": 1, "max_spawn_depth": 1, "concurrency": 1},
				"escalation": {"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "halt"}
			}
		}
	}`
	baseCat, err := workclass.ParseOverlay([]byte(baseOverlayJSON))
	if err != nil {
		t.Fatalf("ParseOverlay(base): %v", err)
	}
	resolver := NewTenantWorkClassResolver(st, baseCat)

	// 1. Tenant adds a DB override tightening autonomous-feature max_usd=3.5 and
	//    adding a tenant-custom complete WorkClass.
	if err := st.WithTx(ctx, "acme", func(repos store.Repos) error {
		if _, err := repos.Catalog.CreateWorkClass(ctx, domain.WorkClassRecord{
			Name:       "autonomous-feature",
			ConfigJSON: `{"budget":{"max_usd":3.5},"scope":{"add_protected_paths":["tenant/extra/**"]}}`,
			Enabled:    true,
		}); err != nil {
			return err
		}
		_, err := repos.Catalog.CreateWorkClass(ctx, domain.WorkClassRecord{
			Name: "tenant-special",
			ConfigJSON: `{
				"description": "Tenant custom workclass",
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {"pre_execute": "auto", "ship": "pr_review"},
				"verification_bar": {"require_tests": true},
				"scope": {"repos": ["acme/service"]},
				"budget": {"max_usd": 4.0, "max_wall_clock": "20m", "max_retries": 1, "max_open_prs": 1, "max_spawn_depth": 1, "concurrency": 1},
				"escalation": {"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "halt"}
			}`,
			Enabled: true,
		})
		return err
	}); err != nil {
		t.Fatalf("seed tenant workclasses: %v", err)
	}

	resolved, err := resolver.ResolveCatalog(ctx, "acme")
	if err != nil {
		t.Fatalf("ResolveCatalog(acme): %v", err)
	}

	// Base metadata & custom operator workclass MUST survive!
	if resolved.Node() != "prod-west" {
		t.Fatalf("Node() = %q, want prod-west", resolved.Node())
	}
	if ps := resolved.PlanningStore(); ps == nil || ps.Repo != "org/specs" {
		t.Fatalf("PlanningStore() = %+v, want org/specs", ps)
	}
	if _, ok := resolved.Get("estate-custom"); !ok {
		t.Fatal("operator base custom workclass 'estate-custom' was dropped")
	}

	// Tightened base defaults AND base protected_paths MUST survive on autonomous-feature.
	af, ok := resolved.Get("autonomous-feature")
	if !ok {
		t.Fatal("missing autonomous-feature")
	}
	if af.Budget.MaxUSD != 3.5 {
		t.Fatalf("autonomous-feature max_usd = %g, want tenant-tightened 3.5", af.Budget.MaxUSD)
	}
	if af.Budget.Concurrency != 2 {
		t.Fatalf("autonomous-feature concurrency = %d, want operator-tightened 2", af.Budget.Concurrency)
	}
	for _, wantPath := range []string{"estate/secrets/**", "estate/core/**", "tenant/extra/**"} {
		if !slices.Contains(af.Scope.ProtectedPaths, wantPath) {
			t.Fatalf("autonomous-feature protected_paths missing %q: %v", wantPath, af.Scope.ProtectedPaths)
		}
	}

	// Brand-new tenant custom workclass MUST ALSO inherit operator global protected_paths!
	ts, ok := resolved.Get("tenant-special")
	if !ok {
		t.Fatal("missing tenant-special")
	}
	if !slices.Contains(ts.Scope.ProtectedPaths, "estate/secrets/**") {
		t.Fatalf("tenant-special missing operator global protected_path estate/secrets/**: %v", ts.Scope.ProtectedPaths)
	}

	// 2. Tenant attempt to loosen base budget ceiling (max_usd=25 > 10) MUST fail closed!
	if err := st.WithTx(ctx, "acme", func(repos store.Repos) error {
		recs, err := repos.Catalog.ListWorkClasses(ctx, store.WorkClassFilter{})
		if err != nil {
			return err
		}
		for _, r := range recs {
			if r.Name == "autonomous-feature" {
				_, err = repos.Catalog.UpdateWorkClass(ctx, domain.WorkClassRecord{
					ID:         r.ID,
					Name:       r.Name,
					ConfigJSON: `{"budget":{"max_usd":25.0}}`,
					Enabled:    true,
				})
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("update loosening workclass: %v", err)
	}
	if _, err := resolver.ResolveCatalog(ctx, "acme"); err == nil || !strings.Contains(err.Error(), "exceeds base ceiling") {
		t.Fatalf("expected budget ceiling rejection, got err=%v", err)
	}

	// 3. Tenant attempt to remove operator base protected_path MUST fail closed!
	if err := st.WithTx(ctx, "acme", func(repos store.Repos) error {
		recs, err := repos.Catalog.ListWorkClasses(ctx, store.WorkClassFilter{})
		if err != nil {
			return err
		}
		for _, r := range recs {
			if r.Name == "autonomous-feature" {
				_, err = repos.Catalog.UpdateWorkClass(ctx, domain.WorkClassRecord{
					ID:         r.ID,
					Name:       r.Name,
					ConfigJSON: `{"scope":{"remove_protected_paths":["estate/secrets/**"]}}`,
					Enabled:    true,
				})
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("update weakening protected_paths: %v", err)
	}
	if _, err := resolver.ResolveCatalog(ctx, "acme"); err == nil || !strings.Contains(err.Error(), "protected_paths") {
		t.Fatalf("expected protected_paths weakening rejection, got err=%v", err)
	}
}

func TestRemoteTaskServiceEnforcesTenantResolvedWorkClassCheckSpawn(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "acme", Slug: "acme", Name: "Acme", Status: domain.TenantStatusActive})
		return err
	}); err != nil {
		t.Fatalf("UpsertTenant: %v", err)
	}

	// Tenant tightens autonomous-feature to max_usd=2.0, concurrency=1 and adds custom workclass tenant-fast.
	if err := st.WithTx(ctx, "acme", func(repos store.Repos) error {
		if _, err := repos.Catalog.CreateWorkClass(ctx, domain.WorkClassRecord{
			Name:       "autonomous-feature",
			ConfigJSON: `{"budget":{"max_usd":2.0,"concurrency":1}}`,
			Enabled:    true,
		}); err != nil {
			return err
		}
		_, err := repos.Catalog.CreateWorkClass(ctx, domain.WorkClassRecord{
			Name: "tenant-fast",
			ConfigJSON: `{
				"description": "Tenant custom fast class",
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {"pre_execute": "auto", "ship": "pr_review"},
				"verification_bar": {"require_tests": true},
				"scope": {"repos": ["acme/app"]},
				"budget": {"max_usd": 3.0, "max_wall_clock": "15m", "max_retries": 1, "max_open_prs": 1, "max_spawn_depth": 1, "concurrency": 1},
				"escalation": {"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "halt"}
			}`,
			Enabled: true,
		})
		return err
	}); err != nil {
		t.Fatalf("seed workclasses: %v", err)
	}

	basePresets, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	resolver := NewTenantWorkClassResolver(st, basePresets)

	// Intentionally leave Catalog/Evaluator nil on RemoteTaskConfig so s.evaluator
	// is nil and ONLY the tenant-resolved eval is available (proving zero nil-deref
	// and proving eval.CheckSpawn is called instead of s.evaluator.CheckSpawn!).
	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:             st,
		Catalog:           nil,
		WorkClassResolver: resolver.ResolveCatalog,
		Dispatcher:        &stubDispatcher{},
		SignedApprovalVerifier: func(_ context.Context, _ map[string]any, _ domain.Principal) (bool, error) {
			return true, nil
		},
	})

	caller := domain.Principal{
		TenantID:   "acme",
		Username:   "alice",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodBearerToken,
	}
	tCtx := ContextWithTenantID(ctx, "acme")

	// 1. Estimated USD (5.0) exceeds tenant-tightened max_usd (2.0) -> MUST be rejected by eval.CheckSpawn!
	_, err = svc.DispatchTask(tCtx, map[string]any{
		"workclass":     "autonomous-feature",
		"repo":          "acme/app",
		"prompt":        "implement feature",
		"estimated_usd": 5.0,
	}, caller, TraceContext{})
	var rtErr *RemoteTaskError
	if !errors.As(err, &rtErr) || rtErr.Status != http.StatusForbidden || rtErr.Reason != string(workclass.ReasonBudgetExceeded) {
		t.Fatalf("expected 403 budget_exceeded from tenant-resolved eval.CheckSpawn, got err=%v (rtErr=%+v)", err, rtErr)
	}

	// 2. Within tenant budget (1.5 <= 2.0) -> allowed!
	if _, err := svc.DispatchTask(tCtx, map[string]any{
		"workclass":     "autonomous-feature",
		"repo":          "acme/app",
		"prompt":        "implement feature",
		"estimated_usd": 1.5,
	}, caller, TraceContext{}); err != nil {
		t.Fatalf("first within-budget dispatch failed: %v", err)
	}

	// 3. Second concurrent dispatch hits tenant-tightened concurrency=1 -> MUST be rejected by eval.CheckSpawn!
	_, err = svc.DispatchTask(tCtx, map[string]any{
		"workclass":     "autonomous-feature",
		"repo":          "acme/app",
		"prompt":        "second concurrent feature",
		"estimated_usd": 1.0,
	}, caller, TraceContext{})
	if !errors.As(err, &rtErr) || rtErr.Status != http.StatusForbidden || rtErr.Reason != string(workclass.ReasonConcurrencyExceeded) {
		t.Fatalf("expected 403 concurrency_limit_exceeded from tenant-resolved eval.CheckSpawn, got err=%v (rtErr=%+v)", err, rtErr)
	}

	// 4. Tenant-defined custom WorkClass "tenant-fast" (unknown to base presets!) -> allowed through eval.CheckSpawn!
	if _, err := svc.DispatchTask(tCtx, map[string]any{
		"workclass":     "tenant-fast",
		"repo":          "acme/app",
		"prompt":        "custom class task",
		"estimated_usd": 2.0,
	}, caller, TraceContext{}); err != nil {
		t.Fatalf("custom tenant-fast dispatch failed: %v", err)
	}
}

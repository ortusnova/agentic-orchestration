package ops

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
)

func TestPathPolicyEvaluatorProtectedPaths(t *testing.T) {
	eval := DefaultPolicyEvaluator("custom/locked/**")
	ctx := context.Background()

	t.Run("allows_non_protected_code_and_dev_manifests", func(t *testing.T) {
		paths := []string{
			"worker-daemon/internal/flows/forward.go",
			"control-plane/internal/egress/quota.go",
			"deploy/environments/dev.yml",
			"workbench/src/workbench/metrics.py",
		}
		res, err := eval.CheckPaths(ctx, WorkClassOpsRepair, paths)
		if err != nil {
			t.Fatalf("CheckPaths returned error: %v", err)
		}
		if !res.Allowed || len(res.BlockedPaths) != 0 {
			t.Fatalf("expected non-protected paths to be allowed, got %+v", res)
		}
	})

	protectedCases := []string{
		"deploy/environments/metal.yml",
		"deploy/environments/prod.yml",
		"deploy/environments/prod-us.yaml",
		"talos/controlplane.yaml",
		"talos/nodes/p1/patch.yaml",
		"secrets/db.yaml",
		"deploy/secrets/api-key.yaml",
		"deploy/k8s/app-secret.yaml",
		"clusters/prod/flux-system/gotk-sync.yaml",
		"flux/prod/apps/kustomization.yaml",
		".github/workflows/ci.yml",
		".forgejo/workflows/release.yml",
		"control-plane/nono/egress-profile.json",
		"control-plane/internal/pki/pki.go",
		"homelab-estate/environments/metal.yml",
		"manifests/eso/externalsecret.yaml",
		"deploy/cnpg/cluster.yaml",
		"k8s/rbac/clusterrole.yaml",
		"custom/locked/service.go",
	}
	for _, p := range protectedCases {
		t.Run("blocks_"+safeName(p), func(t *testing.T) {
			res, err := eval.CheckPaths(ctx, WorkClassOpsRepair, []string{"worker-daemon/internal/flows/forward.go", p})
			if err != nil {
				t.Fatalf("CheckPaths error: %v", err)
			}
			if res.Allowed {
				t.Fatalf("expected protected path %q to be blocked", p)
			}
			if !slices.Contains(res.BlockedPaths, p) {
				t.Fatalf("BlockedPaths = %v, want %q", res.BlockedPaths, p)
			}
			if len(res.MatchedRules) == 0 {
				t.Fatalf("expected matched rules for %q", p)
			}
		})
	}

	t.Run("blocks_traversal_absolute_and_invalid_paths", func(t *testing.T) {
		badPaths := []string{
			"../secrets/db.yaml",
			"worker-daemon/../../etc/passwd",
			"/etc/shadow",
			"C:/Windows/System32/drivers/etc/hosts",
			"foo\x00bar.go",
			"",
		}
		for _, bp := range badPaths {
			res, err := eval.CheckPaths(ctx, WorkClassOpsRepair, []string{bp})
			if err != nil {
				t.Fatalf("CheckPaths error for %q: %v", bp, err)
			}
			if res.Allowed {
				t.Fatalf("expected invalid path %q to be blocked fail-closed", bp)
			}
		}
	})

	t.Run("enforces_work_classes_and_fail_closed_defaults", func(t *testing.T) {
		if res, err := eval.CheckPaths(ctx, WorkClassProdMutation, []string{"worker-daemon/README.md"}); err != nil || res.Allowed {
			t.Fatalf("prod-mutation must never be allowed: %+v %v", res, err)
		}
		if res, err := eval.CheckPaths(ctx, WorkClassOpsTriage, nil); err != nil || !res.Allowed {
			t.Fatalf("ops-triage with empty paths should be allowed: %+v %v", res, err)
		}
		if res, err := eval.CheckPaths(ctx, WorkClassOpsTriage, []string{"README.md"}); err != nil || res.Allowed {
			t.Fatalf("ops-triage with mutated paths must be blocked: %+v %v", res, err)
		}
		if res, err := eval.CheckPaths(ctx, WorkClassOpsRepair, nil); err != nil || res.Allowed {
			t.Fatalf("ops-repair with empty paths must fail closed: %+v %v", res, err)
		}
		if res, err := eval.CheckPaths(ctx, WorkClass("unknown"), []string{"README.md"}); err != nil || res.Allowed {
			t.Fatalf("unknown work class must fail closed: %+v %v", res, err)
		}
		var nilEval *PathPolicyEvaluator
		if res, err := nilEval.CheckPaths(ctx, WorkClassOpsRepair, []string{"README.md"}); err != nil || res.Allowed {
			t.Fatalf("nil evaluator must fail closed: %+v %v", res, err)
		}
	})

	t.Run("enforces_allowed_prefixes", func(t *testing.T) {
		scoped := &PathPolicyEvaluator{AllowedPrefixes: []string{"worker-daemon/internal"}}
		if res, err := scoped.CheckPaths(ctx, WorkClassOpsRepair, []string{"worker-daemon/internal/flows/forward.go"}); err != nil || !res.Allowed {
			t.Fatalf("expected in-prefix path to pass: %+v %v", res, err)
		}
		if res, err := scoped.CheckPaths(ctx, WorkClassOpsRepair, []string{"workbench/src/workbench/cli.py"}); err != nil || res.Allowed {
			t.Fatalf("expected out-of-prefix path to fail closed: %+v %v", res, err)
		}
	})
}

type stubMCPCaller struct {
	called int
}

func (s *stubMCPCaller) CallTool(_ context.Context, _, _ string, _ any) (json.RawMessage, error) {
	s.called++
	return json.RawMessage(`{"ok":true}`), nil
}

func TestCheckReadOnlyToolAndMCPClient(t *testing.T) {
	allowed := []string{
		"query_alerts", "query_logs", "query_traces",
		"list_pod_events", "list_flux_events", "get_recent_commits",
		"get_output", "get_throughput_metrics", "search_openobserve",
	}
	for _, tool := range allowed {
		if err := CheckReadOnlyTool(tool); err != nil {
			t.Fatalf("expected read-only tool %q to be allowed, got %v", tool, err)
		}
	}

	forbidden := []string{
		"",
		"kubectl_apply",
		"patch_deployment",
		"delete_pod",
		"flux_reconcile",
		"get_and_delete",
		"scale_replicas",
		"exec_command",
		"restart_pod",
		"cordon_node",
		"drain_node",
		"put_secret",
		"merge_pr",
		"mystery_action",
	}
	for _, tool := range forbidden {
		if err := CheckReadOnlyTool(tool); !errors.Is(err, ErrMutatingToolForbidden) {
			t.Fatalf("expected tool %q to fail with ErrMutatingToolForbidden, got %v", tool, err)
		}
	}

	caller := &stubMCPCaller{}
	ro := &ReadOnlyMCPClient{Server: "cluster-ro", Caller: caller}
	if _, err := ro.Call(context.Background(), "kubectl_apply", map[string]string{"manifest": "x"}); !errors.Is(err, ErrMutatingToolForbidden) {
		t.Fatalf("mutating MCP call must be rejected: %v", err)
	}
	if caller.called != 0 {
		t.Fatalf("mutating MCP call must never reach underlying caller, called=%d", caller.called)
	}
	if _, err := ro.Call(context.Background(), "list_pod_events", map[string]string{"namespace": "factory"}); err != nil {
		t.Fatalf("read-only MCP call failed: %v", err)
	}
	if caller.called != 1 {
		t.Fatalf("expected 1 read-only call, got %d", caller.called)
	}
}

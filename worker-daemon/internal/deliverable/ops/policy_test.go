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
			"control-plane/internal/acpgateway/session.go",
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
		"deploy/environments/metal.yaml",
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
		"control-plane/internal/egress/quota.go",
		"control-plane/cmd/ao-control/main.go",
		"control-plane/cmd/cp-egress/main.go",
		"pkg/workclass/evaluator.go",
		"pkg/openspec/validate.go",
		".ael/system.k",
		".ael/ael.lock",
		"control-plane/internal/auth/oidc.go",
		"deploy/signing/cosign-policy.yaml",
		"k8s/dev/NetworkPolicy.yaml",
		"workclasses.json",
		"deploy/workclasses.yaml",
		"BOUNDARIES.md",
		"ortus-nova-specs/BOUNDARIES.md",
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
			"foo\nbar.go",
			"foo\rbar.go",
			"foo\x1fbar.go",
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

	t.Run("malformed_protected_paths_glob_fails_closed", func(t *testing.T) {
		badEval := DefaultPolicyEvaluator("deploy/[unclosed/**")
		res, err := badEval.CheckPaths(ctx, WorkClassOpsRepair, []string{"worker-daemon/internal/flows/forward.go"})
		if err != nil {
			t.Fatalf("CheckPaths error: %v", err)
		}
		if res.Allowed {
			t.Fatalf("malformed protected_paths rule must fail closed, got %+v", res)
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
		"get_deletePod",
		"list_applyManifest",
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

type recordingMCPCaller struct {
	calls     []string
	responses map[string]json.RawMessage
}

func (r *recordingMCPCaller) CallTool(_ context.Context, server, tool string, _ any) (json.RawMessage, error) {
	r.calls = append(r.calls, server+":"+tool)
	return r.responses[server+":"+tool], nil
}

func TestReadOnlyMCPAdaptersForOpenObserveAndCluster(t *testing.T) {
	caller := &recordingMCPCaller{
		responses: map[string]json.RawMessage{
			"openobserve-ro:query_alerts":   json.RawMessage(`{"alerts":[{"name":"High5xx","service":"api","namespace":"factory"}]}`),
			"openobserve-ro:query_logs":     json.RawMessage(`[{"level":"ERROR","service":"api","message":"boom"}]`),
			"openobserve-ro:query_traces":   json.RawMessage(`{"spans":[{"trace_id":"t1","span_id":"s1","service":"api","status":"error"}]}`),
			"cluster-ro:list_pod_events":    json.RawMessage(`{"pod_events":[{"namespace":"factory","pod":"api-1","reason":"BackOff","message":"crash"}]}`),
			"cluster-ro:list_flux_events":   json.RawMessage(`[{"namespace":"flux-system","kind":"Kustomization","name":"api","reason":"Ready","ready":true}]`),
			"cluster-ro:get_recent_commits": json.RawMessage(`{"commits":[{"sha":"abc1234","subject":"fix: bug","files":["worker-daemon/internal/flows/forward.go"]}]}`),
		},
	}

	oo := NewOpenObserveMCPClient(caller)
	cl := NewClusterROMCPClient(caller)
	ctx := context.Background()

	alerts, err := oo.QueryAlerts(ctx, AlertQuery{Service: "api"})
	if err != nil || len(alerts) != 1 || alerts[0].Name != "High5xx" {
		t.Fatalf("QueryAlerts = %+v, %v", alerts, err)
	}
	logs, err := oo.QueryLogs(ctx, LogQuery{Service: "api"})
	if err != nil || len(logs) != 1 || logs[0].Message != "boom" {
		t.Fatalf("QueryLogs = %+v, %v", logs, err)
	}
	traces, err := oo.QueryTraces(ctx, TraceQuery{Service: "api"})
	if err != nil || len(traces) != 1 || traces[0].TraceID != "t1" {
		t.Fatalf("QueryTraces = %+v, %v", traces, err)
	}
	pods, err := cl.ListPodEvents(ctx, ClusterQuery{Namespace: "factory"})
	if err != nil || len(pods) != 1 || pods[0].Pod != "api-1" {
		t.Fatalf("ListPodEvents = %+v, %v", pods, err)
	}
	flux, err := cl.ListFluxEvents(ctx, ClusterQuery{Namespace: "flux-system"})
	if err != nil || len(flux) != 1 || !flux[0].Ready {
		t.Fatalf("ListFluxEvents = %+v, %v", flux, err)
	}
	commits, err := cl.RecentCommits(ctx, CommitQuery{Repository: "ortusnova/agentic-orchestration"})
	if err != nil || len(commits) != 1 || commits[0].SHA != "abc1234" {
		t.Fatalf("RecentCommits = %+v, %v", commits, err)
	}

	want := []string{
		"openobserve-ro:query_alerts",
		"openobserve-ro:query_logs",
		"openobserve-ro:query_traces",
		"cluster-ro:list_pod_events",
		"cluster-ro:list_flux_events",
		"cluster-ro:get_recent_commits",
	}
	if !slices.Equal(caller.calls, want) {
		t.Fatalf("MCP calls = %v, want %v", caller.calls, want)
	}
}

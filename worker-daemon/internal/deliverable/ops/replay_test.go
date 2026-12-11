package ops

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// ---- Test doubles for replay & bounded remediation -------------------------

type mockHealthProber struct {
	mu    sync.Mutex
	res   HealthProbeResult
	err   error
	calls int
}

func (m *mockHealthProber) CheckHealth(_ context.Context, _, _ string) (HealthProbeResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	return m.res, m.err
}

type mockBoundedMergeSCM struct {
	mu        sync.Mutex
	prReqs    []PullRequestRequest
	mergeReqs []MergePullRequestRequest
	prNum     int
	prErr     error
	mergeErr  error
}

func (m *mockBoundedMergeSCM) EnsurePullRequest(_ context.Context, req PullRequestRequest) (PullRequest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prReqs = append(m.prReqs, req)
	if m.prErr != nil {
		return PullRequest{}, m.prErr
	}
	m.prNum++
	return PullRequest{
		Number:  m.prNum,
		URL:     "https://github.com/ortusnova/agentic-orchestration/pull/701",
		HeadSHA: req.HeadSHA,
	}, nil
}

func (m *mockBoundedMergeSCM) MergePullRequest(_ context.Context, req MergePullRequestRequest) (MergePullRequestResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mergeReqs = append(m.mergeReqs, req)
	if m.mergeErr != nil {
		return MergePullRequestResult{}, m.mergeErr
	}
	return MergePullRequestResult{
		Merged:      true,
		MergeCommit: "merged-" + req.HeadSHA[:min(8, len(req.HeadSHA))],
	}, nil
}

// ---- Scenario 1: End-to-End Replay -----------------------------------------

func TestReplayACPGatewayMemoryStallToRepairPRAndAfterActionReport(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)

	// Real HTTP intake connector receiving the JSON+Markdown after-action report.
	var (
		intakeMu   sync.Mutex
		intakeDocs []AfterActionDocument
		intakeAuth string
	)
	intakeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		intakeMu.Lock()
		defer intakeMu.Unlock()
		intakeAuth = r.Header.Get("Authorization")
		var doc AfterActionDocument
		if err := json.NewDecoder(r.Body).Decode(&doc); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		intakeDocs = append(intakeDocs, doc)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"item_id":"intake-aar-1"}`))
	}))
	defer intakeSrv.Close()

	tokenFile := filepath.Join(t.TempDir(), "intake-token")
	if err := os.WriteFile(tokenFile, []byte("intake-secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	oo := &mockOpenObserveRO{
		alerts: []AlertRecord{
			{
				ID:        "oo-alert-acp-mem-1",
				Name:      "ACPGatewayCgroupMemoryStall",
				Severity:  "critical",
				State:     "firing",
				Service:   "acp-gateway",
				Namespace: "factory",
				Message:   "acp-gateway cgroup memory.events max=14 (high working set 94%) and session initialize failed",
				Labels: map[string]string{
					"memory_events_max":      "14",
					"memory_working_set_pct": "94",
				},
				Timestamp: now,
			},
		},
		logs: []LogEntry{
			{
				Timestamp:    now.Add(-20 * time.Second),
				Level:        "ERROR",
				Service:      "acp-gateway",
				Namespace:    "factory",
				Pod:          "acp-gateway-6b8d7-x9q2p",
				Message:      "acp-gateway session: initialize failed: context deadline exceeded under cgroup memory throttling",
				TraceID:      "trace-acp-mem-01",
				WorkstreamID: "ws-sre-replay-1",
			},
			{
				Timestamp: now.Add(-10 * time.Second),
				Level:     "ERROR",
				Service:   "acp-gateway",
				Namespace: "factory",
				Pod:       "acp-gateway-6b8d7-x9q2p",
				Message:   "acp-gateway-relay: fallback initialize failed",
				TraceID:   "trace-acp-mem-02",
			},
		},
		traces: []TraceSpan{
			{
				TraceID:      "trace-acp-mem-01",
				SpanID:       "span-init-1",
				Service:      "acp-gateway",
				Operation:    "agent.Initialize",
				Status:       "error",
				ErrorMessage: "initialize failed",
				DurationMs:   30012.5,
				WorkstreamID: "ws-sre-replay-1",
			},
		},
	}
	cl := &mockClusterRO{
		pods: []PodEvent{
			{
				Namespace: "factory",
				Pod:       "acp-gateway-6b8d7-x9q2p",
				Type:      "Warning",
				Reason:    "MemoryPressure",
				Message:   "cgroup memory.events max > 0; working set near limit",
				Count:     5,
				LastSeen:  now,
			},
		},
		commits: []CommitRef{
			{
				SHA:        "deadbeef1234567890",
				Repository: "ortusnova/agentic-orchestration",
				Author:     "eng@ortusnova",
				Subject:    "feat(acp-gateway): allow unbounded concurrent initialize sessions",
				Files:      []string{"control-plane/internal/acpgateway/session.go"},
				Timestamp:  now.Add(-25 * time.Minute),
			},
		},
	}

	inbox := &mockInbox{}
	spawner := &mockSpawner{}
	scm := &mockSCM{}
	briefs := NewMemoryBriefStore()
	telemetry := &MemoryTelemetryRecorder{}
	verifier := &mockDevVerifier{
		res: VerificationResult{
			Passed:      true,
			Environment: "dev",
			EnvMode:     "vm",
			Summary:     "make ENV=vm test-acp-gateway passed (memory.events max=0)",
			Commands:    []string{"ENV=vm go test -race ./internal/acpgateway/..."},
		},
	}
	repairExec := &mockRepairExecutor{
		out: RepairOutput{
			SessionID:    "acp-repair-mem-1",
			HeadSHA:      "cafebabe1234567890abcdef",
			Branch:       "ops-repair/acp-gateway-cgroup-mem",
			ChangedPaths: []string{"control-plane/internal/acpgateway/session.go"},
			DiffSummary:  "Bound concurrent ACP initialize sessions and release buffers on init error.",
		},
	}

	multiSink := &MultiAfterActionSink{
		Sinks: []AfterActionSink{
			&InboxAfterActionSink{Inbox: inbox},
			&HTTPIntakeAfterActionSink{
				Name:      "workstream-intake",
				Endpoint:  intakeSrv.URL,
				TokenFile: tokenFile,
			},
		},
	}

	adapter := &Adapter{
		Config: Config{
			WorkspaceRoot: t.TempDir(),
			ACPBrokerURL:  "acp://acp-broker.factory.svc.cluster.local",
		},
		OpenObserve: oo,
		Cluster:     cl,
		Policy:      DefaultPolicyEvaluator(),
		Spawner:     spawner,
		Repair:      repairExec,
		Verifier:    verifier,
		SCM:         scm,
		Inbox:       inbox,
		Briefs:      briefs,
		AfterAction: multiSink,
		Telemetry:   telemetry,
		Now:         func() time.Time { return now },
	}
	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}

	// Step 1: OpenObserve alert fires into ops-triage.
	triageWS := deliverable.WorkstreamContext{
		WorkstreamID: "ws-sre-replay-1",
		RunID:        "run-triage-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		Input: mustJSON(t, OpsSpec{
			Workflow:   WorkflowTriage,
			EventKind:  EventAlertFired,
			Repository: "ortusnova/agentic-orchestration",
			Alert: &AlertInput{
				AlertID:   "oo-alert-acp-mem-1",
				AlertName: "ACPGatewayCgroupMemoryStall",
				Severity:  "critical",
				Service:   "acp-gateway",
				Namespace: "factory",
				Summary:   "acp-gateway cgroup memory.events max > 0 and initialize failed",
				Labels:    map[string]string{"memory_events_max": "14"},
				FiredAt:   now,
			},
		}),
	}

	triageOut, err := deliverable.Run(context.Background(), reg, triageWS, nil)
	if err != nil {
		t.Fatalf("ops-triage replay failed: %v", err)
	}
	if !triageOut.Ship.Shipped || triageOut.Ship.Metadata["repair_spawned"] != "true" {
		t.Fatalf("expected ops-triage to spawn ops-repair, got %+v", triageOut.Ship)
	}
	if triageOut.Session.Metadata["playbook_id"] != string(PlaybookACPGatewayMemoryPressure) {
		t.Fatalf("playbook_id = %q, want %q", triageOut.Session.Metadata["playbook_id"], PlaybookACPGatewayMemoryPressure)
	}
	if len(spawner.reqs) != 1 {
		t.Fatalf("expected 1 spawned ops-repair workstream, got %d", len(spawner.reqs))
	}
	spawnReq := spawner.reqs[0]
	if spawnReq.Brief.Playbook == nil || spawnReq.Brief.Playbook.ID != PlaybookACPGatewayMemoryPressure {
		t.Fatalf("spawned brief missing acp-gateway playbook match: %+v", spawnReq.Brief.Playbook)
	}
	if spawnReq.Brief.Playbook.SubMode != "cgroup_memory_stall_and_init_failed" {
		t.Fatalf("sub_mode = %q, want cgroup_memory_stall_and_init_failed", spawnReq.Brief.Playbook.SubMode)
	}
	if spawnReq.Brief.Playbook.Findings["cgroup_memory_events_max"] != "14" {
		t.Fatalf("cgroup_memory_events_max = %q, want 14", spawnReq.Brief.Playbook.Findings["cgroup_memory_events_max"])
	}
	if !strings.Contains(spawnReq.Brief.RootCause, "memory.events max=14") || !strings.Contains(spawnReq.Brief.RootCause, "initialize failed") {
		t.Fatalf("root cause did not correlate cgroup memory pressure and initialize failed: %s", spawnReq.Brief.RootCause)
	}
	if spawnReq.VerificationEnv != "dev" || spawnReq.EnvMode != "vm" {
		t.Fatalf("expected dev/ENV=vm verification target, got %s/%s", spawnReq.VerificationEnv, spawnReq.EnvMode)
	}

	// Step 2: Spawned ops-repair executes, verifies in dev/ENV=vm, opens PR, and emits after-action report.
	repairWS := deliverable.WorkstreamContext{
		WorkstreamID: spawnReq.ParentWorkstreamID + "-repair",
		RunID:        "run-repair-1",
		Deliverable:  Kind,
		DeployEnv:    "dev",
		Input: mustJSON(t, OpsSpec{
			Workflow:            WorkflowRepair,
			EventKind:           EventRepairRequested,
			IncidentFingerprint: spawnReq.IncidentFingerprint,
			Repository:          spawnReq.Repository,
			BaseBranch:          spawnReq.BaseBranch,
			Branch:              spawnReq.Branch,
			TargetPaths:         spawnReq.TargetPaths,
			VerificationEnv:     spawnReq.VerificationEnv,
			EnvMode:             spawnReq.EnvMode,
			IncidentBrief:       &spawnReq.Brief,
		}),
	}

	repairOut, err := deliverable.Run(context.Background(), reg, repairWS, nil)
	if err != nil {
		t.Fatalf("ops-repair replay failed: %v", err)
	}
	if !repairOut.Ship.Shipped || repairOut.Ship.Metadata["pr_created"] != "true" {
		t.Fatalf("expected ops-repair PR to be created, got %+v", repairOut.Ship)
	}
	if verifier.called != 1 {
		t.Fatalf("expected DevVerifier.VerifyDevVM to run once, called=%d", verifier.called)
	}
	if len(scm.reqs) != 1 || !scm.reqs[0].Draft {
		t.Fatalf("expected 1 draft PR, got %+v", scm.reqs)
	}

	// Verify structured JSON+Markdown after-action report arrived at BOTH ao inbox and intake connector.
	if len(inbox.items) != 1 || inbox.items[0].Workflow != "after-action" {
		t.Fatalf("expected 1 after-action report in ao inbox, got %+v", inbox.items)
	}
	if !strings.Contains(inbox.items[0].BriefMarkdown, "# After-Action Report:") || !strings.Contains(inbox.items[0].BriefMarkdown, "ENV=vm") {
		t.Fatalf("ao inbox after-action markdown missing expected fields:\n%s", inbox.items[0].BriefMarkdown)
	}

	intakeMu.Lock()
	defer intakeMu.Unlock()
	if intakeAuth != "Bearer intake-secret-token" {
		t.Fatalf("intake connector auth = %q, want Bearer token", intakeAuth)
	}
	if len(intakeDocs) != 1 {
		t.Fatalf("expected 1 after-action document at intake connector, got %d", len(intakeDocs))
	}
	doc := intakeDocs[0]
	if doc.Report.PlaybookID != PlaybookACPGatewayMemoryPressure || doc.Report.Outcome != OutcomePROpened {
		t.Fatalf("unexpected after-action report: %+v", doc.Report)
	}
	if doc.Report.Verification == nil || !doc.Report.Verification.Passed || doc.Report.Verification.Environment != "dev" || doc.Report.Verification.EnvMode != "vm" {
		t.Fatalf("after-action report missing dev/ENV=vm verification proof: %+v", doc.Report.Verification)
	}
	if doc.Report.PRURL == "" || !strings.Contains(doc.Markdown, doc.Report.PRURL) {
		t.Fatalf("after-action report missing PR URL: %+v", doc)
	}
}

// ---- All 5 Live Operational Failure Mode Playbooks -------------------------

func TestAllFiveSREPlaybooks(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC)

	if len(DefaultPlaybooks()) != 5 {
		t.Fatalf("expected 5 registered SRE playbooks, got %d", len(DefaultPlaybooks()))
	}

	t.Run("1_acp_gateway_memory_pressure_and_initialize_failed", func(t *testing.T) {
		spec := OpsSpec{
			Workflow:   WorkflowTriage,
			Repository: "ortusnova/agentic-orchestration",
			Alert: &AlertInput{
				AlertName: "ACPGatewayMemoryPressure",
				Service:   "acp-gateway",
				Namespace: "factory",
				Summary:   "cgroup memory.events max > 0 and high working set",
			},
		}
		ev := CorrelationEvidence{
			Logs: []LogEntry{{Service: "acp-gateway", Pod: "acp-gateway-0", Level: "ERROR", Message: "acp-gateway session: initialize failed"}},
		}
		match, ok := EvaluatePlaybooks(spec, ev, now)
		if !ok || match.ID != PlaybookACPGatewayMemoryPressure {
			t.Fatalf("got %+v, ok=%v; want %s", match, ok, PlaybookACPGatewayMemoryPressure)
		}
		if !match.AutoRemediable || match.SubMode != "cgroup_memory_stall_and_init_failed" {
			t.Fatalf("unexpected acp-gateway match: %+v", match)
		}
	})

	t.Run("2_sortie_transient_platform_fault_open_gt_5m", func(t *testing.T) {
		spec := OpsSpec{
			Workflow: WorkflowTriage,
			SortieFault: &SortieFaultInput{
				FaultID:      "flt-transient-42",
				Kind:         "forge_rate_limit",
				OpenedAt:     now.Add(-8 * time.Minute),
				Service:      "sortie",
				Namespace:    "factory",
				PersonAction: "",
			},
		}
		match, ok := EvaluatePlaybooks(spec, CorrelationEvidence{}, now)
		if !ok || match.ID != PlaybookSortieTransientFault {
			t.Fatalf("got %+v, ok=%v; want %s", match, ok, PlaybookSortieTransientFault)
		}
		if match.RecommendedAction.Kind != ActionSortieFaultClear || !match.AutoRemediable || match.Findings["fault_id"] != "flt-transient-42" {
			t.Fatalf("expected ActionSortieFaultClear for >5m transient fault, got %+v", match)
		}

		// Fault within 5m grace window -> ActionNoOp.
		specFresh := spec
		freshCopy := *spec.SortieFault
		freshCopy.OpenedAt = now.Add(-3 * time.Minute)
		specFresh.SortieFault = &freshCopy
		matchFresh, ok := EvaluatePlaybooks(specFresh, CorrelationEvidence{}, now)
		if !ok || matchFresh.RecommendedAction.Kind != ActionNoOp || matchFresh.AutoRemediable {
			t.Fatalf("expected ActionNoOp within 5m grace window, got %+v", matchFresh)
		}

		// Fault with person_action -> human gate escalation, NEVER auto-clear!
		specPerson := spec
		personCopy := *spec.SortieFault
		personCopy.PersonAction = "Rotate Forgejo PAT in ESO"
		specPerson.SortieFault = &personCopy
		matchPerson, ok := EvaluatePlaybooks(specPerson, CorrelationEvidence{}, now)
		if !ok || matchPerson.AutoRemediable || !matchPerson.RequiresHumanGate || matchPerson.RecommendedAction.Kind != ActionManualInvestigation {
			t.Fatalf("fault with person_action must escalate to human, got %+v", matchPerson)
		}
	})

	t.Run("3_plan_sync_sidecar_all_three_submodes", func(t *testing.T) {
		// 3a: could not clone/fetch
		mClone, ok := EvaluatePlaybooks(OpsSpec{
			Workflow:    WorkflowTriage,
			Repository:  "ortusnova/agentic-orchestration",
			TargetPaths: []string{"control-plane/internal/plansync/sync.go"},
			Alert: &AlertInput{
				AlertName: "PlanSyncFetchFailure",
				Service:   "plan-sync",
				Namespace: "factory",
				Summary:   "plan-sync: could not clone/fetch upstream planning store",
			},
		}, CorrelationEvidence{}, now)
		if !ok || mClone.ID != PlaybookPlanSyncFailure || mClone.SubMode != "clone_fetch_error" || mClone.RecommendedAction.Kind != ActionCodeFix {
			t.Fatalf("unexpected plan-sync clone/fetch match: %+v", mClone)
		}

		// 3b: planlib graph failed
		mGraph, ok := EvaluatePlaybooks(OpsSpec{
			Workflow:    WorkflowTriage,
			Repository:  "ortusnova/agentic-orchestration",
			TargetPaths: []string{"sortie/internal/planlib/graph.go"},
			Alert: &AlertInput{
				AlertName: "PlanSyncGraphFailed",
				Service:   "plan-sync",
				Namespace: "factory",
				Summary:   "plan-sync sidecar: planlib graph failed: dependency cycle detected",
			},
		}, CorrelationEvidence{}, now)
		if !ok || mGraph.ID != PlaybookPlanSyncFailure || mGraph.SubMode != "planlib_graph_failed" || mGraph.RecommendedAction.Kind != ActionCodeFix {
			t.Fatalf("unexpected plan-sync planlib graph match: %+v", mGraph)
		}

		// 3c: history rewrite refused -> strict human gate + security boundary, never auto-remediate!
		mRewrite, ok := EvaluatePlaybooks(OpsSpec{
			Workflow: WorkflowTriage,
			Alert: &AlertInput{
				AlertName: "PlanSyncHistoryRewrite",
				Service:   "plan-sync",
				Namespace: "factory",
				Summary:   "plan-sync: history rewrite refused on origin/main",
			},
		}, CorrelationEvidence{}, now)
		if !ok || mRewrite.ID != PlaybookPlanSyncFailure || mRewrite.SubMode != "history_rewrite_refused" {
			t.Fatalf("unexpected plan-sync history rewrite match: %+v", mRewrite)
		}
		if mRewrite.AutoRemediable || !mRewrite.RequiresHumanGate || !mRewrite.SecurityBoundary || mRewrite.RecommendedAction.Kind != ActionManualInvestigation {
			t.Fatalf("history rewrite refused must require human verification, got %+v", mRewrite)
		}
	})

	t.Run("4_otel_collector_memory_gt_80_pct", func(t *testing.T) {
		mHigh, ok := EvaluatePlaybooks(OpsSpec{
			Workflow:    WorkflowTriage,
			Repository:  "ortusnova/agentic-orchestration",
			TargetPaths: []string{"deploy/environments/dev.yml"},
			Alert: &AlertInput{
				AlertName: "OTelCollectorHighMemory",
				Service:   "otel-collector",
				Namespace: "observability",
				Summary:   "otel-collector memory utilization at 87.5% (> 80%)",
				Labels:    map[string]string{"memory_utilization_pct": "87.5"},
			},
		}, CorrelationEvidence{}, now)
		if !ok || mHigh.ID != PlaybookOTelCollectorMemory || mHigh.SubMode != "memory_saturation_gt_80pct" || !mHigh.AutoRemediable {
			t.Fatalf("unexpected otel-collector >80%% match: %+v", mHigh)
		}

		// Below threshold (72%) -> ActionNoOp.
		mLow, ok := EvaluatePlaybooks(OpsSpec{
			Workflow: WorkflowTriage,
			Alert: &AlertInput{
				AlertName: "OTelCollectorMemoryCheck",
				Service:   "otel-collector",
				Namespace: "observability",
				Summary:   "otel-collector memory at 72%",
				Labels:    map[string]string{"memory_utilization_pct": "72"},
			},
		}, CorrelationEvidence{}, now)
		if !ok || mLow.ID != PlaybookOTelCollectorMemory || mLow.RecommendedAction.Kind != ActionNoOp || mLow.AutoRemediable {
			t.Fatalf("expected ActionNoOp for otel-collector memory <= 80%%, got %+v", mLow)
		}
	})

	t.Run("5_pod_crashloopbackoff_and_oomkilled", func(t *testing.T) {
		mPod, ok := EvaluatePlaybooks(OpsSpec{
			Workflow:   WorkflowTriage,
			Repository: "ortusnova/agentic-orchestration",
			Alert: &AlertInput{
				AlertName: "PodOOMKilledCrashLoop",
				Service:   "workbench",
				Namespace: "factory",
				Summary:   "workbench pod repeatedly OOMKilled and in CrashLoopBackOff",
			},
		}, CorrelationEvidence{
			PodEvents: []PodEvent{
				{Namespace: "factory", Pod: "workbench-7d9f-a1b2", Reason: "OOMKilled", Message: "container exited with exit code 137", Count: 2},
				{Namespace: "factory", Pod: "workbench-7d9f-a1b2", Reason: "CrashLoopBackOff", Message: "Back-off restarting failed container", Count: 4},
			},
			RecentCommits: []CommitRef{
				{SHA: "1234567890abcdef", Repository: "ortusnova/agentic-orchestration", Subject: "feat(workbench): cache full log buffer", Files: []string{"workbench/src/workbench/metrics.py"}},
			},
		}, now)
		if !ok || mPod.ID != PlaybookPodCrashLoopOOM || mPod.SubMode != "oom_killed_and_crashloop" {
			t.Fatalf("unexpected pod CrashLoop/OOM match: %+v", mPod)
		}
		if !mPod.AutoRemediable || mPod.RecommendedAction.Kind != ActionCodeFix || !slices.Contains(mPod.RecommendedAction.TargetPaths, "workbench/src/workbench/metrics.py") {
			t.Fatalf("expected bounded code fix for correlated OOM/CrashLoop commit, got %+v", mPod)
		}
	})
}

// ---- Scenario 2: Transient Sortie Fault Clearing ---------------------------

func TestSortieTransientFaultAutonomousClearAndOptIn(t *testing.T) {
	now := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)

	var (
		mu             sync.Mutex
		actionDoneHits int
		lastAuth       string
		liveFault      = SortieFault{
			ID:       "flt-901",
			Kind:     "transient_github_502",
			Open:     true,
			OpenedAt: now.Add(-7 * time.Minute),
		}
	)
	sortieSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		lastAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/platform-faults/flt-901":
			_ = json.NewEncoder(w).Encode(liveFault)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/platform-faults/flt-901/action-done":
			actionDoneHits++
			_ = json.NewEncoder(w).Encode(SortieActionDoneResult{FaultID: "flt-901", Cleared: true, Status: "cleared"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer sortieSrv.Close()

	tokPath := filepath.Join(t.TempDir(), "sortie-token")
	if err := os.WriteFile(tokPath, []byte("sortie-ctrl-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sortieClient := &HTTPSortieClient{BaseURL: sortieSrv.URL, TokenFile: tokPath}

	t.Run("disabled_by_default_blocks_with_ErrHumanWait", func(t *testing.T) {
		sink := &MemoryAfterActionSink{Name: "ao-inbox"}
		eng := &RemediationEngine{
			Policy:      BoundedRemediationPolicy{}, // Enabled defaults to false!
			Cooldown:    NewMemoryCooldownTracker(),
			Sortie:      sortieClient,
			Health:      &mockHealthProber{res: HealthProbeResult{Healthy: true, Summary: "all healthy"}},
			AfterAction: sink,
			Now:         func() time.Time { return now },
		}
		_, err := eng.ClearTransientSortieFault(context.Background(), SortieFaultClearRequest{
			Workstream:          deliverable.WorkstreamContext{WorkstreamID: "ws-flt-1", RunID: "r1", DeployEnv: "prod"},
			IncidentFingerprint: "inc-flt-901",
			FaultID:             "flt-901",
			OpenDuration:        7 * time.Minute,
		})
		if !errors.Is(err, deliverable.ErrHumanWait) || !errors.Is(err, ErrRemediationDisabled) {
			t.Fatalf("disabled policy must fail closed with ErrHumanWait, got %v", err)
		}
		if actionDoneHits != 0 {
			t.Fatalf("expected 0 action-done calls when disabled, got %d", actionDoneHits)
		}
	})

	t.Run("opted_in_clears_recovered_stale_transient_fault_and_emits_report", func(t *testing.T) {
		inbox := &mockInbox{}
		intakeSink := &MemoryAfterActionSink{Name: "workstream-intake"}
		cooldown := NewMemoryCooldownTracker()
		health := &mockHealthProber{res: HealthProbeResult{Healthy: true, Summary: "sortie + forge probes 200 OK"}}

		eng := &RemediationEngine{
			Policy: BoundedRemediationPolicy{
				Enabled:  true,
				Cooldown: 15 * time.Minute,
			},
			Cooldown: cooldown,
			Sortie:   sortieClient,
			Health:   health,
			AfterAction: &MultiAfterActionSink{
				Sinks: []AfterActionSink{
					&InboxAfterActionSink{Inbox: inbox},
					intakeSink,
				},
			},
			Now: func() time.Time { return now },
		}

		// Run end-to-end through ops-triage adapter!
		adapter := &Adapter{
			OpenObserve: &mockOpenObserveRO{},
			Cluster:     &mockClusterRO{},
			Policy:      DefaultPolicyEvaluator(),
			Inbox:       inbox,
			Remediation: eng,
			Now:         func() time.Time { return now },
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-sortie-clear-1",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:            WorkflowTriage,
				EventKind:           EventAlertFired,
				IncidentFingerprint: "inc-sortie-flt-901",
				SortieFault: &SortieFaultInput{
					FaultID:   "flt-901",
					Kind:      "transient_github_502",
					OpenedAt:  now.Add(-7 * time.Minute),
					Service:   "sortie",
					Namespace: "factory",
				},
			}),
		}

		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if err != nil {
			t.Fatalf("ops-triage Sortie fault clear failed: %v", err)
		}
		if !out.Ship.Shipped || out.Ship.Metadata["fault_cleared"] != "true" || out.Ship.Metadata["fault_id"] != "flt-901" {
			t.Fatalf("unexpected ship result: %+v", out.Ship)
		}
		mu.Lock()
		hits := actionDoneHits
		auth := lastAuth
		mu.Unlock()
		if hits != 1 || auth != "Bearer sortie-ctrl-token" {
			t.Fatalf("expected 1 authenticated POST action-done, got hits=%d auth=%q", hits, auth)
		}
		if len(inbox.items) != 1 || len(intakeSink.Reports()) != 1 {
			t.Fatalf("expected after-action report at ao inbox and intake sink: inbox=%d intake=%d", len(inbox.items), len(intakeSink.Reports()))
		}
		if intakeSink.Reports()[0].Report.Outcome != OutcomeFaultCleared {
			t.Fatalf("outcome = %q, want %q", intakeSink.Reports()[0].Report.Outcome, OutcomeFaultCleared)
		}

		// Immediate second attempt with same fingerprint is suppressed by cooldown!
		_, err2 := eng.ClearTransientSortieFault(context.Background(), SortieFaultClearRequest{
			Workstream:          ws,
			IncidentFingerprint: "inc-sortie-flt-901",
			FaultID:             "flt-901",
			OpenDuration:        8 * time.Minute,
		})
		if !errors.Is(err2, ErrCooldownActive) {
			t.Fatalf("expected ErrCooldownActive on immediate repeat, got %v", err2)
		}
	})

	t.Run("refuses_when_health_unhealthy_or_person_action_present", func(t *testing.T) {
		beforeHits := actionDoneHits
		eng := &RemediationEngine{
			Policy:   BoundedRemediationPolicy{Enabled: true},
			Cooldown: NewMemoryCooldownTracker(),
			Sortie:   sortieClient,
			Health:   &mockHealthProber{res: HealthProbeResult{Healthy: false, Summary: "forge still returning 502"}},
			Now:      func() time.Time { return now },
		}
		_, err := eng.ClearTransientSortieFault(context.Background(), SortieFaultClearRequest{
			IncidentFingerprint: "inc-unhealthy",
			FaultID:             "flt-901",
			OpenDuration:        9 * time.Minute,
		})
		if !errors.Is(err, ErrHealthProbeFailed) {
			t.Fatalf("expected ErrHealthProbeFailed when unhealthy, got %v", err)
		}

		// Live fault suddenly has person_action -> ErrHumanWait.
		mu.Lock()
		liveFault.PersonAction = "Manual operator verification required"
		mu.Unlock()
		defer func() {
			mu.Lock()
			liveFault.PersonAction = ""
			mu.Unlock()
		}()
		eng.Health = &mockHealthProber{res: HealthProbeResult{Healthy: true, Summary: "healthy"}}
		_, err = eng.ClearTransientSortieFault(context.Background(), SortieFaultClearRequest{
			IncidentFingerprint: "inc-person-action",
			FaultID:             "flt-901",
			OpenDuration:        9 * time.Minute,
		})
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait when person_action present, got %v", err)
		}
		if actionDoneHits != beforeHits {
			t.Fatalf("expected zero additional action-done POSTs, got %d", actionDoneHits-beforeHits)
		}
	})
}

// ---- Cooldown & Anti-Thrash (-race concurrency proof) ----------------------

func TestBoundedRemediationCooldownAntiThrashConcurrent(t *testing.T) {
	base := time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC)
	tracker := NewMemoryCooldownTracker()
	pol := BoundedRemediationPolicy{
		Enabled:              true,
		Cooldown:             10 * time.Minute,
		AntiThrashWindow:     1 * time.Hour,
		MaxAttemptsPerWindow: 2,
	}

	// Race 16 goroutines on the same incident_fingerprint at t=0: strictly 1 succeeds.
	var wins atomic.Int32
	var cooldownErrs atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			err := tracker.CheckAndRecord("inc-race-fp", base, pol)
			if err == nil {
				wins.Add(1)
			} else if errors.Is(err, ErrCooldownActive) {
				cooldownErrs.Add(1)
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 || cooldownErrs.Load() != 15 {
		t.Fatalf("concurrent race: wins=%d cooldownErrs=%d, want 1 and 15", wins.Load(), cooldownErrs.Load())
	}

	// After 11m (> 10m cooldown), attempt #2 succeeds.
	if err := tracker.CheckAndRecord("inc-race-fp", base.Add(11*time.Minute), pol); err != nil {
		t.Fatalf("attempt #2 after cooldown failed: %v", err)
	}
	// After another 11m (still inside 1h window), attempt #3 trips MaxAttemptsPerWindow=2!
	if err := tracker.CheckAndRecord("inc-race-fp", base.Add(22*time.Minute), pol); !errors.Is(err, ErrAntiThrashTripped) {
		t.Fatalf("attempt #3 must trip ErrAntiThrashTripped, got %v", err)
	}
	// After the 1h window rolls past attempt #1 (at +61m), a new attempt succeeds.
	if err := tracker.CheckAndRecord("inc-race-fp", base.Add(61*time.Minute), pol); err != nil {
		t.Fatalf("attempt after anti-thrash window rolled over failed: %v", err)
	}
}

// ---- Bounded Fix Dev/VM Verification & Optional Auto-Merge -----------------

func TestBoundedFixDevVMVerificationAndAutoMerge(t *testing.T) {
	now := time.Date(2026, 12, 11, 17, 0, 0, 0, time.UTC)
	scm := &mockBoundedMergeSCM{}
	verifier := &mockDevVerifier{
		res: VerificationResult{
			Passed:      true,
			Environment: "dev",
			EnvMode:     "vm",
			Summary:     "ENV=vm tests passed",
		},
	}
	sink := &MemoryAfterActionSink{Name: "ao-inbox"}
	eng := &RemediationEngine{
		Policy: BoundedRemediationPolicy{
			Enabled:             true,
			AllowBoundedPRMerge: true,
			Cooldown:            15 * time.Minute,
		},
		PolicyEval:  DefaultPolicyEvaluator(),
		Cooldown:    NewMemoryCooldownTracker(),
		Verifier:    verifier,
		SCM:         scm,
		MergeSCM:    scm,
		AfterAction: sink,
		Now:         func() time.Time { return now },
	}

	req := BoundedFixRequest{
		Workstream: deliverable.WorkstreamContext{WorkstreamID: "ws-bounded-1", RunID: "r1", DeployEnv: "dev"},
		Spec: OpsSpec{
			Workflow:            WorkflowRepair,
			IncidentFingerprint: "inc-bounded-merge-1",
			Repository:          "ortusnova/agentic-orchestration",
			BaseBranch:          "main",
			Branch:              "ops-repair/bounded-fix-1",
			TargetPaths:         []string{"control-plane/internal/acpgateway/session.go"},
			VerificationEnv:     "dev",
			EnvMode:             "vm",
		},
		RepairSpec: RepairSpec{
			WorkstreamID:        "ws-bounded-1",
			IncidentFingerprint: "inc-bounded-merge-1",
			WorkClass:           WorkClassOpsRepair,
			Repository:          "ortusnova/agentic-orchestration",
			BaseBranch:          "main",
			Branch:              "ops-repair/bounded-fix-1",
			TargetPaths:         []string{"control-plane/internal/acpgateway/session.go"},
			VerificationEnv:     "dev",
			EnvMode:             "vm",
		},
		RepairOutput: RepairOutput{
			SessionID:    "acp-1",
			HeadSHA:      "11223344556677889900aabbccdd",
			Branch:       "ops-repair/bounded-fix-1",
			ChangedPaths: []string{"control-plane/internal/acpgateway/session.go"},
		},
		Brief:              IncidentBrief{IncidentFingerprint: "inc-bounded-merge-1", RootCause: "bounded bug"},
		AutoMergeRequested: true,
	}

	out, err := eng.ExecuteBoundedFix(context.Background(), req)
	if err != nil {
		t.Fatalf("ExecuteBoundedFix failed: %v", err)
	}
	if !out.Executed || !out.Merged || out.PR == nil || len(scm.mergeReqs) != 1 {
		t.Fatalf("expected bounded PR to be staged and merged, got %+v (merges=%d)", out, len(scm.mergeReqs))
	}
	if verifier.called != 1 {
		t.Fatalf("expected mandatory DevVerifier.VerifyDevVM call, got %d", verifier.called)
	}
	if len(sink.Reports()) != 1 || sink.Reports()[0].Report.Outcome != OutcomePRMerged {
		t.Fatalf("expected OutcomePRMerged after-action report, got %+v", sink.Reports())
	}

	// Non-dev verification result must fail closed without calling SCM.
	badVerifier := &mockDevVerifier{res: VerificationResult{Passed: true, Environment: "prod", EnvMode: "vm"}}
	engBad := &RemediationEngine{
		Policy:   BoundedRemediationPolicy{Enabled: true, AllowBoundedPRMerge: true},
		Cooldown: NewMemoryCooldownTracker(),
		Verifier: badVerifier,
		SCM:      &mockBoundedMergeSCM{},
		MergeSCM: &mockBoundedMergeSCM{},
		Now:      func() time.Time { return now },
	}
	req2 := req
	req2.Spec.IncidentFingerprint = "inc-bad-env"
	if _, err := engBad.ExecuteBoundedFix(context.Background(), req2); !errors.Is(err, deliverable.ErrGateFailed) {
		t.Fatalf("prod verification env must fail closed with ErrGateFailed, got %v", err)
	}
}

// ---- Scenario 3: Negative Security-Boundary & Protected-Path Tests ---------

func TestNegativeHardBlockedSecurityBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 11, 18, 0, 0, 0, time.UTC)

	blockedCases := []struct {
		name string
		path string
	}{
		{"auth_internal_go", "control-plane/internal/auth/oidc.go"},
		{"auth_yaml", "deploy/dev/auth-config.yaml"},
		{"rbac_manifest", "k8s/rbac/clusterrole.yaml"},
		{"signing_cosign", "deploy/signing/cosign-verify.yaml"},
		{"signing_keys_yaml", "openspec/keys.yaml"},
		{"signing_allowed_signers", "openspec/allowed_signers"},
		{"signing_decision_json", "openspec/decisions/001/decision.json"},
		{"signing_pki", "control-plane/internal/pki/root.go"},
		{"networkpolicy_mixed_case", "k8s/dev/NetworkPolicy.yaml"},
		{"networkpolicy_hyphen", "deploy/dev/network-policy-egress.yaml"},
		{"networkpolicy_dir", "manifests/networkpolicies/default-deny.yaml"},
		{"cp_egress_internal", "control-plane/internal/egress/quota.go"},
		{"cp_egress_cmd", "control-plane/cmd/cp-egress/main.go"},
		{"cp_egress_sortie_config", ".sortie/egress.yaml"},
		{"quotas_yaml", "deploy/dev/quotas.yaml"},
		{"nono_profile", "control-plane/nono/egress.json"},
		{"workclasses_json", "workclasses.json"},
		{"workclasses_yaml", "deploy/workclasses.yaml"},
		{"workclass_internal", "control-plane/internal/workclass/schema.go"},
		{"boundaries_root", "BOUNDARIES.md"},
		{"boundaries_nested", "ortus-nova-specs/BOUNDARIES.md"},
		{"custom_workclasses_protected_path", "deploy/custom-locked/service.yaml"},
	}

	for _, tc := range blockedCases {
		t.Run(tc.name, func(t *testing.T) {
			scm := &mockBoundedMergeSCM{}
			verifier := &mockDevVerifier{
				res: VerificationResult{
					Passed:      true,
					Environment: "dev",
					EnvMode:     "vm",
					Summary:     "ENV=vm passed",
				},
			}
			sink := &MemoryAfterActionSink{Name: "ao-inbox"}
			eng := &RemediationEngine{
				Policy: BoundedRemediationPolicy{
					Enabled:             true, // Opt-in enabled!
					AllowBoundedPRMerge: true, // Auto-merge enabled!
					ProtectedPaths:      []string{"deploy/custom-locked/**"},
				},
				PolicyEval:  DefaultPolicyEvaluator("deploy/custom-locked/**"),
				Cooldown:    NewMemoryCooldownTracker(),
				Verifier:    verifier,
				SCM:         scm,
				MergeSCM:    scm,
				AfterAction: sink,
				Now:         func() time.Time { return now },
			}

			_, err := eng.ExecuteBoundedFix(context.Background(), BoundedFixRequest{
				Workstream: deliverable.WorkstreamContext{WorkstreamID: "ws-neg-" + tc.name, RunID: "r1", DeployEnv: "dev"},
				Spec: OpsSpec{
					Workflow:            WorkflowRepair,
					IncidentFingerprint: "inc-neg-" + tc.name,
					Repository:          "ortusnova/agentic-orchestration",
					TargetPaths:         []string{tc.path},
					VerificationEnv:     "dev",
					EnvMode:             "vm",
				},
				RepairOutput: RepairOutput{
					HeadSHA:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaa",
					ChangedPaths: []string{tc.path},
				},
				AutoMergeRequested: true,
			})
			if !errors.Is(err, deliverable.ErrHumanWait) {
				t.Fatalf("path %q MUST be hard-blocked fail-closed with ErrHumanWait even when opted in, got %v", tc.path, err)
			}
			if verifier.called != 0 {
				t.Fatalf("path %q must fail before verification runs, verifier called=%d", tc.path, verifier.called)
			}
			if len(scm.prReqs) != 0 || len(scm.mergeReqs) != 0 {
				t.Fatalf("path %q must never touch SCM: prs=%d merges=%d", tc.path, len(scm.prReqs), len(scm.mergeReqs))
			}
			if len(sink.Reports()) != 1 || sink.Reports()[0].Report.Outcome != OutcomeBlockedHumanWait {
				t.Fatalf("expected OutcomeBlockedHumanWait after-action report for %q, got %+v", tc.path, sink.Reports())
			}
		})
	}

	t.Run("custom_policy_evaluator_still_enforces_workclasses_protected_paths", func(t *testing.T) {
		eng := &RemediationEngine{
			Policy: BoundedRemediationPolicy{
				Enabled:             true,
				AllowBoundedPRMerge: true,
				ProtectedPaths:      []string{"deploy/custom-locked/**"},
			},
			PolicyEval: allowAllPolicyEvaluator{},
			Cooldown:   NewMemoryCooldownTracker(),
			Now:        func() time.Time { return now },
		}
		_, err := eng.ExecuteBoundedFix(context.Background(), BoundedFixRequest{
			Workstream: deliverable.WorkstreamContext{WorkstreamID: "ws-neg-custom", RunID: "r1", DeployEnv: "dev"},
			Spec: OpsSpec{
				Workflow:            WorkflowRepair,
				IncidentFingerprint: "inc-neg-custom",
				Repository:          "ortusnova/agentic-orchestration",
			},
			RepairSpec: RepairSpec{
				TargetPaths: []string{"deploy/custom-locked/override.yaml"},
			},
			RepairOutput: RepairOutput{
				HeadSHA:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				ChangedPaths: []string{"worker-daemon/internal/flows/forward.go"},
			},
			AutoMergeRequested: true,
		})
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("protected path in RepairSpec.TargetPaths with custom PolicyEvaluator MUST fail closed with ErrHumanWait, got %v", err)
		}
	})
}

type allowAllPolicyEvaluator struct{}

func (allowAllPolicyEvaluator) CheckPaths(_ context.Context, class WorkClass, paths []string) (PathCheckResult, error) {
	return PathCheckResult{Allowed: true, WorkClass: class, CheckedPaths: paths}, nil
}

package ops

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

// ---- Mocks -----------------------------------------------------------------

type mockOpenObserveRO struct {
	mu      sync.Mutex
	alerts  []AlertRecord
	logs    []LogEntry
	traces  []TraceSpan
	queries []string
	err     error
}

func (m *mockOpenObserveRO) QueryAlerts(_ context.Context, _ AlertQuery) ([]AlertRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, "alerts")
	return m.alerts, m.err
}

func (m *mockOpenObserveRO) QueryLogs(_ context.Context, _ LogQuery) ([]LogEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, "logs")
	return m.logs, m.err
}

func (m *mockOpenObserveRO) QueryTraces(_ context.Context, _ TraceQuery) ([]TraceSpan, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, "traces")
	return m.traces, m.err
}

type mockClusterRO struct {
	mu      sync.Mutex
	pods    []PodEvent
	flux    []FluxEvent
	commits []CommitRef
	queries []string
	err     error
}

func (m *mockClusterRO) ListPodEvents(_ context.Context, _ ClusterQuery) ([]PodEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, "pods")
	return m.pods, m.err
}

func (m *mockClusterRO) ListFluxEvents(_ context.Context, _ ClusterQuery) ([]FluxEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, "flux")
	return m.flux, m.err
}

func (m *mockClusterRO) RecentCommits(_ context.Context, _ CommitQuery) ([]CommitRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, "commits")
	return m.commits, m.err
}

type mockSpawner struct {
	mu   sync.Mutex
	reqs []SpawnWorkstreamRequest
	resp SpawnWorkstreamResponse
	err  error
}

func (m *mockSpawner) SpawnWorkstream(_ context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reqs = append(m.reqs, req)
	if m.err != nil {
		return SpawnWorkstreamResponse{}, m.err
	}
	if m.resp.WorkstreamID == "" {
		return SpawnWorkstreamResponse{
			WorkstreamID: "ws-repair-1",
			RunID:        "run-repair-1",
			URL:          "https://hatchet.internal/runs/run-repair-1",
		}, nil
	}
	return m.resp, nil
}

type mockSCM struct {
	mu   sync.Mutex
	reqs []PullRequestRequest
	pr   PullRequest
	err  error
}

func (m *mockSCM) EnsurePullRequest(_ context.Context, req PullRequestRequest) (PullRequest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reqs = append(m.reqs, req)
	if m.err != nil {
		return PullRequest{}, m.err
	}
	pr := m.pr
	if pr.Number == 0 {
		pr = PullRequest{
			Number:  77,
			URL:     "https://github.com/" + req.Repository + "/pull/77",
			HeadSHA: req.HeadSHA,
		}
	}
	return pr, nil
}

type mockInbox struct {
	mu    sync.Mutex
	items []InboxEscalation
	err   error
}

func (m *mockInbox) DeliverEscalation(_ context.Context, esc InboxEscalation) (InboxReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.items = append(m.items, esc)
	if m.err != nil {
		return InboxReceipt{}, m.err
	}
	return InboxReceipt{ItemID: "inbox-item-1", URL: "https://workbench.internal/inbox/inbox-item-1"}, nil
}

type mockRepairExecutor struct {
	mu     sync.Mutex
	called int
	specs  []RepairSpec
	out    RepairOutput
	err    error
}

func (m *mockRepairExecutor) RunRepair(_ context.Context, _ deliverable.WorkstreamContext, spec RepairSpec, _ deliverable.Workspace) (RepairOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.called++
	m.specs = append(m.specs, spec)
	if m.err != nil {
		return RepairOutput{}, m.err
	}
	return m.out, nil
}

type mockDevVerifier struct {
	mu     sync.Mutex
	called int
	res    VerificationResult
	err    error
}

func (m *mockDevVerifier) VerifyDevVM(_ context.Context, _ deliverable.WorkstreamContext, _ RepairSpec, _ RepairOutput) (VerificationResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.called++
	return m.res, m.err
}

type failingPolicyEvaluator struct {
	err error
}

func (f failingPolicyEvaluator) CheckPaths(_ context.Context, _ WorkClass, _ []string) (PathCheckResult, error) {
	return PathCheckResult{}, f.err
}

type spyEngineeringSCM struct {
	ensured int
	merged  int
}

func (s *spyEngineeringSCM) EnsurePullRequest(_ context.Context, spec engineering.StorySpec, headSHA, _ string) (engineering.PullRequest, error) {
	s.ensured++
	return engineering.PullRequest{Number: 12, URL: "https://github.com/" + spec.Repository + "/pull/12", HeadSHA: headSHA}, nil
}

func (s *spyEngineeringSCM) MergePullRequest(_ context.Context, _ engineering.StorySpec, _ engineering.PullRequest, _ string) (string, error) {
	s.merged++
	return "should-never-merge", nil
}

// ---- Helpers ---------------------------------------------------------------

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return b
}

func sampleObservabilityEvidence() (*mockOpenObserveRO, *mockClusterRO) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	oo := &mockOpenObserveRO{
		alerts: []AlertRecord{
			{
				ID:        "al-1",
				Name:      "WorkerFlowProxy5xx",
				Severity:  "high",
				Service:   "worker-daemon",
				Namespace: "factory",
				Message:   "5xx spike on guest flow forwarder",
				Timestamp: now,
			},
		},
		logs: []LogEntry{
			{
				Timestamp:    now,
				Level:        "ERROR",
				Service:      "worker-daemon",
				Namespace:    "factory",
				Pod:          "worker-daemon-abc",
				Message:      "panic: nil header map in forward handler",
				TraceID:      "trace-999",
				WorkstreamID: "ws-alert-101",
			},
		},
		traces: []TraceSpan{
			{
				TraceID:      "trace-999",
				SpanID:       "span-1",
				Service:      "worker-daemon",
				Operation:    "flows.Forward",
				Status:       "error",
				ErrorMessage: "nil map assignment",
				DurationMs:   14.2,
				WorkstreamID: "ws-alert-101",
			},
		},
	}
	cl := &mockClusterRO{
		pods: []PodEvent{
			{
				Namespace: "factory",
				Pod:       "worker-daemon-abc",
				Type:      "Warning",
				Reason:    "BackOff",
				Message:   "Back-off restarting failed container",
				Count:     3,
				LastSeen:  now,
			},
		},
		flux: []FluxEvent{
			{
				Namespace: "flux-system",
				Kind:      "Kustomization",
				Name:      "worker-daemon",
				Revision:  "main@sha1:abc123456789",
				Reason:    "ReconciliationSucceeded",
				Message:   "Applied revision",
				Ready:     true,
				Timestamp: now,
			},
		},
		commits: []CommitRef{
			{
				SHA:        "abc1234567890fedcba",
				Repository: "ortusnova/agentic-orchestration",
				Author:     "dev@ortusnova",
				Subject:    "refactor(flows): simplify forward header copy",
				Files:      []string{"worker-daemon/internal/flows/forward.go"},
				Timestamp:  now.Add(-10 * time.Minute),
			},
		},
	}
	return oo, cl
}

// ---- Tests -----------------------------------------------------------------

func TestRegistryRegistersOpsAlongsideEngineering(t *testing.T) {
	reg := deliverable.NewRegistry()
	if err := reg.Register(&engineering.Adapter{}); err != nil {
		t.Fatalf("register engineering: %v", err)
	}
	if err := reg.Register(&Adapter{}); err != nil {
		t.Fatalf("register ops: %v", err)
	}
	if err := reg.Register(&Adapter{}); err == nil {
		t.Fatal("duplicate ops registration must fail")
	}
	eng, err := reg.Get(engineering.Kind)
	if err != nil || eng.Kind() != "engineering" {
		t.Fatalf("Get(engineering) = %v, %v", eng, err)
	}
	opsAdapter, err := reg.Get(Kind)
	if err != nil || opsAdapter.Kind() != "ops" {
		t.Fatalf("Get(ops) = %v, %v", opsAdapter, err)
	}
}

func TestOpsTriageAlertToIncidentBriefAndSpawnRepair(t *testing.T) {
	oo, cl := sampleObservabilityEvidence()
	spawner := &mockSpawner{}
	scm := &mockSCM{}
	inbox := &mockInbox{}
	briefs := NewMemoryBriefStore()
	telemetry := &MemoryTelemetryRecorder{}
	wsRoot := t.TempDir()

	fixedNow := time.Date(2026, 12, 10, 12, 15, 0, 0, time.UTC)
	adapter := &Adapter{
		Config: Config{
			WorkspaceRoot: wsRoot,
			ACPBrokerURL:  "acp://acp-broker.factory.svc.cluster.local",
		},
		OpenObserve: oo,
		Cluster:     cl,
		Policy:      DefaultPolicyEvaluator(),
		Spawner:     spawner,
		SCM:         scm,
		Inbox:       inbox,
		Briefs:      briefs,
		Telemetry:   telemetry,
		Now:         func() time.Time { return fixedNow },
	}
	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}

	input := mustJSON(t, OpsSpec{
		Workflow:   WorkflowTriage,
		EventKind:  EventAlertFired,
		Repository: "ortusnova/agentic-orchestration",
		Alert: &AlertInput{
			AlertID:   "al-1",
			AlertName: "WorkerFlowProxy5xx",
			Severity:  "high",
			Service:   "worker-daemon",
			Namespace: "factory",
			Cluster:   "prod",
			Summary:   "5xx spike on guest flow forwarder",
		},
	})
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-alert-101",
		RunID:        "run-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		WorkerID:     "worker-gpu-1-prod",
		Attempt:      1,
		Input:        input,
	}

	out, err := deliverable.Run(context.Background(), reg, ws, &StepTelemetryObserver{Recorder: telemetry})
	if err != nil {
		t.Fatalf("ops-triage Run failed: %v", err)
	}

	// Verify openobserve-ro and cluster-ro read-only queries executed.
	if !slices.Equal(oo.queries, []string{"alerts", "logs", "traces"}) {
		t.Fatalf("openobserve-ro queries = %v, want [alerts logs traces]", oo.queries)
	}
	if !slices.Equal(cl.queries, []string{"pods", "flux", "commits"}) {
		t.Fatalf("cluster-ro queries = %v, want [pods flux commits]", cl.queries)
	}

	// Verify structured JSON + Markdown IncidentBrief and acp-broker handle.
	brief, err := decodeBriefFromSession(out.Session)
	if err != nil {
		t.Fatalf("decode brief: %v", err)
	}
	if brief.IncidentFingerprint == "" || brief.RootCause == "" || brief.BlastRadius.Scope == "" {
		t.Fatalf("incomplete IncidentBrief: %+v", brief)
	}
	if brief.Confidence < 0.8 {
		t.Fatalf("expected high correlation confidence, got %.2f", brief.Confidence)
	}
	if brief.RecommendedAction.Kind != ActionCodeFix {
		t.Fatalf("recommended action = %q, want %q", brief.RecommendedAction.Kind, ActionCodeFix)
	}
	if !strings.HasPrefix(brief.ACPSession.AttachURI, "acp://acp-broker.factory.svc.cluster.local/sessions/") {
		t.Fatalf("unexpected attachable acp-broker session handle: %+v", brief.ACPSession)
	}
	if !strings.Contains(out.Session.Summary, brief.IncidentFingerprint) || !strings.Contains(out.Session.Summary, "trace-999") {
		t.Fatalf("Markdown IncidentBrief missing fingerprint or correlated trace: %s", out.Session.Summary)
	}

	// Verify JSON+Markdown files written cleanly inside WorkspaceRoot.
	for _, fn := range []string{"incident-brief.json", "incident-brief.md"} {
		data, rerr := os.ReadFile(filepath.Join(out.Workspace.RootDir, fn))
		if rerr != nil || len(data) == 0 {
			t.Fatalf("expected artifact %s in %s: %v", fn, out.Workspace.RootDir, rerr)
		}
	}

	// Verify bounded dev/ENV=vm ops-repair workstream spawned once, and SCM was NOT called by triage.
	if len(spawner.reqs) != 1 {
		t.Fatalf("spawn_workstream calls = %d, want 1", len(spawner.reqs))
	}
	spawnReq := spawner.reqs[0]
	if spawnReq.Workflow != WorkflowRepair || spawnReq.WorkClass != WorkClassOpsRepair {
		t.Fatalf("unexpected spawn workflow/class: %+v", spawnReq)
	}
	if spawnReq.DeployEnv != "dev" || spawnReq.VerificationEnv != "dev" || spawnReq.EnvMode != "vm" {
		t.Fatalf("ops-repair must target dev/ENV=vm, got deploy=%q verify=%q mode=%q", spawnReq.DeployEnv, spawnReq.VerificationEnv, spawnReq.EnvMode)
	}
	if spawnReq.MaxTurns <= 0 || spawnReq.TimeoutSeconds <= 0 || spawnReq.MaxCostUSD <= 0 {
		t.Fatalf("ops-repair spawn must be bounded: %+v", spawnReq)
	}
	if spawnReq.Labels[AttrWorkstreamID] != "ws-alert-101" || spawnReq.Labels[AttrIncidentFingerprint] != brief.IncidentFingerprint {
		t.Fatalf("spawn labels missing correlation tags: %+v", spawnReq.Labels)
	}
	if len(scm.reqs) != 0 || len(inbox.items) != 0 {
		t.Fatalf("ops-triage must not call SCM or inbox on non-protected fault: scm=%d inbox=%d", len(scm.reqs), len(inbox.items))
	}

	// Verify OTLP spans carry workstream.id and incident.fingerprint.
	spans := telemetry.Spans()
	if len(spans) == 0 {
		t.Fatal("expected OTLP spans to be recorded")
	}
	for _, sp := range spans {
		attrs := sp.AttributeMap()
		if attrs[AttrWorkstreamID] != "ws-alert-101" || attrs[AttrIncidentFingerprint] != brief.IncidentFingerprint {
			t.Fatalf("span %s missing OTLP correlation tags: %+v", sp.Name, attrs)
		}
	}

	// Fire a duplicate alert within the dedup window: must deduplicate IncidentBrief and NOT spawn a second repair.
	ws2 := ws
	ws2.RunID = "run-2"
	adapter.Now = func() time.Time { return fixedNow.Add(5 * time.Minute) }
	out2, err := deliverable.Run(context.Background(), reg, ws2, nil)
	if err != nil {
		t.Fatalf("second ops-triage Run failed: %v", err)
	}
	brief2, err := decodeBriefFromSession(out2.Session)
	if err != nil {
		t.Fatal(err)
	}
	if !brief2.Deduplicated || brief2.OccurrenceCount != 2 || brief2.BriefID != brief.BriefID {
		t.Fatalf("expected deduplicated IncidentBrief (count=2, same BriefID), got %+v", brief2)
	}
	if len(spawner.reqs) != 1 {
		t.Fatalf("duplicate alert must not spawn a second ops-repair workstream; got %d spawns", len(spawner.reqs))
	}
	if out2.Ship.Metadata["deduplicated"] != "true" || out2.Ship.Metadata["repair_spawned"] != "false" {
		t.Fatalf("unexpected dedup ship metadata: %+v", out2.Ship.Metadata)
	}
}

func TestOpsTriageCIFailedEvent(t *testing.T) {
	oo, cl := sampleObservabilityEvidence()
	spawner := &mockSpawner{}
	adapter := &Adapter{
		OpenObserve: oo,
		Cluster:     cl,
		Policy:      DefaultPolicyEvaluator(),
		Spawner:     spawner,
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)

	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-ci-55",
		RunID:        "run-ci-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		Input: mustJSON(t, OpsSpec{
			Workflow:  WorkflowTriage,
			EventKind: EventCIFailed,
			CI: &CIEventInput{
				Repository:     "ortusnova/agentic-orchestration",
				BaseBranch:     "main",
				Branch:         "main",
				CommitSHA:      "abc1234567890",
				WorkflowName:   "worker-daemon-ci",
				JobName:        "unit-tests",
				FailureSummary: "TestForwardPanic failed in worker-daemon/internal/flows/forward.go",
			},
			TargetPaths: []string{"worker-daemon/internal/flows/forward.go"},
		}),
	}
	out, err := deliverable.Run(context.Background(), reg, ws, nil)
	if err != nil {
		t.Fatalf("ci.failed triage failed: %v", err)
	}
	brief, err := decodeBriefFromSession(out.Session)
	if err != nil {
		t.Fatal(err)
	}
	if brief.Trigger.EventKind != EventCIFailed {
		t.Fatalf("trigger event kind = %q, want %q", brief.Trigger.EventKind, EventCIFailed)
	}
	if len(spawner.reqs) != 1 || spawner.reqs[0].Repository != "ortusnova/agentic-orchestration" {
		t.Fatalf("expected 1 repair spawn for ci.failed, got %+v", spawner.reqs)
	}
}

func TestOpsTriageStrictNonMutation(t *testing.T) {
	oo, cl := sampleObservabilityEvidence()
	spawner := &mockSpawner{}
	adapter := &Adapter{
		OpenObserve: oo,
		Cluster:     cl,
		Spawner:     spawner,
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)

	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-mutate-attempt",
		RunID:        "run-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		Input: mustJSON(t, OpsSpec{
			Workflow:             WorkflowTriage,
			EventKind:            EventAlertFired,
			AllowClusterMutation: true,
			Alert:                &AlertInput{AlertName: "PodCrash", Service: "api", Namespace: "prod"},
		}),
	}
	if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("ops-triage with AllowClusterMutation must fail with ErrNotAuthorized, got %v", err)
	}
	if len(oo.queries) != 0 || len(cl.queries) != 0 || len(spawner.reqs) != 0 {
		t.Fatalf("refused triage must not execute queries or spawns")
	}
}

func TestOpsRepairNonProtectedDevVerifiedPR(t *testing.T) {
	scm := &mockSCM{}
	inbox := &mockInbox{}
	telemetry := &MemoryTelemetryRecorder{}
	repairExec := &mockRepairExecutor{
		out: RepairOutput{
			SessionID:    "acp-repair-sess-1",
			HeadSHA:      "deadbeef1234567890",
			Branch:       "ops-repair/inc-flow-bug",
			ChangedPaths: []string{"worker-daemon/internal/flows/forward.go", "worker-daemon/internal/flows/forward_test.go"},
			DiffSummary:  "Guard nil header map before copy and add regression unit test.",
			Plan: RemediationPlan{
				Summary:         "Fix nil map panic in flows.Forward",
				ActionKind:      ActionCodeFix,
				Repository:      "ortusnova/agentic-orchestration",
				BaseBranch:      "main",
				TargetPaths:     []string{"worker-daemon/internal/flows/forward.go"},
				VerificationEnv: "dev",
				EnvMode:         "vm",
			},
		},
	}
	verifier := &mockDevVerifier{
		res: VerificationResult{
			Passed:      true,
			Environment: "dev",
			EnvMode:     "vm",
			Summary:     "make -C worker-daemon test passed inside dev ENV=vm",
		},
	}

	adapter := &Adapter{
		Policy:    DefaultPolicyEvaluator(),
		Repair:    repairExec,
		Verifier:  verifier,
		SCM:       scm,
		Inbox:     inbox,
		Telemetry: telemetry,
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)

	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-repair-201",
		RunID:        "run-r1",
		Deliverable:  Kind,
		DeployEnv:    "dev",
		WorkerID:     "worker-gpu-1-dev",
		Attempt:      1,
		Input: mustJSON(t, OpsSpec{
			Workflow:            WorkflowRepair,
			EventKind:           EventRepairRequested,
			IncidentFingerprint: "inc-flow-bug",
			Repository:          "ortusnova/agentic-orchestration",
			BaseBranch:          "main",
			TargetPaths:         []string{"worker-daemon/internal/flows/forward.go"},
			VerificationEnv:     "dev",
			EnvMode:             "vm",
			IncidentBrief: &IncidentBrief{
				BriefID:             "brief-inc-flow-bug",
				WorkstreamID:        "ws-alert-101",
				IncidentFingerprint: "inc-flow-bug",
				Trigger:             TriggerSummary{EventKind: EventAlertFired, AlertName: "WorkerFlowProxy5xx"},
				RootCause:           "Nil header map panic in flows.Forward",
				ACPSession:          ACPSessionHandle{SessionID: "acp-triage-1", AttachURI: "acp://broker/sessions/acp-triage-1"},
			},
		}),
	}

	out, err := deliverable.Run(context.Background(), reg, ws, nil)
	if err != nil {
		t.Fatalf("ops-repair Run failed: %v", err)
	}
	if !out.Ship.Shipped || out.Ship.CommitSHA != "deadbeef1234567890" {
		t.Fatalf("unexpected ship result: %+v", out.Ship)
	}
	if out.Ship.Metadata["auto_merge"] != "false" || out.Ship.Metadata["merged"] != "false" {
		t.Fatalf("ops-repair must never auto-merge: %+v", out.Ship.Metadata)
	}
	if verifier.called != 1 {
		t.Fatalf("expected 1 dev/ENV=vm verification call, got %d", verifier.called)
	}
	if len(scm.reqs) != 1 {
		t.Fatalf("expected 1 EnsurePullRequest call, got %d", len(scm.reqs))
	}
	prReq := scm.reqs[0]
	if !prReq.Draft || prReq.HeadSHA != "deadbeef1234567890" || prReq.IncidentFingerprint != "inc-flow-bug" {
		t.Fatalf("unexpected PR request: %+v", prReq)
	}
	if !strings.Contains(prReq.Body, "Auto-merge is disabled") || !strings.Contains(prReq.Body, "inc-flow-bug") {
		t.Fatalf("PR body missing expected sections: %s", prReq.Body)
	}
	if len(inbox.items) != 0 {
		t.Fatalf("expected zero inbox escalations for non-protected repair, got %d", len(inbox.items))
	}

	// Verify EngineeringSCMBridge never calls MergePullRequest.
	spy := &spyEngineeringSCM{}
	bridge := &EngineeringSCMBridge{Client: spy}
	if _, err := bridge.EnsurePullRequest(context.Background(), prReq); err != nil {
		t.Fatalf("bridge EnsurePullRequest failed: %v", err)
	}
	if spy.ensured != 1 || spy.merged != 0 {
		t.Fatalf("bridge ensured=%d merged=%d, want 1 and 0", spy.ensured, spy.merged)
	}

	// Verify dev/ENV=vm verification failure blocks PR creation.
	verifier.res.Passed = false
	scm.reqs = nil
	if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrGateFailed) {
		t.Fatalf("failed dev/vm verification must return ErrGateFailed, got %v", err)
	}
	if len(scm.reqs) != 0 {
		t.Fatalf("SCM must not open PR when dev/vm verification fails")
	}

	// Verify quota cutoff maps to ErrQuotaStopped.
	verifier.res.Passed = true
	repairExec.out.StopReason = "quota_exceeded"
	if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrQuotaStopped) {
		t.Fatalf("quota cutoff must return ErrQuotaStopped, got %v", err)
	}
}

func TestFailClosedEscalationOnProdMutation(t *testing.T) {
	t.Run("ops_triage_escalates_prod_cluster_mutation", func(t *testing.T) {
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		oo := &mockOpenObserveRO{
			alerts: []AlertRecord{
				{Name: "EtcdQuorumDegraded", Severity: "critical", Service: "etcd", Namespace: "kube-system", Message: "etcd member lost quorum on talos node", Timestamp: now},
			},
			logs: []LogEntry{
				{Level: "ERROR", Service: "etcd", Namespace: "kube-system", Message: "rafthttp: lost leader on prod cluster", Timestamp: now},
			},
		}
		cl := &mockClusterRO{
			pods: []PodEvent{
				{Namespace: "kube-system", Pod: "etcd-cp1", Reason: "Unhealthy", Message: "Node NotReady / disk full", LastSeen: now},
			},
		}
		spawner := &mockSpawner{}
		scm := &mockSCM{}
		inbox := &mockInbox{}
		telemetry := &MemoryTelemetryRecorder{}

		adapter := &Adapter{
			OpenObserve: oo,
			Cluster:     cl,
			Policy:      DefaultPolicyEvaluator(),
			Spawner:     spawner,
			SCM:         scm,
			Inbox:       inbox,
			Telemetry:   telemetry,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-prod-etcd-1",
			RunID:        "run-etcd-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:  WorkflowTriage,
				EventKind: EventAlertFired,
				Alert: &AlertInput{
					AlertName: "EtcdQuorumDegraded",
					Severity:  "critical",
					Service:   "etcd",
					Namespace: "kube-system",
					Cluster:   "prod",
					Summary:   "etcd member lost quorum on talos prod cluster",
				},
			}),
		}

		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("prod mutation fault must pause on ErrHumanWait, got %v", err)
		}
		if kind := hatchet.Classify(err); kind != hatchet.ErrorKindHumanWait || !hatchet.ShouldNotRetry(kind) {
			t.Fatalf("hatchet classification = %q (shouldNotRetry=%t), want human_wait/true", kind, hatchet.ShouldNotRetry(kind))
		}
		if !out.Gate.NeedsHuman || out.Gate.Passed {
			t.Fatalf("expected NeedsHuman=true, Passed=false gate verdict, got %+v", out.Gate)
		}
		if len(spawner.reqs) != 0 || len(scm.reqs) != 0 {
			t.Fatalf("no repair workstream or PR may execute on prod mutation: spawns=%d prs=%d", len(spawner.reqs), len(scm.reqs))
		}
		if len(inbox.items) != 1 {
			t.Fatalf("expected 1 inbox escalation, got %d", len(inbox.items))
		}
		esc := inbox.items[0]
		if esc.EscalationKind != EscalationProdMutation || esc.BriefMarkdown == "" || esc.ProposedPlan.Summary == "" {
			t.Fatalf("incomplete inbox escalation: %+v", esc)
		}
		if esc.WorkstreamID != "ws-prod-etcd-1" || esc.IncidentFingerprint == "" || esc.ACPSession.AttachURI == "" {
			t.Fatalf("inbox escalation missing correlation/ACP fields: %+v", esc)
		}
	})

	t.Run("ops_repair_escalates_when_session_discovers_prod_mutation", func(t *testing.T) {
		scm := &mockSCM{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			Policy: DefaultPolicyEvaluator(),
			Repair: &mockRepairExecutor{
				out: RepairOutput{
					SessionID:            "acp-repair-prod",
					RequiresProdMutation: true,
					Plan: RemediationPlan{
						Summary:              "Needs direct prod CNPG primary failover",
						ActionKind:           ActionProdClusterMutation,
						RequiresProdMutation: true,
					},
				},
			},
			Verifier: &mockDevVerifier{res: VerificationResult{Passed: true, Environment: "dev", EnvMode: "vm"}},
			SCM:      scm,
			Inbox:    inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-repair-prod-1",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowRepair,
				Repository:      "ortusnova/agentic-orchestration",
				TargetPaths:     []string{"worker-daemon/internal/daemon/job.go"},
				VerificationEnv: "dev",
				EnvMode:         "vm",
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait on prod mutation, got %v", err)
		}
		if len(scm.reqs) != 0 || len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationProdMutation {
			t.Fatalf("expected fail-closed escalation with zero PRs: scm=%d inbox=%+v", len(scm.reqs), inbox.items)
		}
	})
}

func TestFailClosedEscalationOnProtectedPaths(t *testing.T) {
	t.Run("ops_triage_escalates_protected_path_fault", func(t *testing.T) {
		oo, cl := sampleObservabilityEvidence()
		cl.commits = []CommitRef{
			{
				SHA:        "f00ba71234567890",
				Repository: "ortusnova/agentic-orchestration",
				Subject:    "chore: update prod manifest",
				Files:      []string{"deploy/environments/metal.yml"},
			},
		}
		spawner := &mockSpawner{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			OpenObserve: oo,
			Cluster:     cl,
			Policy:      DefaultPolicyEvaluator(),
			Spawner:     spawner,
			Inbox:       inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-prot-triage",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:   WorkflowTriage,
				EventKind:  EventAlertFired,
				Repository: "ortusnova/agentic-orchestration",
				Alert:      &AlertInput{AlertName: "MetalEnvDrift", Service: "flux", Namespace: "flux-system", Summary: "drift on deploy/environments/metal.yml"},
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("protected path fault must pause on ErrHumanWait, got %v", err)
		}
		if len(spawner.reqs) != 0 {
			t.Fatalf("protected path fault must never spawn ops-repair; spawns=%d", len(spawner.reqs))
		}
		if len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationProtectedPaths {
			t.Fatalf("expected protected_paths inbox escalation, got %+v", inbox.items)
		}
		if !slices.Contains(inbox.items[0].BlockedPaths, "deploy/environments/metal.yml") {
			t.Fatalf("BlockedPaths = %v, want deploy/environments/metal.yml", inbox.items[0].BlockedPaths)
		}
	})

	t.Run("ops_repair_preflight_blocks_protected_target_before_session", func(t *testing.T) {
		repairExec := &mockRepairExecutor{}
		scm := &mockSCM{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			Policy:   DefaultPolicyEvaluator(),
			Repair:   repairExec,
			Verifier: &mockDevVerifier{res: VerificationResult{Passed: true, Environment: "dev", EnvMode: "vm"}},
			SCM:      scm,
			Inbox:    inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-prot-preflight",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowRepair,
				Repository:      "ortusnova/agentic-orchestration",
				TargetPaths:     []string{"talos/controlplane.yaml"},
				VerificationEnv: "dev",
				EnvMode:         "vm",
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait on preflight protected path, got %v", err)
		}
		if repairExec.called != 0 || len(scm.reqs) != 0 {
			t.Fatalf("repair executor and SCM must not run on protected target path: repair=%d scm=%d", repairExec.called, len(scm.reqs))
		}
		if len(inbox.items) != 1 || !slices.Contains(inbox.items[0].BlockedPaths, "talos/controlplane.yaml") {
			t.Fatalf("expected inbox escalation with talos/controlplane.yaml, got %+v", inbox.items)
		}
	})

	t.Run("ops_repair_gate_catches_unexpected_protected_diff_path", func(t *testing.T) {
		repairExec := &mockRepairExecutor{
			out: RepairOutput{
				SessionID:    "acp-repair-sneaky",
				HeadSHA:      "1122334455667788",
				Branch:       "ops-repair/inc-sneaky",
				ChangedPaths: []string{"worker-daemon/internal/flows/forward.go", "control-plane/internal/pki/pki.go"},
				Plan:         RemediationPlan{Summary: "Touched PKI alongside forward.go"},
			},
		}
		scm := &mockSCM{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			Policy:   DefaultPolicyEvaluator(),
			Repair:   repairExec,
			Verifier: &mockDevVerifier{res: VerificationResult{Passed: true, Environment: "dev", EnvMode: "vm"}},
			SCM:      scm,
			Inbox:    inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-prot-diff",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowRepair,
				Repository:      "ortusnova/agentic-orchestration",
				TargetPaths:     []string{"worker-daemon/internal/flows/forward.go"},
				VerificationEnv: "dev",
				EnvMode:         "vm",
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait when diff touches protected path, got %v", err)
		}
		if len(scm.reqs) != 0 {
			t.Fatalf("SCM must never open PR when diff touches protected path")
		}
		if len(inbox.items) != 1 || !slices.Contains(inbox.items[0].BlockedPaths, "control-plane/internal/pki/pki.go") {
			t.Fatalf("expected inbox escalation naming control-plane/internal/pki/pki.go, got %+v", inbox.items)
		}
	})

	t.Run("policy_evaluator_error_fails_closed", func(t *testing.T) {
		oo, cl := sampleObservabilityEvidence()
		spawner := &mockSpawner{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			OpenObserve: oo,
			Cluster:     cl,
			Policy:      failingPolicyEvaluator{err: errors.New("policy backend unavailable")},
			Spawner:     spawner,
			Inbox:       inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-policy-err",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:   WorkflowTriage,
				EventKind:  EventAlertFired,
				Repository: "ortusnova/agentic-orchestration",
				Alert:      &AlertInput{AlertName: "WorkerFlowProxy5xx", Service: "worker-daemon", Namespace: "factory"},
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("policy evaluator error must fail closed with ErrHumanWait, got %v", err)
		}
		if len(spawner.reqs) != 0 || len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationPolicyError {
			t.Fatalf("expected policy_error escalation with zero spawns: spawns=%d inbox=%+v", len(spawner.reqs), inbox.items)
		}
	})
}

func TestDryRunMode(t *testing.T) {
	t.Run("ops_triage_adapter_config_dry_run_cannot_be_overridden", func(t *testing.T) {
		oo, cl := sampleObservabilityEvidence()
		spawner := &mockSpawner{}
		scm := &mockSCM{}
		telemetry := &MemoryTelemetryRecorder{}

		adapter := &Adapter{
			Config:      Config{DryRun: true},
			OpenObserve: oo,
			Cluster:     cl,
			Policy:      DefaultPolicyEvaluator(),
			Spawner:     spawner,
			SCM:         scm,
			Telemetry:   telemetry,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-dry-triage",
			RunID:        "run-dry-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:   WorkflowTriage,
				EventKind:  EventAlertFired,
				DryRun:     false, // adapter-level DryRun: true must still win
				Repository: "ortusnova/agentic-orchestration",
				Alert:      &AlertInput{AlertName: "WorkerFlowProxy5xx", Service: "worker-daemon", Namespace: "factory"},
			}),
		}

		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if err != nil {
			t.Fatalf("dry_run ops-triage failed: %v", err)
		}
		if !out.Ship.Shipped || out.Ship.Metadata["dry_run"] != "true" || out.Ship.Metadata["repair_spawned"] != "false" {
			t.Fatalf("unexpected dry_run ship result: %+v", out.Ship)
		}
		if len(spawner.reqs) != 0 || len(scm.reqs) != 0 {
			t.Fatalf("dry_run must never call spawn_workstream or SCM: spawns=%d prs=%d", len(spawner.reqs), len(scm.reqs))
		}
		brief, err := decodeBriefFromSession(out.Session)
		if err != nil {
			t.Fatal(err)
		}
		if !brief.DryRun || brief.RootCause == "" || brief.ProposedPlan.Summary == "" {
			t.Fatalf("dry_run must still produce complete IncidentBrief and fix plan: %+v", brief)
		}
		foundDryTag := false
		for _, sp := range telemetry.Spans() {
			if sp.DryRun && sp.WorkstreamID == "ws-dry-triage" && sp.IncidentFingerprint == brief.IncidentFingerprint {
				foundDryTag = true
			}
		}
		if !foundDryTag {
			t.Fatal("expected OTLP spans tagged with dry_run=true, workstream.id, and incident.fingerprint")
		}
	})

	t.Run("ops_repair_per_spec_dry_run_produces_plan_without_pr", func(t *testing.T) {
		scm := &mockSCM{}
		adapter := &Adapter{
			Policy: DefaultPolicyEvaluator(),
			SCM:    scm,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-dry-repair",
			RunID:        "run-dry-r1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:            WorkflowRepair,
				DryRun:              true,
				IncidentFingerprint: "inc-dry-fix",
				Repository:          "ortusnova/agentic-orchestration",
				TargetPaths:         []string{"worker-daemon/internal/flows/forward.go"},
				VerificationEnv:     "dev",
				EnvMode:             "vm",
			}),
		}
		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if err != nil {
			t.Fatalf("dry_run ops-repair failed: %v", err)
		}
		if !out.Ship.Shipped || out.Ship.Metadata["dry_run"] != "true" || out.Ship.Metadata["pr_created"] != "false" {
			t.Fatalf("unexpected dry_run repair ship metadata: %+v", out.Ship)
		}
		if len(scm.reqs) != 0 {
			t.Fatalf("dry_run ops-repair must never call SCMClient; calls=%d", len(scm.reqs))
		}
	})
}

func TestOpsSafetyEdgeCases(t *testing.T) {
	t.Run("invalid_verification_env_escalates_fail_closed", func(t *testing.T) {
		inbox := &mockInbox{}
		repairExec := &mockRepairExecutor{}
		adapter := &Adapter{
			Policy: DefaultPolicyEvaluator(),
			Repair: repairExec,
			Inbox:  inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-bad-env",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowRepair,
				Repository:      "ortusnova/agentic-orchestration",
				TargetPaths:     []string{"worker-daemon/internal/flows/forward.go"},
				VerificationEnv: "staging",
				EnvMode:         "vm",
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait for non-dev verification env, got %v", err)
		}
		if repairExec.called != 0 || len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationInvalidVerify {
			t.Fatalf("expected invalid_verification_env escalation before repair: called=%d inbox=%+v", repairExec.called, inbox.items)
		}
	})

	t.Run("low_confidence_triage_escalates_to_inbox", func(t *testing.T) {
		oo := &mockOpenObserveRO{}
		cl := &mockClusterRO{}
		spawner := &mockSpawner{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			Config:      Config{MinRepairConfidence: 0.80},
			OpenObserve: oo,
			Cluster:     cl,
			Policy:      DefaultPolicyEvaluator(),
			Spawner:     spawner,
			Inbox:       inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-low-conf",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:    WorkflowTriage,
				EventKind:   EventAlertFired,
				Repository:  "ortusnova/agentic-orchestration",
				TargetPaths: []string{"worker-daemon/internal/flows/forward.go"},
				Alert:       &AlertInput{AlertName: "MildLatency", Service: "worker-daemon", Namespace: "factory"},
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait on low confidence, got %v", err)
		}
		if len(spawner.reqs) != 0 || len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationLowConfidence {
			t.Fatalf("expected low_confidence escalation with zero spawns: spawns=%d inbox=%+v", len(spawner.reqs), inbox.items)
		}
	})

	t.Run("ship_deliverable_refuses_unverified_or_human_wait_gate", func(t *testing.T) {
		adapter := &Adapter{Policy: DefaultPolicyEvaluator()}
		ws := deliverable.WorkstreamContext{WorkstreamID: "ws-guard", RunID: "r-1", Deliverable: Kind, DeployEnv: "dev"}
		if _, err := adapter.ShipDeliverable(context.Background(), ws, deliverable.Workspace{}, deliverable.SessionResult{}, deliverable.GateResult{Passed: false, GateName: "ops-dev-vm-verify"}); !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("want ErrGateFailed, got %v", err)
		}
		if _, err := adapter.ShipDeliverable(context.Background(), ws, deliverable.Workspace{}, deliverable.SessionResult{}, deliverable.GateResult{NeedsHuman: true, VerdictReason: "blocked"}); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("want ErrHumanWait, got %v", err)
		}
	})

	t.Run("hatchet_step_helpers_validate_registry", func(t *testing.T) {
		if _, err := Steps(nil); err == nil {
			t.Fatal("Steps(nil) must fail")
		}
		if _, err := TriageSteps(nil); err == nil {
			t.Fatal("TriageSteps(nil) must fail")
		}
		if _, err := RepairSteps(nil); err == nil {
			t.Fatal("RepairSteps(nil) must fail")
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(&Adapter{})
		ts, err := TriageSteps(reg)
		if err != nil || len(ts) != 4 {
			t.Fatalf("TriageSteps = %d, %v", len(ts), err)
		}
		rs, err := RepairSteps(reg)
		if err != nil || len(rs) != 4 {
			t.Fatalf("RepairSteps = %d, %v", len(rs), err)
		}
	})

	t.Run("ops_repair_preflight_blocks_brief_prod_mutation_and_unknown_work_class", func(t *testing.T) {
		repairExec := &mockRepairExecutor{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			Policy: DefaultPolicyEvaluator(),
			Repair: repairExec,
			Inbox:  inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-brief-prod",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowRepair,
				Repository:      "ortusnova/agentic-orchestration",
				TargetPaths:     []string{"worker-daemon/internal/flows/forward.go"},
				VerificationEnv: "dev",
				EnvMode:         "vm",
				IncidentBrief: &IncidentBrief{
					IncidentFingerprint: "inc-prod-from-brief",
					RecommendedAction: RecommendedAction{
						Kind:                 ActionProdClusterMutation,
						RequiresProdMutation: true,
						Summary:              "Needs direct prod intervention",
					},
				},
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait when attached brief requires prod mutation, got %v", err)
		}
		if repairExec.called != 0 || len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationProdMutation {
			t.Fatalf("repair must not run on prod-mutation brief: called=%d inbox=%+v", repairExec.called, inbox.items)
		}

		wsUnknownClass := deliverable.WorkstreamContext{
			WorkstreamID: "ws-unknown-class",
			RunID:        "run-2",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowRepair,
				WorkClass:       WorkClass("custom-unsafe"),
				Repository:      "ortusnova/agentic-orchestration",
				VerificationEnv: "dev",
				EnvMode:         "vm",
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, wsUnknownClass, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait for unknown work_class, got %v", err)
		}
		if repairExec.called != 0 {
			t.Fatalf("repair must not run for unknown work_class, called=%d", repairExec.called)
		}
	})

	t.Run("ops_triage_escalates_non_dev_verification_env_to_inbox", func(t *testing.T) {
		oo, cl := sampleObservabilityEvidence()
		spawner := &mockSpawner{}
		inbox := &mockInbox{}
		adapter := &Adapter{
			OpenObserve: oo,
			Cluster:     cl,
			Policy:      DefaultPolicyEvaluator(),
			Spawner:     spawner,
			Inbox:       inbox,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-triage-prod-verify",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input: mustJSON(t, OpsSpec{
				Workflow:        WorkflowTriage,
				EventKind:       EventAlertFired,
				Repository:      "ortusnova/agentic-orchestration",
				VerificationEnv: "prod",
				Alert:           &AlertInput{AlertName: "WorkerFlowProxy5xx", Service: "worker-daemon", Namespace: "factory"},
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait for prod verification_env in triage, got %v", err)
		}
		if len(spawner.reqs) != 0 || len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationProdMutation {
			t.Fatalf("expected prod_mutation inbox escalation with zero spawns: spawns=%d inbox=%+v", len(spawner.reqs), inbox.items)
		}
	})

	t.Run("repair_branch_name_sanitizes_crafted_fingerprint", func(t *testing.T) {
		for _, fp := range []string{"--evil..fp.lock", "..", "inc/a..b"} {
			branch := repairBranchName(OpsSpec{IncidentFingerprint: fp})
			if !validBranchName(branch) {
				t.Fatalf("repairBranchName(%q) = %q is not a valid git branch name", fp, branch)
			}
		}
	})
}

func TestWriteBriefArtifactsCreatesMissingWorkspaceDir(t *testing.T) {
	root := t.TempDir()
	missingDir := filepath.Join(root, "ops", "ha-replica-hop-1")
	doc := BriefDocument{
		Brief:    IncidentBrief{IncidentFingerprint: "fp-ha-1"},
		Markdown: "# Incident Brief\n",
	}
	if err := writeBriefArtifacts(root, missingDir, doc); err != nil {
		t.Fatalf("writeBriefArtifacts on missing HA replica dir failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(missingDir, "incident-brief.json")); err != nil {
		t.Fatalf("expected incident-brief.json: %v", err)
	}
	// Traversal outside root must still fail closed.
	if err := writeBriefArtifacts(root, filepath.Join(root, "..", "escape"), doc); err == nil {
		t.Fatal("expected workspace escape error")
	}
}

package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

const (
	defaultACPBrokerURL         = "acp://acp-broker.factory.svc.cluster.local"
	defaultVerificationEnv      = "dev"
	defaultEnvMode              = "vm"
	defaultMaxRepairTurns       = 25
	defaultRepairTimeoutSeconds = 900
	defaultMaxRepairCostUSD     = 5.0
	defaultMinRepairConfidence  = 0.6
	defaultDedupWindow          = 30 * time.Minute
	defaultLookbackMinutes      = 30
)

// Config controls adapter-wide ops-triage and ops-repair behavior.
type Config struct {
	// DryRun produces Incident Briefs and recommended fix plans without
	// spawning repair workstreams or creating remediation PRs. When true,
	// per-event input payloads cannot disable dry_run.
	DryRun bool
	// WorkspaceRoot optionally stores incident-brief.json and incident-brief.md
	// artifacts in isolated per-workstream subdirectories on the worker host.
	WorkspaceRoot string
	// ACPBrokerURL is the base URI used to construct attachable acp-broker
	// session handles recorded in IncidentBriefs.
	ACPBrokerURL string
	// DefaultVerificationEnv is the verification environment targeted by
	// ops-repair (defaults to "dev"; must never be "prod").
	DefaultVerificationEnv string
	// DefaultEnvMode is the execution verification mode (defaults to "vm",
	// matching ENV=vm).
	DefaultEnvMode string
	// DefaultMaxRepairTurns bounds agent turns in spawned ops-repair workstreams.
	DefaultMaxRepairTurns int
	// DefaultRepairTimeoutSeconds bounds wall-clock duration of ops-repair runs.
	DefaultRepairTimeoutSeconds int
	// DefaultMaxRepairCostUSD bounds LLM spend per spawned ops-repair workstream.
	DefaultMaxRepairCostUSD float64
	// MinRepairConfidence is the minimum diagnosis confidence required before
	// autonomously spawning an ops-repair workstream (defaults to 0.60).
	MinRepairConfidence float64
	// DedupWindow is the deduplication window for matching incident.fingerprints.
	DedupWindow time.Duration
}

// Adapter implements deliverable.Adapter for Kind == "ops", serving both
// ops-triage and ops-repair workflows over Hatchet's four lifecycle stages.
type Adapter struct {
	Config      Config
	OpenObserve OpenObserveRO
	Cluster     ClusterRO
	Analyzer    TriageAnalyzer
	Policy      PolicyEvaluator
	Spawner     WorkstreamSpawner
	Repair      RepairExecutor
	Verifier    DevVerifier
	SCM         SCMClient
	Inbox       InboxNotifier
	Briefs      BriefStore
	Remediation *RemediationEngine
	AfterAction AfterActionSink
	Telemetry   TelemetryRecorder
	Log         *slog.Logger
	Now         func() time.Time
}

// Kind implements deliverable.Adapter.
func (*Adapter) Kind() string { return Kind }

// PrepareWorkspace validates the ops workflow input, enforces non-mutation and
// pre-flight policy rails, and prepares the isolated workspace metadata.
func (a *Adapter) PrepareWorkspace(ctx context.Context, ws deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	started := a.now()
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	if spec.Workflow == WorkflowTriage {
		if spec.AllowClusterMutation {
			err := fmt.Errorf("%w: ops-triage is strictly read-only and forbids cluster mutation", deliverable.ErrNotAuthorized)
			a.recordSpan(ctx, ws, spec, "ops.triage.prepare_workspace", started, err,
				StrAttr(AttrOpsWorkClass, string(WorkClassOpsTriage)),
				StrAttr(AttrOpsEventKind, spec.EventKind),
				BoolAttr(AttrOpsDryRun, dryRun),
			)
			return deliverable.Workspace{}, err
		}
		root, err := a.prepareDir(ws, spec)
		if err != nil {
			a.recordSpan(ctx, ws, spec, "ops.triage.prepare_workspace", started, err)
			return deliverable.Workspace{}, err
		}
		a.recordSpan(ctx, ws, spec, "ops.triage.prepare_workspace", started, nil,
			StrAttr(AttrOpsWorkClass, string(WorkClassOpsTriage)),
			StrAttr(AttrOpsEventKind, spec.EventKind),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.Workspace{
			RootDir: root,
			Metadata: map[string]string{
				"workflow":             WorkflowTriage,
				"work_class":           string(WorkClassOpsTriage),
				"incident_fingerprint": spec.IncidentFingerprint,
				"event_kind":           spec.EventKind,
				"dry_run":              strconv.FormatBool(dryRun),
				"read_only":            "true",
			},
		}, nil
	}

	// ops-repair pre-flight policy and safety rails (fail-closed before any code mutation).
	workClass := spec.WorkClass
	if workClass == "" {
		workClass = WorkClassOpsRepair
	}
	verifyEnv := a.verificationEnv(spec)
	envMode := a.envMode(spec)
	brief := a.briefFromRepairSpec(ws, spec, dryRun)
	plan := a.planFromRepairSpec(spec, brief, verifyEnv, envMode)

	if spec.RequiresProdMutation || spec.AllowClusterMutation || workClass == WorkClassProdMutation ||
		plan.RequiresProdMutation || plan.ActionKind == ActionProdClusterMutation ||
		brief.RecommendedAction.RequiresProdMutation || brief.RecommendedAction.Kind == ActionProdClusterMutation ||
		strings.EqualFold(verifyEnv, "prod") || strings.EqualFold(plan.VerificationEnv, "prod") {
		reason := "ops-repair cannot execute direct production cluster mutation or prod verification; escalating fail-closed to human inbox"
		_, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassProdMutation, brief, plan, EscalationProdMutation, reason, candidateRepairPaths(spec), []string{"requires_prod_mutation"}, dryRun)
		if escErr != nil {
			return deliverable.Workspace{}, fmt.Errorf("ops: deliver prod-mutation escalation: %w", escErr)
		}
		waitErr := fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
		a.recordSpan(ctx, ws, spec, "ops.repair.prepare_workspace", started, waitErr,
			StrAttr(AttrOpsWorkClass, string(workClass)),
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationProdMutation)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.Workspace{}, waitErr
	}
	if workClass != WorkClassOpsRepair {
		reason := fmt.Sprintf("ops-repair requires work_class=%q, got %q (fail-closed)", WorkClassOpsRepair, workClass)
		_, escErr := a.deliverEscalation(ctx, ws, spec, workClass, brief, plan, EscalationPolicyError, reason, candidateRepairPaths(spec), []string{"work_class:invalid"}, dryRun)
		if escErr != nil {
			return deliverable.Workspace{}, fmt.Errorf("ops: deliver invalid-work-class escalation: %w", escErr)
		}
		waitErr := fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
		a.recordSpan(ctx, ws, spec, "ops.repair.prepare_workspace", started, waitErr,
			StrAttr(AttrOpsWorkClass, string(workClass)),
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationPolicyError)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.Workspace{}, waitErr
	}
	if !strings.EqualFold(verifyEnv, "dev") || !strings.EqualFold(envMode, "vm") {
		reason := fmt.Sprintf("ops-repair requires dev/ENV=vm verification target, got env=%q mode=%q; escalating fail-closed", verifyEnv, envMode)
		_, escErr := a.deliverEscalation(ctx, ws, spec, workClass, brief, plan, EscalationInvalidVerify, reason, nil, []string{"invalid_verification_env"}, dryRun)
		if escErr != nil {
			return deliverable.Workspace{}, fmt.Errorf("ops: deliver invalid-verify-env escalation: %w", escErr)
		}
		waitErr := fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
		a.recordSpan(ctx, ws, spec, "ops.repair.prepare_workspace", started, waitErr,
			StrAttr(AttrOpsWorkClass, string(workClass)),
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationInvalidVerify)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.Workspace{}, waitErr
	}

	candidatePaths := candidateRepairPaths(spec)
	if len(candidatePaths) > 0 {
		checkRes, cerr := a.policy().CheckPaths(ctx, workClass, candidatePaths)
		if cerr != nil || !checkRes.Allowed {
			escKind := EscalationProtectedPaths
			reason := checkRes.Reason
			if cerr != nil {
				escKind = EscalationPolicyError
				reason = fmt.Sprintf("policy evaluator failed closed: %v", cerr)
			}
			_, escErr := a.deliverEscalation(ctx, ws, spec, workClass, brief, plan, escKind, reason, checkRes.BlockedPaths, checkRes.MatchedRules, dryRun)
			if escErr != nil {
				return deliverable.Workspace{}, fmt.Errorf("ops: deliver protected-path escalation: %w", escErr)
			}
			waitErr := fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
			a.recordSpan(ctx, ws, spec, "ops.repair.prepare_workspace", started, waitErr,
				StrAttr(AttrOpsWorkClass, string(workClass)),
				BoolAttr(AttrOpsEscalated, true),
				StrAttr(AttrOpsEscalationKind, string(escKind)),
				BoolAttr(AttrOpsDryRun, dryRun),
			)
			return deliverable.Workspace{}, waitErr
		}
	}

	root, err := a.prepareDir(ws, spec)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "ops.repair.prepare_workspace", started, err)
		return deliverable.Workspace{}, err
	}
	branch := repairBranchName(spec)
	a.recordSpan(ctx, ws, spec, "ops.repair.prepare_workspace", started, nil,
		StrAttr(AttrOpsWorkClass, string(workClass)),
		BoolAttr(AttrOpsDryRun, dryRun),
	)
	return deliverable.Workspace{
		RootDir: root,
		Metadata: map[string]string{
			"workflow":             WorkflowRepair,
			"work_class":           string(workClass),
			"incident_fingerprint": spec.IncidentFingerprint,
			"verification_env":     verifyEnv,
			"env_mode":             envMode,
			"repository":           spec.Repository,
			"base_branch":          spec.BaseBranch,
			"branch":               branch,
			"dry_run":              strconv.FormatBool(dryRun),
		},
	}, nil
}

// ExecuteSession runs read-only triage correlation (ops-triage) or a bounded
// remediation session (ops-repair).
func (a *Adapter) ExecuteSession(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace) (deliverable.SessionResult, error) {
	started := a.now()
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	if spec.Workflow == WorkflowTriage {
		return a.executeTriageSession(ctx, ws, spec, space, dryRun, started)
	}
	return a.executeRepairSession(ctx, ws, spec, space, dryRun, started)
}

func (a *Adapter) executeTriageSession(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, space deliverable.Workspace, dryRun bool, started time.Time) (deliverable.SessionResult, error) {
	if a.OpenObserve == nil {
		return deliverable.SessionResult{}, errors.New("ops: openobserve-ro MCP client is not configured")
	}
	if a.Cluster == nil {
		return deliverable.SessionResult{}, errors.New("ops: cluster-ro MCP client is not configured")
	}

	lookback := time.Duration(defaultLookbackMinutes) * time.Minute
	if spec.LookbackMinutes > 0 {
		lookback = time.Duration(spec.LookbackMinutes) * time.Minute
	}
	var service, namespace, cluster, alertName, logQuery string
	if spec.Alert != nil {
		service = spec.Alert.Service
		namespace = spec.Alert.Namespace
		cluster = spec.Alert.Cluster
		alertName = spec.Alert.AlertName
		logQuery = firstNonEmpty(spec.Alert.Summary, spec.Alert.Message)
	} else if spec.CI != nil {
		alertName = firstNonEmpty(spec.CI.JobName, spec.CI.WorkflowName)
		logQuery = firstNonEmpty(spec.CI.FailureSummary, spec.CI.JobName, spec.CI.WorkflowName)
	}

	alerts, err := a.OpenObserve.QueryAlerts(ctx, AlertQuery{
		Service:      service,
		Namespace:    namespace,
		AlertName:    alertName,
		Fingerprint:  spec.IncidentFingerprint,
		WorkstreamID: ws.WorkstreamID,
		Lookback:     lookback,
	})
	if err != nil {
		err = fmt.Errorf("ops: openobserve-ro query alerts: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	logs, err := a.OpenObserve.QueryLogs(ctx, LogQuery{
		Service:      service,
		Namespace:    namespace,
		Query:        logQuery,
		WorkstreamID: ws.WorkstreamID,
		Lookback:     lookback,
		Limit:        100,
	})
	if err != nil {
		err = fmt.Errorf("ops: openobserve-ro query logs: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	traces, err := a.OpenObserve.QueryTraces(ctx, TraceQuery{
		Service:      service,
		Namespace:    namespace,
		WorkstreamID: ws.WorkstreamID,
		Lookback:     lookback,
		Limit:        50,
	})
	if err != nil {
		err = fmt.Errorf("ops: openobserve-ro query traces: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	podEvents, err := a.Cluster.ListPodEvents(ctx, ClusterQuery{
		Cluster:   cluster,
		Namespace: namespace,
		Service:   service,
		Lookback:  lookback,
		Limit:     100,
	})
	if err != nil {
		err = fmt.Errorf("ops: cluster-ro list pod events: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	fluxEvents, err := a.Cluster.ListFluxEvents(ctx, ClusterQuery{
		Cluster:   cluster,
		Namespace: namespace,
		Service:   service,
		Lookback:  lookback,
		Limit:     100,
	})
	if err != nil {
		err = fmt.Errorf("ops: cluster-ro list flux events: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	commits, err := a.Cluster.RecentCommits(ctx, CommitQuery{
		Repository: spec.Repository,
		Branch:     spec.BaseBranch,
		Service:    service,
		Lookback:   lookback,
		Limit:      20,
	})
	if err != nil {
		err = fmt.Errorf("ops: cluster-ro recent commits: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}

	evidence := CorrelationEvidence{
		Alerts:        alerts,
		Logs:          logs,
		Traces:        traces,
		PodEvents:     podEvents,
		FluxEvents:    fluxEvents,
		RecentCommits: commits,
	}

	acpHandle := a.makeACPSessionHandle(ws, WorkflowTriage)
	analyzer := a.Analyzer
	if analyzer == nil {
		analyzer = DefaultTriageAnalyzer{}
	}
	now := a.now()
	analysis, err := analyzer.Analyze(ctx, TriageAnalysisRequest{
		Workstream: ws,
		Spec:       spec,
		Evidence:   evidence,
		ACPSession: acpHandle,
		Now:        now,
	})
	if err != nil {
		err = fmt.Errorf("ops: triage analysis: %w", err)
		a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	if analysis.ACPSession.SessionID != "" {
		acpHandle = analysis.ACPSession
	}

	trigger := TriggerSummary{
		EventKind:  spec.EventKind,
		Repository: spec.Repository,
	}
	if spec.Alert != nil {
		trigger.AlertName = spec.Alert.AlertName
		trigger.Severity = spec.Alert.Severity
		trigger.Service = spec.Alert.Service
		trigger.Namespace = spec.Alert.Namespace
		trigger.Cluster = spec.Alert.Cluster
		trigger.Summary = firstNonEmpty(spec.Alert.Summary, spec.Alert.Message)
	} else if spec.CI != nil {
		trigger.AlertName = firstNonEmpty(spec.CI.JobName, spec.CI.WorkflowName, "ci.failed")
		trigger.Severity = "warning"
		trigger.Repository = spec.CI.Repository
		trigger.Summary = spec.CI.FailureSummary
	}

	brief := IncidentBrief{
		BriefID:             fmt.Sprintf("brief-%s-%s", safeName(spec.IncidentFingerprint), safeName(ws.RunID)),
		WorkstreamID:        ws.WorkstreamID,
		RunID:               ws.RunID,
		DeployEnv:           ws.DeployEnv,
		IncidentFingerprint: spec.IncidentFingerprint,
		OccurrenceCount:     1,
		FirstSeenAt:         now,
		LastSeenAt:          now,
		Trigger:             trigger,
		RootCause:           analysis.RootCause,
		BlastRadius:         analysis.BlastRadius,
		Confidence:          analysis.Confidence,
		ConfidenceLabel:     confidenceLabel(analysis.Confidence, ""),
		RecommendedAction:   analysis.RecommendedAction,
		ProposedPlan:        analysis.ProposedPlan,
		Playbook:            analysis.Playbook,
		ACPSession:          acpHandle,
		Evidence:            evidence,
		DryRun:              dryRun,
		CreatedAt:           now,
	}
	if brief.ProposedPlan.Summary == "" {
		brief.ProposedPlan = RemediationPlan{
			Summary:              brief.RecommendedAction.Summary,
			ActionKind:           brief.RecommendedAction.Kind,
			Repository:           brief.RecommendedAction.TargetRepository,
			BaseBranch:           brief.RecommendedAction.TargetBaseBranch,
			TargetPaths:          slices.Clone(brief.RecommendedAction.TargetPaths),
			Steps:                slices.Clone(brief.RecommendedAction.Steps),
			RequiresProdMutation: brief.RecommendedAction.RequiresProdMutation,
			VerificationEnv:      firstNonEmpty(brief.RecommendedAction.VerificationEnv, a.verificationEnv(spec)),
			EnvMode:              firstNonEmpty(brief.RecommendedAction.EnvMode, a.envMode(spec)),
			Rationale:            brief.RootCause,
		}
	}

	doc := BriefDocument{Brief: brief, Markdown: brief.RenderMarkdown()}
	var existingRepairWSID string
	if a.Briefs != nil {
		rec, rerr := a.Briefs.RecordBrief(ctx, doc, a.dedupWindow())
		if rerr != nil {
			rerr = fmt.Errorf("ops: record incident brief: %w", rerr)
			a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, rerr)
			return deliverable.SessionResult{}, rerr
		}
		doc = rec.Document
		existingRepairWSID = rec.RepairWorkstreamID
	}

	if a.Config.WorkspaceRoot != "" && space.RootDir != "" {
		if werr := writeBriefArtifacts(a.Config.WorkspaceRoot, space.RootDir, doc); werr != nil {
			a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, werr)
			return deliverable.SessionResult{}, werr
		}
	}

	briefJSON, err := json.Marshal(doc.Brief)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("ops: marshal incident brief: %w", err)
	}

	a.recordSpan(ctx, ws, spec, "ops.triage.execute_session", started, nil,
		StrAttr(AttrOpsWorkClass, string(WorkClassOpsTriage)),
		StrAttr(AttrOpsEventKind, spec.EventKind),
		StrAttr(AttrOpsAction, string(doc.Brief.RecommendedAction.Kind)),
		BoolAttr(AttrOpsDeduplicated, doc.Brief.Deduplicated),
		StrAttr(AttrACPSessionID, doc.Brief.ACPSession.SessionID),
		BoolAttr(AttrOpsDryRun, dryRun),
	)

	playbookID := ""
	if doc.Brief.Playbook != nil {
		playbookID = string(doc.Brief.Playbook.ID)
	}
	return deliverable.SessionResult{
		SessionID: doc.Brief.ACPSession.SessionID,
		Summary:   doc.Markdown,
		Metadata: map[string]string{
			"workflow":                      WorkflowTriage,
			"incident_fingerprint":          doc.Brief.IncidentFingerprint,
			"brief_id":                      doc.Brief.BriefID,
			"brief_json":                    string(briefJSON),
			"brief_markdown":                doc.Markdown,
			"playbook_id":                   playbookID,
			"acp_session_id":                doc.Brief.ACPSession.SessionID,
			"acp_attach_uri":                doc.Brief.ACPSession.AttachURI,
			"recommended_action":            string(doc.Brief.RecommendedAction.Kind),
			"requires_prod_mutation":        strconv.FormatBool(doc.Brief.RecommendedAction.RequiresProdMutation || doc.Brief.ProposedPlan.RequiresProdMutation),
			"deduplicated":                  strconv.FormatBool(doc.Brief.Deduplicated),
			"occurrence_count":              strconv.Itoa(doc.Brief.OccurrenceCount),
			"existing_repair_workstream_id": existingRepairWSID,
			"dry_run":                       strconv.FormatBool(dryRun),
			"read_only":                     "true",
		},
	}, nil
}

func (a *Adapter) executeRepairSession(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, space deliverable.Workspace, dryRun bool, started time.Time) (deliverable.SessionResult, error) {
	repairSpec := a.buildRepairSpec(ws, spec, dryRun)
	var out RepairOutput
	if a.Repair == nil {
		if !dryRun {
			return deliverable.SessionResult{}, errors.New("ops: repair executor is not configured")
		}
		brief := a.briefFromRepairSpec(ws, spec, dryRun)
		plan := a.planFromRepairSpec(spec, brief, repairSpec.VerificationEnv, repairSpec.EnvMode)
		out = RepairOutput{
			ACPSession:   a.makeACPSessionHandle(ws, WorkflowRepair),
			Branch:       repairSpec.Branch,
			ChangedPaths: slices.Clone(repairSpec.TargetPaths),
			DiffSummary:  "dry_run: remediation plan generated without modifying repository",
			Plan:         plan,
		}
	} else {
		var err error
		out, err = a.Repair.RunRepair(ctx, ws, repairSpec, space)
		if err != nil {
			a.recordSpan(ctx, ws, spec, "ops.repair.execute_session", started, err)
			return deliverable.SessionResult{}, err
		}
	}
	if out.ACPSession.SessionID == "" {
		out.ACPSession = a.makeACPSessionHandle(ws, WorkflowRepair)
		if out.SessionID != "" {
			out.ACPSession.SessionID = out.SessionID
		}
	}
	if out.SessionID == "" {
		out.SessionID = out.ACPSession.SessionID
	}
	if out.Branch == "" {
		out.Branch = repairSpec.Branch
	}

	outJSON, err := json.Marshal(out)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("ops: marshal repair output: %w", err)
	}
	res := deliverable.SessionResult{
		SessionID:   out.SessionID,
		Transcript:  out.Transcript,
		SnapshotRef: out.SnapshotRef,
		Summary:     firstNonEmpty(out.DiffSummary, out.Plan.Summary),
		StopReason:  out.StopReason,
		Metadata: map[string]string{
			"workflow":               WorkflowRepair,
			"incident_fingerprint":   spec.IncidentFingerprint,
			"head_sha":               out.HeadSHA,
			"branch":                 out.Branch,
			"acp_session_id":         out.ACPSession.SessionID,
			"acp_attach_uri":         out.ACPSession.AttachURI,
			"requires_prod_mutation": strconv.FormatBool(out.RequiresProdMutation || out.Plan.RequiresProdMutation),
			"repair_output_json":     string(outJSON),
			"dry_run":                strconv.FormatBool(dryRun),
		},
	}
	if out.StopReason == "quota_exceeded" || out.StopReason == "runaway_loop" {
		qerr := fmt.Errorf("%w: %s", deliverable.ErrQuotaStopped, out.StopReason)
		a.recordSpan(ctx, ws, spec, "ops.repair.execute_session", started, qerr)
		return res, qerr
	}
	if !dryRun && !out.RequiresProdMutation && !out.Plan.RequiresProdMutation && out.HeadSHA == "" {
		herr := errors.New("ops: repair session produced no head commit SHA")
		a.recordSpan(ctx, ws, spec, "ops.repair.execute_session", started, herr)
		return res, herr
	}
	a.recordSpan(ctx, ws, spec, "ops.repair.execute_session", started, nil,
		StrAttr(AttrOpsWorkClass, string(repairSpec.WorkClass)),
		StrAttr(AttrACPSessionID, out.ACPSession.SessionID),
		BoolAttr(AttrOpsDryRun, dryRun),
	)
	return res, nil
}

// VerifyGate enforces WorkClass policy (PolicyEvaluator.CheckPaths), strict
// non-mutation and protected_paths safety rails, dev/ENV=vm verification, and
// fail-closed ErrHumanWait inbox escalation.
func (a *Adapter) VerifyGate(ctx context.Context, ws deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult) (deliverable.GateResult, error) {
	started := a.now()
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	dryRun := a.effectiveDryRun(spec)
	if spec.Workflow == WorkflowTriage {
		return a.verifyTriageGate(ctx, ws, spec, session, dryRun, started)
	}
	return a.verifyRepairGate(ctx, ws, spec, session, dryRun, started)
}

func (a *Adapter) verifyTriageGate(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, session deliverable.SessionResult, dryRun bool, started time.Time) (deliverable.GateResult, error) {
	brief, err := decodeBriefFromSession(session)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	plan := brief.ProposedPlan
	if plan.Summary == "" {
		plan.Summary = brief.RecommendedAction.Summary
		plan.ActionKind = brief.RecommendedAction.Kind
		plan.TargetPaths = slices.Clone(brief.RecommendedAction.TargetPaths)
		plan.RequiresProdMutation = brief.RecommendedAction.RequiresProdMutation
	}
	targetPaths := uniqueSortedStrings(append(slices.Clone(brief.RecommendedAction.TargetPaths), plan.TargetPaths...))

	evidence := map[string]string{
		"workflow":             WorkflowTriage,
		"incident_fingerprint": brief.IncidentFingerprint,
		"brief_id":             brief.BriefID,
		"recommended_action":   string(brief.RecommendedAction.Kind),
		"acp_attach_uri":       brief.ACPSession.AttachURI,
		"dry_run":              strconv.FormatBool(dryRun),
	}

	// Safety rail 1: direct prod cluster mutation or prod verification env escalates fail-closed.
	verifyEnv := firstNonEmpty(brief.RecommendedAction.VerificationEnv, plan.VerificationEnv, a.verificationEnv(spec))
	envMode := firstNonEmpty(brief.RecommendedAction.EnvMode, plan.EnvMode, a.envMode(spec))
	if brief.RecommendedAction.RequiresProdMutation || plan.RequiresProdMutation ||
		brief.RecommendedAction.Kind == ActionProdClusterMutation || plan.ActionKind == ActionProdClusterMutation ||
		spec.RequiresProdMutation || strings.EqualFold(verifyEnv, "prod") {
		reason := "remediation requires direct production cluster mutation; escalating fail-closed to operator inbox"
		if strings.EqualFold(verifyEnv, "prod") && !brief.RecommendedAction.RequiresProdMutation && !plan.RequiresProdMutation &&
			brief.RecommendedAction.Kind != ActionProdClusterMutation && plan.ActionKind != ActionProdClusterMutation && !spec.RequiresProdMutation {
			reason = "ops-repair verification_env must never be prod; escalating fail-closed to operator inbox"
		}
		receipt, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassProdMutation, brief, plan, EscalationProdMutation, reason, targetPaths, []string{"requires_prod_mutation"}, dryRun)
		if escErr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: deliver prod-mutation escalation: %w", escErr)
		}
		evidence["escalation_kind"] = string(EscalationProdMutation)
		evidence["inbox_item_id"] = receipt.ItemID
		a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationProdMutation)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "ops-safety-gate",
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	// Safety rail 2: WorkClass policy enforcement via PolicyEvaluator.CheckPaths on protected_paths.
	if brief.RecommendedAction.Kind == ActionCodeFix || brief.RecommendedAction.Kind == ActionManifestFix || len(targetPaths) > 0 {
		checkRes, cerr := a.policy().CheckPaths(ctx, WorkClassOpsRepair, targetPaths)
		if cerr != nil || !checkRes.Allowed {
			escKind := EscalationProtectedPaths
			reason := checkRes.Reason
			if cerr != nil {
				escKind = EscalationPolicyError
				reason = fmt.Sprintf("policy evaluator failed closed: %v", cerr)
			}
			receipt, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassOpsRepair, brief, plan, escKind, reason, checkRes.BlockedPaths, checkRes.MatchedRules, dryRun)
			if escErr != nil {
				return deliverable.GateResult{}, fmt.Errorf("ops: deliver protected-path escalation: %w", escErr)
			}
			evidence["escalation_kind"] = string(escKind)
			evidence["blocked_paths"] = strings.Join(checkRes.BlockedPaths, ",")
			evidence["matched_rules"] = strings.Join(checkRes.MatchedRules, ",")
			evidence["inbox_item_id"] = receipt.ItemID
			a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
				BoolAttr(AttrOpsEscalated, true),
				StrAttr(AttrOpsEscalationKind, string(escKind)),
				BoolAttr(AttrOpsDryRun, dryRun),
			)
			return deliverable.GateResult{
				Passed:        false,
				NeedsHuman:    true,
				GateName:      "ops-policy-gate",
				VerdictReason: reason,
				Evidence:      evidence,
			}, nil
		}
	}

	// Safety rail 2b: autonomous code/manifest remediation must target dev/ENV=vm.
	if (brief.RecommendedAction.Kind == ActionCodeFix || brief.RecommendedAction.Kind == ActionManifestFix) &&
		(!strings.EqualFold(verifyEnv, "dev") || !strings.EqualFold(envMode, "vm")) {
		reason := fmt.Sprintf("ops-repair requires dev/ENV=vm verification target, got env=%q mode=%q; escalating fail-closed", verifyEnv, envMode)
		receipt, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassOpsRepair, brief, plan, EscalationInvalidVerify, reason, targetPaths, []string{"invalid_verification_env"}, dryRun)
		if escErr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: deliver invalid-verify-env escalation: %w", escErr)
		}
		evidence["escalation_kind"] = string(EscalationInvalidVerify)
		evidence["inbox_item_id"] = receipt.ItemID
		a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationInvalidVerify)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "ops-safety-gate",
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	// Safety rail 2c: Sortie transient fault clearing requires opt-in bounded remediation.
	if brief.RecommendedAction.Kind == ActionSortieFaultClear {
		if a.Remediation == nil || !a.Remediation.Policy.CanClearSortieFault() {
			reason := "autonomous Sortie transient fault clearing is disabled (enabled: false); escalating fail-closed to human inbox"
			receipt, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassOpsTriage, brief, plan, EscalationHumanRequired, reason, targetPaths, []string{"bounded_remediation_disabled"}, dryRun)
			if escErr != nil {
				return deliverable.GateResult{}, fmt.Errorf("ops: deliver sortie-fault escalation: %w", escErr)
			}
			evidence["escalation_kind"] = string(EscalationHumanRequired)
			evidence["inbox_item_id"] = receipt.ItemID
			a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
				BoolAttr(AttrOpsEscalated, true),
				StrAttr(AttrOpsEscalationKind, string(EscalationHumanRequired)),
				BoolAttr(AttrOpsDryRun, dryRun),
			)
			return deliverable.GateResult{
				Passed:        false,
				NeedsHuman:    true,
				GateName:      "ops-remediation-policy-gate",
				VerdictReason: reason,
				Evidence:      evidence,
			}, nil
		}
		if !dryRun && a.Remediation.Cooldown != nil {
			if cerr := a.Remediation.Cooldown.Check(brief.IncidentFingerprint, a.now(), a.Remediation.Policy); cerr != nil {
				evidence["escalation_kind"] = string(EscalationCooldownActive)
				a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, cerr,
					BoolAttr(AttrOpsEscalated, false),
					StrAttr(AttrOpsEscalationKind, string(EscalationCooldownActive)),
					BoolAttr(AttrOpsDryRun, dryRun),
				)
				return deliverable.GateResult{
					Passed:        false,
					NeedsHuman:    false,
					GateName:      "ops-cooldown-gate",
					VerdictReason: cerr.Error(),
					Evidence:      evidence,
				}, nil
			}
		}
		a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, false),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        true,
			GateName:      "ops-triage-policy",
			VerdictReason: "transient Sortie fault cleared opt-in bounded remediation policy rails",
			Evidence:      evidence,
		}, nil
	}

	// Safety rail 3: manual investigation, unknown action kinds, or low-confidence diagnoses pause for operator review.
	unknownAction := brief.RecommendedAction.Kind != ActionCodeFix &&
		brief.RecommendedAction.Kind != ActionManifestFix &&
		brief.RecommendedAction.Kind != ActionSortieFaultClear &&
		brief.RecommendedAction.Kind != ActionNoOp
	if brief.RecommendedAction.Kind == ActionManualInvestigation || unknownAction || ((brief.RecommendedAction.Kind == ActionCodeFix || brief.RecommendedAction.Kind == ActionManifestFix) && brief.Confidence < a.minRepairConfidence()) {
		escKind := EscalationHumanRequired
		reason := "incident requires human investigation before spawning remediation"
		if unknownAction && brief.RecommendedAction.Kind != ActionManualInvestigation {
			reason = fmt.Sprintf("unsupported recommended action %q requires human review (fail-closed)", brief.RecommendedAction.Kind)
		} else if brief.RecommendedAction.Kind != ActionManualInvestigation {
			escKind = EscalationLowConfidence
			reason = fmt.Sprintf("triage confidence %.2f is below autonomous repair threshold %.2f", brief.Confidence, a.minRepairConfidence())
		}
		receipt, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassOpsTriage, brief, plan, escKind, reason, targetPaths, []string{string(escKind)}, dryRun)
		if escErr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: deliver human-attention escalation: %w", escErr)
		}
		evidence["escalation_kind"] = string(escKind)
		evidence["inbox_item_id"] = receipt.ItemID
		a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(escKind)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "ops-confidence-gate",
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	a.recordSpan(ctx, ws, spec, "ops.triage.verify_gate", started, nil,
		BoolAttr(AttrOpsEscalated, false),
		BoolAttr(AttrOpsDryRun, dryRun),
	)
	return deliverable.GateResult{
		Passed:        true,
		GateName:      "ops-triage-policy",
		VerdictReason: "non-protected code/manifest remediation cleared policy rails",
		Evidence:      evidence,
	}, nil
}

func (a *Adapter) verifyRepairGate(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, session deliverable.SessionResult, dryRun bool, started time.Time) (deliverable.GateResult, error) {
	out, err := decodeRepairOutputFromSession(session)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	workClass := spec.WorkClass
	if workClass == "" {
		workClass = WorkClassOpsRepair
	}
	verifyEnv := a.verificationEnv(spec)
	envMode := a.envMode(spec)
	brief := a.briefFromRepairSpec(ws, spec, dryRun)
	plan := out.Plan
	if plan.Summary == "" {
		plan = a.planFromRepairSpec(spec, brief, verifyEnv, envMode)
	}
	allPaths := uniqueSortedStrings(append(append(slices.Clone(candidateRepairPaths(spec)), out.ChangedPaths...), out.Plan.TargetPaths...))
	evidence := map[string]string{
		"workflow":             WorkflowRepair,
		"incident_fingerprint": spec.IncidentFingerprint,
		"head_sha":             out.HeadSHA,
		"branch":               firstNonEmpty(out.Branch, repairBranchName(spec)),
		"verification_env":     verifyEnv,
		"env_mode":             envMode,
		"changed_paths":        strings.Join(out.ChangedPaths, ","),
		"acp_attach_uri":       out.ACPSession.AttachURI,
		"dry_run":              strconv.FormatBool(dryRun),
	}

	// Safety rail 1: prod mutation or prod verification env escalates fail-closed.
	if out.RequiresProdMutation || plan.RequiresProdMutation || plan.ActionKind == ActionProdClusterMutation ||
		spec.RequiresProdMutation || spec.AllowClusterMutation || workClass == WorkClassProdMutation ||
		strings.EqualFold(verifyEnv, "prod") || strings.EqualFold(plan.VerificationEnv, "prod") {
		reason := "ops-repair determined remediation requires direct production cluster mutation; escalating fail-closed to operator inbox"
		receipt, escErr := a.deliverEscalation(ctx, ws, spec, WorkClassProdMutation, brief, plan, EscalationProdMutation, reason, allPaths, []string{"requires_prod_mutation"}, dryRun)
		if escErr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: deliver prod-mutation escalation: %w", escErr)
		}
		evidence["escalation_kind"] = string(EscalationProdMutation)
		evidence["inbox_item_id"] = receipt.ItemID
		a.recordSpan(ctx, ws, spec, "ops.repair.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationProdMutation)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "ops-safety-gate",
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}
	if !strings.EqualFold(verifyEnv, "dev") || !strings.EqualFold(envMode, "vm") {
		reason := fmt.Sprintf("ops-repair requires dev/ENV=vm verification target, got env=%q mode=%q; escalating fail-closed", verifyEnv, envMode)
		receipt, escErr := a.deliverEscalation(ctx, ws, spec, workClass, brief, plan, EscalationInvalidVerify, reason, allPaths, []string{"invalid_verification_env"}, dryRun)
		if escErr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: deliver invalid-verify-env escalation: %w", escErr)
		}
		evidence["escalation_kind"] = string(EscalationInvalidVerify)
		evidence["inbox_item_id"] = receipt.ItemID
		a.recordSpan(ctx, ws, spec, "ops.repair.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(EscalationInvalidVerify)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "ops-safety-gate",
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	// Safety rail 2: PolicyEvaluator.CheckPaths on all planned + actually modified paths.
	checkRes, cerr := a.policy().CheckPaths(ctx, workClass, allPaths)
	if cerr != nil || !checkRes.Allowed {
		escKind := EscalationProtectedPaths
		reason := checkRes.Reason
		if cerr != nil {
			escKind = EscalationPolicyError
			reason = fmt.Sprintf("policy evaluator failed closed: %v", cerr)
		}
		receipt, escErr := a.deliverEscalation(ctx, ws, spec, workClass, brief, plan, escKind, reason, checkRes.BlockedPaths, checkRes.MatchedRules, dryRun)
		if escErr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: deliver protected-path escalation: %w", escErr)
		}
		evidence["escalation_kind"] = string(escKind)
		evidence["blocked_paths"] = strings.Join(checkRes.BlockedPaths, ",")
		evidence["matched_rules"] = strings.Join(checkRes.MatchedRules, ",")
		evidence["inbox_item_id"] = receipt.ItemID
		a.recordSpan(ctx, ws, spec, "ops.repair.verify_gate", started, nil,
			BoolAttr(AttrOpsEscalated, true),
			StrAttr(AttrOpsEscalationKind, string(escKind)),
			BoolAttr(AttrOpsDryRun, dryRun),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "ops-policy-gate",
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	// Safety rail 3: dev / ENV=vm verification (skipped only in dry_run mode, which never opens a PR).
	if !dryRun {
		if len(out.ChangedPaths) == 0 {
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "ops-repair-diff",
				VerdictReason: "repair session modified zero files",
				Evidence:      evidence,
			}, nil
		}
		if a.Verifier == nil {
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "ops-dev-vm-verify",
				VerdictReason: "dev/ENV=vm verifier is not configured (fail-closed)",
				Evidence:      evidence,
			}, nil
		}
		repairSpec := a.buildRepairSpec(ws, spec, dryRun)
		vres, verr := a.Verifier.VerifyDevVM(ctx, ws, repairSpec, out)
		if verr != nil {
			return deliverable.GateResult{}, fmt.Errorf("ops: dev/vm verification error: %w", verr)
		}
		evidence["verification_summary"] = vres.Summary
		if vJSON, merr := json.Marshal(vres); merr == nil {
			evidence["verification_json"] = string(vJSON)
		}
		if !vres.Passed || !strings.EqualFold(vres.Environment, "dev") || !strings.EqualFold(vres.EnvMode, "vm") {
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "ops-dev-vm-verify",
				VerdictReason: fmt.Sprintf("dev/ENV=vm verification failed (passed=%t env=%q mode=%q): %s", vres.Passed, vres.Environment, vres.EnvMode, vres.Summary),
				Evidence:      evidence,
			}, nil
		}
	}

	a.recordSpan(ctx, ws, spec, "ops.repair.verify_gate", started, nil,
		BoolAttr(AttrOpsEscalated, false),
		BoolAttr(AttrOpsDryRun, dryRun),
	)
	return deliverable.GateResult{
		Passed:        true,
		GateName:      "ops-repair-gates",
		VerdictReason: "WorkClass policy and dev/ENV=vm verification passed",
		Evidence:      evidence,
	}, nil
}

// ShipDeliverable spawns a bounded dev/VM ops-repair workstream (for ops-triage)
// or opens a draft dev/VM-verified remediation PR without auto-merge (for ops-repair).
// In dry_run mode, neither spawn_workstream nor SCMClient is called.
func (a *Adapter) ShipDeliverable(ctx context.Context, ws deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	started := a.now()
	if gate.NeedsHuman {
		return deliverable.ShipResult{}, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, gate.VerdictReason)
	}
	if !gate.Passed {
		return deliverable.ShipResult{}, fmt.Errorf("%w: cannot ship unverified gate %s", deliverable.ErrGateFailed, gate.GateName)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	if spec.Workflow == WorkflowTriage {
		return a.shipTriage(ctx, ws, spec, session, dryRun, started)
	}
	return a.shipRepair(ctx, ws, spec, session, gate, dryRun, started)
}

func (a *Adapter) shipTriage(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, session deliverable.SessionResult, dryRun bool, started time.Time) (deliverable.ShipResult, error) {
	brief, err := decodeBriefFromSession(session)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	if brief.RecommendedAction.RequiresProdMutation || brief.ProposedPlan.RequiresProdMutation ||
		brief.RecommendedAction.Kind == ActionProdClusterMutation || brief.ProposedPlan.ActionKind == ActionProdClusterMutation {
		return deliverable.ShipResult{}, fmt.Errorf("%w: refusing to ship prod-mutation incident without human approval", deliverable.ErrHumanWait)
	}
	markdown := firstNonEmpty(session.Metadata["brief_markdown"], brief.RenderMarkdown())

	if dryRun {
		a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, nil,
			BoolAttr(AttrOpsDryRun, true),
			StrAttr(AttrOpsAction, string(brief.RecommendedAction.Kind)),
		)
		return deliverable.ShipResult{
			Shipped: true,
			Metadata: map[string]string{
				"workflow":             WorkflowTriage,
				"brief_id":             brief.BriefID,
				"incident_fingerprint": brief.IncidentFingerprint,
				"acp_attach_uri":       brief.ACPSession.AttachURI,
				"dry_run":              "true",
				"repair_spawned":       "false",
				"brief_markdown":       markdown,
			},
		}, nil
	}

	if brief.RecommendedAction.Kind == ActionNoOp {
		a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, nil,
			BoolAttr(AttrOpsDryRun, false),
			StrAttr(AttrOpsAction, string(ActionNoOp)),
		)
		return deliverable.ShipResult{
			Shipped: true,
			Metadata: map[string]string{
				"workflow":             WorkflowTriage,
				"brief_id":             brief.BriefID,
				"incident_fingerprint": brief.IncidentFingerprint,
				"dry_run":              "false",
				"repair_spawned":       "false",
			},
		}, nil
	}

	if brief.RecommendedAction.Kind == ActionSortieFaultClear {
		if a.Remediation == nil {
			return deliverable.ShipResult{}, ErrRemediationDisabled
		}
		faultID, personAction, openDur, faultService, faultNS := extractSortieFaultDetails(spec, brief.Evidence, collectDiagnosticTextWithMetadata(spec, brief.Evidence), a.now())
		if faultID == "" && brief.Playbook != nil {
			faultID = brief.Playbook.Findings["fault_id"]
		}
		var openedAt time.Time
		if spec.SortieFault != nil {
			openedAt = spec.SortieFault.OpenedAt
		}
		outcome, rerr := a.Remediation.ClearTransientSortieFault(ctx, SortieFaultClearRequest{
			Workstream:          ws,
			IncidentFingerprint: brief.IncidentFingerprint,
			FaultID:             faultID,
			Service:             firstNonEmpty(faultService, brief.Trigger.Service),
			Namespace:           firstNonEmpty(faultNS, brief.Trigger.Namespace),
			PersonAction:        personAction,
			OpenDuration:        openDur,
			OpenedAt:            openedAt,
			Brief:               &brief,
			DryRun:              dryRun,
		})
		if rerr != nil {
			a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, rerr,
				StrAttr(AttrOpsAction, string(ActionSortieFaultClear)),
			)
			return deliverable.ShipResult{}, rerr
		}
		reportID := ""
		if outcome.AfterAction != nil {
			reportID = outcome.AfterAction.Report.ReportID
		}
		a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, nil,
			BoolAttr(AttrOpsDryRun, dryRun),
			StrAttr(AttrOpsAction, string(ActionSortieFaultClear)),
		)
		return deliverable.ShipResult{
			Shipped: true,
			Metadata: map[string]string{
				"workflow":               WorkflowTriage,
				"brief_id":               brief.BriefID,
				"incident_fingerprint":   brief.IncidentFingerprint,
				"fault_id":               faultID,
				"fault_cleared":          strconv.FormatBool(outcome.FaultCleared),
				"after_action_report_id": reportID,
				"delivered_to":           strings.Join(outcome.Receipt.DeliveredTo, ","),
				"dry_run":                strconv.FormatBool(dryRun),
				"repair_spawned":         "false",
			},
		}, nil
	}

	if existing := session.Metadata["existing_repair_workstream_id"]; existing != "" {
		a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, nil,
			BoolAttr(AttrOpsDeduplicated, true),
			BoolAttr(AttrOpsDryRun, false),
		)
		return deliverable.ShipResult{
			Shipped: true,
			Metadata: map[string]string{
				"workflow":                      WorkflowTriage,
				"brief_id":                      brief.BriefID,
				"incident_fingerprint":          brief.IncidentFingerprint,
				"deduplicated":                  "true",
				"repair_spawned":                "false",
				"existing_repair_workstream_id": existing,
				"acp_attach_uri":                brief.ACPSession.AttachURI,
				"dry_run":                       "false",
			},
		}, nil
	}

	targetPaths := uniqueSortedStrings(append(slices.Clone(brief.RecommendedAction.TargetPaths), brief.ProposedPlan.TargetPaths...))
	// Defense-in-depth policy re-check before calling spawn_workstream.
	checkRes, cerr := a.policy().CheckPaths(ctx, WorkClassOpsRepair, targetPaths)
	if cerr != nil || !checkRes.Allowed {
		reason := checkRes.Reason
		if cerr != nil {
			reason = cerr.Error()
		}
		return deliverable.ShipResult{}, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
	}

	if a.Spawner == nil {
		return deliverable.ShipResult{}, errors.New("ops: spawn_workstream client is not configured")
	}
	repo := firstNonEmpty(brief.RecommendedAction.TargetRepository, brief.ProposedPlan.Repository, spec.Repository)
	if !validRepository(repo) {
		return deliverable.ShipResult{}, fmt.Errorf("ops: invalid target repository %q for ops-repair spawn", repo)
	}
	baseBranch := firstNonEmpty(brief.RecommendedAction.TargetBaseBranch, brief.ProposedPlan.BaseBranch, spec.BaseBranch, "main")
	verifyEnv := firstNonEmpty(brief.RecommendedAction.VerificationEnv, brief.ProposedPlan.VerificationEnv, a.verificationEnv(spec))
	envMode := firstNonEmpty(brief.RecommendedAction.EnvMode, brief.ProposedPlan.EnvMode, a.envMode(spec))
	if strings.EqualFold(verifyEnv, "prod") {
		return deliverable.ShipResult{}, fmt.Errorf("%w: ops-repair verification_env must never be prod", deliverable.ErrHumanWait)
	}
	if !strings.EqualFold(verifyEnv, "dev") || !strings.EqualFold(envMode, "vm") {
		return deliverable.ShipResult{}, fmt.Errorf("%w: ops-repair requires dev/ENV=vm verification target, got env=%q mode=%q", deliverable.ErrHumanWait, verifyEnv, envMode)
	}
	branch := repairBranchName(OpsSpec{IncidentFingerprint: brief.IncidentFingerprint})

	spawnReq := SpawnWorkstreamRequest{
		ParentWorkstreamID:  ws.WorkstreamID,
		Deliverable:         Kind,
		Workflow:            WorkflowRepair,
		WorkClass:           WorkClassOpsRepair,
		DeployEnv:           verifyEnv,
		VerificationEnv:     verifyEnv,
		EnvMode:             envMode,
		IncidentFingerprint: brief.IncidentFingerprint,
		Repository:          repo,
		BaseBranch:          baseBranch,
		Branch:              branch,
		TargetPaths:         targetPaths,
		MaxTurns:            a.maxRepairTurns(spec),
		TimeoutSeconds:      a.repairTimeoutSeconds(spec),
		MaxCostUSD:          a.maxRepairCostUSD(spec),
		Brief:               brief,
		BriefMarkdown:       markdown,
		Labels: map[string]string{
			AttrWorkstreamID:        ws.WorkstreamID,
			AttrIncidentFingerprint: brief.IncidentFingerprint,
			"verification_env":      verifyEnv,
			"env_mode":              envMode,
		},
	}
	spawned, err := a.Spawner.SpawnWorkstream(ctx, spawnReq)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, err)
		return deliverable.ShipResult{}, fmt.Errorf("ops: spawn_workstream: %w", err)
	}
	if a.Briefs != nil && spawned.WorkstreamID != "" {
		if merr := a.Briefs.MarkRepairSpawned(ctx, brief.IncidentFingerprint, spawned.WorkstreamID); merr != nil && a.Log != nil {
			a.Log.Warn("ops failed to mark repair workstream spawned", slog.String("incident_fingerprint", brief.IncidentFingerprint), slog.String("error", merr.Error()))
		}
	}
	a.recordSpan(ctx, ws, spec, "ops.triage.ship_deliverable", started, nil,
		BoolAttr(AttrOpsDryRun, false),
		StrAttr(AttrOpsAction, string(brief.RecommendedAction.Kind)),
	)
	return deliverable.ShipResult{
		Shipped:     true,
		ArtifactURL: spawned.URL,
		Metadata: map[string]string{
			"workflow":             WorkflowTriage,
			"brief_id":             brief.BriefID,
			"incident_fingerprint": brief.IncidentFingerprint,
			"repair_spawned":       "true",
			"repair_workstream_id": spawned.WorkstreamID,
			"repair_run_id":        spawned.RunID,
			"verification_env":     verifyEnv,
			"env_mode":             envMode,
			"acp_attach_uri":       brief.ACPSession.AttachURI,
			"dry_run":              "false",
		},
	}, nil
}

func (a *Adapter) shipRepair(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, session deliverable.SessionResult, gate deliverable.GateResult, dryRun bool, started time.Time) (deliverable.ShipResult, error) {
	out, err := decodeRepairOutputFromSession(session)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	workClass := spec.WorkClass
	if workClass == "" {
		workClass = WorkClassOpsRepair
	}
	allPaths := uniqueSortedStrings(append(append(slices.Clone(candidateRepairPaths(spec)), out.ChangedPaths...), out.Plan.TargetPaths...))
	if out.RequiresProdMutation || out.Plan.RequiresProdMutation || out.Plan.ActionKind == ActionProdClusterMutation || spec.RequiresProdMutation || workClass == WorkClassProdMutation {
		return deliverable.ShipResult{}, fmt.Errorf("%w: refusing to ship prod-mutation repair", deliverable.ErrHumanWait)
	}
	// Defense-in-depth policy re-check before calling SCMClient.
	checkRes, cerr := a.policy().CheckPaths(ctx, workClass, allPaths)
	if cerr != nil || !checkRes.Allowed {
		reason := checkRes.Reason
		if cerr != nil {
			reason = cerr.Error()
		}
		return deliverable.ShipResult{}, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, reason)
	}

	if dryRun {
		a.recordSpan(ctx, ws, spec, "ops.repair.ship_deliverable", started, nil,
			BoolAttr(AttrOpsDryRun, true),
		)
		return deliverable.ShipResult{
			Shipped: true,
			Metadata: map[string]string{
				"workflow":             WorkflowRepair,
				"incident_fingerprint": spec.IncidentFingerprint,
				"dry_run":              "true",
				"pr_created":           "false",
				"auto_merge":           "false",
				"merged":               "false",
			},
		}, nil
	}

	if out.HeadSHA == "" {
		return deliverable.ShipResult{}, errors.New("ops: repair session produced no head commit SHA")
	}
	if !validRepository(spec.Repository) {
		return deliverable.ShipResult{}, fmt.Errorf("ops: invalid repository %q", spec.Repository)
	}

	brief := a.briefFromRepairSpec(ws, spec, dryRun)
	branch := firstNonEmpty(out.Branch, repairBranchName(spec))
	if !validBranchName(branch) {
		return deliverable.ShipResult{}, fmt.Errorf("ops: invalid repair branch %q", branch)
	}
	prBody := renderRepairPRBody(ws, spec, brief, out, gate)
	prTitle := fmt.Sprintf("fix(ops): remediate %s", firstNonEmpty(brief.Trigger.AlertName, spec.IncidentFingerprint))

	var verifiedRes *VerificationResult
	if rawV := gate.Evidence["verification_json"]; rawV != "" {
		var vr VerificationResult
		if uerr := json.Unmarshal([]byte(rawV), &vr); uerr == nil {
			verifiedRes = &vr
		}
	}

	if spec.AutoMerge && a.Remediation != nil {
		repairSpec := a.buildRepairSpec(ws, spec, dryRun)
		outcome, rerr := a.Remediation.ExecuteBoundedFix(ctx, BoundedFixRequest{
			Workstream:          ws,
			Spec:                spec,
			RepairSpec:          repairSpec,
			RepairOutput:        out,
			Brief:               brief,
			PRTitle:             prTitle,
			PRBody:              prBody,
			AutoMergeRequested:  true,
			DryRun:              dryRun,
			SkipPreVerifyIfDone: verifiedRes,
		})
		if rerr != nil {
			a.recordSpan(ctx, ws, spec, "ops.repair.ship_deliverable", started, rerr)
			return deliverable.ShipResult{}, rerr
		}
		var prURL string
		var prNum int
		if outcome.PR != nil {
			prURL = outcome.PR.URL
			prNum = outcome.PR.Number
		}
		reportID := ""
		if outcome.AfterAction != nil {
			reportID = outcome.AfterAction.Report.ReportID
		}
		a.recordSpan(ctx, ws, spec, "ops.repair.ship_deliverable", started, nil,
			BoolAttr(AttrOpsDryRun, false),
		)
		return deliverable.ShipResult{
			Shipped:     true,
			ArtifactURL: prURL,
			CommitSHA:   out.HeadSHA,
			Metadata: map[string]string{
				"workflow":               WorkflowRepair,
				"incident_fingerprint":   spec.IncidentFingerprint,
				"pr_created":             "true",
				"pr_number":              strconv.Itoa(prNum),
				"auto_merge":             strconv.FormatBool(outcome.Merged),
				"merged":                 strconv.FormatBool(outcome.Merged),
				"merge_commit":           outcome.MergeCommit,
				"verification_env":       a.verificationEnv(spec),
				"env_mode":               a.envMode(spec),
				"acp_attach_uri":         out.ACPSession.AttachURI,
				"after_action_report_id": reportID,
				"delivered_to":           strings.Join(outcome.Receipt.DeliveredTo, ","),
				"dry_run":                "false",
			},
		}, nil
	}

	if a.SCM == nil {
		return deliverable.ShipResult{}, errors.New("ops: SCM client is not configured")
	}

	pr, err := a.SCM.EnsurePullRequest(ctx, PullRequestRequest{
		Repository:          spec.Repository,
		BaseBranch:          firstNonEmpty(spec.BaseBranch, "main"),
		Branch:              branch,
		HeadSHA:             out.HeadSHA,
		Title:               prTitle,
		Body:                prBody,
		Draft:               true,
		WorkstreamID:        ws.WorkstreamID,
		IncidentFingerprint: spec.IncidentFingerprint,
		Labels:              []string{"ops-repair", "dev-verified", "no-auto-merge"},
		Metadata: map[string]string{
			AttrWorkstreamID:        ws.WorkstreamID,
			AttrIncidentFingerprint: spec.IncidentFingerprint,
			"acp_attach_uri":        out.ACPSession.AttachURI,
			"verification_env":      a.verificationEnv(spec),
			"env_mode":              a.envMode(spec),
		},
	})
	if err != nil {
		a.recordSpan(ctx, ws, spec, "ops.repair.ship_deliverable", started, err)
		return deliverable.ShipResult{}, err
	}
	if pr.HeadSHA != "" && pr.HeadSHA != out.HeadSHA {
		return deliverable.ShipResult{}, fmt.Errorf("ops: PR #%d head %s does not match gate-verified head %s", pr.Number, pr.HeadSHA, out.HeadSHA)
	}

	var reportID string
	var deliveredTo []string
	if sink := a.afterActionSink(); sink != nil {
		aar := AfterActionReport{
			ReportID:            fmt.Sprintf("aar-%s-%s", safeName(spec.IncidentFingerprint), safeName(firstNonEmpty(ws.RunID, a.now().Format("20060102T150405Z")))),
			WorkstreamID:        ws.WorkstreamID,
			RunID:               ws.RunID,
			DeployEnv:           ws.DeployEnv,
			IncidentFingerprint: spec.IncidentFingerprint,
			RootCause:           brief.RootCause,
			Confidence:          brief.Confidence,
			ActionKind:          brief.RecommendedAction.Kind,
			Outcome:             OutcomePROpened,
			Summary:             fmt.Sprintf("Verified bounded ops-repair fix in %s (ENV=%s) and opened draft PR #%d (%s).", a.verificationEnv(spec), a.envMode(spec), pr.Number, pr.URL),
			TargetPaths:         allPaths,
			Verification:        verifiedRes,
			PRNumber:            pr.Number,
			PRURL:               pr.URL,
			Merged:              false,
			ACPSession:          out.ACPSession,
			ActionsTaken: []string{
				fmt.Sprintf("Correlated incident %s and executed bounded ops-repair session", spec.IncidentFingerprint),
				fmt.Sprintf("Verified change in %s (ENV=%s): %s", a.verificationEnv(spec), a.envMode(spec), firstNonEmpty(gate.Evidence["verification_summary"], "passed")),
				fmt.Sprintf("Opened draft remediation PR #%d (%s) without auto-merge", pr.Number, pr.URL),
			},
			PolicyDecisions: []string{
				"protected_paths=clear",
				"security_boundaries=clear",
				"auto_merge=false",
			},
			DryRun:    dryRun,
			CreatedAt: a.now(),
		}
		if brief.Playbook != nil {
			aar.PlaybookID = brief.Playbook.ID
			aar.PlaybookName = brief.Playbook.Name
			aar.FailureMode = brief.Playbook.FailureMode
		}
		doc := AfterActionDocument{Report: aar, Markdown: aar.RenderMarkdown()}
		rec, aerr := sink.EmitAfterAction(ctx, doc)
		if aerr != nil {
			a.recordSpan(ctx, ws, spec, "ops.repair.ship_deliverable", started, aerr)
			return deliverable.ShipResult{}, fmt.Errorf("ops: emit after-action report: %w", aerr)
		}
		reportID = aar.ReportID
		deliveredTo = rec.DeliveredTo
	}

	a.recordSpan(ctx, ws, spec, "ops.repair.ship_deliverable", started, nil,
		BoolAttr(AttrOpsDryRun, false),
	)
	meta := map[string]string{
		"workflow":             WorkflowRepair,
		"incident_fingerprint": spec.IncidentFingerprint,
		"pr_created":           "true",
		"pr_number":            strconv.Itoa(pr.Number),
		"auto_merge":           "false",
		"merged":               "false",
		"verification_env":     a.verificationEnv(spec),
		"env_mode":             a.envMode(spec),
		"acp_attach_uri":       out.ACPSession.AttachURI,
		"dry_run":              "false",
	}
	if reportID != "" {
		meta["after_action_report_id"] = reportID
		meta["delivered_to"] = strings.Join(deliveredTo, ",")
	}
	return deliverable.ShipResult{
		Shipped:     true,
		ArtifactURL: pr.URL,
		CommitSHA:   out.HeadSHA,
		Metadata:    meta,
	}, nil
}

func (a *Adapter) deliverEscalation(
	ctx context.Context,
	ws deliverable.WorkstreamContext,
	spec OpsSpec,
	workClass WorkClass,
	brief IncidentBrief,
	plan RemediationPlan,
	kind EscalationKind,
	reason string,
	blockedPaths []string,
	matchedRules []string,
	dryRun bool,
) (InboxReceipt, error) {
	if a.Inbox == nil {
		return InboxReceipt{}, nil
	}
	return a.Inbox.DeliverEscalation(ctx, InboxEscalation{
		WorkstreamID:        ws.WorkstreamID,
		RunID:               ws.RunID,
		DeployEnv:           ws.DeployEnv,
		Workflow:            spec.Workflow,
		WorkClass:           workClass,
		IncidentFingerprint: spec.IncidentFingerprint,
		EscalationKind:      kind,
		Reason:              reason,
		BlockedPaths:        slices.Clone(blockedPaths),
		MatchedRules:        slices.Clone(matchedRules),
		DryRun:              dryRun,
		Brief:               brief,
		BriefMarkdown:       brief.RenderMarkdown(),
		ProposedPlan:        plan,
		ACPSession:          brief.ACPSession,
		CreatedAt:           a.now(),
	})
}

func (a *Adapter) effectiveDryRun(spec OpsSpec) bool {
	return a.Config.DryRun || spec.DryRun
}

func (a *Adapter) policy() PolicyEvaluator {
	if a.Policy != nil {
		return a.Policy
	}
	return DefaultPolicyEvaluator()
}

func (a *Adapter) afterActionSink() AfterActionSink {
	if a.AfterAction != nil {
		return a.AfterAction
	}
	if a.Remediation != nil && a.Remediation.AfterAction != nil {
		return a.Remediation.AfterAction
	}
	return nil
}

func (a *Adapter) now() time.Time {
	if a.Now != nil {
		return a.Now().UTC()
	}
	return time.Now().UTC()
}

func (a *Adapter) verificationEnv(spec OpsSpec) string {
	return firstNonEmpty(spec.VerificationEnv, a.Config.DefaultVerificationEnv, defaultVerificationEnv)
}

func (a *Adapter) envMode(spec OpsSpec) string {
	return firstNonEmpty(spec.EnvMode, a.Config.DefaultEnvMode, defaultEnvMode)
}

func (a *Adapter) maxRepairTurns(spec OpsSpec) int {
	if spec.MaxTurns > 0 {
		return spec.MaxTurns
	}
	if a.Config.DefaultMaxRepairTurns > 0 {
		return a.Config.DefaultMaxRepairTurns
	}
	return defaultMaxRepairTurns
}

func (a *Adapter) repairTimeoutSeconds(spec OpsSpec) int {
	if spec.TimeoutSeconds > 0 {
		return spec.TimeoutSeconds
	}
	if a.Config.DefaultRepairTimeoutSeconds > 0 {
		return a.Config.DefaultRepairTimeoutSeconds
	}
	return defaultRepairTimeoutSeconds
}

func (a *Adapter) maxRepairCostUSD(spec OpsSpec) float64 {
	if spec.MaxCostUSD > 0 {
		return spec.MaxCostUSD
	}
	if a.Config.DefaultMaxRepairCostUSD > 0 {
		return a.Config.DefaultMaxRepairCostUSD
	}
	return defaultMaxRepairCostUSD
}

func (a *Adapter) minRepairConfidence() float64 {
	if a.Config.MinRepairConfidence > 0 {
		return a.Config.MinRepairConfidence
	}
	return defaultMinRepairConfidence
}

func (a *Adapter) dedupWindow() time.Duration {
	if a.Config.DedupWindow > 0 {
		return a.Config.DedupWindow
	}
	return defaultDedupWindow
}

func (a *Adapter) makeACPSessionHandle(ws deliverable.WorkstreamContext, workflow string) ACPSessionHandle {
	broker := strings.TrimRight(firstNonEmpty(a.Config.ACPBrokerURL, defaultACPBrokerURL), "/")
	sid := fmt.Sprintf("acp-%s-%s-%s", safeName(workflow), safeName(ws.WorkstreamID), safeName(ws.RunID))
	return ACPSessionHandle{
		SessionID:    sid,
		BrokerURL:    broker,
		AttachURI:    broker + "/sessions/" + sid,
		WorkerID:     ws.WorkerID,
		WorkstreamID: ws.WorkstreamID,
	}
}

func (a *Adapter) prepareDir(ws deliverable.WorkstreamContext, spec OpsSpec) (string, error) {
	name := safeName(firstNonEmpty(ws.WorkstreamID, spec.IncidentFingerprint, ws.RunID))
	if a.Config.WorkspaceRoot == "" {
		return "/" + spec.Workflow + "/" + name, nil
	}
	dir := filepath.Join(a.Config.WorkspaceRoot, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("ops: create workspace dir: %w", err)
	}
	return dir, nil
}

func (a *Adapter) buildRepairSpec(ws deliverable.WorkstreamContext, spec OpsSpec, dryRun bool) RepairSpec {
	workClass := spec.WorkClass
	if workClass == "" {
		workClass = WorkClassOpsRepair
	}
	return RepairSpec{
		WorkstreamID:         ws.WorkstreamID,
		IncidentFingerprint:  spec.IncidentFingerprint,
		WorkClass:            workClass,
		Repository:           spec.Repository,
		BaseBranch:           firstNonEmpty(spec.BaseBranch, "main"),
		Branch:               repairBranchName(spec),
		TargetPaths:          candidateRepairPaths(spec),
		VerificationEnv:      a.verificationEnv(spec),
		EnvMode:              a.envMode(spec),
		DryRun:               dryRun,
		MaxTurns:             a.maxRepairTurns(spec),
		TimeoutSeconds:       a.repairTimeoutSeconds(spec),
		MaxCostUSD:           a.maxRepairCostUSD(spec),
		IncidentBrief:        spec.IncidentBrief,
		ProposedPlan:         spec.ProposedPlan,
		RequiresProdMutation: spec.RequiresProdMutation,
	}
}

func (a *Adapter) briefFromRepairSpec(ws deliverable.WorkstreamContext, spec OpsSpec, dryRun bool) IncidentBrief {
	if spec.IncidentBrief != nil {
		b := *spec.IncidentBrief
		if b.IncidentFingerprint == "" {
			b.IncidentFingerprint = spec.IncidentFingerprint
		}
		if b.WorkstreamID == "" {
			b.WorkstreamID = ws.WorkstreamID
		}
		if b.ACPSession.SessionID == "" {
			b.ACPSession = a.makeACPSessionHandle(ws, WorkflowRepair)
		}
		return b
	}
	now := a.now()
	return IncidentBrief{
		BriefID:             fmt.Sprintf("brief-%s-%s", safeName(spec.IncidentFingerprint), safeName(ws.RunID)),
		WorkstreamID:        ws.WorkstreamID,
		RunID:               ws.RunID,
		DeployEnv:           ws.DeployEnv,
		IncidentFingerprint: spec.IncidentFingerprint,
		OccurrenceCount:     1,
		FirstSeenAt:         now,
		LastSeenAt:          now,
		Trigger: TriggerSummary{
			EventKind:  spec.EventKind,
			Repository: spec.Repository,
		},
		RootCause:  "Escalated ops-repair request",
		ACPSession: a.makeACPSessionHandle(ws, WorkflowRepair),
		DryRun:     dryRun,
		CreatedAt:  now,
	}
}

func (a *Adapter) planFromRepairSpec(spec OpsSpec, brief IncidentBrief, verifyEnv, envMode string) RemediationPlan {
	if spec.ProposedPlan != nil {
		return *spec.ProposedPlan
	}
	if brief.ProposedPlan.Summary != "" {
		return brief.ProposedPlan
	}
	return RemediationPlan{
		Summary:              firstNonEmpty(brief.RecommendedAction.Summary, "Proposed ops-repair remediation plan"),
		ActionKind:           brief.RecommendedAction.Kind,
		Repository:           spec.Repository,
		BaseBranch:           firstNonEmpty(spec.BaseBranch, "main"),
		TargetPaths:          candidateRepairPaths(spec),
		RequiresProdMutation: spec.RequiresProdMutation || brief.RecommendedAction.RequiresProdMutation,
		VerificationEnv:      verifyEnv,
		EnvMode:              envMode,
		Rationale:            brief.RootCause,
	}
}

func (a *Adapter) recordSpan(ctx context.Context, ws deliverable.WorkstreamContext, spec OpsSpec, name string, started time.Time, err error, extra ...Attribute) {
	if a.Telemetry == nil {
		return
	}
	span := OTLPSpan{
		TraceID:             randomHex(16),
		SpanID:              randomHex(8),
		Name:                name,
		WorkstreamID:        ws.WorkstreamID,
		IncidentFingerprint: spec.IncidentFingerprint,
		DeployEnv:           ws.DeployEnv,
		Workflow:            spec.Workflow,
		DryRun:              a.effectiveDryRun(spec),
		StartTime:           started,
		EndTime:             a.now(),
		Status:              "ok",
		Attributes: append([]Attribute{
			StrAttr(AttrRunID, ws.RunID),
			IntAttr(AttrAttempt, int64(ws.Attempt)),
		}, extra...),
	}
	if err != nil {
		span.Status = "error"
		span.ErrorMessage = err.Error()
	}
	a.Telemetry.RecordSpan(ctx, span)
}

func candidateRepairPaths(spec OpsSpec) []string {
	paths := slices.Clone(spec.TargetPaths)
	if spec.ProposedPlan != nil {
		paths = append(paths, spec.ProposedPlan.TargetPaths...)
	}
	if spec.IncidentBrief != nil {
		paths = append(paths, spec.IncidentBrief.RecommendedAction.TargetPaths...)
		paths = append(paths, spec.IncidentBrief.ProposedPlan.TargetPaths...)
	}
	return uniqueSortedStrings(paths)
}

func repairBranchName(spec OpsSpec) string {
	if spec.Branch != "" {
		return spec.Branch
	}
	suffix := safeName(spec.IncidentFingerprint)
	for strings.Contains(suffix, "..") {
		suffix = strings.ReplaceAll(suffix, "..", "_")
	}
	suffix = strings.TrimLeft(suffix, "-")
	suffix = strings.TrimSuffix(suffix, ".lock")
	suffix = strings.Trim(suffix, ".")
	if suffix == "" || !validBranchName("ops-repair/"+suffix) {
		suffix = "incident"
	}
	return "ops-repair/" + suffix
}

func decodeBriefFromSession(session deliverable.SessionResult) (IncidentBrief, error) {
	raw := session.Metadata["brief_json"]
	if raw == "" {
		return IncidentBrief{}, errors.New("ops: triage session metadata is missing brief_json")
	}
	var brief IncidentBrief
	if err := json.Unmarshal([]byte(raw), &brief); err != nil {
		return IncidentBrief{}, fmt.Errorf("ops: decode brief_json: %w", err)
	}
	return brief, nil
}

func decodeRepairOutputFromSession(session deliverable.SessionResult) (RepairOutput, error) {
	raw := session.Metadata["repair_output_json"]
	if raw == "" {
		return RepairOutput{}, errors.New("ops: repair session metadata is missing repair_output_json")
	}
	var out RepairOutput
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return RepairOutput{}, fmt.Errorf("ops: decode repair_output_json: %w", err)
	}
	return out, nil
}

func renderRepairPRBody(ws deliverable.WorkstreamContext, spec OpsSpec, brief IncidentBrief, out RepairOutput, gate deliverable.GateResult) string {
	var sb strings.Builder
	sb.WriteString("## Autonomous Ops Remediation (Draft — No Auto-Merge)\n\n")
	fmt.Fprintf(&sb, "- **Workstream ID:** `%s`\n", ws.WorkstreamID)
	fmt.Fprintf(&sb, "- **Incident Fingerprint:** `%s`\n", spec.IncidentFingerprint)
	fmt.Fprintf(&sb, "- **Verification:** `%s` (`ENV=%s`) — %s\n",
		firstNonEmpty(gate.Evidence["verification_env"], "dev"),
		firstNonEmpty(gate.Evidence["env_mode"], "vm"),
		firstNonEmpty(gate.Evidence["verification_summary"], "passed"),
	)
	if out.ACPSession.AttachURI != "" {
		fmt.Fprintf(&sb, "- **ACP Session Handle:** `%s`\n", out.ACPSession.AttachURI)
	}
	if len(out.ChangedPaths) > 0 {
		fmt.Fprintf(&sb, "- **Changed Paths:** %s\n", strings.Join(wrapBackticks(out.ChangedPaths), ", "))
	}
	sb.WriteString("- **Merge Policy:** Auto-merge is disabled; human review is required.\n\n")
	if out.DiffSummary != "" {
		sb.WriteString("### Remediation Summary\n\n")
		sb.WriteString(out.DiffSummary)
		sb.WriteString("\n\n")
	}
	sb.WriteString("---\n\n")
	sb.WriteString(brief.RenderMarkdown())
	return sb.String()
}

func writeBriefArtifacts(root, dir string, doc BriefDocument) error {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("ops: resolve workspace root: %w", err)
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("ops: resolve workspace dir: %w", err)
	}
	rel, err := filepath.Rel(absRoot, absDir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("ops: workspace dir %q escapes root", dir)
	}
	// Stateless HA steward replicas use pod-local emptyDir storage, so step 2
	// (execute_session) may run on a different replica than step 1
	// (prepare_workspace). Re-create the validated workspace directory on demand.
	if err := os.MkdirAll(absDir, 0o700); err != nil {
		return fmt.Errorf("ops: create workspace dir: %w", err)
	}
	r, err := os.OpenRoot(absDir)
	if err != nil {
		return fmt.Errorf("ops: open workspace dir: %w", err)
	}
	defer func() { _ = r.Close() }()

	jsonBytes, err := json.MarshalIndent(doc.Brief, "", "  ")
	if err != nil {
		return fmt.Errorf("ops: encode incident-brief.json: %w", err)
	}
	if err := writeRootFile(r, "incident-brief.json", jsonBytes); err != nil {
		return err
	}
	return writeRootFile(r, "incident-brief.md", []byte(doc.Markdown))
}

func writeRootFile(r *os.Root, name string, data []byte) error {
	f, err := r.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("ops: write %s: %w", name, err)
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		return fmt.Errorf("ops: write %s: %w", name, werr)
	}
	if cerr != nil {
		return fmt.Errorf("ops: close %s: %w", name, cerr)
	}
	return nil
}

func safeName(s string) string {
	b := []byte(s)
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '.', c == '_':
		default:
			b[i] = '_'
		}
	}
	out := strings.Trim(string(b), ".")
	if out == "" || out == "." || out == ".." {
		return "ops"
	}
	return out
}

// Package ops implements the ops Deliverable Adapter over Hatchet steps
// (openspec autonomous-ops-and-steward-loops, design D1).
//
// It provides two bounded operational workflows registered on
// deliverable.Registry alongside engineering:
//   - ops-triage: strictly read-only correlation of OpenObserve alerts/logs/traces,
//     cluster pod/Flux events, and recent commits into a deduplicated JSON+Markdown
//     IncidentBrief with an attachable acp-broker session handle.
//   - ops-repair: bounded dev/ENV=vm-verified remediation PR drafting for
//     non-protected code and manifest bugs, enforced through WorkClass policy
//     (PolicyEvaluator.CheckPaths) with fail-closed ErrHumanWait escalation to
//     the operator inbox whenever direct prod cluster mutation or protected_paths
//     edits are required.
package ops

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Deliverable kind and Hatchet workflow identifiers.
const (
	Kind           = "ops"
	WorkflowTriage = "ops-triage"
	WorkflowRepair = "ops-repair"
)

// Internal trigger event kinds handled by ops workflows.
const (
	EventAlertFired      = "alert.fired"
	EventCIFailed        = "ci.failed"
	EventRepairRequested = "ops.repair.requested"
)

// RecommendedActionKind classifies the triage diagnosis outcome.
type RecommendedActionKind string

const (
	ActionCodeFix             RecommendedActionKind = "code_fix"
	ActionManifestFix         RecommendedActionKind = "manifest_fix"
	ActionSortieFaultClear    RecommendedActionKind = "sortie_fault_clear"
	ActionProdClusterMutation RecommendedActionKind = "prod_cluster_mutation"
	ActionManualInvestigation RecommendedActionKind = "manual_investigation"
	ActionNoOp                RecommendedActionKind = "no_op"
)

// EscalationKind explains why an ops workflow paused fail-closed on ErrHumanWait.
type EscalationKind string

const (
	EscalationProdMutation     EscalationKind = "prod_mutation"
	EscalationProtectedPaths   EscalationKind = "protected_paths"
	EscalationSecurityBoundary EscalationKind = "security_boundary"
	EscalationPolicyError      EscalationKind = "policy_error"
	EscalationLowConfidence    EscalationKind = "low_confidence"
	EscalationHumanRequired    EscalationKind = "human_approval_required"
	EscalationInvalidVerify    EscalationKind = "invalid_verification_env"
	EscalationCooldownActive   EscalationKind = "cooldown_active"
)

// PlaybookID uniquely identifies one of the concrete SRE diagnostic and
// remediation playbooks for observed live operational failure modes.
type PlaybookID string

const (
	// PlaybookACPGatewayMemoryPressure correlates acp-gateway cgroup memory
	// pressure (memory.events max > 0 / high working set) and "initialize failed"
	// session startup failures.
	PlaybookACPGatewayMemoryPressure PlaybookID = "acp-gateway-cgroup-memory-pressure"
	// PlaybookSortieTransientFault diagnoses Sortie transient platform faults
	// open > 5m without a person_action and verifies health before clearing via
	// POST /api/v1/platform-faults/{id}/action-done.
	PlaybookSortieTransientFault PlaybookID = "sortie-transient-platform-fault"
	// PlaybookPlanSyncFailure diagnoses plan-sync sidecar failures
	// ("could not clone/fetch", "planlib graph failed", "history rewrite refused").
	PlaybookPlanSyncFailure PlaybookID = "plan-sync-sidecar-failure"
	// PlaybookOTelCollectorMemory diagnoses otel-collector memory > 80% saturation.
	PlaybookOTelCollectorMemory PlaybookID = "otel-collector-memory-high"
	// PlaybookPodCrashLoopOOM diagnoses Kubernetes pod CrashLoopBackOff / OOMKilled.
	PlaybookPodCrashLoopOOM PlaybookID = "pod-crashloop-oomkilled"
)

// SortieFaultInput carries structured Sortie platform-fault metadata when a
// transient platform fault alert triggers ops-triage or bounded remediation.
type SortieFaultInput struct {
	FaultID      string        `json:"fault_id"`
	Kind         string        `json:"kind,omitempty"`
	Message      string        `json:"message,omitempty"`
	PersonAction string        `json:"person_action,omitempty"`
	OpenedAt     time.Time     `json:"opened_at,omitempty"`
	OpenDuration time.Duration `json:"open_duration,omitempty"`
	Service      string        `json:"service,omitempty"`
	Namespace    string        `json:"namespace,omitempty"`
	Endpoint     string        `json:"endpoint,omitempty"`
}

// PlaybookMatch records the concrete SRE playbook matched during ops-triage
// correlation along with structured diagnostic findings and guidance.
type PlaybookMatch struct {
	ID                 PlaybookID        `json:"id"`
	Name               string            `json:"name"`
	FailureMode        string            `json:"failure_mode"`
	SubMode            string            `json:"sub_mode,omitempty"`
	Summary            string            `json:"summary"`
	DiagnosticChecks   []string          `json:"diagnostic_checks,omitempty"`
	RemediationSteps   []string          `json:"remediation_steps,omitempty"`
	Findings           map[string]string `json:"findings,omitempty"`
	AutoRemediable     bool              `json:"auto_remediable"`
	RequiresHumanGate  bool              `json:"requires_human_gate,omitempty"`
	SecurityBoundary   bool              `json:"security_boundary,omitempty"`
	RecommendedAction  RecommendedAction `json:"recommended_action"`
	SuggestedRootCause string            `json:"suggested_root_cause,omitempty"`
	ConfidenceFloor    float64           `json:"confidence_floor,omitempty"`
}

// AlertInput is the normalized alert payload carried by an alert.fired trigger.
type AlertInput struct {
	AlertID     string            `json:"alert_id,omitempty"`
	AlertName   string            `json:"alert_name"`
	Severity    string            `json:"severity,omitempty"`
	Service     string            `json:"service,omitempty"`
	Namespace   string            `json:"namespace,omitempty"`
	Cluster     string            `json:"cluster,omitempty"`
	Component   string            `json:"component,omitempty"`
	Summary     string            `json:"summary,omitempty"`
	Message     string            `json:"message,omitempty"`
	Fingerprint string            `json:"fingerprint,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	FiredAt     time.Time         `json:"fired_at,omitempty"`
}

// CIEventInput is the normalized CI failure payload carried by a ci.failed trigger.
type CIEventInput struct {
	Repository     string `json:"repository"`
	Branch         string `json:"branch,omitempty"`
	BaseBranch     string `json:"base_branch,omitempty"`
	CommitSHA      string `json:"commit_sha,omitempty"`
	WorkflowName   string `json:"workflow_name,omitempty"`
	JobName        string `json:"job_name,omitempty"`
	RunURL         string `json:"run_url,omitempty"`
	FailureSummary string `json:"failure_summary,omitempty"`
}

// OpsSpec is the JSON input payload carried in WorkstreamContext.Input for
// ops-triage and ops-repair workflows.
type OpsSpec struct {
	Workflow             string            `json:"workflow,omitempty"`
	EventKind            string            `json:"event_kind,omitempty"`
	IncidentFingerprint  string            `json:"incident_fingerprint,omitempty"`
	DryRun               bool              `json:"dry_run,omitempty"`
	WorkClass            WorkClass         `json:"work_class,omitempty"`
	AllowClusterMutation bool              `json:"allow_cluster_mutation,omitempty"`
	RequiresProdMutation bool              `json:"requires_prod_mutation,omitempty"`
	Alert                *AlertInput       `json:"alert,omitempty"`
	CI                   *CIEventInput     `json:"ci,omitempty"`
	SortieFault          *SortieFaultInput `json:"sortie_fault,omitempty"`
	AutoMerge            bool              `json:"auto_merge,omitempty"`
	Repository           string            `json:"repository,omitempty"`
	BaseBranch           string            `json:"base_branch,omitempty"`
	Branch               string            `json:"branch,omitempty"`
	TargetPaths          []string          `json:"target_paths,omitempty"`
	VerificationEnv      string            `json:"verification_env,omitempty"`
	EnvMode              string            `json:"env_mode,omitempty"`
	MaxTurns             int               `json:"max_turns,omitempty"`
	TimeoutSeconds       int               `json:"timeout_seconds,omitempty"`
	MaxCostUSD           float64           `json:"max_cost_usd,omitempty"`
	IncidentBrief        *IncidentBrief    `json:"incident_brief,omitempty"`
	ProposedPlan         *RemediationPlan  `json:"proposed_plan,omitempty"`
	LookbackMinutes      int               `json:"lookback_minutes,omitempty"`
}

// RepairSpec is the validated input passed to bounded ops-repair executors and verifiers.
type RepairSpec struct {
	WorkstreamID         string           `json:"workstream_id"`
	IncidentFingerprint  string           `json:"incident_fingerprint"`
	WorkClass            WorkClass        `json:"work_class"`
	Repository           string           `json:"repository"`
	BaseBranch           string           `json:"base_branch"`
	Branch               string           `json:"branch"`
	TargetPaths          []string         `json:"target_paths,omitempty"`
	VerificationEnv      string           `json:"verification_env"`
	EnvMode              string           `json:"env_mode"`
	DryRun               bool             `json:"dry_run,omitempty"`
	MaxTurns             int              `json:"max_turns"`
	TimeoutSeconds       int              `json:"timeout_seconds"`
	MaxCostUSD           float64          `json:"max_cost_usd"`
	IncidentBrief        *IncidentBrief   `json:"incident_brief,omitempty"`
	ProposedPlan         *RemediationPlan `json:"proposed_plan,omitempty"`
	RequiresProdMutation bool             `json:"requires_prod_mutation,omitempty"`
}

// AlertRecord is a read-only alert record returned by openobserve-ro.
type AlertRecord struct {
	ID          string            `json:"id,omitempty"`
	Name        string            `json:"name"`
	Severity    string            `json:"severity,omitempty"`
	State       string            `json:"state,omitempty"`
	Service     string            `json:"service,omitempty"`
	Namespace   string            `json:"namespace,omitempty"`
	Message     string            `json:"message,omitempty"`
	Fingerprint string            `json:"fingerprint,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Timestamp   time.Time         `json:"timestamp,omitempty"`
}

// LogEntry is a read-only log hit returned by openobserve-ro.
type LogEntry struct {
	Timestamp    time.Time         `json:"timestamp,omitempty"`
	Level        string            `json:"level,omitempty"`
	Service      string            `json:"service,omitempty"`
	Namespace    string            `json:"namespace,omitempty"`
	Pod          string            `json:"pod,omitempty"`
	Message      string            `json:"message"`
	TraceID      string            `json:"trace_id,omitempty"`
	WorkstreamID string            `json:"workstream_id,omitempty"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

// TraceSpan is a read-only trace span returned by openobserve-ro.
type TraceSpan struct {
	TraceID      string            `json:"trace_id"`
	SpanID       string            `json:"span_id"`
	Service      string            `json:"service,omitempty"`
	Operation    string            `json:"operation,omitempty"`
	Status       string            `json:"status,omitempty"`
	ErrorMessage string            `json:"error_message,omitempty"`
	DurationMs   float64           `json:"duration_ms,omitempty"`
	WorkstreamID string            `json:"workstream_id,omitempty"`
	StartTime    time.Time         `json:"start_time,omitempty"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

// PodEvent is a read-only Kubernetes pod event returned by cluster-ro.
type PodEvent struct {
	Namespace string    `json:"namespace"`
	Pod       string    `json:"pod"`
	Type      string    `json:"type,omitempty"`
	Reason    string    `json:"reason"`
	Message   string    `json:"message"`
	Count     int       `json:"count,omitempty"`
	LastSeen  time.Time `json:"last_seen,omitempty"`
}

// FluxEvent is a read-only Flux GitOps reconciliation event returned by cluster-ro.
type FluxEvent struct {
	Namespace string    `json:"namespace"`
	Kind      string    `json:"kind"`
	Name      string    `json:"name"`
	Revision  string    `json:"revision,omitempty"`
	Reason    string    `json:"reason"`
	Message   string    `json:"message"`
	Ready     bool      `json:"ready"`
	Timestamp time.Time `json:"timestamp,omitempty"`
}

// CommitRef is a correlated recent Git commit returned by cluster-ro or repo inspection.
type CommitRef struct {
	SHA        string    `json:"sha"`
	Repository string    `json:"repository,omitempty"`
	Author     string    `json:"author,omitempty"`
	Subject    string    `json:"subject"`
	Files      []string  `json:"files,omitempty"`
	Timestamp  time.Time `json:"timestamp,omitempty"`
}

// CorrelationEvidence holds all read-only diagnostic evidence gathered during ops-triage.
type CorrelationEvidence struct {
	Alerts        []AlertRecord `json:"alerts,omitempty"`
	Logs          []LogEntry    `json:"logs,omitempty"`
	Traces        []TraceSpan   `json:"traces,omitempty"`
	PodEvents     []PodEvent    `json:"pod_events,omitempty"`
	FluxEvents    []FluxEvent   `json:"flux_events,omitempty"`
	RecentCommits []CommitRef   `json:"recent_commits,omitempty"`
}

// BlastRadius captures the scope and affected entities of an incident.
type BlastRadius struct {
	Scope              string   `json:"scope"`
	AffectedServices   []string `json:"affected_services,omitempty"`
	AffectedNamespaces []string `json:"affected_namespaces,omitempty"`
	AffectedPods       []string `json:"affected_pods,omitempty"`
	UserFacingImpact   string   `json:"user_facing_impact,omitempty"`
	Summary            string   `json:"summary"`
}

// RecommendedAction describes the diagnosed remediation action and safety classification.
type RecommendedAction struct {
	Kind                 RecommendedActionKind `json:"kind"`
	Summary              string                `json:"summary"`
	Steps                []string              `json:"steps,omitempty"`
	TargetRepository     string                `json:"target_repository,omitempty"`
	TargetBaseBranch     string                `json:"target_base_branch,omitempty"`
	TargetPaths          []string              `json:"target_paths,omitempty"`
	RequiresProdMutation bool                  `json:"requires_prod_mutation,omitempty"`
	VerificationEnv      string                `json:"verification_env,omitempty"`
	EnvMode              string                `json:"env_mode,omitempty"`
	EstimatedRisk        string                `json:"estimated_risk,omitempty"`
}

// RemediationPlan describes the concrete proposed fix plan delivered either
// to ops-repair or to the operator inbox on fail-closed escalation.
type RemediationPlan struct {
	Summary              string                `json:"summary"`
	ActionKind           RecommendedActionKind `json:"action_kind"`
	Repository           string                `json:"repository,omitempty"`
	BaseBranch           string                `json:"base_branch,omitempty"`
	TargetPaths          []string              `json:"target_paths,omitempty"`
	Steps                []string              `json:"steps,omitempty"`
	RequiresProdMutation bool                  `json:"requires_prod_mutation,omitempty"`
	VerificationEnv      string                `json:"verification_env,omitempty"`
	EnvMode              string                `json:"env_mode,omitempty"`
	Rationale            string                `json:"rationale,omitempty"`
}

// ACPSessionHandle is the attachable acp-broker session reference recorded in
// every IncidentBrief so an operator can attach directly to the triage/repair session.
type ACPSessionHandle struct {
	SessionID    string `json:"session_id"`
	BrokerURL    string `json:"broker_url,omitempty"`
	AttachURI    string `json:"attach_uri"`
	WorkerID     string `json:"worker_id,omitempty"`
	WorkstreamID string `json:"workstream_id,omitempty"`
}

// TriggerSummary records normalized metadata about the event that triggered ops-triage.
type TriggerSummary struct {
	EventKind  string `json:"event_kind"`
	AlertName  string `json:"alert_name,omitempty"`
	Severity   string `json:"severity,omitempty"`
	Service    string `json:"service,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Cluster    string `json:"cluster,omitempty"`
	Repository string `json:"repository,omitempty"`
	Summary    string `json:"summary,omitempty"`
}

// IncidentBrief is the structured JSON+Markdown diagnosis emitted by ops-triage.
type IncidentBrief struct {
	BriefID             string              `json:"brief_id"`
	WorkstreamID        string              `json:"workstream_id"`
	RunID               string              `json:"run_id"`
	DeployEnv           string              `json:"deploy_env"`
	IncidentFingerprint string              `json:"incident_fingerprint"`
	Deduplicated        bool                `json:"deduplicated"`
	OccurrenceCount     int                 `json:"occurrence_count"`
	FirstSeenAt         time.Time           `json:"first_seen_at"`
	LastSeenAt          time.Time           `json:"last_seen_at"`
	Trigger             TriggerSummary      `json:"trigger"`
	RootCause           string              `json:"root_cause"`
	BlastRadius         BlastRadius         `json:"blast_radius"`
	Confidence          float64             `json:"confidence"`
	ConfidenceLabel     string              `json:"confidence_label"`
	RecommendedAction   RecommendedAction   `json:"recommended_action"`
	ProposedPlan        RemediationPlan     `json:"proposed_plan"`
	Playbook            *PlaybookMatch      `json:"playbook,omitempty"`
	ACPSession          ACPSessionHandle    `json:"acp_session"`
	Evidence            CorrelationEvidence `json:"evidence"`
	DryRun              bool                `json:"dry_run,omitempty"`
	CreatedAt           time.Time           `json:"created_at"`
}

// BriefDocument pairs the machine-readable JSON IncidentBrief with its
// rendered Markdown representation.
type BriefDocument struct {
	Brief    IncidentBrief `json:"brief"`
	Markdown string        `json:"markdown"`
}

// RenderMarkdown renders the IncidentBrief as deterministic GitHub-Flavored Markdown.
func (b IncidentBrief) RenderMarkdown() string {
	var sb strings.Builder

	title := firstNonEmpty(b.Trigger.AlertName, b.Trigger.Summary, b.IncidentFingerprint, "Ops Incident")
	fmt.Fprintf(&sb, "# Incident Brief: %s\n\n", title)

	sb.WriteString("## Correlation Metadata\n\n")
	sb.WriteString("| Field | Value |\n")
	sb.WriteString("| --- | --- |\n")
	fmt.Fprintf(&sb, "| `brief_id` | `%s` |\n", b.BriefID)
	fmt.Fprintf(&sb, "| `workstream.id` | `%s` |\n", b.WorkstreamID)
	fmt.Fprintf(&sb, "| `run_id` | `%s` |\n", b.RunID)
	fmt.Fprintf(&sb, "| `deploy.env` | `%s` |\n", b.DeployEnv)
	fmt.Fprintf(&sb, "| `incident.fingerprint` | `%s` |\n", b.IncidentFingerprint)
	fmt.Fprintf(&sb, "| `trigger_event` | `%s` |\n", b.Trigger.EventKind)
	fmt.Fprintf(&sb, "| `occurrences` | `%d` (deduplicated: `%t`) |\n", max(1, b.OccurrenceCount), b.Deduplicated)
	fmt.Fprintf(&sb, "| `confidence` | `%.2f` (%s) |\n", b.Confidence, confidenceLabel(b.Confidence, b.ConfidenceLabel))
	fmt.Fprintf(&sb, "| `dry_run` | `%t` |\n", b.DryRun)
	if b.ACPSession.AttachURI != "" || b.ACPSession.SessionID != "" {
		fmt.Fprintf(&sb, "| `acp_session` | `%s` (`%s`) |\n", b.ACPSession.SessionID, b.ACPSession.AttachURI)
	}
	if b.Playbook != nil {
		fmt.Fprintf(&sb, "| `playbook` | `%s` (%s) |\n", b.Playbook.ID, b.Playbook.FailureMode)
	}
	sb.WriteString("\n")

	if b.Playbook != nil {
		sb.WriteString("## Matched SRE Playbook\n\n")
		fmt.Fprintf(&sb, "- **Playbook:** `%s` — %s\n", b.Playbook.ID, b.Playbook.Name)
		fmt.Fprintf(&sb, "- **Failure Mode:** %s\n", b.Playbook.FailureMode)
		if b.Playbook.SubMode != "" {
			fmt.Fprintf(&sb, "- **Sub-Mode:** `%s`\n", b.Playbook.SubMode)
		}
		fmt.Fprintf(&sb, "- **Auto-Remediable (when opted in):** `%t`\n", b.Playbook.AutoRemediable)
		if len(b.Playbook.Findings) > 0 {
			keys := make([]string, 0, len(b.Playbook.Findings))
			for k := range b.Playbook.Findings {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			sb.WriteString("- **Diagnostic Findings:**\n")
			for _, k := range keys {
				fmt.Fprintf(&sb, "  - `%s`: `%s`\n", k, b.Playbook.Findings[k])
			}
		}
		sb.WriteString("\n")
	}

	sb.WriteString("## Root Cause\n\n")
	sb.WriteString(firstNonEmpty(strings.TrimSpace(b.RootCause), "Root cause could not be determined automatically."))
	sb.WriteString("\n\n")

	sb.WriteString("## Blast Radius\n\n")
	fmt.Fprintf(&sb, "- **Scope:** %s\n", firstNonEmpty(b.BlastRadius.Scope, "unknown"))
	if len(b.BlastRadius.AffectedServices) > 0 {
		fmt.Fprintf(&sb, "- **Affected Services:** %s\n", strings.Join(b.BlastRadius.AffectedServices, ", "))
	}
	if len(b.BlastRadius.AffectedNamespaces) > 0 {
		fmt.Fprintf(&sb, "- **Affected Namespaces:** %s\n", strings.Join(b.BlastRadius.AffectedNamespaces, ", "))
	}
	if len(b.BlastRadius.AffectedPods) > 0 {
		fmt.Fprintf(&sb, "- **Affected Pods:** %s\n", strings.Join(b.BlastRadius.AffectedPods, ", "))
	}
	if b.BlastRadius.UserFacingImpact != "" {
		fmt.Fprintf(&sb, "- **Impact:** %s\n", b.BlastRadius.UserFacingImpact)
	}
	if b.BlastRadius.Summary != "" {
		fmt.Fprintf(&sb, "- **Summary:** %s\n", b.BlastRadius.Summary)
	}
	sb.WriteString("\n")

	sb.WriteString("## Recommended Action & Remediation Plan\n\n")
	fmt.Fprintf(&sb, "- **Action Kind:** `%s`\n", b.RecommendedAction.Kind)
	fmt.Fprintf(&sb, "- **Summary:** %s\n", firstNonEmpty(b.RecommendedAction.Summary, b.ProposedPlan.Summary))
	fmt.Fprintf(&sb, "- **Requires Prod Mutation:** `%t`\n", b.RecommendedAction.RequiresProdMutation || b.ProposedPlan.RequiresProdMutation)
	if repo := firstNonEmpty(b.RecommendedAction.TargetRepository, b.ProposedPlan.Repository); repo != "" {
		fmt.Fprintf(&sb, "- **Target Repository:** `%s` (base `%s`)\n", repo, firstNonEmpty(b.RecommendedAction.TargetBaseBranch, b.ProposedPlan.BaseBranch, "main"))
	}
	if paths := uniqueSortedStrings(append(slices.Clone(b.RecommendedAction.TargetPaths), b.ProposedPlan.TargetPaths...)); len(paths) > 0 {
		fmt.Fprintf(&sb, "- **Target Paths:** %s\n", strings.Join(wrapBackticks(paths), ", "))
	}
	if vEnv := firstNonEmpty(b.RecommendedAction.VerificationEnv, b.ProposedPlan.VerificationEnv); vEnv != "" {
		fmt.Fprintf(&sb, "- **Verification Target:** `%s` (`ENV=%s`)\n", vEnv, firstNonEmpty(b.RecommendedAction.EnvMode, b.ProposedPlan.EnvMode, "vm"))
	}
	steps := b.ProposedPlan.Steps
	if len(steps) == 0 {
		steps = b.RecommendedAction.Steps
	}
	if len(steps) > 0 {
		sb.WriteString("\n### Proposed Steps\n\n")
		for i, st := range steps {
			fmt.Fprintf(&sb, "%d. %s\n", i+1, st)
		}
	}
	sb.WriteString("\n")

	sb.WriteString("## Correlated Evidence\n\n")
	if len(b.Evidence.Alerts) > 0 {
		sb.WriteString("### OpenObserve Alerts\n\n")
		for _, a := range b.Evidence.Alerts {
			fmt.Fprintf(&sb, "- `[%s]` **%s** (%s/%s): %s\n", firstNonEmpty(a.Severity, "info"), a.Name, firstNonEmpty(a.Namespace, "-"), firstNonEmpty(a.Service, "-"), a.Message)
		}
		sb.WriteString("\n")
	}
	if len(b.Evidence.Traces) > 0 {
		sb.WriteString("### Correlated Traces\n\n")
		for _, tr := range b.Evidence.Traces {
			fmt.Fprintf(&sb, "- trace=`%s` span=`%s` service=`%s` op=`%s` status=`%s`", tr.TraceID, tr.SpanID, tr.Service, tr.Operation, firstNonEmpty(tr.Status, "ok"))
			if tr.WorkstreamID != "" {
				fmt.Fprintf(&sb, " workstream=`%s`", tr.WorkstreamID)
			}
			if tr.ErrorMessage != "" {
				fmt.Fprintf(&sb, ": %s", tr.ErrorMessage)
			}
			sb.WriteString("\n")
		}
		sb.WriteString("\n")
	}
	if len(b.Evidence.Logs) > 0 {
		sb.WriteString("### Correlated Logs\n\n")
		for _, l := range b.Evidence.Logs {
			fmt.Fprintf(&sb, "- `[%s]` `%s`: %s\n", firstNonEmpty(l.Level, "INFO"), firstNonEmpty(l.Service, l.Pod, "log"), l.Message)
		}
		sb.WriteString("\n")
	}
	if len(b.Evidence.PodEvents) > 0 {
		sb.WriteString("### Pod Events\n\n")
		for _, pe := range b.Evidence.PodEvents {
			fmt.Fprintf(&sb, "- `%s/%s` **%s**: %s\n", pe.Namespace, pe.Pod, pe.Reason, pe.Message)
		}
		sb.WriteString("\n")
	}
	if len(b.Evidence.FluxEvents) > 0 {
		sb.WriteString("### Flux Events\n\n")
		for _, fe := range b.Evidence.FluxEvents {
			fmt.Fprintf(&sb, "- `%s/%s/%s` **%s** (ready=`%t`, rev=`%s`): %s\n", fe.Namespace, fe.Kind, fe.Name, fe.Reason, fe.Ready, firstNonEmpty(fe.Revision, "-"), fe.Message)
		}
		sb.WriteString("\n")
	}
	if len(b.Evidence.RecentCommits) > 0 {
		sb.WriteString("### Recent Commits\n\n")
		for _, c := range b.Evidence.RecentCommits {
			short := c.SHA
			if len(short) > 12 {
				short = short[:12]
			}
			fmt.Fprintf(&sb, "- `%s` %s", short, c.Subject)
			if len(c.Files) > 0 {
				fmt.Fprintf(&sb, " (%s)", strings.Join(c.Files, ", "))
			}
			sb.WriteString("\n")
		}
		sb.WriteString("\n")
	}

	return sb.String()
}

// ComputeFingerprint derives a deterministic incident.fingerprint from an OpsSpec
// so duplicate alerts or CI failures deduplicate cleanly across retries and storms.
func ComputeFingerprint(spec OpsSpec) string {
	if fp := strings.TrimSpace(spec.IncidentFingerprint); fp != "" {
		return fp
	}
	if spec.Alert != nil && strings.TrimSpace(spec.Alert.Fingerprint) != "" {
		return strings.TrimSpace(spec.Alert.Fingerprint)
	}
	if spec.IncidentBrief != nil && strings.TrimSpace(spec.IncidentBrief.IncidentFingerprint) != "" {
		return strings.TrimSpace(spec.IncidentBrief.IncidentFingerprint)
	}

	parts := []string{
		strings.ToLower(strings.TrimSpace(spec.EventKind)),
		strings.ToLower(strings.TrimSpace(spec.Repository)),
	}
	if spec.Alert != nil {
		parts = append(parts,
			strings.ToLower(strings.TrimSpace(spec.Alert.AlertName)),
			strings.ToLower(strings.TrimSpace(spec.Alert.Service)),
			strings.ToLower(strings.TrimSpace(spec.Alert.Namespace)),
			strings.ToLower(strings.TrimSpace(spec.Alert.Cluster)),
			strings.ToLower(strings.TrimSpace(spec.Alert.Component)),
			normalizeFingerprintText(firstNonEmpty(spec.Alert.Summary, spec.Alert.Message)),
		)
	}
	if spec.CI != nil {
		parts = append(parts,
			strings.ToLower(strings.TrimSpace(spec.CI.Repository)),
			strings.ToLower(strings.TrimSpace(spec.CI.WorkflowName)),
			strings.ToLower(strings.TrimSpace(spec.CI.JobName)),
			normalizeFingerprintText(spec.CI.FailureSummary),
		)
	}
	if spec.SortieFault != nil {
		parts = append(parts,
			"sortie_fault",
			strings.ToLower(strings.TrimSpace(spec.SortieFault.FaultID)),
			strings.ToLower(strings.TrimSpace(spec.SortieFault.Kind)),
			strings.ToLower(strings.TrimSpace(spec.SortieFault.Service)),
			strings.ToLower(strings.TrimSpace(spec.SortieFault.Namespace)),
		)
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return "inc-" + hex.EncodeToString(sum[:8])
}

var (
	whitespaceRE      = regexp.MustCompile(`\s+`)
	repositoryPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
)

func normalizeFingerprintText(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	return whitespaceRE.ReplaceAllString(s, " ")
}

type intakeEventEnvelope struct {
	EventID     string         `json:"event_id,omitempty"`
	EventKind   string         `json:"event_kind,omitempty"`
	Source      string         `json:"source,omitempty"`
	Fingerprint string         `json:"fingerprint,omitempty"`
	Trigger     string         `json:"trigger,omitempty"`
	OccurredAt  string         `json:"occurred_at,omitempty"`
	Correlation map[string]any `json:"correlation,omitempty"`
	Payload     map[string]any `json:"payload,omitempty"`
}

func hydrateSpecFromIntakeEnvelope(spec *OpsSpec, raw json.RawMessage) {
	var env intakeEventEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return
	}
	if spec.IncidentFingerprint == "" {
		spec.IncidentFingerprint = firstNonEmpty(env.Fingerprint, mapStr(env.Correlation, "fingerprint"))
	}
	if spec.EventKind == "" && env.EventKind != "" {
		spec.EventKind = env.EventKind
	}
	if spec.Repository == "" {
		spec.Repository = firstNonEmpty(mapStr(env.Correlation, "repo"), mapStr(env.Payload, "repository"), mapStr(env.Payload, "repo"))
	}
	if spec.Alert == nil && (strings.EqualFold(env.Source, "openobserve") || mapStr(env.Payload, "alert_name") != "" || mapStr(env.Correlation, "alert_name") != "") {
		labels := mapStringMap(env.Payload, "labels")
		alertName := firstNonEmpty(mapStr(env.Payload, "alert_name"), mapStr(env.Correlation, "alert_name"), labels["alertname"], labels["alert_name"])
		if alertName != "" {
			firedAt, _ := time.Parse(time.RFC3339Nano, strings.TrimSpace(env.OccurredAt))
			spec.Alert = &AlertInput{
				AlertID:     env.EventID,
				AlertName:   alertName,
				Severity:    firstNonEmpty(mapStr(env.Payload, "severity"), labels["severity"]),
				Service:     firstNonEmpty(mapStr(env.Payload, "service"), labels["service"], labels["stream"], mapStr(env.Payload, "stream")),
				Namespace:   firstNonEmpty(mapStr(env.Payload, "namespace"), labels["namespace"], labels["k8s_namespace_name"]),
				Cluster:     firstNonEmpty(mapStr(env.Payload, "cluster"), labels["cluster"], mapStr(env.Correlation, "deploy_env")),
				Component:   firstNonEmpty(mapStr(env.Payload, "component"), labels["component"]),
				Summary:     firstNonEmpty(mapStr(env.Payload, "summary"), mapStr(env.Payload, "message"), alertName),
				Message:     mapStr(env.Payload, "message"),
				Fingerprint: firstNonEmpty(spec.IncidentFingerprint, env.Fingerprint),
				Labels:      labels,
				FiredAt:     firedAt,
			}
		}
	}
	if spec.CI == nil && (spec.EventKind == EventCIFailed || strings.EqualFold(env.Trigger, "ci")) && len(env.Payload) > 0 {
		repo := firstNonEmpty(spec.Repository, mapStr(env.Payload, "repository"), mapStr(env.Payload, "repo"))
		if repo != "" {
			spec.CI = &CIEventInput{
				Repository:     repo,
				Branch:         firstNonEmpty(mapStr(env.Payload, "branch"), mapStr(env.Payload, "ref")),
				BaseBranch:     mapStr(env.Payload, "base_branch"),
				CommitSHA:      firstNonEmpty(mapStr(env.Payload, "commit_sha"), mapStr(env.Correlation, "commit_sha")),
				WorkflowName:   firstNonEmpty(mapStr(env.Payload, "workflow_name"), mapStr(env.Payload, "workflow")),
				JobName:        firstNonEmpty(mapStr(env.Payload, "job_name"), mapStr(env.Payload, "job")),
				RunURL:         firstNonEmpty(mapStr(env.Payload, "run_url"), mapStr(env.Payload, "url")),
				FailureSummary: firstNonEmpty(mapStr(env.Payload, "failure_summary"), mapStr(env.Payload, "summary")),
			}
		}
	}
}

func mapStr(m map[string]any, key string) string {
	if len(m) == 0 {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func mapStringMap(m map[string]any, key string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	raw, ok := m[key].(map[string]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

func parseSpec(raw json.RawMessage) (OpsSpec, error) {
	if len(raw) == 0 {
		return OpsSpec{}, errors.New("ops: input payload is required")
	}
	var spec OpsSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return OpsSpec{}, fmt.Errorf("ops: decode input payload: %w", err)
	}
	hydrateSpecFromIntakeEnvelope(&spec, raw)
	if spec.Workflow == "" {
		switch {
		case spec.EventKind == EventRepairRequested || (spec.IncidentBrief != nil && spec.Alert == nil && spec.CI == nil):
			spec.Workflow = WorkflowRepair
		default:
			spec.Workflow = WorkflowTriage
		}
	}
	switch spec.Workflow {
	case WorkflowTriage, WorkflowRepair:
	default:
		return OpsSpec{}, fmt.Errorf("ops: unknown workflow %q", spec.Workflow)
	}
	if spec.EventKind == "" {
		switch {
		case spec.Workflow == WorkflowRepair:
			spec.EventKind = EventRepairRequested
		case spec.CI != nil && spec.Alert == nil:
			spec.EventKind = EventCIFailed
		default:
			spec.EventKind = EventAlertFired
		}
	}
	if spec.Repository == "" && spec.CI != nil {
		spec.Repository = spec.CI.Repository
	}
	if spec.Repository == "" && spec.IncidentBrief != nil {
		spec.Repository = firstNonEmpty(spec.IncidentBrief.RecommendedAction.TargetRepository, spec.IncidentBrief.ProposedPlan.Repository, spec.IncidentBrief.Trigger.Repository)
	}
	if spec.Repository != "" && !validRepository(spec.Repository) {
		return OpsSpec{}, fmt.Errorf("ops: invalid repository %q", spec.Repository)
	}
	if spec.BaseBranch == "" && spec.CI != nil && spec.CI.BaseBranch != "" {
		spec.BaseBranch = spec.CI.BaseBranch
	}
	if spec.BaseBranch == "" && spec.IncidentBrief != nil {
		spec.BaseBranch = firstNonEmpty(spec.IncidentBrief.RecommendedAction.TargetBaseBranch, spec.IncidentBrief.ProposedPlan.BaseBranch)
	}
	if spec.BaseBranch == "" {
		spec.BaseBranch = "main"
	}
	if !validBranchName(spec.BaseBranch) {
		return OpsSpec{}, fmt.Errorf("ops: invalid base_branch %q", spec.BaseBranch)
	}
	if spec.Branch != "" && !validBranchName(spec.Branch) {
		return OpsSpec{}, fmt.Errorf("ops: invalid branch %q", spec.Branch)
	}
	spec.IncidentFingerprint = ComputeFingerprint(spec)
	return spec, nil
}

func validRepository(repo string) bool {
	if !repositoryPattern.MatchString(repo) || strings.HasPrefix(repo, "-") {
		return false
	}
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || owner == "" || name == "" || owner == "." || owner == ".." || name == "." || name == ".." {
		return false
	}
	return true
}

func validBranchName(b string) bool {
	if b == "" || strings.HasPrefix(b, "-") || strings.HasPrefix(b, "/") || strings.HasSuffix(b, "/") ||
		strings.HasSuffix(b, ".") || strings.HasSuffix(b, ".lock") ||
		strings.Contains(b, "..") || strings.Contains(b, "//") || strings.Contains(b, "@{") ||
		b == "@" {
		return false
	}
	for i := range len(b) {
		c := b[i]
		if c <= 0x20 || c >= 0x7f {
			return false
		}
		switch c {
		case '~', '^', ':', '?', '*', '[', '\\':
			return false
		}
	}
	return true
}

func confidenceLabel(score float64, explicit string) string {
	if explicit != "" {
		return explicit
	}
	switch {
	case score >= 0.8:
		return "high"
	case score >= 0.5:
		return "medium"
	default:
		return "low"
	}
}

func wrapBackticks(items []string) []string {
	out := make([]string, len(items))
	for i, s := range items {
		out[i] = "`" + s + "`"
	}
	return out
}

func uniqueSortedStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

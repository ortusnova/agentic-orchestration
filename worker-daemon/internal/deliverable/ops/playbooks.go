package ops

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Operational playbook thresholds derived from live failure modes.
const (
	// SortieFaultStaleThreshold is the minimum open duration before a transient
	// Sortie platform fault without a person_action is eligible for autonomous
	// health verification and POST /api/v1/platform-faults/{id}/action-done clear.
	SortieFaultStaleThreshold = 5 * time.Minute

	// OTelCollectorMemoryThresholdPct is the memory saturation threshold above
	// which the otel-collector memory playbook activates.
	OTelCollectorMemoryThresholdPct = 80.0
)

// Playbook defines a concrete diagnostic and remediation playbook for an
// observed live operational failure mode.
type Playbook struct {
	ID          PlaybookID
	Name        string
	FailureMode string
	Evaluate    func(spec OpsSpec, ev CorrelationEvidence, now time.Time) (*PlaybookMatch, bool)
}

// DefaultPlaybooks returns the five concrete SRE diagnostic and remediation
// playbooks in deterministic evaluation order (most specific first).
func DefaultPlaybooks() []Playbook {
	return []Playbook{
		{
			ID:          PlaybookACPGatewayMemoryPressure,
			Name:        "ACP Gateway Cgroup Memory Pressure & Initialize Stall",
			FailureMode: "acp-gateway cgroup memory pressure (memory.events max > 0 / high working set) and initialize failed",
			Evaluate:    evaluateACPGatewayMemoryPlaybook,
		},
		{
			ID:          PlaybookSortieTransientFault,
			Name:        "Sortie Stale Transient Platform Fault Clear",
			FailureMode: "Sortie transient platform fault open > 5m without person_action",
			Evaluate:    evaluateSortieTransientFaultPlaybook,
		},
		{
			ID:          PlaybookPlanSyncFailure,
			Name:        "Plan-Sync Sidecar Failure Triage",
			FailureMode: "plan-sync sidecar failure (could not clone/fetch, planlib graph failed, history rewrite refused)",
			Evaluate:    evaluatePlanSyncPlaybook,
		},
		{
			ID:          PlaybookOTelCollectorMemory,
			Name:        "OTel Collector High Memory Saturation (>80%)",
			FailureMode: "otel-collector memory utilization > 80%",
			Evaluate:    evaluateOTelCollectorMemoryPlaybook,
		},
		{
			ID:          PlaybookPodCrashLoopOOM,
			Name:        "Pod CrashLoopBackOff / OOMKilled Diagnosis",
			FailureMode: "Kubernetes pod CrashLoopBackOff or OOMKilled",
			Evaluate:    evaluatePodCrashLoopOOMPlaybook,
		},
	}
}

// PlaybookByID returns the registered playbook for id, if present.
func PlaybookByID(id PlaybookID) (Playbook, bool) {
	for _, pb := range DefaultPlaybooks() {
		if pb.ID == id {
			return pb, true
		}
	}
	return Playbook{}, false
}

// EvaluatePlaybooks runs all registered SRE playbooks against spec and ev,
// returning the first concrete match in priority order.
func EvaluatePlaybooks(spec OpsSpec, ev CorrelationEvidence, now time.Time) (*PlaybookMatch, bool) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for _, pb := range DefaultPlaybooks() {
		if match, ok := pb.Evaluate(spec, ev, now); ok && match != nil {
			return match, true
		}
	}
	return nil, false
}

var (
	memoryEventsMaxRE = regexp.MustCompile(`(?i)memory\.events[^\n]*\bmax\s*(?:=|:|>|>=)?\s*(\d+)`)
	memoryPctRE       = regexp.MustCompile(`(?i)(\d+(?:\.\d+)?)\s*%`)
	faultIDRE         = regexp.MustCompile(`(?i)(?:platform-faults/|fault[_\s-]*id[=:\s]+)([A-Za-z0-9][A-Za-z0-9._-]{0,127})`)
	durationMinutesRE = regexp.MustCompile(`(?i)(?:open(?:ed)?(?:\s+for)?|age|duration)[=:\s>]*(\d+(?:\.\d+)?)\s*(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours)\b`)
)

// -----------------------------------------------------------------------------
// Playbook 1: acp-gateway cgroup memory pressure + initialize failed
// -----------------------------------------------------------------------------

func evaluateACPGatewayMemoryPlaybook(spec OpsSpec, ev CorrelationEvidence, _ time.Time) (*PlaybookMatch, bool) {
	combined := collectDiagnosticTextWithMetadata(spec, ev)
	isACPGateway := strings.Contains(combined, "acp-gateway") || strings.Contains(combined, "acpgateway")
	if !isACPGateway {
		return nil, false
	}

	memEventsMax, hasMemEventsMax := extractMemoryEventsMax(spec, ev, combined)
	hasWorkingSetHigh := strings.Contains(combined, "high working set") ||
		strings.Contains(combined, "working_set") ||
		strings.Contains(combined, "working set") ||
		strings.Contains(combined, "cgroup memory pressure") ||
		strings.Contains(combined, "memory.events") ||
		strings.Contains(combined, "memory pressure") ||
		strings.Contains(combined, "memory throttle")
	hasMemPressure := (hasMemEventsMax && memEventsMax > 0) || hasWorkingSetHigh

	initFailedCount := 0
	var affectedPods []string
	for _, l := range ev.Logs {
		if strings.Contains(strings.ToLower(l.Message), "initialize failed") {
			initFailedCount++
			if l.Pod != "" {
				affectedPods = append(affectedPods, l.Pod)
			}
		}
	}
	if strings.Contains(combined, "initialize failed") && initFailedCount == 0 {
		initFailedCount = 1
	}
	for _, pe := range ev.PodEvents {
		if pe.Pod != "" && strings.Contains(strings.ToLower(pe.Pod), "acp-gateway") {
			affectedPods = append(affectedPods, pe.Pod)
		}
	}
	affectedPods = uniqueSortedStrings(affectedPods)

	if !hasMemPressure && initFailedCount == 0 {
		return nil, false
	}

	subMode := "cgroup_memory_pressure"
	confidence := 0.82
	switch {
	case hasMemPressure && initFailedCount > 0:
		subMode = "cgroup_memory_stall_and_init_failed"
		confidence = 0.94
	case initFailedCount > 0:
		subMode = "initialize_failed"
		confidence = 0.80
	}

	findings := map[string]string{
		"service":                "acp-gateway",
		"cgroup_memory_pressure": strconv.FormatBool(hasMemPressure),
		"initialize_failed_hits": strconv.Itoa(initFailedCount),
	}
	if hasMemEventsMax {
		findings["cgroup_memory_events_max"] = strconv.FormatInt(memEventsMax, 10)
	}
	if len(affectedPods) > 0 {
		findings["affected_pods"] = strings.Join(affectedPods, ",")
	}
	if pct, ok := extractMemoryPct(spec, ev, combined); ok {
		findings["memory_working_set_pct"] = fmt.Sprintf("%.1f", pct)
	}

	targetPaths := collectCandidatePaths(spec, ev)
	if len(targetPaths) == 0 {
		targetPaths = []string{"control-plane/internal/acpgateway/session.go"}
	}
	actionKind := ActionCodeFix
	if allManifestPaths(targetPaths) {
		actionKind = ActionManifestFix
	}

	repo := resolveTargetRepo(spec, ev)
	baseBranch := firstNonEmpty(spec.BaseBranch, "main")
	verifyEnv := firstNonEmpty(spec.VerificationEnv, "dev")
	envMode := firstNonEmpty(spec.EnvMode, "vm")

	var rootParts []string
	if hasMemEventsMax && memEventsMax > 0 {
		rootParts = append(rootParts, fmt.Sprintf("acp-gateway hit cgroup memory.events max=%d (memory limit throttling / high working set)", memEventsMax))
	} else if hasMemPressure {
		rootParts = append(rootParts, "acp-gateway experienced cgroup memory pressure / high working set saturation")
	}
	if initFailedCount > 0 {
		rootParts = append(rootParts, fmt.Sprintf("correlated %d gateway log occurrence(s) of 'initialize failed' during ACP session startup", initFailedCount))
	}
	if len(affectedPods) > 0 {
		rootParts = append(rootParts, fmt.Sprintf("affected pod(s): %s", strings.Join(affectedPods, ", ")))
	}

	steps := []string{
		"Inspect cgroup v2 memory.events (max, high, oom, oom_kill) and container_memory_working_set_bytes for acp-gateway",
		"Correlate 'acp-gateway session: initialize failed' logs with concurrent ACP subprocess count and memory headroom",
		"Apply bounded non-protected fix (session concurrency/memory cap, subprocess cleanup, or dev resource sizing) and verify in dev / ENV=vm",
		"Open dev/ENV=vm-verified remediation PR and emit structured after-action report",
	}

	return &PlaybookMatch{
		ID:          PlaybookACPGatewayMemoryPressure,
		Name:        "ACP Gateway Cgroup Memory Pressure & Initialize Stall",
		FailureMode: "acp-gateway cgroup memory pressure (memory.events max > 0 / high working set) and initialize failed",
		SubMode:     subMode,
		Summary:     "Correlated acp-gateway cgroup memory pressure with ACP session initialize failures; dispatching bounded dev/ENV=vm-verified repair.",
		DiagnosticChecks: []string{
			"cgroup memory.events max > 0 and working_set ratio",
			"acp-gateway initialize failed log stream correlation",
			"active ACP subprocess count and session cleanup verification",
		},
		RemediationSteps: steps,
		Findings:         findings,
		AutoRemediable:   true,
		RecommendedAction: RecommendedAction{
			Kind:                 actionKind,
			Summary:              fmt.Sprintf("Remediate acp-gateway cgroup memory stall (%s) in %s verified on dev/ENV=vm", subMode, strings.Join(targetPaths, ", ")),
			Steps:                steps,
			TargetRepository:     repo,
			TargetBaseBranch:     baseBranch,
			TargetPaths:          targetPaths,
			RequiresProdMutation: false,
			VerificationEnv:      verifyEnv,
			EnvMode:              envMode,
			EstimatedRisk:        "low",
		},
		SuggestedRootCause: strings.Join(rootParts, "; "),
		ConfidenceFloor:    confidence,
	}, true
}

// -----------------------------------------------------------------------------
// Playbook 2: Sortie transient platform faults open > 5m
// -----------------------------------------------------------------------------

func evaluateSortieTransientFaultPlaybook(spec OpsSpec, ev CorrelationEvidence, now time.Time) (*PlaybookMatch, bool) {
	combined := collectDiagnosticTextWithMetadata(spec, ev)
	hasSortieFault := spec.SortieFault != nil ||
		((strings.Contains(combined, "sortie") || strings.Contains(combined, "platform-fault") || strings.Contains(combined, "platform_fault")) &&
			(strings.Contains(combined, "platform-fault") || strings.Contains(combined, "platform_fault") || strings.Contains(combined, "platform fault") || strings.Contains(combined, "action-done")))
	if !hasSortieFault {
		return nil, false
	}

	faultID, personAction, openDur, faultService, faultNS := extractSortieFaultDetails(spec, ev, combined, now)
	findings := map[string]string{
		"service":           firstNonEmpty(faultService, "sortie"),
		"stale_threshold_s": strconv.Itoa(int(SortieFaultStaleThreshold.Seconds())),
		"open_duration_s":   strconv.Itoa(int(openDur.Seconds())),
		"has_person_action": strconv.FormatBool(personAction != ""),
	}
	if faultID != "" {
		findings["fault_id"] = faultID
	}
	if faultNS != "" {
		findings["namespace"] = faultNS
	}
	if personAction != "" {
		findings["person_action"] = personAction
	}

	// Safety invariant: a Sortie fault carrying a person_action is NEVER
	// transient and MUST wait for a human operator.
	if personAction != "" {
		steps := []string{
			fmt.Sprintf("Inspect Sortie platform fault %q requiring person_action: %s", firstNonEmpty(faultID, "unknown"), personAction),
			"Complete the required human action and confirm platform health",
			fmt.Sprintf("Invoke POST /api/v1/platform-faults/%s/action-done after human completion", firstNonEmpty(faultID, "{id}")),
		}
		return &PlaybookMatch{
			ID:          PlaybookSortieTransientFault,
			Name:        "Sortie Stale Transient Platform Fault Clear",
			FailureMode: "Sortie platform fault requires person_action",
			SubMode:     "person_action_required",
			Summary:     fmt.Sprintf("Sortie platform fault %q specifies person_action (%s); escalating fail-closed to human operator.", firstNonEmpty(faultID, "unknown"), personAction),
			DiagnosticChecks: []string{
				"Check Sortie platform fault person_action field",
				"Check fault open duration against 5m threshold",
			},
			RemediationSteps:  steps,
			Findings:          findings,
			AutoRemediable:    false,
			RequiresHumanGate: true,
			RecommendedAction: RecommendedAction{
				Kind:                 ActionManualInvestigation,
				Summary:              fmt.Sprintf("Human action required for Sortie platform fault %q: %s", firstNonEmpty(faultID, "unknown"), personAction),
				Steps:                steps,
				RequiresProdMutation: false,
				EstimatedRisk:        "medium",
			},
			SuggestedRootCause: fmt.Sprintf("Sortie platform fault %q has been open for %s and requires human person_action (%s)", firstNonEmpty(faultID, "unknown"), openDur.Round(time.Second), personAction),
			ConfidenceFloor:    0.92,
		}, true
	}

	// Within 5m grace window: observe without clearing yet.
	if openDur <= SortieFaultStaleThreshold {
		steps := []string{
			fmt.Sprintf("Monitor Sortie transient platform fault %q (open %s <= %s grace threshold)", firstNonEmpty(faultID, "unknown"), openDur.Round(time.Second), SortieFaultStaleThreshold),
			"Re-evaluate after 5m open duration with health probe verification",
		}
		return &PlaybookMatch{
			ID:          PlaybookSortieTransientFault,
			Name:        "Sortie Stale Transient Platform Fault Clear",
			FailureMode: "Sortie transient platform fault open <= 5m (within grace window)",
			SubMode:     "within_grace_window",
			Summary:     fmt.Sprintf("Sortie transient fault %q has only been open %s (<= 5m threshold); deferring autonomous clear.", firstNonEmpty(faultID, "unknown"), openDur.Round(time.Second)),
			DiagnosticChecks: []string{
				"Check Sortie platform fault open duration (> 5m required)",
			},
			RemediationSteps: steps,
			Findings:         findings,
			AutoRemediable:   false,
			RecommendedAction: RecommendedAction{
				Kind:          ActionNoOp,
				Summary:       fmt.Sprintf("Sortie fault %q is within the 5m observation window (%s); no action yet", firstNonEmpty(faultID, "unknown"), openDur.Round(time.Second)),
				Steps:         steps,
				EstimatedRisk: "low",
			},
			SuggestedRootCause: fmt.Sprintf("Sortie transient platform fault %q open for %s (below 5m stale threshold)", firstNonEmpty(faultID, "unknown"), openDur.Round(time.Second)),
			ConfidenceFloor:    0.85,
		}, true
	}

	if faultID == "" {
		steps := []string{
			"Query Sortie /api/v1/platform-faults to identify the open fault ID",
			"Verify health probes confirm recovery and confirm no person_action is set",
		}
		return &PlaybookMatch{
			ID:                PlaybookSortieTransientFault,
			Name:              "Sortie Stale Transient Platform Fault Clear",
			FailureMode:       "Sortie transient platform fault open > 5m (missing fault_id)",
			SubMode:           "missing_fault_id",
			Summary:           "Sortie transient fault alert exceeded 5m but did not carry a fault_id; escalating for inspection.",
			RemediationSteps:  steps,
			Findings:          findings,
			AutoRemediable:    false,
			RequiresHumanGate: true,
			RecommendedAction: RecommendedAction{
				Kind:          ActionManualInvestigation,
				Summary:       "Missing fault_id for stale Sortie transient platform fault",
				Steps:         steps,
				EstimatedRisk: "low",
			},
			SuggestedRootCause: fmt.Sprintf("Sortie transient platform fault open for %s (> 5m) without identifiable fault_id", openDur.Round(time.Second)),
			ConfidenceFloor:    0.75,
		}, true
	}

	steps := []string{
		fmt.Sprintf("Verify Sortie platform fault %q has no person_action and has been open %s (> 5m)", faultID, openDur.Round(time.Second)),
		"Run health probes against affected control-plane / worker dependencies to confirm recovery",
		"Verify per-fingerprint anti-thrash cooldown allows autonomous remediation",
		fmt.Sprintf("Invoke POST /api/v1/platform-faults/%s/action-done to re-check and clear the recovered transient fault", faultID),
		"Emit structured JSON+Markdown after-action report to ao inbox and intake connectors",
	}
	return &PlaybookMatch{
		ID:          PlaybookSortieTransientFault,
		Name:        "Sortie Stale Transient Platform Fault Clear",
		FailureMode: "Sortie transient platform fault open > 5m without person_action",
		SubMode:     "stale_transient_fault",
		Summary:     fmt.Sprintf("Transient Sortie platform fault %q has been open %s (> 5m) with no person_action; eligible for health-verified action-done clear when bounded remediation is opted in.", faultID, openDur.Round(time.Second)),
		DiagnosticChecks: []string{
			"Sortie platform fault age > 5m",
			"person_action empty / not required",
			"Platform health probes confirm recovery",
			"Per-fingerprint anti-thrash cooldown check",
		},
		RemediationSteps: steps,
		Findings:         findings,
		AutoRemediable:   true,
		RecommendedAction: RecommendedAction{
			Kind:                 ActionSortieFaultClear,
			Summary:              fmt.Sprintf("Verify recovery health and clear stale transient Sortie platform fault %s via POST /api/v1/platform-faults/%s/action-done", faultID, faultID),
			Steps:                steps,
			RequiresProdMutation: false,
			EstimatedRisk:        "low",
		},
		SuggestedRootCause: fmt.Sprintf("Transient Sortie platform fault %q remained open for %s (> 5m) with no person_action", faultID, openDur.Round(time.Second)),
		ConfidenceFloor:    0.93,
	}, true
}

// -----------------------------------------------------------------------------
// Playbook 3: plan-sync sidecar failures
// -----------------------------------------------------------------------------

func evaluatePlanSyncPlaybook(spec OpsSpec, ev CorrelationEvidence, _ time.Time) (*PlaybookMatch, bool) {
	combined := collectDiagnosticTextWithMetadata(spec, ev)
	hasPlanSync := strings.Contains(combined, "plan-sync") || strings.Contains(combined, "plansync")
	hasCloneFetch := strings.Contains(combined, "could not clone") ||
		strings.Contains(combined, "could not fetch") ||
		strings.Contains(combined, "could not clone/fetch") ||
		strings.Contains(combined, "git fetch failed") ||
		strings.Contains(combined, "git clone failed")
	hasPlanlibGraph := strings.Contains(combined, "planlib graph failed") ||
		(strings.Contains(combined, "planlib") && strings.Contains(combined, "graph"))
	hasHistoryRewrite := strings.Contains(combined, "history rewrite refused") ||
		(hasPlanSync && strings.Contains(combined, "non-fast-forward"))

	if !hasPlanSync && !hasPlanlibGraph && !hasHistoryRewrite {
		return nil, false
	}
	if !hasCloneFetch && !hasPlanlibGraph && !hasHistoryRewrite {
		return nil, false
	}

	findings := map[string]string{
		"service": "plan-sync",
	}
	repo := resolveTargetRepo(spec, ev)
	baseBranch := firstNonEmpty(spec.BaseBranch, "main")
	verifyEnv := firstNonEmpty(spec.VerificationEnv, "dev")
	envMode := firstNonEmpty(spec.EnvMode, "vm")
	targetPaths := collectCandidatePaths(spec, ev)

	// Sub-mode 3c: history rewrite refused — NEVER bypass rewrite guard or force-push!
	if hasHistoryRewrite {
		findings["plan_sync_error"] = "history_rewrite_refused"
		findings["force_push_forbidden"] = "true"
		steps := []string{
			"Inspect plan-sync logs and compare local planning-store HEAD against remote branch ancestry",
			"Verify commit signatures against allowed_signers before trusting any rewritten remote history",
			"Do NOT force-reset or bypass history rewrite protection autonomously; escalate to human operator with Incident Brief",
		}
		return &PlaybookMatch{
			ID:          PlaybookPlanSyncFailure,
			Name:        "Plan-Sync Sidecar Failure Triage",
			FailureMode: "plan-sync sidecar failure: history rewrite refused",
			SubMode:     "history_rewrite_refused",
			Summary:     "plan-sync refused a remote history rewrite on the planning store; human verification of signed commit ancestry is required (never force-reset autonomously).",
			DiagnosticChecks: []string{
				"Verify git merge-base ancestry between local cache and remote planning-store ref",
				"Verify signed commit trust chain against allowed_signers",
			},
			RemediationSteps:  steps,
			Findings:          findings,
			AutoRemediable:    false,
			RequiresHumanGate: true,
			SecurityBoundary:  true,
			RecommendedAction: RecommendedAction{
				Kind:                 ActionManualInvestigation,
				Summary:              "Human review required: plan-sync refused remote history rewrite on planning store",
				Steps:                steps,
				TargetRepository:     repo,
				TargetBaseBranch:     baseBranch,
				RequiresProdMutation: false,
				EstimatedRisk:        "high",
			},
			SuggestedRootCause: "plan-sync sidecar reported 'history rewrite refused' after remote planning-store history diverged from verified local ancestry",
			ConfidenceFloor:    0.95,
		}, true
	}

	// Sub-mode 3b: planlib graph failed
	if hasPlanlibGraph {
		findings["plan_sync_error"] = "planlib_graph_failed"
		steps := []string{
			"Inspect plan-sync logs for exact planlib DAG validation error (missing dependency, cycle, or malformed frontmatter)",
			"Correlate recent commits in the planning store or planlib parser",
			"Reproduce planlib graph build in dev / ENV=vm and draft a bounded remediation PR for non-protected files",
		}
		if len(targetPaths) > 0 {
			kind := ActionCodeFix
			if allManifestPaths(targetPaths) {
				kind = ActionManifestFix
			}
			return &PlaybookMatch{
				ID:          PlaybookPlanSyncFailure,
				Name:        "Plan-Sync Sidecar Failure Triage",
				FailureMode: "plan-sync sidecar failure: planlib graph failed",
				SubMode:     "planlib_graph_failed",
				Summary:     "plan-sync failed to build the planlib dependency graph; correlated target paths for bounded dev/ENV=vm-verified repair.",
				DiagnosticChecks: []string{
					"Inspect planlib graph stderr for cycle or invalid story dependency",
					"Correlate recent commits touching planning specs or planlib",
				},
				RemediationSteps: steps,
				Findings:         findings,
				AutoRemediable:   true,
				RecommendedAction: RecommendedAction{
					Kind:                 kind,
					Summary:              fmt.Sprintf("Fix planlib graph failure in %s verified on dev/ENV=vm", strings.Join(targetPaths, ", ")),
					Steps:                steps,
					TargetRepository:     repo,
					TargetBaseBranch:     baseBranch,
					TargetPaths:          targetPaths,
					RequiresProdMutation: false,
					VerificationEnv:      verifyEnv,
					EnvMode:              envMode,
					EstimatedRisk:        "low",
				},
				SuggestedRootCause: "plan-sync sidecar failed with 'planlib graph failed' while compiling the story dependency graph",
				ConfidenceFloor:    0.90,
			}, true
		}
		return &PlaybookMatch{
			ID:                PlaybookPlanSyncFailure,
			Name:              "Plan-Sync Sidecar Failure Triage",
			FailureMode:       "plan-sync sidecar failure: planlib graph failed",
			SubMode:           "planlib_graph_failed",
			Summary:           "plan-sync failed with 'planlib graph failed'; no concrete non-protected file path correlated yet, escalating with diagnostic guidance.",
			DiagnosticChecks:  []string{"Inspect planlib graph stderr for cycle or invalid story dependency"},
			RemediationSteps:  steps,
			Findings:          findings,
			AutoRemediable:    false,
			RequiresHumanGate: true,
			RecommendedAction: RecommendedAction{
				Kind:             ActionManualInvestigation,
				Summary:          "Investigate plan-sync 'planlib graph failed' error via correlated logs",
				Steps:            steps,
				TargetRepository: repo,
				TargetBaseBranch: baseBranch,
				EstimatedRisk:    "medium",
			},
			SuggestedRootCause: "plan-sync sidecar failed with 'planlib graph failed' while compiling the story dependency graph",
			ConfidenceFloor:    0.88,
		}, true
	}

	// Sub-mode 3a: could not clone/fetch
	findings["plan_sync_error"] = "could_not_clone_fetch"
	isAuthOrBoundary := strings.Contains(combined, "401") ||
		strings.Contains(combined, "403") ||
		strings.Contains(combined, "permission denied") ||
		strings.Contains(combined, "authentication failed") ||
		strings.Contains(combined, "bad credentials") ||
		strings.Contains(combined, "networkpolicy") ||
		strings.Contains(combined, "allowed_signers")
	findings["auth_or_egress_suspected"] = strconv.FormatBool(isAuthOrBoundary)

	if isAuthOrBoundary {
		steps := []string{
			"Inspect plan-sync git remote authentication, credential rotation, and egress/NetworkPolicy reachability",
			"Do NOT autonomously mutate auth secrets, signing keys, or NetworkPolicy; escalate to human operator",
		}
		return &PlaybookMatch{
			ID:                PlaybookPlanSyncFailure,
			Name:              "Plan-Sync Sidecar Failure Triage",
			FailureMode:       "plan-sync sidecar failure: could not clone/fetch (auth/policy boundary)",
			SubMode:           "clone_fetch_auth_boundary",
			Summary:           "plan-sync failed to clone/fetch due to authentication, credentials, or egress NetworkPolicy restriction; escalating fail-closed to human operator.",
			DiagnosticChecks:  []string{"Check git remote HTTP/SSH status code and token expiry", "Verify egress connectivity without mutating NetworkPolicy"},
			RemediationSteps:  steps,
			Findings:          findings,
			AutoRemediable:    false,
			RequiresHumanGate: true,
			SecurityBoundary:  true,
			RecommendedAction: RecommendedAction{
				Kind:             ActionManualInvestigation,
				Summary:          "Human intervention required: plan-sync clone/fetch failed at auth/egress boundary",
				Steps:            steps,
				TargetRepository: repo,
				TargetBaseBranch: baseBranch,
				EstimatedRisk:    "high",
			},
			SuggestedRootCause: "plan-sync sidecar reported 'could not clone/fetch' with authentication or network-policy denial signals",
			ConfidenceFloor:    0.90,
		}, true
	}

	steps := []string{
		"Check upstream Git forge availability, DNS resolution, and plan-sync retry/backoff configuration",
		"Verify local git cache integrity inside the plan-sync sidecar emptyDir",
		"If a non-protected plan-sync client/backoff bug is correlated, draft a dev/ENV=vm-verified fix PR",
	}
	if len(targetPaths) > 0 {
		kind := ActionCodeFix
		if allManifestPaths(targetPaths) {
			kind = ActionManifestFix
		}
		return &PlaybookMatch{
			ID:               PlaybookPlanSyncFailure,
			Name:             "Plan-Sync Sidecar Failure Triage",
			FailureMode:      "plan-sync sidecar failure: could not clone/fetch",
			SubMode:          "clone_fetch_error",
			Summary:          "plan-sync failed to clone/fetch the planning repository; correlated non-protected code/manifest path for bounded dev/ENV=vm-verified repair.",
			DiagnosticChecks: []string{"Inspect plan-sync clone/fetch stderr and upstream git reachability"},
			RemediationSteps: steps,
			Findings:         findings,
			AutoRemediable:   true,
			RecommendedAction: RecommendedAction{
				Kind:                 kind,
				Summary:              fmt.Sprintf("Fix plan-sync clone/fetch handling in %s verified on dev/ENV=vm", strings.Join(targetPaths, ", ")),
				Steps:                steps,
				TargetRepository:     repo,
				TargetBaseBranch:     baseBranch,
				TargetPaths:          targetPaths,
				RequiresProdMutation: false,
				VerificationEnv:      verifyEnv,
				EnvMode:              envMode,
				EstimatedRisk:        "low",
			},
			SuggestedRootCause: "plan-sync sidecar failed with 'could not clone/fetch' while syncing the planning store",
			ConfidenceFloor:    0.86,
		}, true
	}
	return &PlaybookMatch{
		ID:                PlaybookPlanSyncFailure,
		Name:              "Plan-Sync Sidecar Failure Triage",
		FailureMode:       "plan-sync sidecar failure: could not clone/fetch",
		SubMode:           "clone_fetch_error",
		Summary:           "plan-sync sidecar reported 'could not clone/fetch'; escalating for remote reachability and cache investigation.",
		DiagnosticChecks:  []string{"Inspect plan-sync clone/fetch stderr and upstream git reachability"},
		RemediationSteps:  steps,
		Findings:          findings,
		AutoRemediable:    false,
		RequiresHumanGate: true,
		RecommendedAction: RecommendedAction{
			Kind:             ActionManualInvestigation,
			Summary:          "Investigate plan-sync 'could not clone/fetch' transient/remote failure",
			Steps:            steps,
			TargetRepository: repo,
			TargetBaseBranch: baseBranch,
			EstimatedRisk:    "medium",
		},
		SuggestedRootCause: "plan-sync sidecar failed with 'could not clone/fetch' while syncing the planning store",
		ConfidenceFloor:    0.85,
	}, true
}

// -----------------------------------------------------------------------------
// Playbook 4: otel-collector memory > 80%
// -----------------------------------------------------------------------------

func evaluateOTelCollectorMemoryPlaybook(spec OpsSpec, ev CorrelationEvidence, _ time.Time) (*PlaybookMatch, bool) {
	combined := collectDiagnosticTextWithMetadata(spec, ev)
	isOTel := strings.Contains(combined, "otel-collector") || strings.Contains(combined, "otelcol")
	hasMemSignal := strings.Contains(combined, "memory") || strings.Contains(combined, "mem_") || strings.Contains(combined, "oom")
	if !isOTel || !hasMemSignal {
		return nil, false
	}

	pct, hasPct := extractMemoryPct(spec, ev, combined)
	findings := map[string]string{
		"service":       "otel-collector",
		"threshold_pct": fmt.Sprintf("%.1f", OTelCollectorMemoryThresholdPct),
	}
	if hasPct {
		findings["memory_utilization_pct"] = fmt.Sprintf("%.1f", pct)
	}
	if hasPct && pct <= OTelCollectorMemoryThresholdPct {
		return &PlaybookMatch{
			ID:          PlaybookOTelCollectorMemory,
			Name:        "OTel Collector High Memory Saturation (>80%)",
			FailureMode: "otel-collector memory <= 80% (below alert threshold)",
			SubMode:     "below_threshold",
			Summary:     fmt.Sprintf("otel-collector memory utilization is %.1f%% (<= %.1f%% threshold); no remediation needed.", pct, OTelCollectorMemoryThresholdPct),
			Findings:    findings,
			RecommendedAction: RecommendedAction{
				Kind:          ActionNoOp,
				Summary:       fmt.Sprintf("otel-collector memory %.1f%% is within safe threshold (<= 80%%)", pct),
				EstimatedRisk: "low",
			},
			SuggestedRootCause: fmt.Sprintf("otel-collector memory utilization %.1f%% is below the 80%% saturation threshold", pct),
			ConfidenceFloor:    0.85,
		}, true
	}

	targetPaths := collectCandidatePaths(spec, ev)
	repo := resolveTargetRepo(spec, ev)
	baseBranch := firstNonEmpty(spec.BaseBranch, "main")
	verifyEnv := firstNonEmpty(spec.VerificationEnv, "dev")
	envMode := firstNonEmpty(spec.EnvMode, "vm")

	pctText := "> 80%"
	if hasPct {
		pctText = fmt.Sprintf("%.1f%% (> 80%%)", pct)
	}

	steps := []string{
		"Inspect otel-collector memory_limiter processor drops, exporter sending_queue depth, and batch processor sizes",
		"Identify noisy telemetry producer streams (spans/logs/metrics spikes) in OpenObserve",
		"Tune bounded non-protected telemetry batching/memory_limiter settings and verify under load in dev / ENV=vm",
		"Open dev/ENV=vm-verified remediation PR and emit structured after-action report",
	}

	if len(targetPaths) > 0 {
		kind := ActionCodeFix
		if allManifestPaths(targetPaths) {
			kind = ActionManifestFix
		}
		return &PlaybookMatch{
			ID:          PlaybookOTelCollectorMemory,
			Name:        "OTel Collector High Memory Saturation (>80%)",
			FailureMode: "otel-collector memory utilization > 80%",
			SubMode:     "memory_saturation_gt_80pct",
			Summary:     fmt.Sprintf("otel-collector memory utilization reached %s; correlated non-protected path(s) for bounded dev/ENV=vm-verified tuning.", pctText),
			DiagnosticChecks: []string{
				"otel-collector process RSS / working set vs container memory limit",
				"memory_limiter refused spans/logs/metrics counters",
				"exporter queue size and OpenObserve ingestion latency",
			},
			RemediationSteps: steps,
			Findings:         findings,
			AutoRemediable:   true,
			RecommendedAction: RecommendedAction{
				Kind:                 kind,
				Summary:              fmt.Sprintf("Remediate otel-collector memory saturation (%s) in %s verified on dev/ENV=vm", pctText, strings.Join(targetPaths, ", ")),
				Steps:                steps,
				TargetRepository:     repo,
				TargetBaseBranch:     baseBranch,
				TargetPaths:          targetPaths,
				RequiresProdMutation: false,
				VerificationEnv:      verifyEnv,
				EnvMode:              envMode,
				EstimatedRisk:        "low",
			},
			SuggestedRootCause: fmt.Sprintf("otel-collector memory utilization reached %s due to telemetry queue/batch backpressure", pctText),
			ConfidenceFloor:    0.90,
		}, true
	}

	return &PlaybookMatch{
		ID:          PlaybookOTelCollectorMemory,
		Name:        "OTel Collector High Memory Saturation (>80%)",
		FailureMode: "otel-collector memory utilization > 80%",
		SubMode:     "memory_saturation_gt_80pct",
		Summary:     fmt.Sprintf("otel-collector memory utilization reached %s; escalating with memory_limiter/exporter queue diagnostics because no non-protected config path was correlated.", pctText),
		DiagnosticChecks: []string{
			"otel-collector process RSS / working set vs container memory limit",
			"memory_limiter refused spans/logs/metrics counters",
			"exporter queue size and OpenObserve ingestion latency",
		},
		RemediationSteps:  steps,
		Findings:          findings,
		AutoRemediable:    false,
		RequiresHumanGate: true,
		RecommendedAction: RecommendedAction{
			Kind:             ActionManualInvestigation,
			Summary:          fmt.Sprintf("Investigate otel-collector memory saturation (%s) and tune memory_limiter / exporter queue", pctText),
			Steps:            steps,
			TargetRepository: repo,
			TargetBaseBranch: baseBranch,
			EstimatedRisk:    "medium",
		},
		SuggestedRootCause: fmt.Sprintf("otel-collector memory utilization reached %s due to telemetry queue/batch backpressure", pctText),
		ConfidenceFloor:    0.88,
	}, true
}

// -----------------------------------------------------------------------------
// Playbook 5: Pod CrashLoopBackOff / OOMKilled
// -----------------------------------------------------------------------------

func evaluatePodCrashLoopOOMPlaybook(spec OpsSpec, ev CorrelationEvidence, _ time.Time) (*PlaybookMatch, bool) {
	combined := collectDiagnosticTextWithMetadata(spec, ev)
	var oomPods, crashPods []string
	totalRestarts := 0
	for _, pe := range ev.PodEvents {
		reasonLower := strings.ToLower(pe.Reason)
		msgLower := strings.ToLower(pe.Message)
		if strings.Contains(reasonLower, "oomkill") || strings.Contains(msgLower, "oomkilled") || strings.Contains(msgLower, "exit code 137") {
			oomPods = append(oomPods, fmt.Sprintf("%s/%s", firstNonEmpty(pe.Namespace, "default"), pe.Pod))
			totalRestarts += max(1, pe.Count)
		}
		if strings.Contains(reasonLower, "crashloopbackoff") || strings.Contains(msgLower, "crashloopbackoff") {
			crashPods = append(crashPods, fmt.Sprintf("%s/%s", firstNonEmpty(pe.Namespace, "default"), pe.Pod))
			totalRestarts += max(1, pe.Count)
		}
	}
	hasOOM := len(oomPods) > 0 || strings.Contains(combined, "oomkilled") || strings.Contains(combined, "oomkill") || strings.Contains(combined, "exit code 137")
	hasCrashLoop := len(crashPods) > 0 || strings.Contains(combined, "crashloopbackoff")
	if !hasOOM && !hasCrashLoop {
		return nil, false
	}

	oomPods = uniqueSortedStrings(oomPods)
	crashPods = uniqueSortedStrings(crashPods)
	allPods := uniqueSortedStrings(append(slices.Clone(oomPods), crashPods...))

	subMode := "crashloop_backoff"
	switch {
	case hasOOM && hasCrashLoop:
		subMode = "oom_killed_and_crashloop"
	case hasOOM:
		subMode = "oom_killed"
	}

	findings := map[string]string{
		"oom_killed":        strconv.FormatBool(hasOOM),
		"crashloop_backoff": strconv.FormatBool(hasCrashLoop),
		"restart_events":    strconv.Itoa(totalRestarts),
	}
	if len(allPods) > 0 {
		findings["affected_pods"] = strings.Join(allPods, ",")
	}

	targetPaths := collectCandidatePaths(spec, ev)
	repo := resolveTargetRepo(spec, ev)
	baseBranch := firstNonEmpty(spec.BaseBranch, "main")
	verifyEnv := firstNonEmpty(spec.VerificationEnv, "dev")
	envMode := firstNonEmpty(spec.EnvMode, "vm")

	var rootParts []string
	if hasOOM {
		rootParts = append(rootParts, "container terminated with OOMKilled (exit code 137 / memory limit exhausted)")
	}
	if hasCrashLoop {
		rootParts = append(rootParts, "pod entered CrashLoopBackOff restarting failed container")
	}
	if len(allPods) > 0 {
		rootParts = append(rootParts, fmt.Sprintf("affected pod(s): %s", strings.Join(allPods, ", ")))
	}
	if len(ev.RecentCommits) > 0 {
		short := ev.RecentCommits[0].SHA
		if len(short) > 12 {
			short = short[:12]
		}
		rootParts = append(rootParts, fmt.Sprintf("correlated recent commit %s (%s)", short, ev.RecentCommits[0].Subject))
	}

	steps := []string{
		"Inspect previous container termination reason, exit code (137 = OOMKilled), and panic/fatal logs",
		"Compare working-set memory growth and recent deployments/commits for regressions",
		"Apply bounded non-protected code or resource fix and verify cleanly in dev / ENV=vm",
		"Open dev/ENV=vm-verified remediation PR and emit structured after-action report",
	}

	if len(targetPaths) > 0 {
		kind := ActionCodeFix
		if allManifestPaths(targetPaths) {
			kind = ActionManifestFix
		}
		return &PlaybookMatch{
			ID:          PlaybookPodCrashLoopOOM,
			Name:        "Pod CrashLoopBackOff / OOMKilled Diagnosis",
			FailureMode: "Kubernetes pod CrashLoopBackOff or OOMKilled",
			SubMode:     subMode,
			Summary:     fmt.Sprintf("Correlated pod %s failure with target path(s) %s for bounded dev/ENV=vm-verified repair.", subMode, strings.Join(targetPaths, ", ")),
			DiagnosticChecks: []string{
				"Kubernetes pod events (OOMKilled / CrashLoopBackOff)",
				"Previous container crash logs and OTLP error traces",
				"Recent commit correlation",
			},
			RemediationSteps: steps,
			Findings:         findings,
			AutoRemediable:   true,
			RecommendedAction: RecommendedAction{
				Kind:                 kind,
				Summary:              fmt.Sprintf("Fix pod %s regression in %s verified on dev/ENV=vm", subMode, strings.Join(targetPaths, ", ")),
				Steps:                steps,
				TargetRepository:     repo,
				TargetBaseBranch:     baseBranch,
				TargetPaths:          targetPaths,
				RequiresProdMutation: false,
				VerificationEnv:      verifyEnv,
				EnvMode:              envMode,
				EstimatedRisk:        "low",
			},
			SuggestedRootCause: strings.Join(rootParts, "; "),
			ConfidenceFloor:    0.90,
		}, true
	}

	return &PlaybookMatch{
		ID:          PlaybookPodCrashLoopOOM,
		Name:        "Pod CrashLoopBackOff / OOMKilled Diagnosis",
		FailureMode: "Kubernetes pod CrashLoopBackOff or OOMKilled",
		SubMode:     subMode,
		Summary:     fmt.Sprintf("Detected pod %s failure without correlated non-protected target files; escalating with diagnostic brief.", subMode),
		DiagnosticChecks: []string{
			"Kubernetes pod events (OOMKilled / CrashLoopBackOff)",
			"Previous container crash logs and OTLP error traces",
		},
		RemediationSteps:  steps,
		Findings:          findings,
		AutoRemediable:    false,
		RequiresHumanGate: true,
		RecommendedAction: RecommendedAction{
			Kind:             ActionManualInvestigation,
			Summary:          fmt.Sprintf("Investigate pod %s failure via correlated logs and acp-broker session", subMode),
			Steps:            steps,
			TargetRepository: repo,
			TargetBaseBranch: baseBranch,
			EstimatedRisk:    "medium",
		},
		SuggestedRootCause: strings.Join(rootParts, "; "),
		ConfidenceFloor:    0.85,
	}, true
}

// -----------------------------------------------------------------------------
// Playbook parsing helpers
// -----------------------------------------------------------------------------

func collectDiagnosticTextWithMetadata(spec OpsSpec, ev CorrelationEvidence) string {
	var parts []string
	parts = append(parts, collectDiagnosticText(spec, ev))
	if spec.Alert != nil {
		parts = append(parts, spec.Alert.Service, spec.Alert.Namespace, spec.Alert.Component)
		for k, v := range spec.Alert.Labels {
			parts = append(parts, k+"="+v)
		}
	}
	if spec.SortieFault != nil {
		parts = append(parts, "sortie", "platform-fault", spec.SortieFault.FaultID, spec.SortieFault.Kind, spec.SortieFault.Message, spec.SortieFault.Service, spec.SortieFault.Namespace, spec.SortieFault.PersonAction)
	}
	for _, a := range ev.Alerts {
		parts = append(parts, a.Service, a.Namespace)
		for k, v := range a.Labels {
			parts = append(parts, k+"="+v)
		}
	}
	for _, l := range ev.Logs {
		parts = append(parts, l.Service, l.Pod, l.Namespace)
		for k, v := range l.Attributes {
			parts = append(parts, k+"="+v)
		}
	}
	for _, pe := range ev.PodEvents {
		parts = append(parts, pe.Namespace, pe.Pod)
	}
	return strings.ToLower(strings.Join(parts, " "))
}

func collectCandidatePaths(spec OpsSpec, ev CorrelationEvidence) []string {
	paths := slices.Clone(spec.TargetPaths)
	for _, c := range ev.RecentCommits {
		paths = append(paths, c.Files...)
	}
	return uniqueSortedStrings(paths)
}

func resolveTargetRepo(spec OpsSpec, ev CorrelationEvidence) string {
	if spec.Repository != "" {
		return spec.Repository
	}
	if len(ev.RecentCommits) > 0 && ev.RecentCommits[0].Repository != "" {
		return ev.RecentCommits[0].Repository
	}
	return ""
}

func extractMemoryEventsMax(spec OpsSpec, ev CorrelationEvidence, combined string) (int64, bool) {
	checkLabels := func(labels map[string]string) (int64, bool) {
		for _, key := range []string{"memory_events_max", "cgroup_memory_events_max", "memory.events.max"} {
			if raw, ok := labels[key]; ok {
				if v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil {
					return v, true
				}
			}
		}
		return 0, false
	}
	if spec.Alert != nil {
		if v, ok := checkLabels(spec.Alert.Labels); ok {
			return v, true
		}
	}
	for _, a := range ev.Alerts {
		if v, ok := checkLabels(a.Labels); ok {
			return v, true
		}
	}
	for _, l := range ev.Logs {
		if v, ok := checkLabels(l.Attributes); ok {
			return v, true
		}
	}
	if m := memoryEventsMaxRE.FindStringSubmatch(combined); len(m) == 2 {
		if v, err := strconv.ParseInt(m[1], 10, 64); err == nil {
			// Handle literal "memory.events max > 0" phrasing when no exact count was attached.
			if v == 0 && strings.Contains(combined, "max > 0") {
				return 1, true
			}
			return v, true
		}
	}
	if strings.Contains(combined, "memory.events") && strings.Contains(combined, "max > 0") {
		return 1, true
	}
	return 0, false
}

func extractMemoryPct(spec OpsSpec, ev CorrelationEvidence, combined string) (float64, bool) {
	checkLabels := func(labels map[string]string) (float64, bool) {
		for _, key := range []string{"memory_utilization_pct", "memory_pct", "mem_pct", "memory_working_set_pct"} {
			if raw, ok := labels[key]; ok {
				cleaned := strings.TrimSuffix(strings.TrimSpace(raw), "%")
				if v, err := strconv.ParseFloat(cleaned, 64); err == nil {
					return v, true
				}
			}
		}
		return 0, false
	}
	if spec.Alert != nil {
		if v, ok := checkLabels(spec.Alert.Labels); ok {
			return v, true
		}
	}
	for _, a := range ev.Alerts {
		if v, ok := checkLabels(a.Labels); ok {
			return v, true
		}
	}
	for _, l := range ev.Logs {
		if v, ok := checkLabels(l.Attributes); ok {
			return v, true
		}
	}
	if m := memoryPctRE.FindStringSubmatch(combined); len(m) == 2 {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			return v, true
		}
	}
	return 0, false
}

func extractSortieFaultDetails(spec OpsSpec, ev CorrelationEvidence, combined string, now time.Time) (faultID, personAction string, openDur time.Duration, service, namespace string) {
	if spec.SortieFault != nil {
		faultID = strings.TrimSpace(spec.SortieFault.FaultID)
		personAction = normalizePersonAction(spec.SortieFault.PersonAction)
		service = spec.SortieFault.Service
		namespace = spec.SortieFault.Namespace
		if spec.SortieFault.OpenDuration > 0 {
			openDur = spec.SortieFault.OpenDuration
		} else if !spec.SortieFault.OpenedAt.IsZero() && now.After(spec.SortieFault.OpenedAt) {
			openDur = now.Sub(spec.SortieFault.OpenedAt)
		}
	}
	readLabels := func(labels map[string]string) {
		if faultID == "" {
			faultID = strings.TrimSpace(firstNonEmpty(labels["fault_id"], labels["platform_fault_id"]))
		}
		if personAction == "" {
			personAction = normalizePersonAction(labels["person_action"])
		}
		if openDur == 0 {
			if rawDur := strings.TrimSpace(labels["open_duration"]); rawDur != "" {
				if d, err := time.ParseDuration(rawDur); err == nil && d > 0 {
					openDur = d
				}
			} else if rawSec := strings.TrimSpace(labels["open_seconds"]); rawSec != "" {
				if s, err := strconv.ParseFloat(rawSec, 64); err == nil && s > 0 {
					openDur = time.Duration(s * float64(time.Second))
				}
			} else if rawOpened := strings.TrimSpace(labels["opened_at"]); rawOpened != "" {
				if ts, err := time.Parse(time.RFC3339, rawOpened); err == nil && now.After(ts) {
					openDur = now.Sub(ts)
				}
			}
		}
	}
	if spec.Alert != nil {
		readLabels(spec.Alert.Labels)
		if service == "" {
			service = spec.Alert.Service
		}
		if namespace == "" {
			namespace = spec.Alert.Namespace
		}
		if openDur == 0 && !spec.Alert.FiredAt.IsZero() && now.After(spec.Alert.FiredAt) {
			openDur = now.Sub(spec.Alert.FiredAt)
		}
	}
	for _, a := range ev.Alerts {
		readLabels(a.Labels)
		if service == "" {
			service = a.Service
		}
		if namespace == "" {
			namespace = a.Namespace
		}
		if openDur == 0 && !a.Timestamp.IsZero() && now.After(a.Timestamp) {
			openDur = now.Sub(a.Timestamp)
		}
	}
	if faultID == "" {
		rawText := collectRawDiagnosticText(spec, ev)
		if m := faultIDRE.FindStringSubmatch(rawText); len(m) == 2 {
			faultID = strings.TrimSpace(m[1])
		}
	}
	if openDur == 0 {
		if m := durationMinutesRE.FindStringSubmatch(combined); len(m) == 3 {
			if v, err := strconv.ParseFloat(m[1], 64); err == nil && v > 0 {
				unit := strings.ToLower(m[2])
				switch {
				case strings.HasPrefix(unit, "h"):
					openDur = time.Duration(v * float64(time.Hour))
				case strings.HasPrefix(unit, "m"):
					openDur = time.Duration(v * float64(time.Minute))
				default:
					openDur = time.Duration(v * float64(time.Second))
				}
			}
		}
	}
	return faultID, personAction, openDur, service, namespace
}

func collectRawDiagnosticText(spec OpsSpec, ev CorrelationEvidence) string {
	var parts []string
	if spec.Alert != nil {
		parts = append(parts, spec.Alert.AlertName, spec.Alert.Summary, spec.Alert.Message)
	}
	if spec.SortieFault != nil {
		parts = append(parts, spec.SortieFault.FaultID, spec.SortieFault.Message)
	}
	for _, a := range ev.Alerts {
		parts = append(parts, a.Name, a.Message)
	}
	for _, l := range ev.Logs {
		parts = append(parts, l.Message)
	}
	return strings.Join(parts, " ")
}

func normalizePersonAction(raw string) string {
	s := strings.TrimSpace(raw)
	switch strings.ToLower(s) {
	case "", "none", "false", "null", "n/a", "-":
		return ""
	default:
		return s
	}
}

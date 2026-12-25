package apihttp

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	backendSmolVM     = "smolvm"
	backendK8sSandbox = "k8s-sandbox"
	backendGVisor     = "gvisor"
)

var knownBackends = []string{backendSmolVM, backendK8sSandbox, backendGVisor}

// CapabilityRouting describes the deterministic worker-label placement computed
// for a remote task without any hardcoded hostnames.
type CapabilityRouting struct {
	DeployEnv           string                    `json:"deploy_env"`
	RuntimeClass        string                    `json:"runtime_class"`
	Backend             string                    `json:"backend"`
	PreferredBackend    string                    `json:"preferred_backend"`
	AllowedBackends     []string                  `json:"allowed_backends"`
	ExcludedBackends    []string                  `json:"excluded_backends"`
	Nested              bool                      `json:"nested"`
	RequiresKVM         bool                      `json:"requires_kvm"`
	DesiredWorkerLabels map[string]map[string]any `json:"desired_worker_labels"`
	Labels              map[string]string         `json:"labels"`
	StepRequirements    map[string]any            `json:"step_requirements"`
}

// ComputeCapabilityRouting deterministically maps capability predicates onto
// Hatchet desired_worker_labels without any personal hostnames.
func ComputeCapabilityRouting(
	deployEnv string,
	nested, requiresKVM bool,
	backend, gpu, osName, arch string,
	minCPU, minMemGiB, minDiskGiB *int,
	preferredWorkerID string,
) (CapabilityRouting, error) {
	cleanEnv := strings.TrimSpace(deployEnv)
	if cleanEnv == "" {
		cleanEnv = "prod"
	}
	cleanBackend := strings.ToLower(strings.TrimSpace(backend))
	if cleanBackend != "" && !slices.Contains(knownBackends, cleanBackend) {
		return CapabilityRouting{}, &RemoteTaskError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_backend",
			Message: fmt.Sprintf("backend %q must be one of %s", cleanBackend, strings.Join(knownBackends, ", ")),
		}
	}
	needsSmolVM := nested || requiresKVM
	if needsSmolVM && (cleanBackend == backendK8sSandbox || cleanBackend == backendGVisor) {
		return CapabilityRouting{}, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    "incompatible_capability_routing",
			Message: fmt.Sprintf("nested/KVM tasks cannot target %q; smolvm with KVM is required", cleanBackend),
		}
	}

	desired := map[string]map[string]any{
		"deploy_env":         {"value": cleanEnv, "required": true, "comparator": "EQUAL"},
		"pressure_gate_open": {"value": "true", "required": true, "comparator": "EQUAL"},
	}
	flatLabels := map[string]string{
		"deploy_env":         cleanEnv,
		"pressure_gate_open": "true",
	}
	stepReq := map[string]any{
		"deploy_env": cleanEnv,
		"nested":     nested,
	}

	var (
		runtimeClass     string
		hardBackend      string
		preferredBackend string
		allowedBackends  []string
		excludedBackends []string
	)
	if needsSmolVM {
		runtimeClass = backendSmolVM
		hardBackend = backendSmolVM
		preferredBackend = backendSmolVM
		allowedBackends = []string{backendSmolVM}
		excludedBackends = []string{backendK8sSandbox, backendGVisor}

		desired["backend"] = map[string]any{"value": backendSmolVM, "required": true, "comparator": "EQUAL"}
		desired["kvm"] = map[string]any{"value": "true", "required": true, "comparator": "EQUAL"}
		flatLabels["backend"] = backendSmolVM
		flatLabels["kvm"] = "true"
		if nested {
			desired["nested"] = map[string]any{"value": "true", "required": true, "comparator": "EQUAL"}
			flatLabels["nested"] = "true"
		}
		stepReq["backend"] = backendSmolVM
		reqLabels := make(map[string]string, len(flatLabels))
		maps.Copy(reqLabels, flatLabels)
		stepReq["required_labels"] = reqLabels
	} else {
		runtimeClass = "gvisor_or_smolvm"
		if cleanBackend != "" {
			hardBackend = cleanBackend
			preferredBackend = cleanBackend
			allowedBackends = []string{cleanBackend}
			excludedBackends = make([]string, 0, len(knownBackends)-1)
			for _, b := range knownBackends {
				if b != cleanBackend {
					excludedBackends = append(excludedBackends, b)
				}
			}
			desired["backend"] = map[string]any{"value": cleanBackend, "required": true, "comparator": "EQUAL"}
			flatLabels["backend"] = cleanBackend
			stepReq["backend"] = cleanBackend
		} else {
			preferredBackend = backendK8sSandbox
			allowedBackends = []string{backendK8sSandbox, backendGVisor, backendSmolVM}
			excludedBackends = []string{}
			desired["backend"] = map[string]any{
				"value":      backendK8sSandbox,
				"required":   false,
				"weight":     100,
				"comparator": "EQUAL",
			}
			desired["nested"] = map[string]any{
				"value":      "false",
				"required":   false,
				"weight":     50,
				"comparator": "EQUAL",
			}
			flatLabels["preferred_backend"] = backendK8sSandbox
			flatLabels["nested"] = "false"
		}
	}

	if g := strings.TrimSpace(gpu); g != "" {
		desired["gpu"] = map[string]any{"value": g, "required": true, "comparator": "EQUAL"}
		flatLabels["gpu"] = g
		stepReq["gpu"] = g
	}
	if o := strings.TrimSpace(osName); o != "" {
		desired["os"] = map[string]any{"value": o, "required": true, "comparator": "EQUAL"}
		flatLabels["os"] = o
		stepReq["os"] = o
	}
	if a := strings.TrimSpace(arch); a != "" {
		desired["arch"] = map[string]any{"value": a, "required": true, "comparator": "EQUAL"}
		flatLabels["arch"] = a
		stepReq["arch"] = a
	}
	if minCPU != nil {
		if *minCPU < 0 {
			return CapabilityRouting{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "min_cpu must be >= 0"}
		}
		if *minCPU > 0 {
			desired["cpu"] = map[string]any{"value": *minCPU, "required": true, "comparator": "GREATER_THAN_OR_EQUAL"}
			stepReq["min_cpu"] = *minCPU
		}
	}
	if minMemGiB != nil {
		if *minMemGiB < 0 {
			return CapabilityRouting{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "min_mem_gib must be >= 0"}
		}
		if *minMemGiB > 0 {
			desired["mem_gib"] = map[string]any{"value": *minMemGiB, "required": true, "comparator": "GREATER_THAN_OR_EQUAL"}
			stepReq["min_mem_gib"] = *minMemGiB
		}
	}
	if minDiskGiB != nil {
		if *minDiskGiB < 0 {
			return CapabilityRouting{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "min_disk_gib must be >= 0"}
		}
		if *minDiskGiB > 0 {
			desired["disk_gib"] = map[string]any{"value": *minDiskGiB, "required": true, "comparator": "GREATER_THAN_OR_EQUAL"}
			stepReq["min_disk_gib"] = *minDiskGiB
		}
	}
	if pwid := strings.TrimSpace(preferredWorkerID); pwid != "" {
		desired["worker_id"] = map[string]any{
			"value":      pwid,
			"required":   false,
			"weight":     80,
			"comparator": "EQUAL",
		}
		stepReq["preferred_worker_id"] = pwid
	}

	return CapabilityRouting{
		DeployEnv:           cleanEnv,
		RuntimeClass:        runtimeClass,
		Backend:             hardBackend,
		PreferredBackend:    preferredBackend,
		AllowedBackends:     allowedBackends,
		ExcludedBackends:    excludedBackends,
		Nested:              nested,
		RequiresKVM:         requiresKVM,
		DesiredWorkerLabels: desired,
		Labels:              flatLabels,
		StepRequirements:    stepReq,
	}, nil
}

func routingToMap(r CapabilityRouting) map[string]any {
	return map[string]any{
		"deploy_env":            r.DeployEnv,
		"runtime_class":         r.RuntimeClass,
		"backend":               r.Backend,
		"preferred_backend":     r.PreferredBackend,
		"allowed_backends":      r.AllowedBackends,
		"excluded_backends":     r.ExcludedBackends,
		"nested":                r.Nested,
		"requires_kvm":          r.RequiresKVM,
		"desired_worker_labels": r.DesiredWorkerLabels,
		"labels":                r.Labels,
		"step_requirements":     r.StepRequirements,
	}
}

// ---------------------------------------------------------------------------
// Policy evaluation (fail-closed via pkg/workclass)
// ---------------------------------------------------------------------------

func (s *RemoteTaskService) evaluatePolicy(
	ctx context.Context,
	args map[string]any,
	caller domain.Principal,
) (workclass.WorkClass, []string, bool, error) {
	eval := s.evaluator
	if s.workClassResolver != nil {
		if tid, err := tenantIDFromContext(ctx, s.defaultTenantID); err == nil && !tid.IsEmpty() {
			tenantCat, rerr := s.workClassResolver(ctx, tid)
			if rerr != nil {
				return workclass.WorkClass{}, nil, false, &RemoteTaskError{
					Status:  http.StatusServiceUnavailable,
					Code:    "policy_unavailable",
					Message: s.redactor.Scrub("failed to resolve tenant workclass catalog: " + rerr.Error()),
				}
			}
			if tenantCat != nil {
				eval = workclass.NewPolicyEvaluator(tenantCat)
			}
		}
	}
	if eval == nil || eval.Catalog() == nil {
		msg := "workclasses.json policy catalog is not loaded; refusing dispatch fail-closed"
		if s.catalogErr != "" {
			msg += " (" + s.catalogErr + ")"
		}
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    "policy_unavailable",
			Message: msg,
		}
	}

	wcID := firstNonEmpty(stringArg(args, "workclass"), stringArg(args, "work_class"))
	if wcID == "" {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_request",
			Message: "workclass is required",
		}
	}
	wc, ok := eval.Catalog().Get(wcID)
	if !ok {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonUnknownWorkClass),
			Message: fmt.Sprintf("unknown workclass %q", wcID),
		}
	}

	if wc.Gates.PreExecute == workclass.GateDeny {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonGateDenied),
			Message: fmt.Sprintf("workclass %q: pre_execute gate is set to deny", wc.ID),
		}
	}

	signedApproved := false
	if s.signedVerifier != nil {
		verified, err := s.signedVerifier(ctx, args, caller)
		if err != nil {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusForbidden,
				Code:    "signed_approval_verification_failed",
				Message: s.redactor.Scrub("signed approval verification failed fail-closed: " + err.Error()),
			}
		}
		signedApproved = verified
	}

	if (wc.ID == workclass.PresetArchBoundary || wc.Gates.PreExecute == workclass.GateSignedApproval) && !signedApproved {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonSignedApprovalReq),
			Message: fmt.Sprintf("workclass %q requires server-verified signed human approval", wc.ID),
		}
	}
	if wc.Gates.PreExecute == workclass.GateHumanApproval && !signedApproved && !caller.HasRole(domain.RoleApprover) {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonApprovalRequired),
			Message: fmt.Sprintf("workclass %q requires human approver authorization", wc.ID),
		}
	}

	repo := firstNonEmpty(stringArg(args, "repo"), stringArg(args, "repository"))
	if trigger := stringArg(args, "trigger"); trigger != "" {
		dec := eval.CheckTrigger(workclass.TriggerRequest{
			WorkClassID: wc.ID,
			Trigger:     workclass.Trigger(trigger),
			Repo:        repo,
		})
		if !dec.Allowed {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusForbidden,
				Code:    string(dec.Reason),
				Message: dec.Message,
				Reason:  string(dec.Reason),
			}
		}
	}

	if len(wc.Scope.Repos) > 0 && !workclass.RepoAllowed(repo, wc.Scope.Repos) {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonRepoOutOfScope),
			Message: fmt.Sprintf("workclass %q: repository %q is outside scope.repos", wc.ID, repo),
		}
	}

	rawPaths, err := extractStringSliceArg(args, "target_paths", "paths")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	entries := make([]workclass.DiffEntry, 0, len(rawPaths))
	for _, p := range rawPaths {
		entries = append(entries, workclass.DiffEntry{Path: p})
	}
	if len(entries) > 0 {
		pathDec := eval.CheckPaths(workclass.PathCheckRequest{
			WorkClassID:                wc.ID,
			Repo:                       repo,
			Entries:                    entries,
			ArchBoundarySignedApproval: wc.ID == workclass.PresetArchBoundary && signedApproved,
		})
		if !pathDec.Allowed {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:     http.StatusForbidden,
				Code:       string(pathDec.Reason),
				Message:    pathDec.Message,
				Reason:     string(pathDec.Reason),
				Violations: pathDec.Violations,
			}
		}
	}

	canonicalPaths := make([]string, 0, len(rawPaths))
	for _, p := range rawPaths {
		canon, err := workclass.CanonicalizePath(p)
		if err != nil {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusForbidden,
				Code:    string(workclass.ReasonMalformedPath),
				Message: err.Error(),
			}
		}
		canonicalPaths = append(canonicalPaths, canon)
	}

	estimatedUSD, err := parseNonNegFloat(args, "estimated_usd")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	maxUSD, err := parseNonNegFloat(args, "max_usd")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	effectiveUSD := max(estimatedUSD, maxUSD)

	wallSecs, err := parseNonNegFloat(args, "max_wall_clock_seconds")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	if rawWall := stringArg(args, "max_wall_clock"); rawWall != "" {
		dur, err := time.ParseDuration(rawWall)
		if err != nil || dur < 0 {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusBadRequest,
				Code:    "invalid_request",
				Message: fmt.Sprintf("invalid max_wall_clock duration %q", rawWall),
			}
		}
		wallSecs = max(wallSecs, dur.Seconds())
	}
	if wallSecs > wc.Budget.MaxWallClock.Duration().Seconds() {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonWallClockExceeded),
			Message: fmt.Sprintf("workclass %q: requested wall clock %gs exceeds budget.max_wall_clock %s", wc.ID, wallSecs, wc.Budget.MaxWallClock.Duration()),
		}
	}

	spawnDepth, err := parseNonNegInt(args, "spawn_depth")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	maxRetries, err := parseNonNegInt(args, "max_retries")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	if maxRetries > wc.Budget.MaxRetries {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonRetriesExceeded),
			Message: fmt.Sprintf("workclass %q: max_retries %d exceeds budget.max_retries %d", wc.ID, maxRetries, wc.Budget.MaxRetries),
		}
	}

	activeCount, err := s.countActiveTasksForWorkClass(ctx, wc.ID)
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}

	spawnDec := s.evaluator.CheckSpawn(workclass.SpawnRequest{
		WorkClassID:  wc.ID,
		ActiveRuns:   activeCount,
		SpawnDepth:   spawnDepth,
		EstimatedUSD: effectiveUSD,
		Repo:         repo,
	})
	if !spawnDec.Allowed {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(spawnDec.Reason),
			Message: spawnDec.Message,
			Reason:  string(spawnDec.Reason),
		}
	}

	return wc, canonicalPaths, signedApproved, nil
}

func (s *RemoteTaskService) countActiveTasksForWorkClass(ctx context.Context, wcID string) (int, error) {
	tenantID, err := tenantIDFromContext(ctx, s.defaultTenantID)
	if err != nil {
		return 0, err
	}
	var rows []domain.Workstream
	err = s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{})
		return listErr
	})
	if err != nil {
		return 0, err
	}
	count := 0
	for _, row := range rows {
		if !isRemoteTaskMetadata(row.Metadata) {
			continue
		}
		if stringMeta(row.Metadata, "workclass_id") == wcID && !domain.IsTerminalWorkstreamStatus(row.Status) {
			count++
		}
	}
	return count, nil
}

// ---------------------------------------------------------------------------
// Typed argument parsers for routing and WorkClass admission
// ---------------------------------------------------------------------------

func parseBoolArg(args map[string]any, key string, fallback bool) (bool, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return fallback, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a boolean"}
	}
	return b, nil
}

func parseNonNegFloat(args map[string]any, key string) (float64, error) {
	v, ok := args[key]
	if !ok || v == nil || v == "" {
		return 0, nil
	}
	if _, isBool := v.(bool); isBool {
		return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a number"}
	}
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case int:
		f = float64(x)
	case int64:
		f = float64(x)
	case json.Number:
		parsed, err := x.Float64()
		if err != nil {
			return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a number"}
		}
		f = parsed
	default:
		return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a number"}
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be finite and >= 0"}
	}
	return f, nil
}

func parseNonNegInt(args map[string]any, key string) (int, error) {
	p, err := parseOptionalNonNegInt(args, key)
	if err != nil || p == nil {
		return 0, err
	}
	return *p, nil
}

func parseOptionalNonNegInt(args map[string]any, key string) (*int, error) {
	v, ok := args[key]
	if !ok || v == nil || v == "" {
		return nil, nil
	}
	if _, isBool := v.(bool); isBool {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
	}
	var n int
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Trunc(x) != x {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
		}
		n = int(x)
	case int:
		n = x
	case int64:
		n = int(x)
	case json.Number:
		parsed, err := x.Int64()
		if err != nil {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
		}
		n = int(parsed)
	default:
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
	}
	if n < 0 {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be >= 0"}
	}
	return &n, nil
}

func extractStringSliceArg(args map[string]any, primary, fallback string) ([]string, error) {
	raw, ok := args[primary]
	if !ok || raw == nil {
		raw, ok = args[fallback]
		if !ok || raw == nil {
			return nil, nil
		}
	}
	switch arr := raw.(type) {
	case []string:
		return slices.Clone(arr), nil
	case []any:
		out := make([]string, 0, len(arr))
		for _, elem := range arr {
			s, ok := elem.(string)
			if !ok {
				return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: primary + " elements must be strings"}
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: primary + " must be a list of relative file paths"}
	}
}

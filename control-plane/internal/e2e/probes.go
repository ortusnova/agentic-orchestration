package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// Canonical probe IDs bound by e2e/flows.yaml.
	ProbeAuthDexPKCESPAAndRBAC                = "probe.auth.dex_pkce_spa_and_rbac"
	ProbeAuthCLIDeviceLogin                   = "probe.auth.cli_device_login"
	ProbeWorkstreamGoalApproveEngPR           = "probe.workstream.goal_approve_engineering_pr"
	ProbeWorkstreamResearchSpikeHydrate       = "probe.workstream.research_spike_hydration"
	ProbeInteractiveACPSessionAndProxy        = "probe.interactive.acp_session_and_proxy"
	ProbeInteractiveProviderFallback          = "probe.interactive.provider_fallback"
	ProbeEgressProviderFailover429            = "probe.egress.provider_failover_429"
	ProbeMCPStdioDispatchAndROSecurity        = "probe.mcp.stdio_dispatch_and_readonly_security"
	ProbeHITLEscalationSSEBudget              = "probe.hitl.escalation_sse_and_budget_override"
	ProbeStewardEventIntakeOpsTriage          = "probe.steward.event_intake_and_ops_triage"
	ProbeStewardPlannerSpecReleaseRuns        = "probe.steward.planner_spec_release_runs"
	ProbeContextOrgContextEmbeddings          = "probe.context.org_context_embeddings"
	ProbeWorkclassGovernedBoundaryAndUpstream = "probe.workclass.governed_boundary_and_upstream"
	ProbeAOGoalStoryLifecycleAndCommands      = "probe.ao.goal_story_lifecycle_and_commands"
	ProbePlanningProjectsGraphSyncAndSpecPRs  = "probe.planning.projects_graph_sync_and_spec_prs"
	ProbeAuthProviderCustodyAndModels         = "probe.auth.provider_custody_and_models"
	ProbeRuntimeRemoteTaskCancelSessionGrant  = "probe.runtime.remote_task_cancel_and_session_grant"
	ProbeRuntimeTokensAndFilespolicySecurity  = "probe.runtime.tokens_and_filespolicy_security"
	ProbeCIRehearsalTriggerAndFailClosed      = "probe.ci.rehearsal_trigger_and_fail_closed"
	ProbeStewardOpsRepairRun                  = "probe.steward.ops_repair_run"
	ProbeRuntimeSessionReaperAndAuthModes     = "probe.runtime.session_reaper_and_auth_modes"
	ProbeCatalogFlowsProjectsAndMetering      = "probe.catalog.flows_projects_and_metering"
	ProbeMultitenantCrossTenantIsolation      = "probe.multitenant.cross_tenant_isolation"
	ProbeSandboxNetworkEgressIsolation        = "probe.sandbox.network_egress_isolation"
	ProbeObservabilityCorrelatedOTLPRelay     = "probe.observability.correlated_otlp_relay"
	ProbeGovernanceAuditImmutabilityAndRBAC   = "probe.governance.audit_immutability_and_approver_rbac"

	DefaultControlURL    = "http://ao.localhost:8793"
	DefaultOIDCIssuer    = "http://dex.localhost:5556/dex"
	DefaultFakeLLMURL    = "http://fake-llm.localhost:8090"
	DefaultFakeGitURL    = "http://fake-git.localhost:8091"
	DefaultOrgContextURL = "http://org-context.localhost:8092"

	DefaultOperatorEmail        = "operator@example.local"
	DefaultOperatorPassword     = "dev-password"
	DefaultPlannerEmail         = "planner@example.local"
	DefaultPlannerPassword      = "dev-password"
	DefaultApproverEmail        = "approver@example.local"
	DefaultApproverPassword     = "dev-password"
	DefaultTenantBApproverEmail = "approver-b@example.local"
	DefaultTenantBOperatorEmail = "operator-b@example.local"

	DefaultTargetRepo     = "demo/sample-app"
	DefaultFaultModel     = "fault-primary"
	DefaultSessionProfile = "standard"
)

// AORunner invokes an `ao` CLI subcommand in-process or via subprocess.
type AORunner func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, env map[string]string) int

// ProbeResult carries human-readable detail and structured artifacts from a
// successful behavioral probe run.
type ProbeResult struct {
	Detail    string
	Artifacts map[string]any
}

// ProbeFunc executes one behavioral E2E probe against the target deployment.
type ProbeFunc func(ctx context.Context, r *Runner, flow FlowSpec) (ProbeResult, error)

// Config configures the portable AO E2E runner.
type Config struct {
	Env                     string
	DeployEnv               string
	FlowsPath               string
	Overlays                []string
	AuthMode                string // "oidc" or "bearer"
	ControlURL              string
	EgressURL               string
	ACPURL                  string
	HatchetURL              string
	HatchetTenant           string
	HatchetTokenFile        string
	OIDCIssuer              string
	OIDCClientID            string
	OIDCDeviceClientID      string
	FakeLLMURL              string
	FakeGitURL              string
	OrgContextURL           string
	Kubeconfig              string
	TargetRepo              string
	FaultModel              string
	SessionProfile          string
	OperatorTokenFile       string
	ApproverTokenFile       string
	ControlTokenFile        string
	EventIntakeTokenFile    string
	OperatorEmail           string
	OperatorPassword        string
	PlannerEmail            string
	PlannerPassword         string
	ApproverEmail           string
	ApproverPassword        string
	TenantBApproverEmail    string
	TenantBApproverPassword string
	TenantBOperatorEmail    string
	TenantBOperatorPassword string
	AllowExternalProbes     bool
	AllowDummyLLMKey        bool
	AllowOfflineForge       bool
	ExternalResultsPath     string
	Filter                  string
	JSONOutput              bool
	EnforceRatchet          bool
	Timeout                 time.Duration
	ProbeTimeout            time.Duration
	HTTPClient              *http.Client
	RunAO                   AORunner
	AOBinary                string
	Stdout                  io.Writer
	Stderr                  io.Writer
}

// Runner executes canonical and overlay E2E probes and scores coverage.
type Runner struct {
	cfg     Config
	runID   string
	client  *http.Client
	probes  map[string]ProbeFunc
	secrets []string

	operatorToken    string
	approverToken    string
	controlToken     string
	eventIntakeToken string
	hatchetToken     string

	capSet map[string]struct{}

	authMu     sync.Mutex
	actorCache map[string]*ActorAuth
}

// DefaultProbeRegistry returns all built-in AO behavioral E2E probes.
func DefaultProbeRegistry() map[string]ProbeFunc {
	return map[string]ProbeFunc{
		ProbeAuthDexPKCESPAAndRBAC:                probeAuthDexPKCESPAAndRBAC,
		ProbeAuthCLIDeviceLogin:                   probeAuthCLIDeviceLogin,
		ProbeWorkstreamGoalApproveEngPR:           probeWorkstreamGoalApproveEngineeringPR,
		ProbeWorkstreamResearchSpikeHydrate:       probeWorkstreamResearchSpikeHydration,
		ProbeInteractiveACPSessionAndProxy:        probeInteractiveACPSessionAndProxy,
		ProbeInteractiveProviderFallback:          probeInteractiveProviderFallback,
		ProbeEgressProviderFailover429:            probeEgressProviderFailover429,
		ProbeMCPStdioDispatchAndROSecurity:        probeMCPStdioDispatchAndReadonlySecurity,
		ProbeHITLEscalationSSEBudget:              probeHITLEscalationSSEAndBudgetOverride,
		ProbeStewardEventIntakeOpsTriage:          probeStewardEventIntakeAndOpsTriage,
		ProbeStewardPlannerSpecReleaseRuns:        probeStewardPlannerSpecReleaseRuns,
		ProbeContextOrgContextEmbeddings:          probeContextOrgContextEmbeddings,
		ProbeWorkclassGovernedBoundaryAndUpstream: probeWorkclassGovernedBoundaryAndUpstream,
		ProbeAOGoalStoryLifecycleAndCommands:      probeAOGoalStoryLifecycleAndCommands,
		ProbePlanningProjectsGraphSyncAndSpecPRs:  probePlanningProjectsGraphSyncAndSpecPRs,
		ProbeAuthProviderCustodyAndModels:         probeAuthProviderCustodyAndModels,
		ProbeRuntimeRemoteTaskCancelSessionGrant:  probeRuntimeRemoteTaskCancelAndSessionGrant,
		ProbeRuntimeTokensAndFilespolicySecurity:  probeRuntimeTokensAndFilespolicySecurity,
		ProbeCIRehearsalTriggerAndFailClosed:      probeCIRehearsalTriggerAndFailClosed,
		ProbeStewardOpsRepairRun:                  probeStewardOpsRepairRun,
		ProbeRuntimeSessionReaperAndAuthModes:     probeRuntimeSessionReaperAndAuthModes,
		ProbeCatalogFlowsProjectsAndMetering:      probeCatalogFlowsProjectsAndMetering,
		ProbeMultitenantCrossTenantIsolation:      probeMultitenantCrossTenantIsolation,
		ProbeSandboxNetworkEgressIsolation:        probeSandboxNetworkEgressIsolation,
		ProbeObservabilityCorrelatedOTLPRelay:     probeObservabilityCorrelatedOTLPRelay,
		ProbeGovernanceAuditImmutabilityAndRBAC:   probeGovernanceAuditImmutabilityAndApproverRBAC,
	}
}

// NewRunner validates cfg, loads configured token files, and constructs a Runner.
func NewRunner(cfg Config) (*Runner, error) {
	if strings.TrimSpace(cfg.Env) == "" {
		cfg.Env = "local"
	}
	if strings.TrimSpace(cfg.DeployEnv) == "" {
		cfg.DeployEnv = firstNonEmptyStr(os.Getenv("AO_E2E_DEPLOY_ENV"), "dev")
	}
	if strings.TrimSpace(cfg.ControlURL) == "" {
		cfg.ControlURL = DefaultControlURL
	}
	cfg.ControlURL = strings.TrimRight(strings.TrimSpace(cfg.ControlURL), "/")
	cfg.EgressURL = strings.TrimRight(strings.TrimSpace(cfg.EgressURL), "/")
	cfg.ACPURL = strings.TrimRight(strings.TrimSpace(cfg.ACPURL), "/")
	cfg.HatchetURL = strings.TrimRight(strings.TrimSpace(cfg.HatchetURL), "/")
	cfg.OrgContextURL = strings.TrimRight(strings.TrimSpace(cfg.OrgContextURL), "/")

	if strings.TrimSpace(cfg.OIDCIssuer) == "" {
		cfg.OIDCIssuer = DefaultOIDCIssuer
	}
	cfg.OIDCIssuer = strings.TrimRight(strings.TrimSpace(cfg.OIDCIssuer), "/")

	if strings.TrimSpace(cfg.FakeLLMURL) == "" {
		cfg.FakeLLMURL = DefaultFakeLLMURL
	}
	cfg.FakeLLMURL = strings.TrimRight(strings.TrimSpace(cfg.FakeLLMURL), "/")

	if strings.TrimSpace(cfg.FakeGitURL) == "" {
		cfg.FakeGitURL = DefaultFakeGitURL
	}
	cfg.FakeGitURL = strings.TrimRight(strings.TrimSpace(cfg.FakeGitURL), "/")

	if strings.TrimSpace(cfg.TargetRepo) == "" {
		cfg.TargetRepo = DefaultTargetRepo
	}
	if strings.TrimSpace(cfg.FaultModel) == "" {
		cfg.FaultModel = DefaultFaultModel
	}
	if strings.TrimSpace(cfg.SessionProfile) == "" {
		cfg.SessionProfile = firstNonEmptyStr(os.Getenv("AO_E2E_SESSION_PROFILE"), DefaultSessionProfile)
	}
	if strings.TrimSpace(cfg.OperatorEmail) == "" {
		cfg.OperatorEmail = firstNonEmptyStr(os.Getenv("AO_E2E_OPERATOR_EMAIL"), DefaultOperatorEmail)
	}
	if strings.TrimSpace(cfg.OperatorPassword) == "" {
		cfg.OperatorPassword = firstNonEmptyStr(os.Getenv("AO_E2E_OPERATOR_PASSWORD"), DefaultOperatorPassword)
	}
	if strings.TrimSpace(cfg.PlannerEmail) == "" {
		cfg.PlannerEmail = firstNonEmptyStr(os.Getenv("AO_E2E_PLANNER_EMAIL"), DefaultPlannerEmail)
	}
	if strings.TrimSpace(cfg.PlannerPassword) == "" {
		cfg.PlannerPassword = firstNonEmptyStr(os.Getenv("AO_E2E_PLANNER_PASSWORD"), DefaultPlannerPassword)
	}
	if strings.TrimSpace(cfg.ApproverEmail) == "" {
		cfg.ApproverEmail = firstNonEmptyStr(os.Getenv("AO_E2E_APPROVER_EMAIL"), DefaultApproverEmail)
	}
	if strings.TrimSpace(cfg.ApproverPassword) == "" {
		cfg.ApproverPassword = firstNonEmptyStr(os.Getenv("AO_E2E_APPROVER_PASSWORD"), DefaultApproverPassword)
	}
	if strings.TrimSpace(cfg.TenantBApproverEmail) == "" {
		cfg.TenantBApproverEmail = firstNonEmptyStr(os.Getenv("AO_E2E_TENANT_B_APPROVER_EMAIL"), DefaultTenantBApproverEmail)
	}
	if strings.TrimSpace(cfg.TenantBApproverPassword) == "" {
		cfg.TenantBApproverPassword = firstNonEmptyStr(os.Getenv("AO_E2E_TENANT_B_APPROVER_PASSWORD"), DefaultApproverPassword)
	}
	if strings.TrimSpace(cfg.TenantBOperatorEmail) == "" {
		cfg.TenantBOperatorEmail = firstNonEmptyStr(os.Getenv("AO_E2E_TENANT_B_OPERATOR_EMAIL"), DefaultTenantBOperatorEmail)
	}
	if strings.TrimSpace(cfg.TenantBOperatorPassword) == "" {
		cfg.TenantBOperatorPassword = firstNonEmptyStr(os.Getenv("AO_E2E_TENANT_B_OPERATOR_PASSWORD"), DefaultOperatorPassword)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Minute
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 2 * time.Minute
	}
	if cfg.Stdout == nil {
		cfg.Stdout = io.Discard
	}
	if cfg.Stderr == nil {
		cfg.Stderr = io.Discard
	}

	opTok, err := readOptionalTokenFile(cfg.OperatorTokenFile)
	if err != nil {
		return nil, fmt.Errorf("read --operator-token-file: %w", err)
	}
	appTok, err := readOptionalTokenFile(cfg.ApproverTokenFile)
	if err != nil {
		return nil, fmt.Errorf("read --approver-token-file: %w", err)
	}
	ctrlTok, err := readOptionalTokenFile(cfg.ControlTokenFile)
	if err != nil {
		return nil, fmt.Errorf("read --control-token-file: %w", err)
	}
	intakeTok, err := readOptionalTokenFile(cfg.EventIntakeTokenFile)
	if err != nil {
		return nil, fmt.Errorf("read --event-intake-token-file: %w", err)
	}
	hatTok, err := readOptionalTokenFile(cfg.HatchetTokenFile)
	if err != nil {
		return nil, fmt.Errorf("read --hatchet-token-file: %w", err)
	}

	authMode := strings.ToLower(strings.TrimSpace(cfg.AuthMode))
	if authMode == "" {
		if opTok != "" || appTok != "" {
			authMode = "bearer"
		} else {
			authMode = "oidc"
		}
	}
	if authMode != "oidc" && authMode != "bearer" {
		return nil, fmt.Errorf("invalid --auth-mode %q: expected oidc or bearer", cfg.AuthMode)
	}
	cfg.AuthMode = authMode

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}

	var runBytes [4]byte
	if _, err := rand.Read(runBytes[:]); err != nil {
		return nil, fmt.Errorf("generate run id: %w", err)
	}

	var secrets []string
	for _, s := range []string{opTok, appTok, ctrlTok, intakeTok, hatTok, cfg.OperatorPassword, cfg.PlannerPassword, cfg.ApproverPassword, cfg.TenantBApproverPassword, cfg.TenantBOperatorPassword} {
		if strings.TrimSpace(s) != "" {
			secrets = append(secrets, s)
		}
	}

	return &Runner{
		cfg:              cfg,
		runID:            "e2e-" + hex.EncodeToString(runBytes[:]),
		client:           hc,
		probes:           DefaultProbeRegistry(),
		secrets:          secrets,
		operatorToken:    opTok,
		approverToken:    appTok,
		controlToken:     ctrlTok,
		eventIntakeToken: intakeTok,
		hatchetToken:     hatTok,
		capSet:           map[string]struct{}{},
		actorCache:       map[string]*ActorAuth{},
	}, nil
}

// RegisterProbe registers or overrides a probe handler by ID (useful for tests).
func (r *Runner) RegisterProbe(id string, fn ProbeFunc) {
	if r.probes == nil {
		r.probes = map[string]ProbeFunc{}
	}
	r.probes[id] = fn
}

// RunID returns the unique run-scoped prefix assigned to this execution.
func (r *Runner) RunID() string { return r.runID }

// HasCapability reports whether capability is statically declared in the active
// target profile.
func (r *Runner) HasCapability(capability string) bool {
	_, ok := r.capSet[capability]
	return ok
}

// Run loads the flow registry and overlays, executes all applicable behavioral
// probes, merges external results, and returns the evaluated CoverageReport.
func (r *Runner) Run(ctx context.Context) (*CoverageReport, error) {
	flowsPath, err := DiscoverFlowsPath(r.cfg.FlowsPath, "")
	if err != nil {
		return nil, err
	}
	reg, err := LoadRegistry(flowsPath, r.cfg.Overlays)
	if err != nil {
		return nil, err
	}
	_, caps, _, err := reg.ResolveProfile(r.cfg.Env)
	if err != nil {
		return nil, err
	}
	r.capSet = make(map[string]struct{}, len(caps))
	for _, c := range caps {
		r.capSet[c] = struct{}{}
	}

	outcomes := map[string]ProbeOutcome{}
	if strings.TrimSpace(r.cfg.ExternalResultsPath) != "" {
		ext, err := LoadExternalResults(r.cfg.ExternalResultsPath)
		if err != nil {
			return nil, err
		}
		maps.Copy(outcomes, ext)
	}

	runCtx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()

	filter := strings.ToLower(strings.TrimSpace(r.cfg.Filter))
	applicable, err := reg.ApplicableFlows(r.cfg.Env)
	if err != nil {
		return nil, err
	}

	for _, flow := range applicable {
		if flow.Tier != TierBehavioralE2E {
			continue
		}
		if filter != "" &&
			!strings.Contains(strings.ToLower(flow.ID), filter) &&
			!strings.Contains(strings.ToLower(flow.Probe), filter) {
			continue
		}

		// If an external outcome was already provided for a probe not registered
		// in Go, preserve the external outcome cleanly.
		probeFn, registered := r.probes[flow.Probe]
		if !registered {
			if _, hasExt := lookupOutcome(outcomes, flow); hasExt {
				continue
			}
			if r.cfg.AllowExternalProbes {
				outcomes[flow.Probe] = ProbeOutcome{
					Probe:    flow.Probe,
					FlowID:   flow.ID,
					Status:   OutcomeDeferred,
					External: true,
					Detail:   "deferred to external probe harness (--allow-external-probes)",
				}
				continue
			}
			outcomes[flow.Probe] = ProbeOutcome{
				Probe:  flow.Probe,
				FlowID: flow.ID,
				Status: OutcomeFail,
				Error:  fmt.Sprintf("probe %q is not registered (pass --allow-external-probes or --external-results)", flow.Probe),
			}
			continue
		}

		pCtx, pCancel := context.WithTimeout(runCtx, r.cfg.ProbeTimeout)
		start := time.Now()
		res, pErr := probeFn(pCtx, r, flow)
		dur := time.Since(start).Milliseconds()
		pCancel()

		if pErr != nil {
			outcomes[flow.Probe] = ProbeOutcome{
				Probe:      flow.Probe,
				FlowID:     flow.ID,
				Status:     OutcomeFail,
				DurationMS: dur,
				Detail:     r.redact(res.Detail),
				Error:      r.redact(pErr.Error()),
				Artifacts:  res.Artifacts,
			}
			continue
		}
		outcomes[flow.Probe] = ProbeOutcome{
			Probe:      flow.Probe,
			FlowID:     flow.ID,
			Status:     OutcomePass,
			DurationMS: dur,
			Detail:     r.redact(res.Detail),
			Artifacts:  res.Artifacts,
		}
	}

	return EvaluateCoverage(reg, r.cfg.Env, outcomes, r.cfg.EnforceRatchet)
}

func (r *Runner) redact(text string) string {
	out := text
	r.authMu.Lock()
	extra := make([]string, 0, len(r.actorCache)*2)
	for _, a := range r.actorCache {
		if a.Cookie != "" {
			extra = append(extra, a.Cookie)
		}
		if a.BearerToken != "" {
			extra = append(extra, a.BearerToken)
		}
	}
	r.authMu.Unlock()
	for _, s := range r.secrets {
		if len(s) >= 4 {
			out = strings.ReplaceAll(out, s, "<redacted>")
		}
	}
	for _, s := range extra {
		if len(s) >= 4 {
			out = strings.ReplaceAll(out, s, "<redacted>")
		}
	}
	return out
}

func (r *Runner) runAO(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if r.cfg.RunAO != nil {
		return r.cfg.RunAO(ctx, args, stdin, stdout, stderr, nil)
	}
	bin := strings.TrimSpace(r.cfg.AOBinary)
	if bin == "" {
		if exe, err := os.Executable(); err == nil && strings.HasSuffix(filepath.Base(exe), "ao") {
			bin = exe
		} else {
			bin = "ao"
		}
	}
	cmd := exec.CommandContext(ctx, bin, args...) // #nosec G204 -- invoking ao operator CLI binary
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.Env = os.Environ()
	if err := cmd.Run(); err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return exitErr.ExitCode()
		}
		if stderr != nil {
			_, _ = fmt.Fprintf(stderr, "exec %s: %v\n", bin, err)
		}
		return 1
	}
	return 0
}

func isRetryableTransportError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.HasSuffix(msg, ": eof")
}

func (r *Runner) doRaw(
	ctx context.Context,
	method string,
	targetURL string,
	headers map[string]string,
	body []byte,
) (int, http.Header, []byte, error) {
	maxAttempts := 1
	if method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions {
		maxAttempts = 3
	}
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		// #nosec G107 -- targetURL comes from operator-configured E2E service endpoints
		req, err := http.NewRequestWithContext(ctx, method, targetURL, reader)
		if err != nil {
			return 0, nil, nil, err
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := r.client.Do(req) // #nosec G704 -- operator-configured E2E endpoint
		if err != nil {
			lastErr = err
			if attempt+1 < maxAttempts && isRetryableTransportError(err) {
				backoff := time.Duration(attempt+1) * 500 * time.Millisecond
				select {
				case <-ctx.Done():
					return 0, nil, nil, ctx.Err()
				case <-time.After(backoff):
					continue
				}
			}
			return 0, nil, nil, err
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			if attempt+1 < maxAttempts && isRetryableTransportError(readErr) {
				backoff := time.Duration(attempt+1) * 500 * time.Millisecond
				select {
				case <-ctx.Done():
					return 0, nil, nil, ctx.Err()
				case <-time.After(backoff):
					continue
				}
			}
			return resp.StatusCode, resp.Header.Clone(), nil, readErr
		}
		return resp.StatusCode, resp.Header.Clone(), raw, nil
	}
	return 0, nil, nil, lastErr
}

// cleanupJSON performs a best-effort teardown HTTP request with a bounded 10s
// timeout derived from parentCtx so defer cleanups still run when a probe's
// context is canceled or times out.
func (r *Runner) cleanupJSON(
	parentCtx context.Context,
	method string,
	targetURL string,
	actor *ActorAuth,
	payload any,
) {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), 10*time.Second)
	defer cancel()
	_, _, _, _ = r.doJSON(cleanCtx, method, targetURL, actor, nil, payload)
}

func (r *Runner) doJSON(
	ctx context.Context,
	method string,
	targetURL string,
	actor *ActorAuth,
	extraHeaders map[string]string,
	payload any,
) (int, map[string]any, []byte, error) {
	var body []byte
	if payload != nil {
		var err error
		body, err = json.Marshal(payload)
		if err != nil {
			return 0, nil, nil, err
		}
	}
	hdrs := map[string]string{
		"Accept": "application/json",
	}
	if payload != nil {
		hdrs["Content-Type"] = "application/json"
	}
	if actor != nil {
		actor.applyHeaders(hdrs, method)
	}
	maps.Copy(hdrs, extraHeaders)

	status, _, raw, err := r.doRaw(ctx, method, targetURL, hdrs, body)
	if err != nil {
		return 0, nil, nil, err
	}
	var parsed map[string]any
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &parsed); err != nil {
			var arr any
			if json.Unmarshal(raw, &arr) == nil {
				parsed = map[string]any{"data": arr}
			}
		}
	}
	if parsed == nil {
		parsed = map[string]any{}
	}
	return status, parsed, raw, nil
}

func (r *Runner) fakeLLMRequests(ctx context.Context) ([]map[string]any, error) {
	status, doc, raw, err := r.doJSON(ctx, http.MethodGet, r.cfg.FakeLLMURL+"/__admin/requests", nil, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("query fake-llm /__admin/requests: %w", err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("fake-llm /__admin/requests returned HTTP %d: %s", status, truncateStr(string(raw), 200))
	}
	if list := toMapList(doc["requests"]); list != nil {
		return list, nil
	}
	if list := toMapList(doc["data"]); list != nil {
		return list, nil
	}
	return []map[string]any{}, nil
}

func (r *Runner) usageSnapshot(ctx context.Context, actor *ActorAuth) (requests int64, totalTokens int64, err error) {
	var outBuf, errBuf bytes.Buffer
	args := []string{"usage", "--url", r.cfg.ControlURL, "--json"}
	args = append(args, actor.aoAuthArgs()...)
	code := r.runAO(ctx, args, strings.NewReader(""), &outBuf, &errBuf)
	if code == 0 && len(bytes.TrimSpace(outBuf.Bytes())) > 0 {
		var doc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &doc) == nil {
			reqs, toks := extractUsageTotals(doc)
			return reqs, toks, nil
		}
	}
	// Fallback to direct HTTP GET /api/egress/usage when ao CLI invocation isn't available.
	status, doc, raw, httpErr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/egress/usage", actor, nil, nil)
	if httpErr != nil {
		return 0, 0, fmt.Errorf("query usage: %w", httpErr)
	}
	if status != http.StatusOK {
		return 0, 0, fmt.Errorf("GET /api/egress/usage returned HTTP %d: %s", status, truncateStr(string(raw), 200))
	}
	reqs, toks := extractUsageTotals(doc)
	return reqs, toks, nil
}

func extractUsageTotals(doc map[string]any) (requests int64, totalTokens int64) {
	if doc == nil {
		return 0, 0
	}
	accumulate := func(m map[string]any) {
		if m == nil {
			return
		}
		requests += asInt64(m["requests"])
		tok := asInt64(m["total_tokens"])
		if tok == 0 {
			tok = asInt64(m["input_tokens"]) + asInt64(m["output_tokens"])
		}
		totalTokens += tok
	}
	if totals, ok := doc["totals"].(map[string]any); ok {
		accumulate(totals)
	}
	if requests > 0 || totalTokens > 0 {
		return requests, totalTokens
	}
	for _, key := range []string{"jobs", "workstreams", "subjects", "by_job", "by_workstream"} {
		switch v := doc[key].(type) {
		case map[string]any:
			for _, entry := range v {
				if m, ok := entry.(map[string]any); ok {
					accumulate(m)
				}
			}
		case []any:
			for _, entry := range v {
				if m, ok := entry.(map[string]any); ok {
					accumulate(m)
				}
			}
		}
	}
	if requests == 0 && totalTokens == 0 {
		accumulate(doc)
	}
	return requests, totalTokens
}

func pollUntil(ctx context.Context, interval time.Duration, check func(context.Context) (bool, error)) error {
	if interval <= 0 {
		interval = time.Second
	}
	for {
		done, err := check(ctx)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		t := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func readOptionalTokenFile(path string) (string, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return "", nil
	}
	raw, err := os.ReadFile(filepath.Clean(trimmed)) // #nosec G304 -- operator-supplied token file path
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", fmt.Errorf("token file %q is empty", trimmed)
	}
	return tok, nil
}

// FormatReportTable renders a concise human-readable per-priority and per-flow
// E2E coverage report.
func FormatReportTable(rep *CoverageReport) string {
	if rep == nil {
		return "No E2E coverage report available.\n"
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "AO E2E Coverage Report (env=%s profile=%s)\n", rep.Env, rep.Profile)
	fmt.Fprintf(&sb, "Capabilities: [%s]\n\n", strings.Join(rep.Capabilities, ", "))

	sb.WriteString("Priority Summary:\n")
	sb.WriteString("  PRIORITY  APPLICABLE  COVERED  FAILED  DEFERRED  COVERAGE\n")
	for _, prio := range []string{PriorityP0, PriorityP1, PriorityP2} {
		ps := rep.ByPriority[prio]
		fmt.Fprintf(&sb, "  %-8s  %10d  %7d  %6d  %8d  %7.2f%%\n",
			prio, ps.Applicable, ps.Covered, ps.Failed, ps.Deferred, ps.CoveragePct)
	}

	sb.WriteString("\nFlows:\n")
	sb.WriteString("  PRIO  STATUS          TIER             FLOW                                              DURATION\n")
	for _, f := range rep.Flows {
		dur := "-"
		if f.DurationMS > 0 {
			dur = fmt.Sprintf("%dms", f.DurationMS)
		}
		fmt.Fprintf(&sb, "  %-4s  %-14s  %-15s  %-48s  %s\n",
			f.Priority, strings.ToUpper(f.Status), f.Tier, f.ID, dur)
		if f.Error != "" {
			fmt.Fprintf(&sb, "        error: %s\n", f.Error)
		}
	}

	sb.WriteString("\nSummary:\n")
	fmt.Fprintf(&sb, "  Behavioral Coverage: %d/%d (%.2f%%) | Ratchet Floor: %.2f%% | Failed: %d | Deferred: %d\n",
		rep.Covered, rep.Applicable, rep.CoveragePct, rep.RatchetFloor, rep.Failed, rep.Deferred)
	if len(rep.Gaps) > 0 {
		sortedGaps := slices.Clone(rep.Gaps)
		sort.Strings(sortedGaps)
		fmt.Fprintf(&sb, "  Gaps (%d): %s\n", len(sortedGaps), strings.Join(sortedGaps, ", "))
	}
	if rep.RatchetEnforce {
		verdict := "PASS"
		if !rep.RatchetPassed {
			verdict = "FAIL"
		}
		fmt.Fprintf(&sb, "  Ratchet Verdict: %s\n", verdict)
	}
	return sb.String()
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}

func toMapList(v any) []map[string]any {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(raw))
	for _, item := range raw {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func truncateStr(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func formatProbeHTTPError(action string, status int, err error, raw []byte) error {
	body := truncateStr(string(raw), 200)
	if err != nil {
		return fmt.Errorf("%s (HTTP %d): %w %s", action, status, err, body)
	}
	return fmt.Errorf("%s (HTTP %d): %s", action, status, body)
}

func originOfURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

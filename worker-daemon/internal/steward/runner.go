package steward

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
)

// Canonical workflow identifiers registered by the unified worker-daemon steward runner.
const (
	WorkflowOpsTriage      = ops.WorkflowTriage
	WorkflowOpsRepair      = ops.WorkflowRepair
	WorkflowReleaseSteward = releasesteward.WorkflowActionNamespace
)

// AllWorkflowNames returns the canonical steward workflow names in stable order.
func AllWorkflowNames() []string {
	return []string{
		WorkflowOpsTriage,
		WorkflowOpsRepair,
		WorkflowReleaseSteward,
		WorkflowSpecSteward,
		WorkflowPlannerSteward,
	}
}

// ValidWorkflowName reports whether name is one of the five canonical steward workflows.
func ValidWorkflowName(name string) bool {
	switch name {
	case WorkflowOpsTriage, WorkflowOpsRepair, WorkflowReleaseSteward, WorkflowSpecSteward, WorkflowPlannerSteward:
		return true
	default:
		return false
	}
}

// EndpointConfig describes an HTTP/MCP endpoint authenticated via a token file
// read per request (zero hardcoded credentials).
type EndpointConfig struct {
	Name      string        `json:"name,omitempty"`
	URL       string        `json:"url,omitempty"`
	TokenFile string        `json:"token_file,omitempty"`
	Timeout   time.Duration `json:"timeout,omitempty"`
}

// StewardHatchetConfig configures the steward worker's Hatchet connection.
type StewardHatchetConfig struct {
	URL       string            `json:"url"`
	TokenFile string            `json:"token_file"`
	TenantID  string            `json:"tenant_id,omitempty"`
	Slots     int               `json:"slots,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
}

// PlanningStoreConfig configures the planning_store used by planner-steward
// and spec-steward (either a local Git checkout via Dir or a read-only
// workbench snapshot endpoint via URL).
type PlanningStoreConfig struct {
	Dir         string `json:"dir,omitempty"`
	URL         string `json:"url,omitempty"`
	TokenFile   string `json:"token_file,omitempty"`
	Repo        string `json:"repo,omitempty"`
	BaseBranch  string `json:"base_branch,omitempty"`
	GoalsPath   string `json:"goals_path,omitempty"`
	OpenSpecDir string `json:"openspec_dir,omitempty"`
}

// WorkflowToggle configures one of the five steward workflows declared in
// steward-workflows.yaml.
type WorkflowToggle struct {
	Enabled         *bool  `json:"enabled,omitempty"`
	DryRun          bool   `json:"dry_run,omitempty"`
	ConfigFile      string `json:"config_file,omitempty"`
	Cron            string `json:"cron,omitempty"`
	VerificationEnv string `json:"verification_env,omitempty"`
	EnvMode         string `json:"env_mode,omitempty"`
}

// IsEnabled reports whether the workflow toggle is enabled (nil defaults to true).
func (t WorkflowToggle) IsEnabled() bool {
	if t.Enabled == nil {
		return true
	}
	return *t.Enabled
}

// WorkflowsFileConfig is the parsed contents of steward-workflows.yaml.
type WorkflowsFileConfig struct {
	Version              string                       `json:"version,omitempty"`
	DeployEnv            string                       `json:"deploy_env"`
	TenantID             string                       `json:"tenant_id,omitempty"`
	WorkerID             string                       `json:"worker_id,omitempty"`
	StateDir             string                       `json:"state_dir,omitempty"`
	DryRun               bool                         `json:"dry_run,omitempty"`
	RegisterOnStart      bool                         `json:"register_on_start,omitempty"`
	WorkClassesFile      string                       `json:"workclasses_file,omitempty"`
	ReleaseStewardFile   string                       `json:"release_steward_file,omitempty"`
	ACPBrokerURL         string                       `json:"acp_broker_url,omitempty"`
	OTLPEndpoint         string                       `json:"otlp_endpoint,omitempty"`
	Hatchet              StewardHatchetConfig         `json:"hatchet"`
	OpenObserve          EndpointConfig               `json:"openobserve,omitempty"`
	ClusterRO            EndpointConfig               `json:"cluster_ro,omitempty"`
	FactoryState         EndpointConfig               `json:"factory_state,omitempty"`
	ControlPlane         EndpointConfig               `json:"control_plane,omitempty"`
	Inbox                EndpointConfig               `json:"inbox,omitempty"`
	IntakeConnectors     []EndpointConfig             `json:"intake_connectors,omitempty"`
	PlanningStore        PlanningStoreConfig          `json:"planning_store,omitempty"`
	BoundedRemediation   ops.BoundedRemediationPolicy `json:"bounded_remediation,omitempty"`
	Workflows            map[string]WorkflowToggle    `json:"workflows,omitempty"`
	ControlPlaneTLS      config.TLS                   `json:"tls,omitempty"`
	ControlPlaneIdentity string                       `json:"identity_header,omitempty"`
}

// ParseWorkflowsYAML parses a steward-workflows.yaml document using the Go
// stdlib YAML parser.
func ParseWorkflowsYAML(raw []byte) (WorkflowsFileConfig, error) {
	root, err := parseYAML(raw)
	if err != nil {
		return WorkflowsFileConfig{}, fmt.Errorf("steward: parse steward-workflows.yaml: %w", err)
	}
	if root.kind != yamlMapping {
		return WorkflowsFileConfig{}, errors.New("steward: steward-workflows.yaml root must be a YAML mapping")
	}
	var cfg WorkflowsFileConfig
	for _, key := range root.keys {
		node := root.fields[key]
		switch key {
		case "version":
			v, err := node.asString("version")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.Version = strings.TrimSpace(v)
		case "deploy_env":
			v, err := node.asString("deploy_env")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.DeployEnv = strings.TrimSpace(v)
		case "tenant_id":
			v, err := node.asString("tenant_id")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.TenantID = strings.TrimSpace(v)
		case "worker_id":
			v, err := node.asString("worker_id")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.WorkerID = strings.TrimSpace(v)
		case "state_dir":
			v, err := node.asString("state_dir")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.StateDir = strings.TrimSpace(v)
		case "dry_run":
			v, err := node.asBool("dry_run")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.DryRun = v
		case "register_on_start":
			v, err := node.asBool("register_on_start")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.RegisterOnStart = v
		case "workclasses_file":
			v, err := node.asString("workclasses_file")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.WorkClassesFile = strings.TrimSpace(v)
		case "release_steward_file":
			v, err := node.asString("release_steward_file")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.ReleaseStewardFile = strings.TrimSpace(v)
		case "acp_broker_url":
			v, err := node.asString("acp_broker_url")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.ACPBrokerURL = strings.TrimSpace(v)
		case "otlp_endpoint":
			v, err := node.asString("otlp_endpoint")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.OTLPEndpoint = strings.TrimSpace(v)
		case "identity_header":
			v, err := node.asString("identity_header")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.ControlPlaneIdentity = strings.TrimSpace(v)
		case "hatchet":
			h, err := decodeStewardHatchetYAML(node)
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.Hatchet = h
		case "openobserve":
			ep, err := decodeEndpointYAML(node, "openobserve")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.OpenObserve = ep
		case "cluster_ro":
			ep, err := decodeEndpointYAML(node, "cluster_ro")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.ClusterRO = ep
		case "factory_state":
			ep, err := decodeEndpointYAML(node, "factory_state")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.FactoryState = ep
		case "control_plane":
			ep, err := decodeEndpointYAML(node, "control_plane")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.ControlPlane = ep
		case "inbox":
			ep, err := decodeEndpointYAML(node, "inbox")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.Inbox = ep
		case "intake_connectors":
			conns, err := decodeEndpointListYAML(node, "intake_connectors")
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.IntakeConnectors = conns
		case "planning_store":
			ps, err := decodePlanningStoreYAML(node)
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.PlanningStore = ps
		case "bounded_remediation":
			br, err := decodeBoundedRemediationYAML(node)
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.BoundedRemediation = br
		case "workflows":
			wfs, err := decodeWorkflowTogglesYAML(node)
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.Workflows = wfs
		case "tls":
			tlsCfg, err := decodeTLSYAML(node)
			if err != nil {
				return WorkflowsFileConfig{}, err
			}
			cfg.ControlPlaneTLS = tlsCfg
		default:
			return WorkflowsFileConfig{}, fmt.Errorf("steward: steward-workflows.yaml: unknown field %q (line %d)", key, node.line)
		}
	}
	return cfg, nil
}

// LoadWorkflowsYAMLFile reads and parses steward-workflows.yaml from disk.
func LoadWorkflowsYAMLFile(filePath string) (WorkflowsFileConfig, error) {
	raw, err := os.ReadFile(filePath) // #nosec G304 -- operator CLI flag specifies steward-workflows.yaml path
	if err != nil {
		return WorkflowsFileConfig{}, fmt.Errorf("steward: read steward-workflows.yaml: %w", err)
	}
	return ParseWorkflowsYAML(raw)
}

// RunnerConfig bundles the resolved configuration loaded from
// steward-workflows.yaml, release-steward.json, and workclasses.json.
type RunnerConfig struct {
	Workflows      WorkflowsFileConfig
	ReleaseSteward *releasesteward.Config
	WorkClasses    *workclass.Catalog
	// Roles optionally restricts which steward workflows are enabled on this
	// runner (subset of ops-triage, ops-repair, release-steward, spec-steward,
	// planner-steward). Empty imposes no additional filter beyond Workflows.
	Roles []string
	// ForceDryRun overrides all workflows to dry_run: true when set.
	ForceDryRun bool
}

// LoadRunnerConfigFiles loads steward-workflows.yaml plus optional
// release-steward.json and workclasses.json files into a validated RunnerConfig.
func LoadRunnerConfigFiles(workflowsPath, releaseStewardPath, workClassesPath string, forceDryRun bool) (RunnerConfig, error) {
	if strings.TrimSpace(workflowsPath) == "" {
		return RunnerConfig{}, errors.New("steward: steward-workflows.yaml path is required")
	}
	wfCfg, err := LoadWorkflowsYAMLFile(workflowsPath)
	if err != nil {
		return RunnerConfig{}, err
	}
	baseDir := filepath.Dir(workflowsPath)
	resolvePath := func(explicit, fallback string) string {
		p := strings.TrimSpace(explicit)
		if p == "" {
			p = strings.TrimSpace(fallback)
		}
		if p != "" && !filepath.IsAbs(p) {
			p = filepath.Join(baseDir, p)
		}
		return p
	}

	wcPath := resolvePath(workClassesPath, wfCfg.WorkClassesFile)
	var wc *workclass.Catalog
	if wcPath != "" {
		wc, err = workclass.LoadOverlay(wcPath)
		if err != nil {
			return RunnerConfig{}, fmt.Errorf("steward: load workclasses.json: %w", err)
		}
	}

	rsPath := resolvePath(releaseStewardPath, wfCfg.ReleaseStewardFile)
	if rsPath == "" {
		if toggle, ok := wfCfg.Workflows[WorkflowReleaseSteward]; ok && toggle.ConfigFile != "" {
			rsPath = resolvePath(toggle.ConfigFile, "")
		}
	}
	var rsCfg *releasesteward.Config
	if rsPath != "" {
		absRS, aerr := filepath.Abs(rsPath)
		if aerr != nil {
			return RunnerConfig{}, fmt.Errorf("steward: resolve release-steward.json: %w", aerr)
		}
		loaded, lerr := releasesteward.LoadConfigFile(absRS)
		if lerr != nil {
			return RunnerConfig{}, lerr
		}
		rsCfg = &loaded
	}

	return RunnerConfig{
		Workflows:      wfCfg,
		ReleaseSteward: rsCfg,
		WorkClasses:    wc,
		ForceDryRun:    forceDryRun,
	}, nil
}

// RunnerDependencies allows injecting mock or custom service backends for tests
// or specialized deployments while defaulting to live HTTP/MCP/Git clients.
type RunnerDependencies struct {
	HTTPClient     *http.Client
	TLS            *tls.Config
	Transport      *hatchet.DialConfig
	FabricExecutor *deliverable.FabricExecutor
	Probe          hostinfo.Probe
	Log            *slog.Logger
	Clock          func() time.Time
	SkipWorkerInit bool

	// Optional overrides for ops-triage & ops-repair.
	OpsOpenObserve ops.OpenObserveRO
	OpsCluster     ops.ClusterRO
	OpsAnalyzer    ops.TriageAnalyzer
	OpsPolicy      ops.PolicyEvaluator
	OpsSpawner     ops.WorkstreamSpawner
	OpsRepair      ops.RepairExecutor
	OpsVerifier    ops.DevVerifier
	OpsSCM         ops.SCMClient
	OpsMergeSCM    ops.BoundedMergeSCM
	OpsInbox       ops.InboxNotifier
	OpsBriefs      ops.BriefStore
	OpsAfterAction ops.AfterActionSink

	// Optional overrides for release-steward.
	ReleaseSteward *releasesteward.Workflow
	ReleaseDeps    *releasesteward.Dependencies

	// Optional overrides for spec-steward and planner-steward.
	PlanningStore  PlanningStore
	PlanningWriter PlanningStoreWriter
	FactoryState   FactoryStateReader
	OpenObserve    OpenObserveReader
	Decomposer     GoalDecomposer
	PlannerSpawner WorkstreamSpawner
	PlannerInbox   OperatorInbox
}

// Runner registers enabled steward workflows (ops-triage, ops-repair,
// release-steward, spec-steward, and planner-steward) from
// steward-workflows.yaml, release-steward.json, and workclasses.json inside
// the unified worker-daemon binary.
type Runner struct {
	cfg                  RunnerConfig
	log                  *slog.Logger
	deliverables         *deliverable.Registry
	opsAdapter           *ops.Adapter
	releaseSteward       *releasesteward.Workflow
	specSteward          *SpecSteward
	plannerSteward       *PlannerSteward
	plannerSpawnerCustom bool
	plannerInboxCustom   bool
	opsVerifierCustom    bool
	fabricBridge         *FabricBridge
	hatchetSvc           *workerHatchetServices
	registry             *hatchet.Registry
	worker               *hatchet.Worker
	steps                []hatchet.Step
	workflows            []string
	dryRunByWF           map[string]bool
	protectedPaths       []string
}

// NewRunner wires all enabled steward workflows, step handlers, protected_paths
// policy rails, bounded remediation guardrails, and the Hatchet worker.
func NewRunner(cfg RunnerConfig, deps RunnerDependencies) (*Runner, error) {
	return NewRunnerWithContext(context.Background(), cfg, deps)
}

// NewRunnerWithContext builds a steward Runner, propagating ctx to any
// underlying Hatchet worker initialization.
func NewRunnerWithContext(ctx context.Context, cfg RunnerConfig, deps RunnerDependencies) (*Runner, error) {
	wfCfg := cfg.Workflows
	if strings.TrimSpace(wfCfg.DeployEnv) == "" {
		return nil, errors.New("steward: deploy_env is required in steward-workflows.yaml")
	}
	if wfCfg.WorkerID == "" {
		wfCfg.WorkerID = "worker-steward-" + wfCfg.DeployEnv
	}
	if wfCfg.StateDir == "" {
		wfCfg.StateDir = "/var/lib/worker-daemon/stewards"
	}
	if cfg.ForceDryRun {
		wfCfg.DryRun = true
	}

	log := deps.Log
	if log == nil {
		log = slog.Default()
	}

	tlsCfg := deps.TLS
	if tlsCfg == nil && (wfCfg.ControlPlaneTLS.CertFile != "" || wfCfg.ControlPlaneTLS.CAFile != "") {
		var err error
		tlsCfg, err = cp.TLSConfig(wfCfg.ControlPlaneTLS)
		if err != nil {
			return nil, fmt.Errorf("steward: load TLS config: %w", err)
		}
	}
	httpClient := deps.HTTPClient
	if httpClient == nil {
		httpClient = cp.HTTPClient(tlsCfg)
	}

	// Merge workclasses.json protected_paths into both ops and release-steward.
	protectedPaths := cfg.WorkClasses.AllProtectedPaths()
	if len(wfCfg.BoundedRemediation.ProtectedPaths) > 0 {
		protectedPaths = append(protectedPaths, wfCfg.BoundedRemediation.ProtectedPaths...)
	}
	slices.Sort(protectedPaths)
	protectedPaths = slices.Compact(protectedPaths)

	roleFilter := map[string]bool{}
	for _, rawRole := range cfg.Roles {
		role := strings.TrimSpace(rawRole)
		if role == "" {
			continue
		}
		if !ValidWorkflowName(role) {
			return nil, fmt.Errorf("steward: unknown steward role %q", role)
		}
		roleFilter[role] = true
	}

	workflowEnabled := func(name string) bool {
		if len(roleFilter) > 0 && !roleFilter[name] {
			return false
		}
		if len(wfCfg.Workflows) == 0 {
			return true
		}
		toggle, ok := wfCfg.Workflows[name]
		if !ok {
			return false
		}
		return toggle.IsEnabled()
	}
	workflowDryRun := func(name string) bool {
		if wfCfg.DryRun || cfg.ForceDryRun {
			return true
		}
		if toggle, ok := wfCfg.Workflows[name]; ok {
			return toggle.DryRun
		}
		return false
	}

	triageEnabled := workflowEnabled(WorkflowOpsTriage)
	repairEnabled := workflowEnabled(WorkflowOpsRepair)
	releaseEnabled := workflowEnabled(WorkflowReleaseSteward)
	specEnabled := workflowEnabled(WorkflowSpecSteward)
	plannerEnabled := workflowEnabled(WorkflowPlannerSteward)

	if !triageEnabled && !repairEnabled && !releaseEnabled && !specEnabled && !plannerEnabled {
		return nil, errors.New("steward: at least one steward workflow must be enabled")
	}

	deliverables := deliverable.NewRegistry()
	hatchetReg := hatchet.NewRegistry()
	var (
		allSteps   []hatchet.Step
		registered []string
		dryRunMap  = map[string]bool{}
	)

	// 1 & 2. ops-triage and ops-repair
	var opsAdapter *ops.Adapter
	if triageEnabled || repairEnabled {
		opsDryRun := wfCfg.DryRun || cfg.ForceDryRun
		if triageEnabled && !repairEnabled {
			opsDryRun = opsDryRun || workflowDryRun(WorkflowOpsTriage)
		} else if repairEnabled && !triageEnabled {
			opsDryRun = opsDryRun || workflowDryRun(WorkflowOpsRepair)
		} else if workflowDryRun(WorkflowOpsTriage) && workflowDryRun(WorkflowOpsRepair) {
			opsDryRun = true
		}

		policyEval := deps.OpsPolicy
		if policyEval == nil {
			policyEval = ops.DefaultPolicyEvaluator(protectedPaths...)
		}

		remPolicy := wfCfg.BoundedRemediation.Normalize()
		remPolicy.ProtectedPaths = slices.Clone(protectedPaths)

		afterActionSink := buildAfterActionSink(wfCfg, deps, httpClient)

		remEngine := &ops.RemediationEngine{
			Policy:      remPolicy,
			PolicyEval:  policyEval,
			Cooldown:    ops.NewMemoryCooldownTracker(),
			Verifier:    deps.OpsVerifier,
			SCM:         deps.OpsSCM,
			MergeSCM:    deps.OpsMergeSCM,
			AfterAction: afterActionSink,
			Now:         deps.Clock,
		}

		idHdr := firstNonEmptyStr(wfCfg.ControlPlaneIdentity, protocol.DefaultIdentityHeader)
		ooClient := deps.OpsOpenObserve
		if ooClient == nil && wfCfg.OpenObserve.URL != "" {
			ep := wfCfg.OpenObserve
			ep.TokenFile = firstNonEmptyStr(ep.TokenFile, wfCfg.ControlPlane.TokenFile)
			ooClient = ops.NewOpenObserveMCPClient(&httpMCPCaller{
				endpoint:       ep,
				identityHeader: idHdr,
				workerID:       wfCfg.WorkerID,
				http:           httpClient,
			})
		}
		clClient := deps.OpsCluster
		if clClient == nil && wfCfg.ClusterRO.URL != "" {
			ep := wfCfg.ClusterRO
			ep.TokenFile = firstNonEmptyStr(ep.TokenFile, wfCfg.ControlPlane.TokenFile)
			clClient = ops.NewClusterROMCPClient(&httpMCPCaller{
				endpoint:       ep,
				identityHeader: idHdr,
				workerID:       wfCfg.WorkerID,
				http:           httpClient,
			})
		}
		briefs := deps.OpsBriefs
		if briefs == nil {
			briefs = ops.NewMemoryBriefStore()
		}
		var telemetry ops.TelemetryRecorder
		if wfCfg.OTLPEndpoint != "" {
			telemetry = &ops.OTLPHTTPExporter{
				Endpoint: wfCfg.OTLPEndpoint,
				Client:   httpClient,
				Log:      log,
			}
		}

		repairToggle := wfCfg.Workflows[WorkflowOpsRepair]
		opsAdapter = &ops.Adapter{
			Config: ops.Config{
				DryRun:                 opsDryRun,
				WorkspaceRoot:          filepath.Join(wfCfg.StateDir, "ops"),
				ACPBrokerURL:           wfCfg.ACPBrokerURL,
				DefaultVerificationEnv: repairToggle.VerificationEnv,
				DefaultEnvMode:         repairToggle.EnvMode,
			},
			OpenObserve: ooClient,
			Cluster:     clClient,
			Analyzer:    deps.OpsAnalyzer,
			Policy:      policyEval,
			Spawner:     deps.OpsSpawner,
			Repair:      deps.OpsRepair,
			Verifier:    deps.OpsVerifier,
			SCM:         deps.OpsSCM,
			Inbox:       deps.OpsInbox,
			Briefs:      briefs,
			Remediation: remEngine,
			AfterAction: afterActionSink,
			Telemetry:   telemetry,
			Log:         log,
			Now:         deps.Clock,
		}
		if err := deliverables.Register(opsAdapter); err != nil {
			return nil, fmt.Errorf("steward: register ops adapter: %w", err)
		}

		if triageEnabled {
			tSteps, err := ops.TriageSteps(deliverables)
			if err != nil {
				return nil, err
			}
			if workflowDryRun(WorkflowOpsTriage) {
				tSteps = wrapStepsDryRunInput(tSteps)
			}
			allSteps = append(allSteps, tSteps...)
			registered = append(registered, WorkflowOpsTriage)
			dryRunMap[WorkflowOpsTriage] = workflowDryRun(WorkflowOpsTriage)
		}
		if repairEnabled {
			rSteps, err := ops.RepairSteps(deliverables)
			if err != nil {
				return nil, err
			}
			if workflowDryRun(WorkflowOpsRepair) {
				rSteps = wrapStepsDryRunInput(rSteps)
			}
			allSteps = append(allSteps, rSteps...)
			registered = append(registered, WorkflowOpsRepair)
			dryRunMap[WorkflowOpsRepair] = workflowDryRun(WorkflowOpsRepair)
		}
	}

	// 3. release-steward
	var rsWF *releasesteward.Workflow
	if releaseEnabled {
		rsDryRun := workflowDryRun(WorkflowReleaseSteward)
		if deps.ReleaseSteward != nil {
			rsWF = deps.ReleaseSteward
		} else {
			if cfg.ReleaseSteward == nil {
				return nil, errors.New("steward: release-steward is enabled but release-steward.json was not provided")
			}
			rsCfg := *cfg.ReleaseSteward
			if rsCfg.DeployEnv != wfCfg.DeployEnv {
				return nil, fmt.Errorf("steward: release-steward deploy_env %q does not match worker deploy_env %q", rsCfg.DeployEnv, wfCfg.DeployEnv)
			}
			rsCfg.CanaryAutoPromote.ProtectedPaths = append(slices.Clone(rsCfg.CanaryAutoPromote.ProtectedPaths), protectedPaths...)
			slices.Sort(rsCfg.CanaryAutoPromote.ProtectedPaths)
			rsCfg.CanaryAutoPromote.ProtectedPaths = slices.Compact(rsCfg.CanaryAutoPromote.ProtectedPaths)
			rsIdentityHdr := firstNonEmptyStr(wfCfg.ControlPlaneIdentity, protocol.DefaultIdentityHeader)
			if rsCfg.FactoryState.URL != "" {
				if rsCfg.FactoryState.TokenFile == "" {
					rsCfg.FactoryState.TokenFile = firstNonEmptyStr(wfCfg.FactoryState.TokenFile, wfCfg.ControlPlane.TokenFile)
				}
				if rsCfg.FactoryState.IdentityHeader == "" {
					rsCfg.FactoryState.IdentityHeader = rsIdentityHdr
				}
				if rsCfg.FactoryState.WorkerID == "" {
					rsCfg.FactoryState.WorkerID = wfCfg.WorkerID
				}
			}
			if rsCfg.OpenObserve.URL != "" {
				if rsCfg.OpenObserve.TokenFile == "" {
					rsCfg.OpenObserve.TokenFile = firstNonEmptyStr(wfCfg.OpenObserve.TokenFile, wfCfg.ControlPlane.TokenFile)
				}
				if rsCfg.OpenObserve.IdentityHeader == "" {
					rsCfg.OpenObserve.IdentityHeader = rsIdentityHdr
				}
				if rsCfg.OpenObserve.WorkerID == "" {
					rsCfg.OpenObserve.WorkerID = wfCfg.WorkerID
				}
			}
			cfg.ReleaseSteward = &rsCfg

			var err error
			if deps.ReleaseDeps != nil {
				rdeps := *deps.ReleaseDeps
				if rdeps.Log == nil {
					rdeps.Log = log
				}
				if rsDryRun && rdeps.FleetSCM != nil {
					rdeps.FleetSCM = &dryRunFleetSCM{inner: rdeps.FleetSCM}
				}
				if rdeps.CanaryPolicy == nil && rsCfg.CanaryAutoPromote.Enabled {
					if strings.TrimSpace(rsCfg.FactoryState.URL) == "" {
						return nil, errors.New("steward: canary_auto_promote requires factory_state.url or an explicit CanaryPolicy")
					}
					pol, perr := releasesteward.NewG4LowRiskCanaryPolicyWithStore(releasesteward.NewMCPCanaryCooldownStore(rsCfg.FactoryState, httpClient))
					if perr != nil {
						return nil, fmt.Errorf("steward: init canary policy: %w", perr)
					}
					rdeps.CanaryPolicy = pol
				}
				rsWF, err = releasesteward.New(rsCfg, rdeps)
			} else if rsDryRun {
				rsWF, err = buildDryRunReleaseSteward(rsCfg, httpClient, log)
			} else {
				rsWF, err = releasesteward.NewFromConfig(rsCfg, httpClient, log)
			}
			if err != nil {
				return nil, fmt.Errorf("steward: init release-steward: %w", err)
			}
		}

		rsSteps, err := releasesteward.Steps(rsWF)
		if err != nil {
			return nil, err
		}
		if rsDryRun {
			rsSteps = wrapReleaseStewardDryRun(rsSteps)
		}
		allSteps = append(allSteps, rsSteps...)
		registered = append(registered, WorkflowReleaseSteward)
		dryRunMap[WorkflowReleaseSteward] = rsDryRun
	}

	// Shared planning store + readers for spec-steward and planner-steward.
	store := deps.PlanningStore
	writer := deps.PlanningWriter
	wcPlanningStore := cfg.WorkClasses.PlanningStore()
	openSpecDir := wfCfg.PlanningStore.OpenSpecDir
	if openSpecDir == "" && wcPlanningStore != nil {
		openSpecDir = wcPlanningStore.SpecsPath
	}
	baseBranch := wfCfg.PlanningStore.BaseBranch
	if baseBranch == "" && wcPlanningStore != nil {
		baseBranch = wcPlanningStore.Branch
	}
	if (specEnabled || plannerEnabled) && store == nil {
		if strings.TrimSpace(wfCfg.PlanningStore.URL) != "" {
			httpStore := &HTTPPlanningStore{
				BaseURL:   wfCfg.PlanningStore.URL,
				TokenFile: firstNonEmptyStr(wfCfg.PlanningStore.TokenFile, wfCfg.ControlPlane.TokenFile),
				HTTP:      httpClient,
			}
			store = httpStore
			if writer == nil {
				writer = httpStore
			}
		} else {
			psDir := wfCfg.PlanningStore.Dir
			if psDir == "" {
				psDir = filepath.Join(wfCfg.StateDir, "planning-store")
			}
			gitStore := &GitPlanningStore{
				Dir:         psDir,
				GoalsPath:   wfCfg.PlanningStore.GoalsPath,
				OpenSpecDir: openSpecDir,
				BaseBranch:  baseBranch,
			}
			store = gitStore
			if writer == nil {
				writer = gitStore
			}
		}
	}
	roIdentityHdr := firstNonEmptyStr(wfCfg.ControlPlaneIdentity, protocol.DefaultIdentityHeader)
	fsReader := deps.FactoryState
	if (specEnabled || plannerEnabled) && fsReader == nil && wfCfg.FactoryState.URL != "" {
		fsReader = &HTTPFactoryStateClient{
			BaseURL:        wfCfg.FactoryState.URL,
			TokenFile:      firstNonEmptyStr(wfCfg.FactoryState.TokenFile, wfCfg.ControlPlane.TokenFile),
			IdentityHeader: roIdentityHdr,
			WorkerID:       wfCfg.WorkerID,
			HTTP:           httpClient,
			Timeout:        wfCfg.FactoryState.Timeout,
		}
	}
	ooReader := deps.OpenObserve
	if (specEnabled || plannerEnabled) && ooReader == nil && wfCfg.OpenObserve.URL != "" {
		ooReader = &HTTPOpenObserveClient{
			BaseURL:        wfCfg.OpenObserve.URL,
			TokenFile:      firstNonEmptyStr(wfCfg.OpenObserve.TokenFile, wfCfg.ControlPlane.TokenFile),
			IdentityHeader: roIdentityHdr,
			WorkerID:       wfCfg.WorkerID,
			HTTP:           httpClient,
			Timeout:        wfCfg.OpenObserve.Timeout,
		}
	}

	// 4. spec-steward
	var specSt *SpecSteward
	if specEnabled {
		specDryRun := workflowDryRun(WorkflowSpecSteward)
		planRepo := wfCfg.PlanningStore.Repo
		if planRepo == "" && wcPlanningStore != nil {
			planRepo = wcPlanningStore.Repo
		}
		specSt = &SpecSteward{
			Config: SpecStewardConfig{
				DeployEnv:         wfCfg.DeployEnv,
				PlanningStoreRepo: planRepo,
				BaseBranch:        baseBranch,
				OpenSpecDir:       openSpecDir,
				DryRun:            specDryRun,
				Clock:             deps.Clock,
				Logger:            log,
			},
			Store:        store,
			Writer:       writer,
			FactoryState: fsReader,
			OpenObserve:  ooReader,
		}
		sSteps, err := SpecSteps(specSt)
		if err != nil {
			return nil, err
		}
		allSteps = append(allSteps, sSteps...)
		registered = append(registered, WorkflowSpecSteward)
		dryRunMap[WorkflowSpecSteward] = specDryRun
	}

	// 5. planner-steward
	var plannerSt *PlannerSteward
	if plannerEnabled {
		plannerDryRun := workflowDryRun(WorkflowPlannerSteward)
		inbox := deps.PlannerInbox
		if inbox == nil {
			inbox = &MemoryOperatorInbox{}
		}
		plannerSt = &PlannerSteward{
			Config: PlannerConfig{
				DeployEnv: wfCfg.DeployEnv,
				Policy: PlannerPolicy{
					DryRun: plannerDryRun,
				},
				RequireRepository: true,
				Clock:             deps.Clock,
				Logger:            log,
			},
			Store:        store,
			FactoryState: fsReader,
			OpenObserve:  ooReader,
			Decomposer:   deps.Decomposer,
			Spawner:      deps.PlannerSpawner,
			Inbox:        inbox,
		}
		pSteps, err := PlannerSteps(plannerSt)
		if err != nil {
			return nil, err
		}
		allSteps = append(allSteps, pSteps...)
		registered = append(registered, WorkflowPlannerSteward)
		dryRunMap[WorkflowPlannerSteward] = plannerDryRun
	}

	if err := hatchetReg.Register(allSteps...); err != nil {
		return nil, fmt.Errorf("steward: register Hatchet step handlers: %w", err)
	}

	var worker *hatchet.Worker
	if !deps.SkipWorkerInit && wfCfg.Hatchet.URL != "" && wfCfg.Hatchet.TokenFile != "" {
		wCfg := buildWorkerConfig(wfCfg)
		w, err := hatchet.NewWorkerWithContext(ctx, hatchet.Options{
			Config:    wCfg,
			Registry:  hatchetReg,
			Probe:     deps.Probe,
			Log:       log,
			TLS:       tlsCfg,
			Transport: deps.Transport,
		})
		if err != nil {
			return nil, fmt.Errorf("steward: build Hatchet worker: %w", err)
		}
		worker = w
	}

	cfg.Workflows = wfCfg
	hatchetSvc := &workerHatchetServices{}
	r := &Runner{
		cfg:                  cfg,
		log:                  log,
		deliverables:         deliverables,
		opsAdapter:           opsAdapter,
		releaseSteward:       rsWF,
		specSteward:          specSt,
		plannerSteward:       plannerSt,
		plannerSpawnerCustom: deps.PlannerSpawner != nil,
		plannerInboxCustom:   deps.PlannerInbox != nil,
		opsVerifierCustom:    deps.OpsVerifier != nil,
		hatchetSvc:           hatchetSvc,
		registry:             hatchetReg,
		worker:               worker,
		steps:                allSteps,
		workflows:            registered,
		dryRunByWF:           dryRunMap,
		protectedPaths:       protectedPaths,
	}
	if worker != nil {
		r.BindWorker(worker)
	}
	if deps.FabricExecutor != nil {
		if err := r.BindFabric(deps.FabricExecutor); err != nil {
			return nil, fmt.Errorf("steward: bind fabric executor: %w", err)
		}
	}
	return r, nil
}

// FabricBridge returns the bound least-privilege compute-fabric bridge, if any.
func (r *Runner) FabricBridge() *FabricBridge {
	if r == nil {
		return nil
	}
	return r.fabricBridge
}

// BindFabric attaches a live deliverable.FabricExecutor to the steward runner,
// creating a FabricBridge and wiring it as the default dev/ENV=vm verifier for
// ops-repair when no custom OpsVerifier was supplied.
func (r *Runner) BindFabric(exec *deliverable.FabricExecutor) error {
	if r == nil || exec == nil {
		return nil
	}
	bridge, err := NewFabricBridge(exec)
	if err != nil {
		return err
	}
	r.fabricBridge = bridge
	if r.opsAdapter != nil && !r.opsVerifierCustom {
		verifier := bridge.NewOpsDevVerifier(r.cfg.Workflows.DeployEnv, r.cfg.Workflows.Hatchet.TenantID, "")
		r.opsAdapter.Verifier = verifier
		if r.opsAdapter.Remediation != nil {
			r.opsAdapter.Remediation.Verifier = verifier
		}
	}
	return nil
}

// BindWorker associates a Hatchet worker with the runner so planner-steward's
// default HatchetWorkstreamSpawner and EventOperatorInbox resolve live Hatchet
// services over the worker's connection. Callers that run stewards embedded
// inside another HatchetRuntime (SkipWorkerInit: true) call BindWorker once
// the shared worker is created. Explicit PlannerSpawner or PlannerInbox
// dependencies supplied to NewRunner are never overwritten.
func (r *Runner) BindWorker(w *hatchet.Worker) {
	if r == nil || w == nil {
		return
	}
	if r.hatchetSvc == nil {
		r.hatchetSvc = &workerHatchetServices{}
	}
	r.hatchetSvc.bind(w)
	if r.plannerSteward != nil {
		if !r.plannerSpawnerCustom {
			r.plannerSteward.Spawner = &HatchetWorkstreamSpawner{Services: r.hatchetSvc}
		}
		if !r.plannerInboxCustom {
			r.plannerSteward.Inbox = &EventOperatorInbox{Events: r.hatchetSvc}
		}
	}
}

// workerHatchetServices lazily resolves *hatchet.Services from a bound
// *hatchet.Worker so HatchetWorkstreamSpawner and EventOperatorInbox can be
// wired before the worker dials Hatchet and survive reconnects.
type workerHatchetServices struct {
	mu     sync.RWMutex
	worker *hatchet.Worker
}

func (s *workerHatchetServices) bind(w *hatchet.Worker) {
	s.mu.Lock()
	s.worker = w
	s.mu.Unlock()
}

func (s *workerHatchetServices) services() (*hatchet.Services, error) {
	s.mu.RLock()
	w := s.worker
	s.mu.RUnlock()
	if w == nil {
		return nil, errors.New("steward: hatchet worker is not bound")
	}
	return w.Services(), nil
}

func (s *workerHatchetServices) TriggerWorkflow(ctx context.Context, name string, input any) (string, error) {
	svc, err := s.services()
	if err != nil {
		return "", err
	}
	return svc.TriggerWorkflow(ctx, name, input)
}

func (s *workerHatchetServices) EmitEvent(ctx context.Context, key string, payload any) (hatchet.EmittedEvent, error) {
	svc, err := s.services()
	if err != nil {
		return hatchet.EmittedEvent{}, err
	}
	return svc.EmitEvent(ctx, key, payload)
}

// Workflows returns the ordered list of enabled steward workflow names.
func (r *Runner) Workflows() []string { return slices.Clone(r.workflows) }

// ActionNames returns the sorted list of Hatchet action names registered on the runner.
func (r *Runner) ActionNames() []string { return r.registry.Names() }

// Steps returns the registered Hatchet steps.
func (r *Runner) Steps() []hatchet.Step { return slices.Clone(r.steps) }

// Registry returns the underlying Hatchet step registry.
func (r *Runner) Registry() *hatchet.Registry { return r.registry }

// Worker returns the Hatchet worker (may be nil when SkipWorkerInit is true or
// Hatchet URL/token_file are unset).
func (r *Runner) Worker() *hatchet.Worker { return r.worker }

// OpsAdapter returns the configured ops Deliverable Adapter (if enabled).
func (r *Runner) OpsAdapter() *ops.Adapter { return r.opsAdapter }

// ReleaseSteward returns the configured release-steward workflow (if enabled).
func (r *Runner) ReleaseSteward() *releasesteward.Workflow { return r.releaseSteward }

// SpecSteward returns the configured spec-steward workflow (if enabled).
func (r *Runner) SpecSteward() *SpecSteward { return r.specSteward }

// PlannerSteward returns the configured planner-steward workflow (if enabled).
func (r *Runner) PlannerSteward() *PlannerSteward { return r.plannerSteward }

// ProtectedPaths returns the merged workclasses.json protected_paths enforced by this runner.
func (r *Runner) ProtectedPaths() []string { return slices.Clone(r.protectedPaths) }

// DryRun reports whether the named workflow runs with dry_run: true.
func (r *Runner) DryRun(workflow string) bool {
	if r.cfg.Workflows.DryRun || r.cfg.ForceDryRun {
		return true
	}
	return r.dryRunByWF[workflow]
}

// RegisterWorkflows publishes all enabled steward workflow definitions
// (ops-triage, ops-repair, release-steward, spec-steward, planner-steward) to
// Hatchet via reg.PutWorkflow.
func (r *Runner) RegisterWorkflows(ctx context.Context, reg hatchet.WorkflowRegistrar) ([]string, error) {
	if reg == nil {
		return nil, errors.New("steward: hatchet workflow registrar is required")
	}
	wfOpts := WorkflowOptions{
		DeployEnv:   r.cfg.Workflows.DeployEnv,
		TenantID:    r.cfg.Workflows.TenantID,
		PlannerCron: r.cfg.Workflows.Workflows[WorkflowPlannerSteward].Cron,
		SpecCron:    r.cfg.Workflows.Workflows[WorkflowSpecSteward].Cron,
	}

	var registered []string
	for _, wfName := range r.workflows {
		var (
			def hatchet.WorkflowSpec
			err error
		)
		switch wfName {
		case WorkflowOpsTriage:
			def = ops.TriageWorkflowDefinition()
		case WorkflowOpsRepair:
			def = ops.RepairWorkflowDefinition()
		case WorkflowReleaseSteward:
			var rsCfg releasesteward.Config
			switch {
			case r.releaseSteward != nil:
				rsCfg = r.releaseSteward.Config()
			case r.cfg.ReleaseSteward != nil:
				rsCfg = *r.cfg.ReleaseSteward
			default:
				return registered, errors.New("steward: release-steward config missing for registration")
			}
			if rsCfg.TenantID == "" {
				rsCfg.TenantID = r.cfg.Workflows.TenantID
			}
			def, err = releasesteward.WorkflowDefinition(rsCfg)
			if err != nil {
				return registered, fmt.Errorf("steward: build %s definition: %w", wfName, err)
			}
		case WorkflowSpecSteward:
			def = SpecWorkflowDefinition(wfOpts)
		case WorkflowPlannerSteward:
			def = PlannerWorkflowDefinition(wfOpts)
		default:
			return registered, fmt.Errorf("steward: unknown workflow %q", wfName)
		}
		if _, err := reg.PutWorkflow(ctx, def); err != nil {
			return registered, fmt.Errorf("steward: register %s workflow: %w", wfName, err)
		}
		registered = append(registered, wfName)
	}
	return registered, nil
}

// RegisterOnStart reports whether steward workflow definitions should be
// published via Hatchet AdminService on startup.
func (r *Runner) RegisterOnStart() bool {
	return r != nil && r.cfg.Workflows.RegisterOnStart
}

// RegisterWorkflowsOnWorker connects w if needed and publishes all enabled
// steward workflow definitions via Hatchet WorkflowRegistrar.
func (r *Runner) RegisterWorkflowsOnWorker(ctx context.Context, w *hatchet.Worker) ([]string, error) {
	if w == nil {
		return nil, errors.New("steward: hatchet worker is required")
	}
	connectedHere := false
	if !w.Connected() {
		if err := w.Connect(ctx); err != nil {
			return nil, err
		}
		connectedHere = true
	}
	regNames, err := r.RegisterWorkflows(ctx, w.Services())
	if err != nil {
		if connectedHere {
			_ = w.CloseConn()
		}
		return nil, err
	}
	r.log.Info("registered steward workflows with hatchet",
		slog.Any("workflows", regNames),
		slog.Bool("dry_run", r.cfg.Workflows.DryRun || r.cfg.ForceDryRun),
	)
	return regNames, nil
}

// Run starts the Hatchet worker and registers all enabled workflow definitions
// via Hatchet v1.AdminService on startup when register_on_start is enabled.
func (r *Runner) Run(ctx context.Context) error {
	if r.worker == nil {
		return errors.New("steward: hatchet worker is not configured (set hatchet.url and hatchet.token_file)")
	}
	if r.RegisterOnStart() {
		if _, err := r.RegisterWorkflowsOnWorker(ctx, r.worker); err != nil {
			return err
		}
	}
	return r.worker.Run(ctx)
}

// -----------------------------------------------------------------------------
// Dry-run wrappers and internal client adapters
// -----------------------------------------------------------------------------

func wrapStepsDryRunInput(steps []hatchet.Step) []hatchet.Step {
	out := make([]hatchet.Step, len(steps))
	for i, st := range steps {
		orig := st.Run
		st.Run = func(ctx context.Context, in hatchet.StepInput) (any, error) {
			cloned := in
			cloned.Payload = forceDryRunPayload(in.Payload)
			return orig(ctx, cloned)
		}
		out[i] = st
	}
	return out
}

func forceDryRunPayload(payload map[string]any) map[string]any {
	out := make(map[string]any, len(payload)+1)
	maps.Copy(out, payload)
	if rawIn, ok := out["input"].(map[string]any); ok {
		inCopy := make(map[string]any, len(rawIn)+1)
		maps.Copy(inCopy, rawIn)
		inCopy["dry_run"] = true
		out["input"] = inCopy
	}
	out["dry_run"] = true
	return out
}

func wrapReleaseStewardDryRun(steps []hatchet.Step) []hatchet.Step {
	out := make([]hatchet.Step, len(steps))
	for i, st := range steps {
		orig := st.Run
		if st.Step == releasesteward.StepStagePromotion {
			st.Run = func(_ context.Context, _ hatchet.StepInput) (any, error) {
				return releasesteward.StagePromotionOutput{
					Skipped:    true,
					SkipReason: "dry_run: true (fleet promotion PR mutation skipped)",
				}, nil
			}
		} else {
			st.Run = orig
		}
		out[i] = st
	}
	return out
}

type dryRunFleetSCM struct {
	inner releasesteward.FleetSCMClient
}

func (d *dryRunFleetSCM) GetCurrentPins(ctx context.Context, fleetRepo, baseBranch string, components []string) (map[string]releasesteward.DigestPin, error) {
	if d.inner == nil {
		return map[string]releasesteward.DigestPin{}, nil
	}
	return d.inner.GetCurrentPins(ctx, fleetRepo, baseBranch, components)
}

func (d *dryRunFleetSCM) UpsertPromotionPR(_ context.Context, req releasesteward.PromotionPRRequest) (releasesteward.PullRequestInfo, error) {
	return releasesteward.PullRequestInfo{
		Number: 0,
		Branch: req.Branch,
		State:  "dry_run",
	}, nil
}

func (d *dryRunFleetSCM) GetPullRequest(ctx context.Context, fleetRepo string, prNumber int) (releasesteward.PullRequestInfo, error) {
	if d.inner == nil {
		return releasesteward.PullRequestInfo{Number: prNumber, State: "dry_run"}, nil
	}
	return d.inner.GetPullRequest(ctx, fleetRepo, prNumber)
}

func (d *dryRunFleetSCM) OpenRollbackPR(_ context.Context, req releasesteward.RollbackPRRequest) (releasesteward.PullRequestInfo, error) {
	return releasesteward.PullRequestInfo{
		Number: 0,
		Branch: req.Branch,
		State:  "dry_run",
	}, nil
}

func buildDryRunReleaseSteward(cfg releasesteward.Config, httpClient *http.Client, log *slog.Logger) (*releasesteward.Workflow, error) {
	var fleetSCM releasesteward.FleetSCMClient = &dryRunFleetSCM{}
	if cfg.Fleet.SCM.URL != "" {
		fleetSCM = &dryRunFleetSCM{inner: releasesteward.NewMCPFleetSCMClient(cfg.Fleet.SCM, httpClient)}
	}
	var fsClient releasesteward.FactoryStateClient = &noopReleaseFactoryState{}
	if cfg.FactoryState.URL != "" {
		fsClient = releasesteward.NewMCPFactoryStateClient(cfg.FactoryState, httpClient)
	}
	var zotClient releasesteward.ZotVerifier = &noopZotVerifier{}
	if cfg.Zot.BaseURL != "" {
		zotClient = releasesteward.NewHTTPZotClient(cfg.Zot, httpClient)
	}
	var ooClient releasesteward.OpenObserveClient = &noopReleaseOpenObserve{}
	if cfg.OpenObserve.URL != "" {
		ooClient = releasesteward.NewMCPOpenObserveClient(cfg.OpenObserve, httpClient)
	}
	var canaryPolicy releasesteward.CanaryAutoPromoteEvaluator
	if cfg.CanaryAutoPromote.Enabled && strings.TrimSpace(cfg.FactoryState.URL) != "" {
		var err error
		canaryPolicy, err = releasesteward.NewG4LowRiskCanaryPolicyWithStore(releasesteward.NewMCPCanaryCooldownStore(cfg.FactoryState, httpClient))
		if err != nil {
			return nil, err
		}
	}
	return releasesteward.New(cfg, releasesteward.Dependencies{
		FactoryState: fsClient,
		Zot:          zotClient,
		OpenObserve:  ooClient,
		FleetSCM:     fleetSCM,
		CanaryPolicy: canaryPolicy,
		Log:          log,
	})
}

type noopReleaseFactoryState struct{}

func (*noopReleaseFactoryState) RecordMergedBuild(context.Context, releasesteward.MergedBuild) error {
	return nil
}
func (*noopReleaseFactoryState) ListPendingBuilds(context.Context, string, string) ([]releasesteward.MergedBuild, error) {
	return nil, nil
}
func (*noopReleaseFactoryState) MarkBuildsPromoted(context.Context, []string, string) error {
	return nil
}
func (*noopReleaseFactoryState) MarkBuildRefused(context.Context, string, releasesteward.RefusalCode, string) error {
	return nil
}
func (*noopReleaseFactoryState) GetCheckResults(context.Context, string, string) ([]releasesteward.CheckResult, error) {
	return nil, nil
}
func (*noopReleaseFactoryState) GetActivePromotion(context.Context, string, string) (*releasesteward.PromotionRecord, error) {
	return nil, nil
}
func (*noopReleaseFactoryState) GetPromotion(context.Context, string) (*releasesteward.PromotionRecord, error) {
	return nil, nil
}
func (*noopReleaseFactoryState) SavePromotion(context.Context, releasesteward.PromotionRecord) error {
	return nil
}
func (*noopReleaseFactoryState) EmitEscalation(context.Context, releasesteward.Escalation) error {
	return nil
}

type noopZotVerifier struct{}

func (*noopZotVerifier) VerifySignedDigest(_ context.Context, host, image, digest string) (releasesteward.DigestVerification, error) {
	return releasesteward.DigestVerification{RegistryHost: host, Image: image, Digest: digest}, nil
}

type noopReleaseOpenObserve struct{}

func (*noopReleaseOpenObserve) QueryErrorRate(context.Context, string, releasesteward.TimeRange) (releasesteward.ErrorRateSample, error) {
	return releasesteward.ErrorRateSample{}, nil
}
func (*noopReleaseOpenObserve) QueryPodHealth(context.Context, string, releasesteward.TimeRange) (releasesteward.PodHealthSample, error) {
	return releasesteward.PodHealthSample{}, nil
}
func (*noopReleaseOpenObserve) QueryActiveAlerts(context.Context, string, releasesteward.TimeRange) ([]releasesteward.ActiveAlert, error) {
	return nil, nil
}
func (*noopReleaseOpenObserve) QueryCorrelatedEvidence(context.Context, string, releasesteward.TimeRange, int) ([]releasesteward.LogEntry, []releasesteward.TraceSummary, error) {
	return nil, nil, nil
}

func buildAfterActionSink(wfCfg WorkflowsFileConfig, deps RunnerDependencies, httpClient *http.Client) ops.AfterActionSink {
	var sinks []ops.AfterActionSink
	if deps.OpsAfterAction != nil {
		sinks = append(sinks, deps.OpsAfterAction)
	}
	if deps.OpsInbox != nil {
		sinks = append(sinks, &ops.InboxAfterActionSink{Inbox: deps.OpsInbox})
	}
	if wfCfg.Inbox.URL != "" {
		sinks = append(sinks, &ops.HTTPIntakeAfterActionSink{
			Name:      firstNonEmptyStr(wfCfg.Inbox.Name, "ao-inbox"),
			Endpoint:  wfCfg.Inbox.URL,
			TokenFile: wfCfg.Inbox.TokenFile,
			HTTP:      httpClient,
			Timeout:   wfCfg.Inbox.Timeout,
		})
	}
	for i, conn := range wfCfg.IntakeConnectors {
		if strings.TrimSpace(conn.URL) == "" {
			continue
		}
		name := firstNonEmptyStr(conn.Name, fmt.Sprintf("intake-connector-%d", i+1))
		sinks = append(sinks, &ops.HTTPIntakeAfterActionSink{
			Name:      name,
			Endpoint:  conn.URL,
			TokenFile: conn.TokenFile,
			HTTP:      httpClient,
			Timeout:   conn.Timeout,
		})
	}
	if len(sinks) == 0 {
		return nil
	}
	if len(sinks) == 1 {
		return sinks[0]
	}
	return &ops.MultiAfterActionSink{Sinks: sinks}
}

func buildWorkerConfig(wfCfg WorkflowsFileConfig) config.Config {
	slots := wfCfg.Hatchet.Slots
	if slots <= 0 {
		slots = 4
	}
	diskPath := wfCfg.StateDir
	if _, err := os.Stat(diskPath); err != nil {
		diskPath = os.TempDir()
	}
	return config.Config{
		WorkerID:  wfCfg.WorkerID,
		DeployEnv: wfCfg.DeployEnv,
		StateDir:  wfCfg.StateDir,
		DiskPath:  diskPath,
		RunSlots:  slots,
		ControlPlane: config.ControlPlane{
			URL:            wfCfg.Hatchet.URL,
			IdentityHeader: wfCfg.ControlPlaneIdentity,
			TLS:            wfCfg.ControlPlaneTLS,
		},
		Hatchet: &config.Hatchet{
			URL:         wfCfg.Hatchet.URL,
			TokenFile:   wfCfg.Hatchet.TokenFile,
			TenantID:    wfCfg.Hatchet.TenantID,
			ExtraLabels: wfCfg.Hatchet.Labels,
		},
	}
}

type httpMCPCaller struct {
	endpoint       EndpointConfig
	identityHeader string
	workerID       string
	http           *http.Client
}

func (c *httpMCPCaller) CallTool(ctx context.Context, server, tool string, args any) (json.RawMessage, error) {
	timeout := c.endpoint.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	wireTool, wireArgs, synthetic := translateReadOnlyMCPCall(c.endpoint.URL, tool, args)
	if synthetic != nil {
		return synthetic, nil
	}

	hc := c.http
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	mc := &cp.MCPClient{
		Endpoint:       c.endpoint.URL,
		TokenFile:      c.endpoint.TokenFile,
		IdentityHeader: c.identityHeader,
		WorkerID:       c.workerID,
		Timeout:        timeout,
		HTTP:           hc,
	}
	res, err := mc.CallToolRaw(reqCtx, wireTool, wireArgs)
	if err != nil {
		return nil, fmt.Errorf("steward: mcp %s/%s: %w", server, wireTool, err)
	}
	if len(res) == 0 {
		return json.RawMessage("{}"), nil
	}
	return res, nil
}

// translateReadOnlyMCPCall adapts ops-triage's historical tool names to
// cp-egress's canonical /mcp/ro/* tool catalog when targeting /mcp/ro/.
func translateReadOnlyMCPCall(endpointURL, tool string, args any) (string, any, json.RawMessage) {
	if !isReadOnlyMCPEndpoint(endpointURL) {
		return tool, args, nil
	}
	now := time.Now().UTC()
	switch tool {
	case "query_alerts":
		return "list_alerts", map[string]any{"limit": 100}, nil
	case "query_logs":
		q, _ := args.(ops.LogQuery)
		lookback := q.Lookback
		if lookback <= 0 {
			lookback = 30 * time.Minute
		}
		limit := q.Limit
		if limit <= 0 || limit > 500 {
			limit = 100
		}
		return "search_logs", map[string]any{
			"start_time": now.Add(-lookback).UnixMicro(),
			"end_time":   now.UnixMicro(),
			"limit":      limit,
		}, nil
	case "query_traces":
		q, _ := args.(ops.TraceQuery)
		lookback := q.Lookback
		if lookback <= 0 {
			lookback = 30 * time.Minute
		}
		limit := q.Limit
		if limit <= 0 || limit > 500 {
			limit = 100
		}
		out := map[string]any{
			"start_time": now.Add(-lookback).UnixMicro(),
			"end_time":   now.UnixMicro(),
			"limit":      limit,
		}
		if q.Service != "" {
			out["service"] = q.Service
		}
		return "search_traces", out, nil
	case "list_pod_events":
		q, _ := args.(ops.ClusterQuery)
		out := map[string]any{"limit": 100}
		if q.Namespace != "" {
			out["namespace"] = q.Namespace
		}
		if q.Limit > 0 && q.Limit <= 500 {
			out["limit"] = q.Limit
		}
		return "list_events", out, nil
	case "list_flux_events":
		q, _ := args.(ops.ClusterQuery)
		out := map[string]any{"limit": 100}
		if q.Namespace != "" {
			out["namespace"] = q.Namespace
		}
		if q.Limit > 0 && q.Limit <= 500 {
			out["limit"] = q.Limit
		}
		return "list_kustomizations", out, nil
	case "get_recent_commits":
		return tool, args, json.RawMessage(`{"commits":[]}`)
	default:
		return tool, args, nil
	}
}

// -----------------------------------------------------------------------------
// YAML decoding helpers for steward-workflows.yaml
// -----------------------------------------------------------------------------

func decodeStewardHatchetYAML(n *yamlNode) (StewardHatchetConfig, error) {
	var h StewardHatchetConfig
	if n == nil || n.kind == yamlNull {
		return h, nil
	}
	if n.kind != yamlMapping {
		return h, fmt.Errorf("steward: hatchet (line %d): expected mapping", n.line)
	}
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "url":
			v, err := f.asString("hatchet.url")
			if err != nil {
				return h, err
			}
			h.URL = strings.TrimSpace(v)
		case "token_file":
			v, err := f.asString("hatchet.token_file")
			if err != nil {
				return h, err
			}
			h.TokenFile = strings.TrimSpace(v)
		case "tenant_id":
			v, err := f.asString("hatchet.tenant_id")
			if err != nil {
				return h, err
			}
			h.TenantID = strings.TrimSpace(v)
		case "slots":
			v, err := f.asInt("hatchet.slots")
			if err != nil {
				return h, err
			}
			h.Slots = v
		case "labels":
			if f.kind != yamlMapping {
				return h, fmt.Errorf("steward: hatchet.labels (line %d): expected mapping", f.line)
			}
			h.Labels = make(map[string]string, len(f.keys))
			for _, lk := range f.keys {
				lv, err := f.fields[lk].asString("hatchet.labels." + lk)
				if err != nil {
					return h, err
				}
				h.Labels[lk] = lv
			}
		default:
			return h, fmt.Errorf("steward: hatchet: unknown field %q (line %d)", key, f.line)
		}
	}
	return h, nil
}

func decodeEndpointYAML(n *yamlNode, field string) (EndpointConfig, error) {
	var ep EndpointConfig
	if n == nil || n.kind == yamlNull {
		return ep, nil
	}
	if n.kind != yamlMapping {
		return ep, fmt.Errorf("steward: %s (line %d): expected mapping", field, n.line)
	}
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "name":
			v, err := f.asString(field + ".name")
			if err != nil {
				return ep, err
			}
			ep.Name = strings.TrimSpace(v)
		case "url":
			v, err := f.asString(field + ".url")
			if err != nil {
				return ep, err
			}
			ep.URL = strings.TrimSpace(v)
		case "token_file":
			v, err := f.asString(field + ".token_file")
			if err != nil {
				return ep, err
			}
			ep.TokenFile = strings.TrimSpace(v)
		case "timeout":
			v, err := f.asString(field + ".timeout")
			if err != nil {
				return ep, err
			}
			d, err := ParseDuration(v)
			if err != nil {
				return ep, fmt.Errorf("steward: %s.timeout: %w", field, err)
			}
			ep.Timeout = d
		default:
			return ep, fmt.Errorf("steward: %s: unknown field %q (line %d)", field, key, f.line)
		}
	}
	return ep, nil
}

func decodeEndpointListYAML(n *yamlNode, field string) ([]EndpointConfig, error) {
	if n == nil || n.kind == yamlNull {
		return nil, nil
	}
	if n.kind != yamlSequence {
		return nil, fmt.Errorf("steward: %s (line %d): expected sequence", field, n.line)
	}
	out := make([]EndpointConfig, 0, len(n.items))
	for i, it := range n.items {
		ep, err := decodeEndpointYAML(it, fmt.Sprintf("%s[%d]", field, i))
		if err != nil {
			return nil, err
		}
		out = append(out, ep)
	}
	return out, nil
}

func decodePlanningStoreYAML(n *yamlNode) (PlanningStoreConfig, error) {
	var ps PlanningStoreConfig
	if n == nil || n.kind == yamlNull {
		return ps, nil
	}
	if n.kind != yamlMapping {
		return ps, fmt.Errorf("steward: planning_store (line %d): expected mapping", n.line)
	}
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "dir":
			v, err := f.asString("planning_store.dir")
			if err != nil {
				return ps, err
			}
			ps.Dir = strings.TrimSpace(v)
		case "url":
			v, err := f.asString("planning_store.url")
			if err != nil {
				return ps, err
			}
			ps.URL = strings.TrimSpace(v)
		case "token_file":
			v, err := f.asString("planning_store.token_file")
			if err != nil {
				return ps, err
			}
			ps.TokenFile = strings.TrimSpace(v)
		case "repo":
			v, err := f.asString("planning_store.repo")
			if err != nil {
				return ps, err
			}
			ps.Repo = strings.TrimSpace(v)
		case "base_branch":
			v, err := f.asString("planning_store.base_branch")
			if err != nil {
				return ps, err
			}
			ps.BaseBranch = strings.TrimSpace(v)
		case "goals_path":
			v, err := f.asString("planning_store.goals_path")
			if err != nil {
				return ps, err
			}
			ps.GoalsPath = strings.TrimSpace(v)
		case "openspec_dir":
			v, err := f.asString("planning_store.openspec_dir")
			if err != nil {
				return ps, err
			}
			ps.OpenSpecDir = strings.TrimSpace(v)
		default:
			return ps, fmt.Errorf("steward: planning_store: unknown field %q (line %d)", key, f.line)
		}
	}
	return ps, nil
}

func decodeBoundedRemediationYAML(n *yamlNode) (ops.BoundedRemediationPolicy, error) {
	var p ops.BoundedRemediationPolicy
	if n == nil || n.kind == yamlNull {
		return p, nil
	}
	if n.kind != yamlMapping {
		return p, fmt.Errorf("steward: bounded_remediation (line %d): expected mapping", n.line)
	}
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "enabled":
			v, err := f.asBool("bounded_remediation.enabled")
			if err != nil {
				return p, err
			}
			p.Enabled = v
		case "allow_bounded_pr_merge":
			v, err := f.asBool("bounded_remediation.allow_bounded_pr_merge")
			if err != nil {
				return p, err
			}
			p.AllowBoundedPRMerge = v
		case "cooldown":
			v, err := f.asString("bounded_remediation.cooldown")
			if err != nil {
				return p, err
			}
			d, err := ParseDuration(v)
			if err != nil {
				return p, fmt.Errorf("steward: bounded_remediation.cooldown: %w", err)
			}
			p.Cooldown = d
		case "anti_thrash_window":
			v, err := f.asString("bounded_remediation.anti_thrash_window")
			if err != nil {
				return p, err
			}
			d, err := ParseDuration(v)
			if err != nil {
				return p, fmt.Errorf("steward: bounded_remediation.anti_thrash_window: %w", err)
			}
			p.AntiThrashWindow = d
		case "max_attempts_per_window":
			v, err := f.asInt("bounded_remediation.max_attempts_per_window")
			if err != nil {
				return p, err
			}
			p.MaxAttemptsPerWindow = v
		case "protected_paths":
			v, err := f.asStringSlice("bounded_remediation.protected_paths")
			if err != nil {
				return p, err
			}
			p.ProtectedPaths = v
		default:
			return p, fmt.Errorf("steward: bounded_remediation: unknown field %q (line %d)", key, f.line)
		}
	}
	return p, nil
}

func decodeWorkflowTogglesYAML(n *yamlNode) (map[string]WorkflowToggle, error) {
	if n == nil || n.kind == yamlNull {
		return nil, nil
	}
	if n.kind != yamlMapping {
		return nil, fmt.Errorf("steward: workflows (line %d): expected mapping", n.line)
	}
	validWorkflows := map[string]bool{
		WorkflowOpsTriage:      true,
		WorkflowOpsRepair:      true,
		WorkflowReleaseSteward: true,
		WorkflowSpecSteward:    true,
		WorkflowPlannerSteward: true,
	}
	out := make(map[string]WorkflowToggle, len(n.keys))
	for _, wfName := range n.keys {
		if !validWorkflows[wfName] {
			return nil, fmt.Errorf("steward: workflows: unknown workflow %q (line %d)", wfName, n.fields[wfName].line)
		}
		fn := n.fields[wfName]
		var toggle WorkflowToggle
		if fn.kind == yamlNull {
			out[wfName] = toggle
			continue
		}
		if fn.kind != yamlMapping {
			return nil, fmt.Errorf("steward: workflows.%s (line %d): expected mapping", wfName, fn.line)
		}
		for _, k := range fn.keys {
			sub := fn.fields[k]
			switch k {
			case "enabled":
				v, err := sub.asBool("workflows." + wfName + ".enabled")
				if err != nil {
					return nil, err
				}
				toggle.Enabled = &v
			case "dry_run":
				v, err := sub.asBool("workflows." + wfName + ".dry_run")
				if err != nil {
					return nil, err
				}
				toggle.DryRun = v
			case "config_file":
				v, err := sub.asString("workflows." + wfName + ".config_file")
				if err != nil {
					return nil, err
				}
				toggle.ConfigFile = strings.TrimSpace(v)
			case "cron":
				v, err := sub.asString("workflows." + wfName + ".cron")
				if err != nil {
					return nil, err
				}
				toggle.Cron = strings.TrimSpace(v)
			case "verification_env":
				v, err := sub.asString("workflows." + wfName + ".verification_env")
				if err != nil {
					return nil, err
				}
				toggle.VerificationEnv = strings.TrimSpace(v)
			case "env_mode":
				v, err := sub.asString("workflows." + wfName + ".env_mode")
				if err != nil {
					return nil, err
				}
				toggle.EnvMode = strings.TrimSpace(v)
			default:
				return nil, fmt.Errorf("steward: workflows.%s: unknown field %q (line %d)", wfName, k, sub.line)
			}
		}
		out[wfName] = toggle
	}
	return out, nil
}

func decodeTLSYAML(n *yamlNode) (config.TLS, error) {
	var t config.TLS
	if n == nil || n.kind == yamlNull {
		return t, nil
	}
	if n.kind != yamlMapping {
		return t, fmt.Errorf("steward: tls (line %d): expected mapping", n.line)
	}
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "cert_file":
			v, err := f.asString("tls.cert_file")
			if err != nil {
				return t, err
			}
			t.CertFile = strings.TrimSpace(v)
		case "key_file":
			v, err := f.asString("tls.key_file")
			if err != nil {
				return t, err
			}
			t.KeyFile = strings.TrimSpace(v)
		case "ca_file":
			v, err := f.asString("tls.ca_file")
			if err != nil {
				return t, err
			}
			t.CAFile = strings.TrimSpace(v)
		case "server_name":
			v, err := f.asString("tls.server_name")
			if err != nil {
				return t, err
			}
			t.ServerName = strings.TrimSpace(v)
		default:
			return t, fmt.Errorf("steward: tls: unknown field %q (line %d)", key, f.line)
		}
	}
	return t, nil
}

func firstNonEmptyStr(vs ...string) string {
	for _, v := range vs {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

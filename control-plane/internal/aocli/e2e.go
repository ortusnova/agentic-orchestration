package aocli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/e2e"
)

// durationOrSecondsFlag parses either Go duration strings ("10m", "90s") or
// numeric seconds ("600") for `--timeout` / `--probe-timeout`.
type durationOrSecondsFlag struct {
	val time.Duration
}

func (d *durationOrSecondsFlag) String() string {
	return d.val.String()
}

func (d *durationOrSecondsFlag) Set(s string) error {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return errors.New("duration cannot be empty")
	}
	if parsed, err := time.ParseDuration(trimmed); err == nil {
		if parsed <= 0 {
			return fmt.Errorf("duration must be positive: %q", s)
		}
		d.val = parsed
		return nil
	}
	secs, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || secs <= 0 {
		return fmt.Errorf("invalid duration %q (expected e.g. 10m, 90s, or seconds)", s)
	}
	d.val = time.Duration(secs * float64(time.Second))
	return nil
}

func runE2ECmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao e2e", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)

	var (
		envProfile           string
		deployEnv            string
		flowsPath            string
		overlays             stringSliceFlag
		authMode             string
		controlURL           string
		urlAlias             string
		egressURL            string
		acpURL               string
		hatchetURL           string
		hatchetTenant        string
		hatchetTokenFile     string
		oidcIssuer           string
		oidcClientID         string
		oidcDeviceClientID   string
		fakeLLMURL           string
		fakeGitURL           string
		orgContextURL        string
		kubeconfig           string
		targetRepo           string
		faultModel           string
		sessionProfile       string
		operatorTokenFile    string
		approverTokenFile    string
		controlTokenFile     string
		eventIntakeTokenFile string
		allowExternalProbes  bool
		allowDummyLLMKey     bool
		allowOfflineForge    bool
		externalResultsPath  string
		filter               string
		jsonOutput           = g.JSON
		enforceRatchet       bool
		timeoutFlag          = durationOrSecondsFlag{val: 10 * time.Minute}
		probeTimeoutFlag     = durationOrSecondsFlag{val: 2 * time.Minute}
	)

	fs.StringVar(&g.ConfigFile, "config", g.ConfigFile, "path to declarative ao config.yml (default: $AO_CONFIG or $XDG_CONFIG_HOME/ao/config.yml)")
	fs.StringVar(&envProfile, "env", "local", "target E2E profile name from flows.yaml/overlays (default: local)")
	fs.StringVar(&deployEnv, "deploy-env", "", "deploy_env payload value for steward workflow triggers (env: AO_E2E_DEPLOY_ENV; default: dev)")
	fs.StringVar(&flowsPath, "flows", "", "path to base e2e/flows.yaml (auto-discovered if omitted)")
	fs.Var(&overlays, "overlay", "path to overlay YAML file (repeatable)")
	fs.StringVar(&authMode, "auth-mode", "", "authentication mode: oidc or bearer (default: bearer when token files set, else oidc)")
	fs.StringVar(&controlURL, "control-url", "", "ao-control base URL (default: http://ao.localhost:8793)")
	fs.StringVar(&urlAlias, "url", g.URL, "alias for --control-url")
	fs.StringVar(&egressURL, "egress-url", "", "optional direct ao-egress base URL (env: AO_E2E_EGRESS_URL)")
	fs.StringVar(&acpURL, "acp-url", "", "optional direct ao-acp base URL (env: AO_E2E_ACP_URL)")
	fs.StringVar(&hatchetURL, "hatchet-url", "", "optional Hatchet API base URL (env: AO_E2E_HATCHET_URL)")
	fs.StringVar(&hatchetTenant, "hatchet-tenant", "", "optional Hatchet tenant UUID (env: AO_E2E_HATCHET_TENANT)")
	fs.StringVar(&hatchetTokenFile, "hatchet-token-file", "", "optional Hatchet bearer token file (env: AO_E2E_HATCHET_TOKEN_FILE)")
	fs.StringVar(&oidcIssuer, "oidc-issuer", "", "OIDC issuer URL (default: http://dex.localhost:5556/dex)")
	fs.StringVar(&oidcClientID, "oidc-client-id", "", "optional browser OIDC client ID")
	fs.StringVar(&oidcDeviceClientID, "oidc-device-client-id", "", "optional device-flow OIDC client ID")
	fs.StringVar(&fakeLLMURL, "fake-llm-url", "", "fake-llm admin base URL (default: http://fake-llm.localhost:8090)")
	fs.StringVar(&fakeGitURL, "fake-git-url", "", "fake-git REST/smart-HTTP base URL (default: http://fake-git.localhost:8091)")
	fs.StringVar(&orgContextURL, "org-context-url", "", "optional org-context MCP base URL (env: AO_E2E_ORG_CONTEXT_URL)")
	fs.StringVar(&kubeconfig, "kubeconfig", "", "optional kubeconfig path (env: KUBECONFIG)")
	fs.StringVar(&targetRepo, "target-repo", "", "target repository slug for workstream probes (default: demo/sample-app)")
	fs.StringVar(&faultModel, "fault-model", "", "model alias triggering deterministic 429 failover (default: fault-primary)")
	fs.StringVar(&sessionProfile, "session-profile", "", "interactive session profile name for session probes (env: AO_E2E_SESSION_PROFILE, default: standard)")
	fs.StringVar(&operatorTokenFile, "operator-token-file", "", "bearer token file for operator persona")
	fs.StringVar(&approverTokenFile, "approver-token-file", "", "bearer token file for approver persona")
	fs.StringVar(&controlTokenFile, "control-token-file", "", "bearer token file for control/romcp/org-context endpoints")
	fs.StringVar(&eventIntakeTokenFile, "event-intake-token-file", "", "optional dedicated bearer token file for POST /v1/events/intake")
	fs.BoolVar(&allowExternalProbes, "allow-external-probes", false, "defer unregistered overlay probes instead of failing closed")
	fs.BoolVar(&allowDummyLLMKey, "allow-dummy-llm-key", false, "rehearsal-only: verify org-context MCP and egress /v1/llm/embeddings routing plumbing without requiring live upstream embedding inference")
	fs.BoolVar(&allowOfflineForge, "allow-offline-forge", false, "rehearsal-only: accept typed 502 forge_error on GET /api/v1/spec-prs after 401 fail-closed and planning checks when no live forge token is configured")
	fs.StringVar(&externalResultsPath, "external-results", "", "JSON file of external probe outcomes to merge into unified scoring")
	fs.StringVar(&filter, "filter", "", "substring filter matching flow ID or probe ID")
	fs.BoolVar(&jsonOutput, "json", jsonOutput, "emit machine-readable JSON coverage scorecard")
	fs.BoolVar(&enforceRatchet, "enforce-ratchet", false, "exit non-zero if behavioral coverage is below ratchet floor or any probe fails")
	fs.Var(&timeoutFlag, "timeout", "overall E2E suite timeout (default: 10m)")
	fs.Var(&probeTimeoutFlag, "probe-timeout", "per-probe execution timeout (default: 2m)")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	clientCfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}

	resolvedControlURL := firstNonEmpty(
		controlURL,
		urlAlias,
		opts.Env("AO_E2E_CONTROL_URL"),
		resolveBaseURLWithConfig(g, opts.Env, clientCfg),
		e2e.DefaultControlURL,
	)

	cfg := e2e.Config{
		Env:                  firstNonEmpty(envProfile, opts.Env("AO_E2E_ENV"), "local"),
		DeployEnv:            firstNonEmpty(deployEnv, opts.Env("AO_E2E_DEPLOY_ENV")),
		FlowsPath:            firstNonEmpty(flowsPath, opts.Env("AO_E2E_FLOWS")),
		Overlays:             overlays,
		AuthMode:             firstNonEmpty(authMode, opts.Env("AO_E2E_AUTH_MODE")),
		ControlURL:           resolvedControlURL,
		EgressURL:            firstNonEmpty(egressURL, opts.Env("AO_E2E_EGRESS_URL")),
		ACPURL:               firstNonEmpty(acpURL, opts.Env("AO_E2E_ACP_URL")),
		HatchetURL:           firstNonEmpty(hatchetURL, opts.Env("AO_E2E_HATCHET_URL")),
		HatchetTenant:        firstNonEmpty(hatchetTenant, opts.Env("AO_E2E_HATCHET_TENANT")),
		HatchetTokenFile:     firstNonEmpty(hatchetTokenFile, opts.Env("AO_E2E_HATCHET_TOKEN_FILE")),
		OIDCIssuer:           firstNonEmpty(oidcIssuer, opts.Env("AO_OIDC_ISSUER"), e2e.DefaultOIDCIssuer),
		OIDCClientID:         firstNonEmpty(oidcClientID, opts.Env("AO_OIDC_CLIENT_ID")),
		OIDCDeviceClientID:   firstNonEmpty(oidcDeviceClientID, opts.Env("AO_OIDC_DEVICE_CLIENT_ID")),
		FakeLLMURL:           firstNonEmpty(fakeLLMURL, opts.Env("AO_E2E_FAKE_LLM_URL"), e2e.DefaultFakeLLMURL),
		FakeGitURL:           firstNonEmpty(fakeGitURL, opts.Env("AO_E2E_FAKE_GIT_URL"), e2e.DefaultFakeGitURL),
		OrgContextURL:        firstNonEmpty(orgContextURL, opts.Env("AO_E2E_ORG_CONTEXT_URL")),
		Kubeconfig:           firstNonEmpty(kubeconfig, opts.Env("KUBECONFIG")),
		TargetRepo:           firstNonEmpty(targetRepo, opts.Env("AO_E2E_TARGET_REPO"), e2e.DefaultTargetRepo),
		FaultModel:           firstNonEmpty(faultModel, opts.Env("AO_E2E_FAULT_MODEL"), e2e.DefaultFaultModel),
		SessionProfile:       firstNonEmpty(sessionProfile, opts.Env("AO_E2E_SESSION_PROFILE"), e2e.DefaultSessionProfile),
		OperatorTokenFile:    firstNonEmpty(operatorTokenFile, opts.Env("AO_E2E_OPERATOR_TOKEN_FILE")),
		ApproverTokenFile:    firstNonEmpty(approverTokenFile, opts.Env("AO_E2E_APPROVER_TOKEN_FILE")),
		ControlTokenFile:     firstNonEmpty(controlTokenFile, opts.Env("AO_E2E_CONTROL_TOKEN_FILE")),
		EventIntakeTokenFile: firstNonEmpty(eventIntakeTokenFile, opts.Env("AO_E2E_EVENT_INTAKE_TOKEN_FILE")),
		AllowExternalProbes:  allowExternalProbes,
		AllowDummyLLMKey:     allowDummyLLMKey || strings.EqualFold(strings.TrimSpace(opts.Env("AO_E2E_ALLOW_DUMMY_LLM_KEY")), "true"),
		AllowOfflineForge:    allowOfflineForge || strings.EqualFold(strings.TrimSpace(opts.Env("AO_E2E_ALLOW_OFFLINE_FORGE")), "true"),
		ExternalResultsPath:  externalResultsPath,
		Filter:               filter,
		JSONOutput:           jsonOutput,
		EnforceRatchet:       enforceRatchet,
		Timeout:              timeoutFlag.val,
		ProbeTimeout:         probeTimeoutFlag.val,
		HTTPClient:           opts.HTTPClient,
		Stdout:               opts.Stdout,
		Stderr:               opts.Stderr,
		RunAO: func(subCtx context.Context, subArgs []string, stdin io.Reader, stdout, stderr io.Writer, env map[string]string) int {
			return Run(subCtx, subArgs, Options{
				Env: func(k string) string {
					if env != nil {
						if v, ok := env[k]; ok {
							return v
						}
					}
					return opts.Env(k)
				},
				Stdin:      stdin,
				Stdout:     stdout,
				Stderr:     stderr,
				HTTPClient: opts.HTTPClient,
				Now:        opts.Now,
				Sleep:      opts.Sleep,
			})
		},
	}

	runner, err := e2e.NewRunner(cfg)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao e2e: %v\n", err)
		return ExitUsage
	}

	report, err := runner.Run(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			_, _ = fmt.Fprintln(opts.Stderr, "ao e2e: interrupted")
			return ExitInterrupted
		}
		_, _ = fmt.Fprintf(opts.Stderr, "ao e2e: %v\n", err)
		return ExitError
	}

	if jsonOutput {
		if err := writeJSON(opts.Stdout, report); err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao e2e: encode JSON report: %v\n", err)
			return ExitError
		}
	} else {
		_, _ = io.WriteString(opts.Stdout, e2e.FormatReportTable(report))
	}

	if report.Failed > 0 {
		return ExitError
	}
	if enforceRatchet && !report.RatchetPassed {
		return ExitError
	}
	return ExitOK
}

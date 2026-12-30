package aocli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const launchUsage = `Usage:
  ao launch [--mode ao|direct] [flags] -- <harness> [harness-args...]
  ao launch --mode ao [--workspace URI] [--profile standard] [--model alias] [--nested|--no-nested] [--acp]

Modes:
  ao      Run sandboxed through AO using only AO's configured models/providers (subagents
          also sandboxed via AO MCP). With '-- <harness>', launches the harness in ao mode;
          without a harness command, creates and attaches to an AO interactive sandbox session.
  direct  Run the harness directly on localhost against its own providers and tools while
          forwarding OTLP telemetry to the local ao telemetry-proxy.
`

func runLaunchCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao launch", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	fs.Usage = func() {
		_, _ = fmt.Fprint(opts.Stderr, launchUsage)
	}
	g.register(fs)

	var (
		mode         string
		telemetryURL string
		workspaceURI string
		profile      string
		model        string
		nested       *bool
		acpMode      bool
		noAttach     bool
		printEnvOnly bool
	)
	fs.StringVar(&mode, "mode", "", "session mode: ao or direct (default: config.yml telemetry.execution_mode or direct)")
	fs.StringVar(&telemetryURL, "telemetry-url", "", "local OTLP/HTTP endpoint for harness telemetry (default: config.yml telemetry.proxy_url or http://127.0.0.1:4318)")
	fs.StringVar(&workspaceURI, "workspace", "", "sandbox workspace URI (auto-detected from git remote or scratch:// when omitted)")
	fs.StringVar(&profile, "profile", "standard", "sandbox session profile (ao mode without a harness command)")
	fs.StringVar(&model, "model", "", "initial model alias (ao mode without a harness command)")
	fs.Var(&boolTargetFlag{target: &nested, value: true}, "nested", "request nested smolvm sandbox (ao mode)")
	fs.Var(&boolTargetFlag{target: &nested, value: false}, "no-nested", "request non-nested gVisor warm pool (ao mode)")
	fs.BoolVar(&acpMode, "acp", false, "bridge stdio to WS /api/v1/acp after creating sandbox session")
	fs.BoolVar(&noAttach, "no-attach", false, "create sandbox session and print details without attaching")
	fs.BoolVar(&printEnvOnly, "print-env", false, "print computed environment variables as JSON without executing the harness")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}
	mode = NormalizeExecutionMode(firstNonEmpty(mode, opts.Env("AO_EXECUTION_MODE"), cfg.EffectiveExecutionMode()))
	telemetryURL = firstNonEmpty(telemetryURL, opts.Env("AO_TELEMETRY_PROXY_URL"), cfg.EffectiveTelemetryProxyURL())

	switch mode {
	case "direct":
		return runLaunchLocalHarness(ctx, mode, telemetryURL, printEnvOnly, fs.Args(), g, cfg, opts)
	case "ao":
		if len(fs.Args()) > 0 || printEnvOnly {
			return runLaunchLocalHarness(ctx, mode, telemetryURL, printEnvOnly, fs.Args(), g, cfg, opts)
		}
		return runLaunchSandboxSession(ctx, workspaceURI, profile, model, nested, acpMode, noAttach, g, opts)
	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: invalid --mode %q (expected ao or direct)\n", mode)
		return ExitUsage
	}
}

func runLaunchLocalHarness(
	ctx context.Context,
	mode string,
	telemetryURL string,
	printEnvOnly bool,
	cmdArgs []string,
	g *globalFlags,
	cfg ClientConfigFile,
	opts Options,
) int {
	if len(cmdArgs) == 0 && !printEnvOnly {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: launch requires a harness command (e.g. `ao launch --mode ao -- pi`)")
		return ExitUsage
	}

	harnessName := "unknown"
	if len(cmdArgs) > 0 {
		harnessName = normalizeHarnessName(cmdArgs[0])
	}
	baseURL := resolveBaseURLWithConfig(g, opts.Env, cfg)
	envOverrides := buildLocalHarnessEnv(mode, harnessName, telemetryURL, baseURL, opts.Env)

	if printEnvOnly {
		_ = writeJSON(opts.Stdout, map[string]any{
			"mode":    mode,
			"harness": harnessName,
			"env":     envOverrides,
		})
		return ExitOK
	}

	// #nosec G204 -- operator explicitly invokes their chosen local harness binary
	cmd := exec.CommandContext(ctx, cmdArgs[0], cmdArgs[1:]...)
	cmd.Stdin = opts.Stdin
	cmd.Stdout = opts.Stdout
	cmd.Stderr = opts.Stderr
	cmd.Env = mergeProcessEnv(os.Environ(), envOverrides)

	if err := cmd.Run(); err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return exitErr.ExitCode()
		}
		_, _ = fmt.Fprintf(opts.Stderr, "ao: failed to launch %s: %v\n", cmdArgs[0], err)
		return ExitError
	}
	return ExitOK
}

func runLaunchSandboxSession(
	ctx context.Context,
	workspaceURI string,
	profile string,
	model string,
	nested *bool,
	acpMode bool,
	noAttach bool,
	g *globalFlags,
	opts Options,
) int {
	client, _, rc := newClientFromFlags(ctx, g, opts)
	if rc != ExitOK {
		return rc
	}
	ws := strings.TrimSpace(workspaceURI)
	if ws == "" {
		ws = detectWorkspaceURI(ctx, ".")
	}

	req := CreateSessionRequest{
		Profile:      profile,
		WorkspaceURI: ws,
		Model:        model,
		Nested:       nested,
	}
	data, err := client.CreateSession(ctx, req)
	if err != nil {
		return handleClientError(err, opts.Stderr)
	}
	sessMap, _ := data["session"].(map[string]any)
	if sessMap == nil {
		sessMap = data
	}
	sid := stringField(sessMap, "id", "")
	if g.JSON || noAttach {
		if g.JSON {
			_ = writeJSON(opts.Stdout, data)
		} else {
			_, _ = fmt.Fprintf(opts.Stdout, "Started AO sandbox session %s (backend=%s, profile=%s, workspace=%s)\n",
				sid, stringField(sessMap, "backend", "-"), stringField(sessMap, "profile", profile), stringField(sessMap, "workspace_uri", ws))
		}
		return ExitOK
	}

	_, _ = fmt.Fprintf(opts.Stderr, "[ao] started sandbox session %s (backend=%s, workspace=%s)\n",
		sid, stringField(sessMap, "backend", "-"), stringField(sessMap, "workspace_uri", ws))

	if acpMode {
		return runACPProxyCmd(ctx, nil, g, opts)
	}
	return runAttachCmd(ctx, []string{"--session", sid}, g, opts)
}

func buildLocalHarnessEnv(mode, harnessName, telemetryURL, controlPlaneURL string, getenv func(string) string) map[string]string {
	cleanOTLP := strings.TrimRight(strings.TrimSpace(telemetryURL), "/")
	if cleanOTLP == "" {
		cleanOTLP = "http://" + defaultTelemetryListenAddr
	}
	resourceAttrs := []string{
		"agent.harness=" + harnessName,
		"ao.execution_mode=" + mode,
	}
	if existing := strings.TrimSpace(getenv("OTEL_RESOURCE_ATTRIBUTES")); existing != "" {
		filtered := make([]string, 0, 4)
		for part := range strings.SplitSeq(existing, ",") {
			p := strings.TrimSpace(part)
			if p == "" {
				continue
			}
			k, _, _ := strings.Cut(p, "=")
			lk := strings.ToLower(strings.TrimSpace(k))
			if lk == "agent.harness" || lk == "ao.execution_mode" {
				continue
			}
			filtered = append(filtered, p)
		}
		resourceAttrs = append(filtered, resourceAttrs...)
	}

	env := map[string]string{
		"AO_EXECUTION_MODE":            mode,
		"OTEL_EXPORTER_OTLP_ENDPOINT":  cleanOTLP,
		"OTEL_EXPORTER_OTLP_PROTOCOL":  "http/json",
		"OTEL_TRACES_EXPORTER":         "otlp",
		"OTEL_METRICS_EXPORTER":        "otlp",
		"OTEL_LOGS_EXPORTER":           "otlp",
		"OTEL_RESOURCE_ATTRIBUTES":     strings.Join(resourceAttrs, ","),
		"CLAUDE_CODE_ENABLE_TELEMETRY": "1",
	}
	if controlPlaneURL != "" {
		env["AO_URL"] = controlPlaneURL
	}
	if mode == "ao" {
		env["AO_MODE"] = "ao"
	} else {
		env["AO_MODE"] = "direct"
	}
	return env
}

func normalizeHarnessName(bin string) string {
	base := strings.ToLower(strings.TrimSpace(filepath.Base(bin)))
	switch base {
	case "claude", "claude-code":
		return "claude-code"
	case "opencode", "opencode2":
		return "opencode"
	case "codex":
		return "codex"
	case "pi":
		return "pi"
	case "agy", "antigravity":
		return "antigravity"
	default:
		if base == "" {
			return "unknown"
		}
		return base
	}
}

func mergeProcessEnv(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, replaced := overrides[k]; replaced {
				continue
			}
		}
		out = append(out, entry)
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}
	return out
}

// detectWorkspaceURI inspects git remote origin in dir to produce a canonical
// git://owner/repo workspace URI, falling back to scratch://local.
func detectWorkspaceURI(ctx context.Context, dir string) string {
	// #nosec G204 -- fixed git binary with literal subcommand inspecting local repository origin
	cmd := exec.CommandContext(ctx, "git", "-C", filepath.Clean(dir), "config", "--get", "remote.origin.url")
	raw, err := cmd.Output()
	if err != nil {
		return "scratch://local"
	}
	if parsed := gitRemoteToWorkspaceURI(strings.TrimSpace(string(raw))); parsed != "" {
		return parsed
	}
	return "scratch://local"
}

func gitRemoteToWorkspaceURI(remote string) string {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return ""
	}
	remote = strings.TrimSuffix(remote, ".git")
	if strings.HasPrefix(remote, "git@") {
		if _, pathPart, ok := strings.Cut(remote, ":"); ok {
			pathPart = strings.TrimLeft(pathPart, "/")
			if pathPart != "" {
				return "git://" + pathPart
			}
		}
	}
	if u, err := url.Parse(remote); err == nil && u.Path != "" {
		pathPart := strings.TrimLeft(u.Path, "/")
		if pathPart != "" {
			return "git://" + pathPart
		}
	}
	return ""
}

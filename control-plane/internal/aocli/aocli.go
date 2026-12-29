package aocli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Options configures a CLI invocation (all external dependencies are injectable
// for deterministic offline tests).
type Options struct {
	Env               func(string) string
	Stdin             io.Reader
	ExplicitStdin     bool
	Stdout            io.Writer
	Stderr            io.Writer
	HTTPClient        *http.Client
	Now               func() time.Time
	Sleep             func(context.Context, time.Duration) error
	AuthorizeCallback func(ctx context.Context, authURL string) (code, state string, err error)
	DrainTimeout      time.Duration
}

const topLevelUsage = `ao - thin operator CLI for autonomous-ops control-plane workflows

Usage:
  ao [global flags] <command> [command flags] [args]

Commands:
  login            authenticate via OIDC Device Flow (RFC 8628) or PKCE
  logout           clear stored credentials and end control-plane session
  goal             manage operator goals (list, add, pause, resume, reprioritize)
  workstream       manage durable workstreams (list, get, create, cancel)
  budget-override  grant additional USD/token budget or reset runaway lock
  catalog          manage tenant catalog resources (flows, workclasses, projects, repos, quotas, provider-routes)
  provider         list and onboard implemented LLM/ACP providers (list, setup)
  tenant           manage tenants and user RBAC memberships (list, create, members)
  onboard          inspect readiness or declaratively bootstrap a tenant (status, bootstrap)
  inbox            show unified ranked human-attention & backlog inbox
  spec-prs         list open spec-store PRs
  usage            show LLM billing modes, token totals, API spend, and subscription quotas (alias: quotas)
  approve          approve a pending HITL gate or RBAC story
  reject           reject a pending HITL gate or RBAC story
  attach           attach interactively to a live workstream or session SSE stream
  run              run any interactive harness or command inside an isolated AO sandbox PTY
  shell            open an interactive bash shell inside an isolated AO sandbox PTY
  session          manage interactive sandbox sessions (create, list, get, checkpoint, stop, delete, grant, attach, models)
  auth             manage personal LLM provider connections (connect, revoke, status)
  acp-proxy        bidirectional stdio-to-WebSocket ACP shim for editors and acp-ui
  mcp-serve        stdio JSON-RPC 2.0 MCP bridge forwarding to ao-control (/mcp/remote)
  launch           start a harness in ao/direct mode or attach to an AO sandbox session
  telemetry-proxy  loopback OTLP/HTTP proxy forwarding local harness telemetry to ao-control
  doctor           verify control-plane auth, OTLP relay, local telemetry proxy, MCP, and sessions
  config           inspect declarative ao client configuration (path, show)
  e2e              run portable behavioral E2E flow suite and evaluate coverage ratchet

Global Flags:
  --config            declarative config path (default: $AO_CONFIG or $XDG_CONFIG_HOME/ao/config.yml)
  --url               control-plane base URL (env: AO_URL, AO_CONTROL_PLANE_URL, or config.yml)
  --token             bearer API token (env: AO_TOKEN, AO_API_TOKEN)
  --token-file        file containing bearer API token (env: AO_API_TOKEN_FILE)
  --credentials-file  path to OIDC credentials.json (default: ~/.config/ao/credentials.json)
  --cookie            workbench_session cookie value (env: AO_SESSION_COOKIE)
  --header            extra HTTP header NAME:VALUE (repeatable)
  --timeout           HTTP request timeout in seconds (default: 15)
  --project           optional project slug filter/scope (env: AO_PROJECT, or config.yml)
  --tenant            optional tenant ID sent as X-Tenant-ID (env: AO_TENANT, AO_TENANT_ID, or config.yml)
  --json              emit machine-readable JSON output
`

// Run executes the ao CLI with argv (excluding argv[0]) and returns an exit code.
func Run(ctx context.Context, argv []string, opts Options) int {
	if opts.Env == nil {
		opts.Env = os.Getenv
	}
	if opts.Stdin == nil {
		opts.Stdin = os.Stdin
	}
	if opts.Stdout == nil {
		opts.Stdout = os.Stdout
	}
	if opts.Stderr == nil {
		opts.Stderr = os.Stderr
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	g := &globalFlags{
		Timeout: DefaultTimeout.Seconds(),
	}

	// Parse leading global flags (before the subcommand) while keeping all
	// remaining args for the subcommand parser.
	rootFS := flag.NewFlagSet("ao", flag.ContinueOnError)
	rootFS.SetOutput(opts.Stderr)
	rootFS.Usage = func() {
		_, _ = io.WriteString(opts.Stderr, topLevelUsage)
	}
	g.register(rootFS)

	if err := rootFS.Parse(argv); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return ExitOK
		}
		return ExitUsage
	}

	rest := rootFS.Args()
	if len(rest) == 0 {
		_, _ = io.WriteString(opts.Stderr, topLevelUsage)
		return ExitUsage
	}

	cmd := rest[0]
	cmdArgs := rest[1:]

	switch cmd {
	case "help", "-h", "--help":
		_, _ = io.WriteString(opts.Stdout, topLevelUsage)
		return ExitOK
	case "login":
		return runLoginCmd(ctx, cmdArgs, g, opts)
	case "logout":
		return runLogoutCmd(ctx, cmdArgs, g, opts)
	case "goal":
		return runGoalCmd(ctx, cmdArgs, g, opts)
	case "workstream", "workstreams":
		return runWorkstreamCmd(ctx, cmdArgs, g, opts)
	case "budget-override":
		return runBudgetOverrideCmd(ctx, cmdArgs, g, opts)
	case "catalog":
		return runCatalogCmd(ctx, cmdArgs, g, opts)
	case "provider", "providers":
		return runProviderCmd(ctx, cmdArgs, g, opts)
	case "tenant", "tenants":
		return runTenantCmd(ctx, cmdArgs, g, opts)
	case "onboard", "onboarding":
		return runOnboardCmd(ctx, cmdArgs, g, opts)
	case "inbox":
		return runInboxCmd(ctx, cmdArgs, g, opts)
	case "spec-prs":
		return runSpecPRsCmd(ctx, cmdArgs, g, opts)
	case "usage", "quotas":
		return runUsageCmd(ctx, cmdArgs, g, opts)
	case "approve", "reject":
		return runDecisionCmd(ctx, cmd, cmdArgs, g, opts)
	case "attach":
		return runAttachCmd(ctx, cmdArgs, g, opts)
	case "run":
		return runSandboxRunCmd(ctx, cmdArgs, g, opts)
	case "shell":
		return runSandboxShellCmd(ctx, cmdArgs, g, opts)
	case "session":
		return runSessionCmd(ctx, cmdArgs, g, opts)
	case "auth":
		return runAuthCmd(ctx, cmdArgs, g, opts)
	case "acp-proxy":
		return runACPProxyCmd(ctx, cmdArgs, g, opts)
	case "mcp-serve":
		return runMCPServeCmd(ctx, cmdArgs, g, opts)
	case "launch":
		return runLaunchCmd(ctx, cmdArgs, g, opts)
	case "telemetry-proxy":
		return runTelemetryProxyCmd(ctx, cmdArgs, g, opts)
	case "doctor":
		return runDoctorCmd(ctx, cmdArgs, g, opts)
	case "config":
		return runConfigCmd(ctx, cmdArgs, g, opts)
	case "e2e":
		return runE2ECmd(ctx, cmdArgs, g, opts)
	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown command %q\n\n%s", cmd, topLevelUsage)
		return ExitUsage
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func resolveBaseURL(g *globalFlags, getenv func(string) string) string {
	cfg, _, _, _ := LoadClientConfig(getenv, g.ConfigFile)
	return resolveBaseURLWithConfig(g, getenv, cfg)
}

func resolveTokenWithRefresh(ctx context.Context, hc *http.Client, g *globalFlags, getenv func(string) string, nowFn func() time.Time) (string, error) {
	if tok := strings.TrimSpace(g.Token); tok != "" {
		return tok, nil
	}
	tokenFile := firstNonEmpty(g.TokenFile, getenv("AO_API_TOKEN_FILE"), getenv("AO_TOKEN_FILE"))
	if tokenFile != "" {
		tok, err := readTrimmedFile(tokenFile, getenv)
		if err != nil {
			return "", fmt.Errorf("cannot read token file %s: %w", tokenFile, err)
		}
		return tok, nil
	}
	if tok := firstNonEmpty(getenv("AO_TOKEN"), getenv("AO_API_TOKEN"), getenv("WORKBENCH_OPERATOR_TOKEN")); tok != "" {
		return tok, nil
	}
	cfg, _, _, err := LoadClientConfig(getenv, g.ConfigFile)
	if err != nil {
		return "", err
	}
	credsPath := resolveCredentialsPathWithConfig(getenv, g.CredentialsFile, cfg)
	return LoadOrRefreshStoredToken(ctx, hc, getenv, credsPath, nowFn), nil
}

type resolvedClientAuth struct {
	Token   string
	Cookie  string
	Headers map[string]string
}

// resolveClientAuth resolves the bearer token (with automatic OAuth2 refresh
// when expired), session cookie, extra headers, and X-Tenant-ID from flags/env/
// declarative config.yml in one shared choke point used by HTTP API commands,
// ao acp-proxy, ao mcp-serve, and ao telemetry-proxy.
func resolveClientAuth(ctx context.Context, g *globalFlags, opts Options) (resolvedClientAuth, int) {
	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return resolvedClientAuth{}, rc
	}
	token, err := resolveTokenWithRefresh(ctx, opts.HTTPClient, g, opts.Env, opts.Now)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return resolvedClientAuth{}, ExitUsage
	}
	extraHeaders, err := parseExtraHeaders(g.Headers)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return resolvedClientAuth{}, ExitUsage
	}
	tenant := resolveTenantWithConfig(g, opts.Env, cfg)
	if tenant != "" {
		hasTenantHeader := false
		for k := range extraHeaders {
			if strings.EqualFold(k, "X-Tenant-ID") {
				hasTenantHeader = true
				break
			}
		}
		if !hasTenantHeader {
			extraHeaders["X-Tenant-ID"] = tenant
		}
	}
	cookie := strings.TrimSpace(firstNonEmpty(g.Cookie, opts.Env("AO_SESSION_COOKIE")))
	return resolvedClientAuth{
		Token:   token,
		Cookie:  cookie,
		Headers: extraHeaders,
	}, ExitOK
}

func newClientFromFlags(ctx context.Context, g *globalFlags, opts Options) (*ControlPlaneClient, string, int) {
	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return nil, "", rc
	}
	auth, rc := resolveClientAuth(ctx, g, opts)
	if rc != ExitOK {
		return nil, "", rc
	}
	baseURL := resolveBaseURLWithConfig(g, opts.Env, cfg)
	if baseURL == "" {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: control-plane URL is required (set control_plane_url in ~/.config/ao/config.yml, AO_URL, or --url)")
		return nil, "", ExitUsage
	}
	project := resolveProjectWithConfig(g, opts.Env, cfg)
	timeout := resolveTimeoutWithConfig(g, cfg)
	client, err := NewControlPlaneClient(ClientConfig{
		BaseURL:    baseURL,
		Token:      secret.New(auth.Token),
		Cookie:     auth.Cookie,
		Headers:    auth.Headers,
		Timeout:    timeout,
		HTTPClient: opts.HTTPClient,
	})
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return nil, "", ExitUsage
	}
	return client, project, ExitOK
}

func handleClientError(err error, stderr io.Writer) int {
	if errors.Is(err, context.Canceled) {
		_, _ = fmt.Fprintln(stderr, "ao: interrupted")
		return ExitInterrupted
	}
	if authErr, ok := errors.AsType[*AuthError](err); ok {
		label := "permission denied"
		if authErr.Status == http.StatusUnauthorized {
			label = "authentication failed"
		}
		_, _ = fmt.Fprintf(stderr, "ao: %s (HTTP %d): %s\n", label, authErr.Status, authErr.Message)
		return ExitAuth
	}
	if cpErr, ok := errors.AsType[*ControlPlaneError](err); ok {
		statusPart := ""
		if cpErr.Status != 0 {
			statusPart = fmt.Sprintf(" (HTTP %d)", cpErr.Status)
		}
		_, _ = fmt.Fprintf(stderr, "ao: error%s: %s\n", statusPart, cpErr.Message)
		return ExitError
	}
	_, _ = fmt.Fprintf(stderr, "ao: %v\n", err)
	return ExitError
}

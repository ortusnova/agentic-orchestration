// cp-egress is the egress gate behind Pomerium's egress route
// (internal/egress).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func main() {
	// An attempt's nono runs this for each GitHub request (egress.ForgeTokens).
	if len(os.Args) > 1 && os.Args[1] == egress.CredentialCommand {
		if len(os.Args) != 4 {
			fmt.Fprintln(os.Stderr, "usage: cp-egress", egress.CredentialCommand, "DIR bearer|basic")
			os.Exit(2)
		}
		if err := egress.Credential(os.Args[2], os.Args[3], os.Getenv("NONO_CACHE_SCOPE"), os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "cp-egress:", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cp-egress:", err)
		os.Exit(1)
	}
}

type cpEgressConfig struct {
	egress.Config
	ReadOnlyMCP   *romcp.Config
	EventIntake   *workstream.IntakeConfig
	WorkstreamMCP *workstream.MCPConfig
}

func run() error {
	listen, cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	g, err := egress.New(cfg.Config, log)
	if err != nil {
		return err
	}
	handler, err := buildLegacyHandler(g, cfg, log)
	if err != nil {
		g.Close()
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ran := make(chan struct{})
	go func() { g.Run(ctx); close(ran) }()
	defer func() { stop(); <-ran }()
	srv := &http.Server{Addr: listen, Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	if cfg.WorkClasses != nil {
		log.Info("egress gate listening",
			slog.String("addr", listen),
			slog.String("nono", cfg.Nono),
			slog.Int("workclasses", len(cfg.WorkClasses.IDs())))
	} else {
		log.Info("egress gate listening", slog.String("addr", listen), slog.String("nono", cfg.Nono))
	}
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func buildLegacyHandler(g *egress.Gate, cfg cpEgressConfig, log *slog.Logger) (http.Handler, error) {
	var roRouter *romcp.Router
	if cfg.ReadOnlyMCP != nil {
		roCfg := *cfg.ReadOnlyMCP
		if roCfg.Logger == nil {
			roCfg.Logger = log
		}
		if roCfg.Authenticator == nil {
			internalTokens := make([]string, 0, 1+len(g.GatewayInternalTokens()))
			if tok := strings.TrimSpace(g.ControlToken()); tok != "" {
				internalTokens = append(internalTokens, tok)
			}
			internalTokens = append(internalTokens, g.GatewayInternalTokens()...)
			roCfg.Authenticator = &romcp.IntrospectAuthenticator{
				IdentityHeader: g.IdentityHeader(),
				AllowedFlows:   roCfg.AllowedFlows,
				InternalTokens: internalTokens,
				Introspect: func(ctx context.Context, token string) (*romcp.TokenGrant, error) {
					grant, err := g.Introspect(ctx, token)
					if err != nil || grant == nil {
						return nil, err
					}
					return &romcp.TokenGrant{
						Job:          grant.Job,
						Attempt:      grant.Attempt,
						Flow:         grant.Flow,
						WorkstreamID: grant.WorkstreamID,
						AllowedMCP:   grant.AllowedMCP,
					}, nil
				},
			}
		}
		if roCfg.FactoryState.EgressUsageProvider == nil && roCfg.FactoryState.EgressUsageURL == "" {
			roCfg.FactoryState.EgressUsageProvider = func(_ context.Context, job, workstreamID string) (any, error) {
				return g.UsageSnapshot(job, workstreamID), nil
			}
		}
		rt, err := romcp.NewRouter(roCfg)
		if err != nil {
			return nil, fmt.Errorf("readonly mcp: %w", err)
		}
		roRouter = rt
	}
	var wsMCP *workstream.MCPServer
	if cfg.WorkstreamMCP != nil {
		wsCfg := *cfg.WorkstreamMCP
		if wsCfg.Logger == nil {
			wsCfg.Logger = log
		}
		if wsCfg.Authenticator == nil {
			wsCfg.Authenticator = &workstream.IntrospectAuthenticator{
				IdentityHeader: g.IdentityHeader(),
				AllowedFlows:   wsCfg.AllowedFlows,
				Introspect: func(ctx context.Context, token string) (*workstream.TokenGrant, error) {
					grant, err := g.Introspect(ctx, token)
					if err != nil || grant == nil {
						return nil, err
					}
					return &workstream.TokenGrant{
						Job:          grant.Job,
						Attempt:      grant.Attempt,
						Flow:         grant.Flow,
						WorkstreamID: grant.WorkstreamID,
						WorkClass:    grant.WorkClass,
						SpawnDepth:   grant.SpawnDepth,
						AllowedMCP:   grant.AllowedMCP,
					}, nil
				},
			}
		}
		if wsCfg.Spawner == nil {
			if wsCfg.SpawnerConfig.Policy == nil {
				wsCfg.SpawnerConfig.Policy = g.WorkClassPolicy()
			}
			if wsCfg.SpawnerConfig.Logger == nil {
				wsCfg.SpawnerConfig.Logger = log
			}
		}
		srv, err := workstream.NewMCPServer(wsCfg)
		if err != nil {
			return nil, fmt.Errorf("workstream mcp: %w", err)
		}
		wsMCP = srv
	}
	var intakeHandler *workstream.IntakeHandler
	if cfg.EventIntake != nil {
		intakeCfg := *cfg.EventIntake
		if intakeCfg.Logger == nil {
			intakeCfg.Logger = log
		}
		if intakeCfg.UseControlToken && intakeCfg.Token == "" && intakeCfg.TokenFile == "" && len(intakeCfg.Tokens) == 0 {
			intakeCfg.Token = g.ControlToken()
		}
		ih, err := workstream.NewIntakeHandler(intakeCfg)
		if err != nil {
			return nil, fmt.Errorf("event intake: %w", err)
		}
		intakeHandler = ih
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if roRouter != nil && r.Method != http.MethodConnect && roRouter.MatchesPath(r.URL.Path) {
			roRouter.ServeHTTP(w, r)
			return
		}
		if intakeHandler != nil && r.Method != http.MethodConnect && r.URL.Path == workstream.EventIntakePath {
			intakeHandler.ServeHTTP(w, r)
			return
		}
		if wsMCP != nil && r.Method != http.MethodConnect && wsMCP.MatchesPath(r.URL.Path) {
			wsMCP.ServeHTTP(w, r)
			return
		}
		g.ServeHTTP(w, r)
	}), nil
}

func parseFlags(args []string) (string, cpEgressConfig, error) {
	fs := flag.NewFlagSet("cp-egress", flag.ContinueOnError)
	listen := fs.String("listen", ":7691", "where the gate listens, on the internal network")
	var cfg cpEgressConfig
	var controlPlaneFlag string
	var sortieFlag string
	fs.StringVar(&controlPlaneFlag, "control-plane", "", "control-plane base URL for token introspection and forge token hydration (env: CP_CONTROL_PLANE_URL)")
	fs.StringVar(&sortieFlag, "sortie", "", "deprecated alias for -control-plane (default http://sortie:7680 when neither flag nor env is set)")
	fs.StringVar(&cfg.ControlTokenFile, "control-token-file", firstNonEmptyStr(os.Getenv("CP_CONTROL_TOKEN_FILE"), os.Getenv("CONTROL_TOKEN_FILE"), "/run/secrets/sortie-control-token"), "path to the control bearer token file")
	fs.DurationVar(&cfg.ForgeHydrateTTL, "forge-hydrate-ttl", 0, "local cache TTL for on-demand hydrated ForgeTokens (default 5m)")
	fs.StringVar(&cfg.IdentityHeader, "identity-header", egress.DefaultIdentityHeader, "the header Pomerium names the worker in")
	fs.StringVar(&cfg.Nono, "nono", "nono:7690", "nono's proxy, host:port")
	fs.StringVar(&cfg.NonoPassFile, "nono-pass-file", "/run/secrets/nono-pass", "the credential nono's proxy takes")
	var lp egress.LiveProof
	fs.StringVar(&lp.Nono, "live-proof-nono", "", "the live-proof nono's proxy, host:port; empty: no live-proof egress")
	fs.StringVar(&lp.JobsFile, "live-proof-jobs-file", "", "the file of the live-proof jobs that run, one per line")
	var ft egress.ForgeTokens
	fs.StringVar(&ft.Nono, "forge-nono", "", "the nono binary the gate runs for each attempt that holds GitHub tokens; empty: Sortie cannot register any")
	fs.StringVar(&ft.CACert, "forge-ca-cert", "", "the CA certificate an attempt's nono intercepts TLS with: the shared nono's")
	fs.StringVar(&ft.CAKey, "forge-ca-key", "", "the CA's key")
	fs.StringVar(&ft.Dir, "forge-dir", "", "the directory of the registered attempts' token files, best on a tmpfs")
	var previewDomain, previewsFile, previewReviewKeyFile string
	fs.StringVar(&previewDomain, "preview-domain", "", "deprecated no-op retained until cp-egress retirement")
	fs.StringVar(&previewsFile, "previews-file", "", "deprecated no-op retained until cp-egress retirement")
	fs.StringVar(&previewReviewKeyFile, "preview-review-key-file", "", "deprecated no-op retained until cp-egress retirement")
	var llmHosts string
	var llm egress.LLMMetering
	fs.StringVar(&llmHosts, "llm-hosts", "", "comma-separated LLM provider hosts to meter via TLS interception (e.g. api.anthropic.com,api.openai.com); empty: blind CONNECT")
	fs.StringVar(&llm.CACert, "llm-ca-cert", "", "the CA certificate for LLM TLS interception and upstream nono verification (defaults to -forge-ca-cert)")
	fs.StringVar(&llm.CAKey, "llm-ca-key", "", "the CA key for LLM TLS interception (defaults to -forge-ca-key)")
	fs.StringVar(&llm.PricingFile, "llm-pricing-file", "", "optional versioned JSON model pricing config")
	fs.StringVar(&llm.StateFile, "llm-state-file", "", "optional persistent quota/override state file")
	fs.StringVar(&llm.OTLPEndpoint, "otlp-endpoint", "", "optional OTLP/HTTP collector endpoint (e.g. http://otel-collector:4318)")
	fs.StringVar(&llm.DeployEnv, "deploy-env", os.Getenv("DEPLOY_ENV"), "deployment environment tag (deploy.env) for OTLP telemetry")
	fs.Float64Var(&llm.Limits.JobMaxUSD, "llm-job-max-usd", 0, "hard per-job LLM USD ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.JobSoftUSD, "llm-job-soft-usd", 0, "soft per-job LLM USD warning threshold")
	fs.Int64Var(&llm.Limits.JobMaxTokens, "llm-job-max-tokens", 0, "hard per-job LLM token ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.WorkstreamMaxUSD, "llm-workstream-max-usd", 0, "hard per-workstream LLM USD ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.WorkstreamSoftUSD, "llm-workstream-soft-usd", 0, "soft per-workstream LLM USD warning threshold")
	fs.Int64Var(&llm.Limits.WorkstreamMaxTokens, "llm-workstream-max-tokens", 0, "hard per-workstream LLM token ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.PrincipalMaxUSD, "llm-principal-max-usd", 0, "hard per-principal LLM USD ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.PrincipalSoftUSD, "llm-principal-soft-usd", 0, "soft per-principal LLM USD warning threshold")
	fs.Int64Var(&llm.Limits.PrincipalMaxTokens, "llm-principal-max-tokens", 0, "hard per-principal LLM token ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.SessionMaxUSD, "llm-session-max-usd", 0, "hard per-session LLM USD ceiling (0: unlimited)")
	fs.Float64Var(&llm.Limits.SessionSoftUSD, "llm-session-soft-usd", 0, "soft per-session LLM USD warning threshold")
	fs.Int64Var(&llm.Limits.SessionMaxTokens, "llm-session-max-tokens", 0, "hard per-session LLM token ceiling (0: unlimited)")
	fs.IntVar(&llm.Limits.MaxRequestsPerMin, "llm-max-rpm", 0, "sliding-window max LLM requests per minute per job (0: disabled)")
	fs.IntVar(&llm.Limits.MaxIdenticalLoops, "llm-max-identical-loops", 0, "max consecutive identical LLM requests or errors per job (0: disabled)")
	var gatewayConfig string
	fs.StringVar(&gatewayConfig, "llm-gateway-config", "", "optional declarative JSON LLM gateway config of model aliases and backends; empty: no gateway catalog")
	fs.StringVar(&cfg.GatewayInternalTokenFile, "llm-gateway-internal-token-file", os.Getenv("CP_LLM_GATEWAY_INTERNAL_TOKEN_FILE"), "optional dedicated bearer token file authenticating cluster-internal services on /v1/llm/* without worker identity")
	var allowSessionTokens bool
	fs.BoolVar(&allowSessionTokens, "allow-session-tokens", false, "opt-in: admit verified interactive session tokens on /v1/llm/* without Pomerium worker identity header; also via CP_ALLOW_SESSION_TOKENS=true")
	fs.StringVar(&cfg.SessionIntrospectURL, "session-introspect-url", os.Getenv("CP_SESSION_INTROSPECT_URL"), "optional dedicated session-token introspection URL for interactive sandbox sessions")
	var workclassConfig string
	fs.StringVar(&workclassConfig, "workclass-config", "", "optional declarative JSON WorkClass deployment overlay config; empty: disabled")
	var roMCPEnable bool
	var roMCPConfigFile string
	var roMCP romcp.Config
	var roMCPAllowedFlows string
	fs.BoolVar(&roMCPEnable, "readonly-mcp-enable", false, "opt-in: enable read-only MCP routes (/mcp/ro/{openobserve-ro,cluster-ro,factory-state}); also via CP_READONLY_MCP_ENABLE=true")
	fs.StringVar(&roMCPConfigFile, "readonly-mcp-config", os.Getenv("CP_READONLY_MCP_CONFIG"), "opt-in: JSON config file for read-only MCP servers (enables /mcp/ro/* when non-empty)")
	fs.StringVar(&roMCP.RoutePrefix, "readonly-mcp-prefix", "", "optional URL path prefix for read-only MCP routes (default /mcp/ro)")
	fs.StringVar(&roMCPAllowedFlows, "readonly-mcp-allowed-flows", "", "optional comma-separated job-token flows admitted for read-only MCP (default mcp,egress)")
	fs.IntVar(&roMCP.MaxResponseBytes, "readonly-mcp-max-response-bytes", 0, "optional max JSON payload bytes per read-only MCP tool response (default 65536)")
	fs.DurationVar(&roMCP.RequestTimeout, "readonly-mcp-timeout", 0, "optional upstream timeout for read-only MCP tool calls (default 15s)")
	fs.StringVar(&roMCP.OpenObserve.BaseURL, "openobserve-url", "", "optional OpenObserve base URL for openobserve-ro MCP")
	fs.StringVar(&roMCP.OpenObserve.Org, "openobserve-org", "", "optional OpenObserve organization (default default)")
	fs.StringVar(&roMCP.OpenObserve.LogsStream, "openobserve-logs-stream", "", "optional OpenObserve default logs stream")
	fs.StringVar(&roMCP.OpenObserve.TracesStream, "openobserve-traces-stream", "", "optional OpenObserve default traces stream")
	fs.StringVar(&roMCP.OpenObserve.TokenFile, "openobserve-token-file", "", "optional OpenObserve bearer token secret file")
	fs.StringVar(&roMCP.OpenObserve.Username, "openobserve-user", "", "optional OpenObserve basic auth username")
	fs.StringVar(&roMCP.OpenObserve.PasswordFile, "openobserve-password-file", "", "optional OpenObserve basic auth password secret file")
	fs.StringVar(&roMCP.Cluster.APIServerURL, "k8s-api-url", "", "optional Kubernetes API server URL for cluster-ro MCP")
	fs.StringVar(&roMCP.Cluster.TokenFile, "k8s-token-file", "", "optional Kubernetes bearer token secret file")
	fs.StringVar(&roMCP.Cluster.CAFile, "k8s-ca-file", "", "optional Kubernetes CA certificate file")
	fs.StringVar(&roMCP.Cluster.DefaultNamespace, "k8s-default-namespace", "", "optional default Kubernetes namespace for cluster-ro MCP")
	fs.StringVar(&roMCP.FactoryState.PlanningStore, "planning-store", "", "optional planning_store directory or HTTP URL for factory-state MCP")
	fs.StringVar(&roMCP.FactoryState.PlanningStoreTokenFile, "planning-store-token-file", "", "optional planning_store bearer token secret file")
	fs.StringVar(&roMCP.FactoryState.ForgeURL, "forge-url", "", "optional Forgejo or GitHub API base URL for factory-state MCP")
	fs.StringVar(&roMCP.FactoryState.ForgeKind, "forge-kind", "", "optional forge kind (github or forgejo)")
	fs.StringVar(&roMCP.FactoryState.ForgeDefaultRepo, "forge-repo", "", "optional default forge repository (owner/repo)")
	fs.StringVar(&roMCP.FactoryState.ForgeTokenFile, "forge-token-file", "", "optional forge API token secret file")
	fs.StringVar(&roMCP.FactoryState.ZotURL, "zot-url", "", "optional zot OCI registry URL for factory-state MCP")
	fs.StringVar(&roMCP.FactoryState.ZotTokenFile, "zot-token-file", "", "optional zot bearer token secret file")
	fs.StringVar(&roMCP.FactoryState.ZotUsername, "zot-user", "", "optional zot basic auth username")
	fs.StringVar(&roMCP.FactoryState.ZotPasswordFile, "zot-password-file", "", "optional zot basic auth password secret file")
	fs.StringVar(&roMCP.FactoryState.HatchetURL, "hatchet-url", "", "optional Hatchet API URL for factory-state MCP")
	var hatchetGRPCURLFlag string
	fs.StringVar(&hatchetGRPCURLFlag, "hatchet-grpc-url", "", "optional Hatchet engine gRPC URL (e.g. http://hatchet-engine:7070) for v1 EventsService.Push; also via CP_HATCHET_GRPC_URL")
	fs.StringVar(&roMCP.FactoryState.HatchetTenant, "hatchet-tenant", "", "optional default Hatchet tenant ID")
	fs.StringVar(&roMCP.FactoryState.HatchetTokenFile, "hatchet-token-file", "", "optional Hatchet bearer token secret file")
	fs.StringVar(&roMCP.FactoryState.EgressUsageURL, "egress-usage-url", "", "optional external egress usage URL for factory-state MCP")
	fs.StringVar(&roMCP.FactoryState.EgressUsageTokenFile, "egress-usage-token-file", "", "optional egress usage bearer token secret file")
	var eventIntakeEnable bool
	var eventIntakeTokenFile string
	var eventIntakeCooldown time.Duration
	var eventIntakeAllowMTLS bool
	var eventIntakeRequireMTLS bool
	var eventIntakeMTLSIDs string
	fs.BoolVar(&eventIntakeEnable, "event-intake-enable", false, "opt-in: enable POST /v1/events/intake internal event intake endpoint; also via CP_EVENT_INTAKE_ENABLE=true")
	fs.StringVar(&eventIntakeTokenFile, "event-intake-token-file", "", "optional dedicated bearer token secret file for POST /v1/events/intake (defaults to control token when mTLS is not sole auth)")
	fs.DurationVar(&eventIntakeCooldown, "event-intake-cooldown", 0, "optional per-(source, fingerprint) dedupe cooldown duration (default 5m)")
	fs.BoolVar(&eventIntakeAllowMTLS, "event-intake-allow-mtls", false, "allow verified mTLS client certificates on POST /v1/events/intake")
	fs.BoolVar(&eventIntakeRequireMTLS, "event-intake-require-mtls", false, "require verified mTLS client certificates on POST /v1/events/intake")
	fs.StringVar(&eventIntakeMTLSIDs, "event-intake-mtls-identities", "", "optional comma-separated allowed mTLS client certificate SAN/CN identities")
	var wsMCPEnable bool
	var wsMCPPath string
	var wsMCPAllowedFlows string
	fs.BoolVar(&wsMCPEnable, "workstream-mcp-enable", false, "opt-in: enable policy-checked spawn_workstream MCP endpoint (/mcp/workstream); also via CP_WORKSTREAM_MCP_ENABLE=true")
	fs.StringVar(&wsMCPPath, "workstream-mcp-path", "", "optional URL path for workstream MCP endpoint (default /mcp/workstream)")
	fs.StringVar(&wsMCPAllowedFlows, "workstream-mcp-allowed-flows", "", "optional comma-separated job-token flows admitted for workstream MCP (default mcp,egress)")
	if err := fs.Parse(args); err != nil {
		return "", cpEgressConfig{}, err
	}
	if cp := strings.TrimSpace(controlPlaneFlag); cp != "" {
		if so := strings.TrimSpace(sortieFlag); so != "" && cp != so {
			return "", cpEgressConfig{}, fmt.Errorf("-control-plane (%q) and deprecated -sortie (%q) disagree: pass only -control-plane", cp, so)
		}
		cfg.ControlPlane = cp
	} else if so := strings.TrimSpace(sortieFlag); so != "" {
		cfg.ControlPlane = so
		cfg.Sortie = so
	} else {
		resolvedCP := firstNonEmptyStr(os.Getenv("CP_CONTROL_PLANE_URL"), os.Getenv("CONTROL_PLANE_URL"), "http://sortie:7680")
		cfg.ControlPlane = resolvedCP
		cfg.Sortie = resolvedCP
	}
	if cfg.ForgeHydrateTTL < 0 {
		return "", cpEgressConfig{}, fmt.Errorf("-forge-hydrate-ttl=%s: want non-negative duration", cfg.ForgeHydrateTTL)
	}
	allowSess, err := resolveBoolOptIn(allowSessionTokens, "CP_ALLOW_SESSION_TOKENS")
	if err != nil {
		return "", cpEgressConfig{}, err
	}
	cfg.AllowSessionTokens = allowSess
	if lp.Nono != "" || lp.JobsFile != "" {
		cfg.LiveProof = &lp
	}
	if ft.Nono != "" || ft.CACert != "" || ft.CAKey != "" || ft.Dir != "" {
		cfg.ForgeTokens = &ft
	}
	gateway, err := egress.LoadLLMGatewayConfig(gatewayConfig)
	if err != nil {
		return "", cpEgressConfig{}, err
	}
	cfg.LLMGateway = gateway
	workclasses, err := workclass.LoadOverlay(workclassConfig)
	if err != nil {
		return "", cpEgressConfig{}, err
	}
	cfg.WorkClasses = workclasses
	// The TLS-MITM path needs its intercepted hosts; the gateway does not:
	// it dials its declared backends, and needs only the meter, the CA and
	// nono. A gate configured with -llm-gateway-config alone serves the
	// OpenAI-compatible endpoints without intercepting any host.
	if strings.TrimSpace(llmHosts) != "" {
		for h := range strings.SplitSeq(llmHosts, ",") {
			if h = strings.TrimSpace(h); h != "" {
				llm.Hosts = append(llm.Hosts, h)
			}
		}
	}
	if len(llm.Hosts) > 0 || gateway != nil {
		if llm.CACert == "" {
			llm.CACert = ft.CACert
		}
		if llm.CAKey == "" {
			llm.CAKey = ft.CAKey
		}
		cfg.LLMMetering = &llm
	}
	roCfg, err := resolveReadOnlyMCPConfig(roMCPEnable, roMCPConfigFile, roMCPAllowedFlows, roMCP)
	if err != nil {
		return "", cpEgressConfig{}, err
	}
	cfg.ReadOnlyMCP = roCfg

	hatchetURL := firstNonEmptyStr(roMCP.FactoryState.HatchetURL, os.Getenv("CP_HATCHET_URL"))
	hatchetGRPCURL := firstNonEmptyStr(hatchetGRPCURLFlag, os.Getenv("CP_HATCHET_GRPC_URL"))
	hatchetTenant := firstNonEmptyStr(roMCP.FactoryState.HatchetTenant, os.Getenv("CP_HATCHET_TENANT"))
	hatchetTokenFile := firstNonEmptyStr(roMCP.FactoryState.HatchetTokenFile, os.Getenv("CP_HATCHET_TOKEN_FILE"))
	var hatchetClient *workstream.HTTPHatchetClient

	intakeEnabled, err := resolveBoolOptIn(eventIntakeEnable, "CP_EVENT_INTAKE_ENABLE")
	if err != nil {
		return "", cpEgressConfig{}, err
	}
	wsEnabled, err := resolveBoolOptIn(wsMCPEnable, "CP_WORKSTREAM_MCP_ENABLE")
	if err != nil {
		return "", cpEgressConfig{}, err
	}
	if (intakeEnabled || wsEnabled) && (hatchetURL != "" || hatchetGRPCURL != "" || hatchetTenant != "" || hatchetTokenFile != "") {
		hc, hcErr := workstream.NewHTTPHatchetClient(workstream.HTTPHatchetConfig{
			BaseURL:   hatchetURL,
			GRPCURL:   hatchetGRPCURL,
			Tenant:    hatchetTenant,
			TokenFile: hatchetTokenFile,
		})
		if hcErr != nil {
			return "", cpEgressConfig{}, fmt.Errorf("workstream hatchet client: %w", hcErr)
		}
		hatchetClient = hc
	}
	if intakeEnabled {
		tokenFile := firstNonEmptyStr(eventIntakeTokenFile, os.Getenv("CP_EVENT_INTAKE_TOKEN_FILE"))
		cooldown := eventIntakeCooldown
		if cooldown < 0 {
			return "", cpEgressConfig{}, fmt.Errorf("-event-intake-cooldown=%s: want positive duration", cooldown)
		}
		if cooldown == 0 {
			if raw := strings.TrimSpace(os.Getenv("CP_EVENT_INTAKE_COOLDOWN")); raw != "" {
				d, parseErr := time.ParseDuration(raw)
				if parseErr != nil || d <= 0 {
					return "", cpEgressConfig{}, fmt.Errorf("CP_EVENT_INTAKE_COOLDOWN=%q: want positive duration", raw)
				}
				cooldown = d
			}
		}
		allowMTLS, err := resolveBoolOptIn(eventIntakeAllowMTLS, "CP_EVENT_INTAKE_ALLOW_MTLS")
		if err != nil {
			return "", cpEgressConfig{}, err
		}
		requireMTLS, err := resolveBoolOptIn(eventIntakeRequireMTLS, "CP_EVENT_INTAKE_REQUIRE_MTLS")
		if err != nil {
			return "", cpEgressConfig{}, err
		}
		mtlsIDs := splitCSV(firstNonEmptyStr(eventIntakeMTLSIDs, os.Getenv("CP_EVENT_INTAKE_MTLS_IDENTITIES")))
		intakeCfg := &workstream.IntakeConfig{
			TokenFile:             tokenFile,
			UseControlToken:       tokenFile == "" && !allowMTLS && !requireMTLS && len(mtlsIDs) == 0,
			AllowMTLS:             allowMTLS,
			RequireMTLS:           requireMTLS,
			AllowedMTLSIdentities: mtlsIDs,
			Cooldown:              cooldown,
			DeployEnv:             llm.DeployEnv,
		}
		if hatchetClient != nil {
			intakeCfg.Emitter = hatchetClient
		}
		cfg.EventIntake = intakeCfg
	}
	if wsEnabled {
		if cfg.WorkClasses == nil {
			presets, presetErr := workclass.LoadPresets()
			if presetErr != nil {
				return "", cpEgressConfig{}, fmt.Errorf("workstream mcp default workclasses: %w", presetErr)
			}
			cfg.WorkClasses = presets
		}
		wsCfg := &workstream.MCPConfig{
			RoutePath:    firstNonEmptyStr(wsMCPPath, os.Getenv("CP_WORKSTREAM_MCP_PATH")),
			AllowedFlows: splitCSV(firstNonEmptyStr(wsMCPAllowedFlows, os.Getenv("CP_WORKSTREAM_MCP_ALLOWED_FLOWS"))),
			SpawnerConfig: workstream.SpawnerConfig{
				DeployEnv: llm.DeployEnv,
			},
		}
		if hatchetClient != nil {
			wsCfg.SpawnerConfig.Submitter = hatchetClient
		}
		cfg.WorkstreamMCP = wsCfg
	}
	return *listen, cfg, nil
}

func resolveBoolOptIn(flagVal bool, envKey string) (bool, error) {
	if flagVal {
		return true, nil
	}
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s=%q: %w", envKey, raw, err)
	}
	return b, nil
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func resolveReadOnlyMCPConfig(enableFlag bool, configFile, allowedFlowsCSV string, cli romcp.Config) (*romcp.Config, error) {
	var merged romcp.Config
	if strings.TrimSpace(configFile) != "" {
		loaded, err := romcp.LoadConfig(configFile)
		if err != nil {
			return nil, err
		}
		if loaded != nil {
			merged = *loaded
		}
	}
	overlayString := func(dst *string, src string) {
		if strings.TrimSpace(src) != "" {
			*dst = strings.TrimSpace(src)
		}
	}
	overlayString(&merged.RoutePrefix, cli.RoutePrefix)
	if cli.MaxResponseBytes > 0 {
		merged.MaxResponseBytes = cli.MaxResponseBytes
	}
	if cli.RequestTimeout > 0 {
		merged.RequestTimeout = cli.RequestTimeout
	}
	if strings.TrimSpace(allowedFlowsCSV) != "" {
		merged.AllowedFlows = nil
		for f := range strings.SplitSeq(allowedFlowsCSV, ",") {
			if f = strings.TrimSpace(f); f != "" {
				merged.AllowedFlows = append(merged.AllowedFlows, f)
			}
		}
	}
	overlayString(&merged.OpenObserve.BaseURL, cli.OpenObserve.BaseURL)
	overlayString(&merged.OpenObserve.Org, cli.OpenObserve.Org)
	overlayString(&merged.OpenObserve.LogsStream, cli.OpenObserve.LogsStream)
	overlayString(&merged.OpenObserve.TracesStream, cli.OpenObserve.TracesStream)
	overlayString(&merged.OpenObserve.TokenFile, cli.OpenObserve.TokenFile)
	overlayString(&merged.OpenObserve.Username, cli.OpenObserve.Username)
	overlayString(&merged.OpenObserve.PasswordFile, cli.OpenObserve.PasswordFile)
	overlayString(&merged.Cluster.APIServerURL, cli.Cluster.APIServerURL)
	overlayString(&merged.Cluster.TokenFile, cli.Cluster.TokenFile)
	overlayString(&merged.Cluster.CAFile, cli.Cluster.CAFile)
	overlayString(&merged.Cluster.DefaultNamespace, cli.Cluster.DefaultNamespace)
	overlayString(&merged.FactoryState.PlanningStore, cli.FactoryState.PlanningStore)
	overlayString(&merged.FactoryState.PlanningStoreTokenFile, cli.FactoryState.PlanningStoreTokenFile)
	overlayString(&merged.FactoryState.ForgeURL, cli.FactoryState.ForgeURL)
	overlayString(&merged.FactoryState.ForgeKind, cli.FactoryState.ForgeKind)
	overlayString(&merged.FactoryState.ForgeDefaultRepo, cli.FactoryState.ForgeDefaultRepo)
	overlayString(&merged.FactoryState.ForgeTokenFile, cli.FactoryState.ForgeTokenFile)
	overlayString(&merged.FactoryState.ZotURL, cli.FactoryState.ZotURL)
	overlayString(&merged.FactoryState.ZotTokenFile, cli.FactoryState.ZotTokenFile)
	overlayString(&merged.FactoryState.ZotUsername, cli.FactoryState.ZotUsername)
	overlayString(&merged.FactoryState.ZotPasswordFile, cli.FactoryState.ZotPasswordFile)
	overlayString(&merged.FactoryState.HatchetURL, cli.FactoryState.HatchetURL)
	overlayString(&merged.FactoryState.HatchetTenant, cli.FactoryState.HatchetTenant)
	overlayString(&merged.FactoryState.HatchetTokenFile, cli.FactoryState.HatchetTokenFile)
	overlayString(&merged.FactoryState.EgressUsageURL, cli.FactoryState.EgressUsageURL)
	overlayString(&merged.FactoryState.EgressUsageTokenFile, cli.FactoryState.EgressUsageTokenFile)

	envEnabled, err := merged.ApplyEnv(os.Getenv)
	if err != nil {
		return nil, err
	}
	if !enableFlag && !envEnabled && strings.TrimSpace(configFile) == "" {
		return nil, nil
	}
	return &merged, nil
}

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
	"strings"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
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

func run() error {
	listen := flag.String("listen", ":7691", "where the gate listens, on the internal network")
	var cfg egress.Config
	flag.StringVar(&cfg.Sortie, "sortie", "http://sortie:7680", "Sortie's base URL")
	flag.StringVar(&cfg.ControlTokenFile, "control-token-file", "/run/secrets/sortie-control-token", "Sortie's control token")
	flag.StringVar(&cfg.IdentityHeader, "identity-header", egress.DefaultIdentityHeader, "the header Pomerium names the worker in")
	flag.StringVar(&cfg.Nono, "nono", "nono:7690", "nono's proxy, host:port")
	flag.StringVar(&cfg.NonoPassFile, "nono-pass-file", "/run/secrets/nono-pass", "the credential nono's proxy takes")
	var lp egress.LiveProof
	flag.StringVar(&lp.Nono, "live-proof-nono", "", "the live-proof nono's proxy, host:port; empty: no live-proof egress")
	flag.StringVar(&lp.JobsFile, "live-proof-jobs-file", "", "the file of the live-proof jobs that run, one per line")
	var ft egress.ForgeTokens
	flag.StringVar(&ft.Nono, "forge-nono", "", "the nono binary the gate runs for each attempt that holds GitHub tokens; empty: Sortie cannot register any")
	flag.StringVar(&ft.CACert, "forge-ca-cert", "", "the CA certificate an attempt's nono intercepts TLS with: the shared nono's")
	flag.StringVar(&ft.CAKey, "forge-ca-key", "", "the CA's key")
	flag.StringVar(&ft.Dir, "forge-dir", "", "the directory of the registered attempts' token files, best on a tmpfs")
	var pv egress.Previews
	flag.StringVar(&pv.Domain, "preview-domain", "", "the previews' domain: a CONNECT for a name under it is served from the preview's loopback port; empty: no previews")
	flag.StringVar(&pv.RoutesFile, "previews-file", "", "the deployed previews, one \"NAME PORT\" line each")
	flag.StringVar(&pv.ReviewKeyFile, "preview-review-key-file", "", "the key the gate gives a job's requests to a preview, which signs its review in")
	var llmHosts string
	var llm egress.LLMMetering
	flag.StringVar(&llmHosts, "llm-hosts", "", "comma-separated LLM provider hosts to meter via TLS interception (e.g. api.anthropic.com,api.openai.com); empty: blind CONNECT")
	flag.StringVar(&llm.CACert, "llm-ca-cert", "", "the CA certificate for LLM TLS interception and upstream nono verification (defaults to -forge-ca-cert)")
	flag.StringVar(&llm.CAKey, "llm-ca-key", "", "the CA key for LLM TLS interception (defaults to -forge-ca-key)")
	flag.StringVar(&llm.PricingFile, "llm-pricing-file", "", "optional versioned JSON model pricing config")
	flag.StringVar(&llm.StateFile, "llm-state-file", "", "optional persistent quota/override state file")
	flag.StringVar(&llm.OTLPEndpoint, "otlp-endpoint", "", "optional OTLP/HTTP collector endpoint (e.g. http://otel-collector:4318)")
	flag.StringVar(&llm.DeployEnv, "deploy-env", os.Getenv("DEPLOY_ENV"), "deployment environment tag (deploy.env) for OTLP telemetry")
	flag.Float64Var(&llm.Limits.JobMaxUSD, "llm-job-max-usd", 0, "hard per-job LLM USD ceiling (0: unlimited)")
	flag.Float64Var(&llm.Limits.JobSoftUSD, "llm-job-soft-usd", 0, "soft per-job LLM USD warning threshold")
	flag.Int64Var(&llm.Limits.JobMaxTokens, "llm-job-max-tokens", 0, "hard per-job LLM token ceiling (0: unlimited)")
	flag.Float64Var(&llm.Limits.WorkstreamMaxUSD, "llm-workstream-max-usd", 0, "hard per-workstream LLM USD ceiling (0: unlimited)")
	flag.Float64Var(&llm.Limits.WorkstreamSoftUSD, "llm-workstream-soft-usd", 0, "soft per-workstream LLM USD warning threshold")
	flag.Int64Var(&llm.Limits.WorkstreamMaxTokens, "llm-workstream-max-tokens", 0, "hard per-workstream LLM token ceiling (0: unlimited)")
	flag.IntVar(&llm.Limits.MaxRequestsPerMin, "llm-max-rpm", 0, "sliding-window max LLM requests per minute per job (0: disabled)")
	flag.IntVar(&llm.Limits.MaxIdenticalLoops, "llm-max-identical-loops", 0, "max consecutive identical LLM requests or errors per job (0: disabled)")
	var gatewayConfig string
	flag.StringVar(&gatewayConfig, "llm-gateway-config", "", "optional declarative JSON LLM gateway config of model aliases and backends; empty: no gateway catalog")
	var roMCPEnable bool
	var roMCPConfigFile string
	var roMCP romcp.Config
	var roMCPAllowedFlows string
	flag.BoolVar(&roMCPEnable, "readonly-mcp-enable", false, "opt-in: enable read-only MCP routes (/mcp/ro/{openobserve-ro,cluster-ro,factory-state}); also via CP_READONLY_MCP_ENABLE=true")
	flag.StringVar(&roMCPConfigFile, "readonly-mcp-config", os.Getenv("CP_READONLY_MCP_CONFIG"), "opt-in: JSON config file for read-only MCP servers (enables /mcp/ro/* when non-empty)")
	flag.StringVar(&roMCP.RoutePrefix, "readonly-mcp-prefix", "", "optional URL path prefix for read-only MCP routes (default /mcp/ro)")
	flag.StringVar(&roMCPAllowedFlows, "readonly-mcp-allowed-flows", "", "optional comma-separated job-token flows admitted for read-only MCP (default mcp,egress)")
	flag.IntVar(&roMCP.MaxResponseBytes, "readonly-mcp-max-response-bytes", 0, "optional max JSON payload bytes per read-only MCP tool response (default 65536)")
	flag.DurationVar(&roMCP.RequestTimeout, "readonly-mcp-timeout", 0, "optional upstream timeout for read-only MCP tool calls (default 15s)")
	flag.StringVar(&roMCP.OpenObserve.BaseURL, "openobserve-url", "", "optional OpenObserve base URL for openobserve-ro MCP")
	flag.StringVar(&roMCP.OpenObserve.Org, "openobserve-org", "", "optional OpenObserve organization (default default)")
	flag.StringVar(&roMCP.OpenObserve.LogsStream, "openobserve-logs-stream", "", "optional OpenObserve default logs stream")
	flag.StringVar(&roMCP.OpenObserve.TracesStream, "openobserve-traces-stream", "", "optional OpenObserve default traces stream")
	flag.StringVar(&roMCP.OpenObserve.TokenFile, "openobserve-token-file", "", "optional OpenObserve bearer token secret file")
	flag.StringVar(&roMCP.OpenObserve.Username, "openobserve-user", "", "optional OpenObserve basic auth username")
	flag.StringVar(&roMCP.OpenObserve.PasswordFile, "openobserve-password-file", "", "optional OpenObserve basic auth password secret file")
	flag.StringVar(&roMCP.Cluster.APIServerURL, "k8s-api-url", "", "optional Kubernetes API server URL for cluster-ro MCP")
	flag.StringVar(&roMCP.Cluster.TokenFile, "k8s-token-file", "", "optional Kubernetes bearer token secret file")
	flag.StringVar(&roMCP.Cluster.CAFile, "k8s-ca-file", "", "optional Kubernetes CA certificate file")
	flag.StringVar(&roMCP.Cluster.DefaultNamespace, "k8s-default-namespace", "", "optional default Kubernetes namespace for cluster-ro MCP")
	flag.StringVar(&roMCP.FactoryState.PlanningStore, "planning-store", "", "optional planning_store directory or HTTP URL for factory-state MCP")
	flag.StringVar(&roMCP.FactoryState.PlanningStoreTokenFile, "planning-store-token-file", "", "optional planning_store bearer token secret file")
	flag.StringVar(&roMCP.FactoryState.ForgeURL, "forge-url", "", "optional Forgejo or GitHub API base URL for factory-state MCP")
	flag.StringVar(&roMCP.FactoryState.ForgeKind, "forge-kind", "", "optional forge kind (github or forgejo)")
	flag.StringVar(&roMCP.FactoryState.ForgeDefaultRepo, "forge-repo", "", "optional default forge repository (owner/repo)")
	flag.StringVar(&roMCP.FactoryState.ForgeTokenFile, "forge-token-file", "", "optional forge API token secret file")
	flag.StringVar(&roMCP.FactoryState.ZotURL, "zot-url", "", "optional zot OCI registry URL for factory-state MCP")
	flag.StringVar(&roMCP.FactoryState.ZotTokenFile, "zot-token-file", "", "optional zot bearer token secret file")
	flag.StringVar(&roMCP.FactoryState.ZotUsername, "zot-user", "", "optional zot basic auth username")
	flag.StringVar(&roMCP.FactoryState.ZotPasswordFile, "zot-password-file", "", "optional zot basic auth password secret file")
	flag.StringVar(&roMCP.FactoryState.HatchetURL, "hatchet-url", "", "optional Hatchet API URL for factory-state MCP")
	flag.StringVar(&roMCP.FactoryState.HatchetTenant, "hatchet-tenant", "", "optional default Hatchet tenant ID")
	flag.StringVar(&roMCP.FactoryState.HatchetTokenFile, "hatchet-token-file", "", "optional Hatchet bearer token secret file")
	flag.StringVar(&roMCP.FactoryState.EgressUsageURL, "egress-usage-url", "", "optional external egress usage URL for factory-state MCP")
	flag.StringVar(&roMCP.FactoryState.EgressUsageTokenFile, "egress-usage-token-file", "", "optional egress usage bearer token secret file")
	flag.Parse()
	if lp.Nono != "" || lp.JobsFile != "" {
		cfg.LiveProof = &lp
	}
	if pv.Domain != "" || pv.RoutesFile != "" || pv.ReviewKeyFile != "" {
		cfg.Previews = &pv
	}
	if ft.Nono != "" || ft.CACert != "" || ft.CAKey != "" || ft.Dir != "" {
		cfg.ForgeTokens = &ft
	}
	gateway, err := egress.LoadLLMGatewayConfig(gatewayConfig)
	if err != nil {
		return err
	}
	cfg.LLMGateway = gateway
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
		return err
	}
	cfg.ReadOnlyMCP = roCfg
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	g, err := egress.New(cfg, log)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ran := make(chan struct{})
	go func() { g.Run(ctx); close(ran) }()
	defer func() { stop(); <-ran }()
	srv := &http.Server{Addr: *listen, Handler: g, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	log.Info("egress gate listening", slog.String("addr", *listen), slog.String("nono", cfg.Nono))
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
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

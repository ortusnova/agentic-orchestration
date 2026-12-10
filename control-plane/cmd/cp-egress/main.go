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
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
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
	listen, cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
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
	srv := &http.Server{Addr: listen, Handler: g, ReadHeaderTimeout: 10 * time.Second}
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

func parseFlags(args []string) (string, egress.Config, error) {
	fs := flag.NewFlagSet("cp-egress", flag.ContinueOnError)
	listen := fs.String("listen", ":7691", "where the gate listens, on the internal network")
	var cfg egress.Config
	fs.StringVar(&cfg.Sortie, "sortie", "http://sortie:7680", "Sortie's base URL")
	fs.StringVar(&cfg.ControlTokenFile, "control-token-file", "/run/secrets/sortie-control-token", "Sortie's control token")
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
	var pv egress.Previews
	fs.StringVar(&pv.Domain, "preview-domain", "", "the previews' domain: a CONNECT for a name under it is served from the preview's loopback port; empty: no previews")
	fs.StringVar(&pv.RoutesFile, "previews-file", "", "the deployed previews, one \"NAME PORT\" line each")
	fs.StringVar(&pv.ReviewKeyFile, "preview-review-key-file", "", "the key the gate gives a job's requests to a preview, which signs its review in")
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
	fs.IntVar(&llm.Limits.MaxRequestsPerMin, "llm-max-rpm", 0, "sliding-window max LLM requests per minute per job (0: disabled)")
	fs.IntVar(&llm.Limits.MaxIdenticalLoops, "llm-max-identical-loops", 0, "max consecutive identical LLM requests or errors per job (0: disabled)")
	var gatewayConfig string
	fs.StringVar(&gatewayConfig, "llm-gateway-config", "", "optional declarative JSON LLM gateway config of model aliases and backends; empty: no gateway catalog")
	var workclassConfig string
	fs.StringVar(&workclassConfig, "workclass-config", "", "optional declarative JSON WorkClass deployment overlay config; empty: disabled")
	if err := fs.Parse(args); err != nil {
		return "", egress.Config{}, err
	}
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
		return "", egress.Config{}, err
	}
	cfg.LLMGateway = gateway
	workclasses, err := workclass.LoadOverlay(workclassConfig)
	if err != nil {
		return "", egress.Config{}, err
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
	return *listen, cfg, nil
}

// acp-gateway is the centralized control-plane ACP gateway service
// (internal/acpgateway).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)

	if err := runWithSignals(ctx, os.Args[1:], os.Stderr, sighupCh, nil); err != nil {
		fmt.Fprintln(os.Stderr, "acp-gateway:", err)
		os.Exit(1)
	}
}

func runWithSignals(ctx context.Context, args []string, stderr io.Writer, sighupCh <-chan os.Signal, onReady func(addr string)) error {
	fs := flag.NewFlagSet("acp-gateway", flag.ContinueOnError)
	fs.SetOutput(stderr)

	listen := fs.String("listen", ":7692", "address where acp-gateway listens")
	var cfg acpgateway.Config
	var controlPlaneFlag string
	var sortieFlag string
	fs.StringVar(&cfg.ConfigFile, "acp-gateway-config", "", "declarative JSON policy config (acp-gateway.json)")
	fs.StringVar(&controlPlaneFlag, "control-plane", "", "control-plane internal base URL for token introspection (env: CP_CONTROL_PLANE_URL)")
	fs.StringVar(&sortieFlag, "sortie", "", "deprecated alias for -control-plane (default http://sortie:7680 when neither flag nor env is set)")
	fs.StringVar(&cfg.ControlTokenFile, "control-token-file", firstNonEmpty(os.Getenv("CP_CONTROL_TOKEN_FILE"), os.Getenv("CONTROL_TOKEN_FILE"), "/run/secrets/sortie-control-token"), "path to the control bearer token file")
	fs.StringVar(&cfg.IdentityHeader, "identity-header", acpgateway.DefaultIdentityHeader, "Pomerium worker identity header")
	fs.StringVar(&cfg.OTLPEndpoint, "otlp-endpoint", "", "optional OpenObserve OTLP/HTTP collector endpoint (e.g. http://otel-collector:4318)")
	fs.StringVar(&cfg.DeployEnv, "deploy-env", os.Getenv("DEPLOY_ENV"), "deployment environment tag (deploy.env) for OTLP telemetry")
	fs.StringVar(&cfg.QuotaStateFile, "quota-state-file", "", "optional persistent JSON file for subscription quota rolling windows and 429 calibration state")
	fs.StringVar(&cfg.WorkBaseDir, "work-dir", "", "base directory for isolated empty per-session workdirs (defaults to TMPDIR)")
	fs.StringVar(&cfg.CredentialBaseDir, "cred-dir", os.Getenv("ACP_GATEWAY_CRED_DIR"), "pod-local emptyDir directory for OpenBao-hydrated per-user credentials (no RWO PVC)")
	fs.StringVar(&cfg.EgressURL, "egress-url", os.Getenv("EGRESS_URL"), "default cp-egress LLM gateway base URL for pi-http providers (e.g. http://cp-egress:8443/v1/llm)")
	fs.StringVar(&cfg.EgressTokenFile, "egress-token-file", os.Getenv("EGRESS_TOKEN_FILE"), "optional bearer token file for cp-egress requests")
	fs.StringVar(&cfg.OpenBao.Addr, "openbao-addr", os.Getenv("OPENBAO_ADDR"), "OpenBao base URL for per-user credential hydration (users/<uid>/<provider>)")
	fs.StringVar(&cfg.OpenBao.TokenFile, "openbao-token-file", os.Getenv("OPENBAO_TOKEN_FILE"), "path to OpenBao token file")
	fs.StringVar(&cfg.OpenBao.Mount, "openbao-mount", acpgateway.DefaultOpenBaoMount, "OpenBao KV v2 mount name")
	fs.StringVar(&cfg.OpenBao.PathPrefix, "openbao-path-prefix", acpgateway.DefaultOpenBaoPathPrefix, "OpenBao KV path prefix under mount (default: users)")
	fs.StringVar(&cfg.OpenBao.Namespace, "openbao-namespace", os.Getenv("OPENBAO_NAMESPACE"), "optional OpenBao namespace")
	fs.StringVar(&cfg.OpenBao.CAFile, "openbao-ca-file", os.Getenv("OPENBAO_CA_FILE"), "optional CA certificate PEM for OpenBao HTTPS")
	fs.BoolVar(&cfg.OpenBao.AllowHTTP, "allow-http-openbao", false, "permit plain http:// OpenBao URLs (for offline tests only)")
	fs.BoolVar(&cfg.AllowLoopbackSandboxURL, "allow-loopback-sandbox", false, "permit loopback sandboxmcp http:// URLs (for offline tests only)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if cp := strings.TrimSpace(controlPlaneFlag); cp != "" {
		if so := strings.TrimSpace(sortieFlag); so != "" && cp != so {
			return fmt.Errorf("-control-plane (%q) and deprecated -sortie (%q) disagree: pass only -control-plane", cp, so)
		}
		cfg.ControlPlaneURL = cp
	} else if so := strings.TrimSpace(sortieFlag); so != "" {
		cfg.ControlPlaneURL = so
		cfg.SortieURL = so
	} else {
		resolved := firstNonEmpty(os.Getenv("CP_CONTROL_PLANE_URL"), os.Getenv("CONTROL_PLANE_URL"), "http://sortie:7680")
		cfg.ControlPlaneURL = resolved
		cfg.SortieURL = resolved
	}

	log := slog.New(slog.NewTextHandler(stderr, nil))
	gw, err := acpgateway.New(cfg, log)
	if err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	reloadDone := make(chan struct{})
	go func() {
		defer close(reloadDone)
		for {
			select {
			case <-runCtx.Done():
				return
			case _, ok := <-sighupCh:
				if !ok {
					return
				}
				_ = gw.ReloadPolicy()
			}
		}
	}()

	ran := make(chan struct{})
	go func() {
		gw.Run(runCtx)
		close(ran)
	}()
	defer func() {
		cancel()
		<-reloadDone
		<-ran
	}()

	ln, err := (&net.ListenConfig{}).Listen(runCtx, "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *listen, err)
	}
	srv := &http.Server{
		Handler:           gw,
		ReadHeaderTimeout: 15 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
	go func() {
		<-runCtx.Done()
		shutCtx, shutCancel := context.WithTimeout(context.WithoutCancel(runCtx), 5*time.Second)
		defer shutCancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Info("acp-gateway listening",
		slog.String("addr", ln.Addr().String()),
		slog.String("proxy_url", gw.ProxyURL()),
	)
	if onReady != nil {
		onReady(ln.Addr().String())
	}
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

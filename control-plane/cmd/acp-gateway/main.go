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
	fs.StringVar(&cfg.ConfigFile, "acp-gateway-config", "", "declarative JSON policy config (acp-gateway.json)")
	fs.StringVar(&cfg.SortieURL, "sortie", "http://sortie:7680", "Sortie internal base URL for token introspection")
	fs.StringVar(&cfg.ControlTokenFile, "control-token-file", "/run/secrets/sortie-control-token", "path to Sortie control token")
	fs.StringVar(&cfg.IdentityHeader, "identity-header", acpgateway.DefaultIdentityHeader, "Pomerium worker identity header")
	fs.StringVar(&cfg.OTLPEndpoint, "otlp-endpoint", "", "optional OpenObserve OTLP/HTTP collector endpoint (e.g. http://otel-collector:4318)")
	fs.StringVar(&cfg.DeployEnv, "deploy-env", os.Getenv("DEPLOY_ENV"), "deployment environment tag (deploy.env) for OTLP telemetry")
	fs.StringVar(&cfg.QuotaStateFile, "quota-state-file", "", "optional persistent JSON file for subscription quota rolling windows and 429 calibration state")
	fs.StringVar(&cfg.WorkBaseDir, "work-dir", "", "base directory for isolated empty per-session workdirs (defaults to TMPDIR)")
	fs.BoolVar(&cfg.AllowLoopbackSandboxURL, "allow-loopback-sandbox", false, "permit loopback sandboxmcp http:// URLs (for offline tests only)")

	if err := fs.Parse(args); err != nil {
		return err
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

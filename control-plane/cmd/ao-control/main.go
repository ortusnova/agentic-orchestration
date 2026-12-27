// ao-control is the unified modular-monolith Go control-plane binary uniting:
//   - --role=control (:8793): stateless HA control API, RBAC work/approval ledger,
//     embedded Svelte UI, romcp, workstream intake, tokens, bundles, ci-rehearsal,
//     story dispatcher, and interactive sessions + ACP-over-WebSocket.
//   - --role=egress  (:7691): pure egress allowlist & LLM TLS-MITM metering gate
//     chaining strictly to unmodified nono (zero DB/Hatchet/K8s credentials).
//   - --role=acp     (:7692): isolated ACP provider gateway with OpenBao custody
//     and reverse sandbox tunnel broker (zero DB/Hatchet/K8s credentials).
//   - --role=all     (default): single-box modular monolith running all three
//     listeners in one process with in-process wiring and graceful shutdown.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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
	"sync"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/admin"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// readyAddrs reports bound listener addresses once all role servers are ready.
type readyAddrs struct {
	Control string
	Egress  string
	ACP     string
}

func main() {
	// Pre-flag fast-path 1: per-attempt nono credential helper subprocess
	// invoking os.Executable() (matching legacy cmd/cp-egress/main.go).
	if len(os.Args) > 1 && os.Args[1] == egress.CredentialCommand {
		if err := runCredentialHelper(os.Args[2:], os.Getenv("NONO_CACHE_SCOPE"), os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "ao-control:", err)
			if errors.Is(err, errCredentialUsage) {
				os.Exit(2)
			}
			os.Exit(1)
		}
		return
	}

	// Pre-flag fast-path 2: built-in HTTP/TCP health probe replacing cp-probe.
	if len(os.Args) > 1 && os.Args[1] == "probe" {
		if err := runProbe(os.Args[2:], os.Stdout, os.Stderr); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			fmt.Fprintln(os.Stderr, "ao-control probe:", err)
			os.Exit(1)
		}
		return
	}

	// Pre-flag fast-path 3: pre-HTTP in-process superadmin platform tenant install.
	if len(os.Args) > 1 && os.Args[1] == "install" {
		installCtx, cancelInstall := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancelInstall()
		if err := admin.RunInstall(installCtx, os.Args[2:], os.Stdout, os.Stderr); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			fmt.Fprintln(os.Stderr, "ao-control install:", err)
			os.Exit(1)
		}
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)

	if err := run(ctx, os.Args[1:], os.Stderr, sighupCh, nil); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "ao-control:", err)
		os.Exit(1)
	}
}

var errCredentialUsage = errors.New("usage: ao-control " + egress.CredentialCommand + " DIR bearer|basic")

func runCredentialHelper(args []string, scope string, stdout io.Writer) error {
	if len(args) != 2 {
		return errCredentialUsage
	}
	return egress.Credential(args[0], args[1], scope, stdout)
}

func run(ctx context.Context, args []string, stderr io.Writer, sighupCh <-chan os.Signal, onReady func(readyAddrs)) error {
	return runWithForgeClient(ctx, args, stderr, sighupCh, onReady, nil)
}

func runWithForgeClient(ctx context.Context, args []string, stderr io.Writer, sighupCh <-chan os.Signal, onReady func(readyAddrs), forgeHTTPClient *http.Client) error {
	if stderr == nil {
		stderr = os.Stderr
	}
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	resolvedControlToken, err := cfg.resolveControlToken()
	if err != nil {
		return fmt.Errorf("control token: %w", err)
	}
	if cfg.Role == RoleAll && resolvedControlToken == "" {
		// Single-box --role=all generates an internal ephemeral token when none
		// was supplied so in-process tokens/egress/acp components stay fail-closed.
		buf := make([]byte, 32)
		if _, rErr := rand.Read(buf); rErr != nil {
			return fmt.Errorf("generate internal control token: %w", rErr)
		}
		resolvedControlToken = hex.EncodeToString(buf)
		cfg.ControlToken = secret.New(resolvedControlToken)
		cfg.Egress.ControlToken = cfg.ControlToken
		cfg.ACP.ControlToken = cfg.ControlToken
	}

	type listenerServer struct {
		name string
		ln   net.Listener
		srv  *http.Server
	}

	var (
		servers    []listenerServer
		addrs      readyAddrs
		ctrlRT     *controlRuntime
		egGate     *egress.Gate
		acpGW      *acpgateway.Gateway
		acpHandler http.Handler
		bgWG       sync.WaitGroup
	)

	closeListeners := func() {
		for _, ls := range servers {
			_ = ls.ln.Close()
		}
	}

	// Bind listeners upfront so --role=all can pass the real bound control URL
	// into in-process ACP gateway config even when listening on ephemeral :0.
	var (
		ctrlLn   net.Listener
		egressLn net.Listener
		acpLn    net.Listener
	)
	if cfg.Role.runsControl() {
		ctrlLn, err = (&net.ListenConfig{}).Listen(runCtx, "tcp", cfg.ControlListen)
		if err != nil {
			return fmt.Errorf("listen control %s: %w", cfg.ControlListen, err)
		}
		addrs.Control = ctrlLn.Addr().String()
	}
	if cfg.Role.runsEgress() {
		egressLn, err = (&net.ListenConfig{}).Listen(runCtx, "tcp", cfg.EgressListen)
		if err != nil {
			if ctrlLn != nil {
				_ = ctrlLn.Close()
			}
			return fmt.Errorf("listen egress %s: %w", cfg.EgressListen, err)
		}
		addrs.Egress = egressLn.Addr().String()
	}
	if cfg.Role.runsACP() {
		acpLn, err = (&net.ListenConfig{}).Listen(runCtx, "tcp", cfg.ACPListen)
		if err != nil {
			if ctrlLn != nil {
				_ = ctrlLn.Close()
			}
			if egressLn != nil {
				_ = egressLn.Close()
			}
			return fmt.Errorf("listen acp %s: %w", cfg.ACPListen, err)
		}
		addrs.ACP = acpLn.Addr().String()
	}

	cleanupAll := func(closeCtx context.Context) {
		cancel()
		for _, ln := range []net.Listener{ctrlLn, egressLn, acpLn} {
			if ln != nil {
				_ = ln.Close()
			}
		}
		closeListeners()
		if ctrlRT != nil {
			ctrlRT.Close()
		}
		if egGate != nil {
			egGate.Close()
		}
		if acpGW != nil {
			acpCloseCtx, acpCancel := context.WithTimeout(context.WithoutCancel(closeCtx), 5*time.Second)
			acpGW.CloseContext(acpCloseCtx)
			acpCancel()
		}
		bgWG.Wait()
	}

	switch cfg.Role {
	case RoleEgress:
		// Pure egress role: zero DB, Hatchet, OpenObserve-UI, or K8s wiring.
		egGate, err = buildEgressGate(runCtx, cfg, nil, log)
		if err != nil {
			cleanupAll(runCtx)
			return err
		}
		bgWG.Go(func() { runEgressBackground(runCtx, egGate) })
		servers = append(servers, listenerServer{
			name: "egress",
			ln:   egressLn,
			srv: httpx.NewServer("", egGate, httpx.ServerOptions{
				ReadHeaderTimeout: 10 * time.Second,
				IdleTimeout:       120 * time.Second,
				MaxHeaderBytes:    64 << 10,
				Streaming:         true,
			}),
		})

	case RoleACP:
		// Isolated ACP gateway role: zero DB, Hatchet, or K8s wiring.
		acpGW, acpHandler, err = buildACPGateway(runCtx, cfg, cfg.ControlPlaneURL, resolvedControlToken, log)
		if err != nil {
			cleanupAll(runCtx)
			return err
		}
		startACPLoops(runCtx, &bgWG, acpGW, sighupCh)
		servers = append(servers, listenerServer{
			name: "acp",
			ln:   acpLn,
			srv: httpx.NewServer("", acpHandler, httpx.ServerOptions{
				ReadHeaderTimeout: 15 * time.Second,
				IdleTimeout:       120 * time.Second,
				MaxHeaderBytes:    64 << 10,
				Streaming:         true,
			}),
		})

	case RoleControl:
		ctrlRT, err = buildControlRuntime(runCtx, cfg, resolvedControlToken, nil, nil, forgeHTTPClient, log)
		if err != nil {
			cleanupAll(runCtx)
			return err
		}
		ctrlRT.startBackground(runCtx, &bgWG)
		servers = append(servers, listenerServer{
			name: "control",
			ln:   ctrlLn,
			srv: httpx.NewServer("", ctrlRT.handler, httpx.ServerOptions{
				ReadHeaderTimeout: 15 * time.Second,
				IdleTimeout:       120 * time.Second,
				MaxHeaderBytes:    64 << 10,
				Streaming:         true,
			}),
		})

	case RoleAll:
		// Modular monolith: wire ACP & Egress first, then compose Control with
		// direct in-process adapters (tokens, usage, budget override, ACP status).
		controlBaseURL := "http://" + addrs.Control
		var (
			tokenSvcRef *tokens.Service
			storeRef    *store.Store
		)
		acpCfg := cfg
		acpCfg.ACP.ProviderRouteLookupFunc = func(iCtx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
			if storeRef == nil {
				return nil, nil
			}
			return inProcessACPProviderRouteLookup(storeRef)(iCtx, tenantID)
		}
		acpGW, acpHandler, err = buildACPGateway(runCtx, acpCfg, controlBaseURL, resolvedControlToken, log)
		if err != nil {
			cleanupAll(runCtx)
			return err
		}
		egCfg := cfg
		egCfg.Egress.ControlPlane = controlBaseURL
		egCfg.Egress.ControlToken = secret.New(resolvedControlToken)
		if strings.TrimSpace(egCfg.Egress.NonoPass.Expose()) == "" && strings.TrimSpace(egCfg.Egress.NonoPassFile) == "/run/secrets/nono-pass" {
			// In single-box --role=all, only fall back if file exists; otherwise fail closed cleanly!
			if _, statErr := os.Stat(egCfg.Egress.NonoPassFile); statErr != nil {
				cleanupAll(runCtx)
				return fmt.Errorf("egress gate: nono credential %q unavailable (pass -nono-pass or -nono-pass-file): %w", egCfg.Egress.NonoPassFile, statErr)
			}
		}
		egCfg.Egress.IntrospectFunc = func(iCtx context.Context, tok string) (*egress.Grant, error) {
			if tokenSvcRef == nil {
				return nil, nil
			}
			return inProcessIntrospectFn(tokenSvcRef)(iCtx, tok)
		}
		egCfg.Egress.ForgeTokenFunc = func(iCtx context.Context, tok string) (*egress.ForgeRegistration, time.Time, bool, error) {
			if tokenSvcRef == nil {
				return nil, time.Time{}, false, nil
			}
			return inProcessForgeTokenFn(tokenSvcRef)(iCtx, tok)
		}
		egCfg.Egress.ProviderRouteLookupFunc = func(iCtx context.Context, tenantID, alias string) ([]egress.TenantProviderRoute, error) {
			if storeRef == nil {
				return nil, nil
			}
			return inProcessEgressProviderRouteLookup(storeRef)(iCtx, tenantID, alias)
		}
		egGate, err = egress.NewContext(runCtx, egCfg.Egress, log)
		if err != nil {
			cleanupAll(runCtx)
			return fmt.Errorf("egress gate: %w", err)
		}

		ctrlRT, err = buildControlRuntime(runCtx, cfg, resolvedControlToken, egGate, acpGW, forgeHTTPClient, log)
		if err != nil {
			cleanupAll(runCtx)
			return err
		}
		tokenSvcRef = ctrlRT.tokenSvc
		storeRef = ctrlRT.store

		ctrlRT.startBackground(runCtx, &bgWG)
		bgWG.Go(func() { runEgressBackground(runCtx, egGate) })
		startACPLoops(runCtx, &bgWG, acpGW, sighupCh)

		servers = append(servers,
			listenerServer{
				name: "control",
				ln:   ctrlLn,
				srv: httpx.NewServer("", ctrlRT.handler, httpx.ServerOptions{
					ReadHeaderTimeout: 15 * time.Second,
					IdleTimeout:       120 * time.Second,
					MaxHeaderBytes:    64 << 10,
					Streaming:         true,
				}),
			},
			listenerServer{
				name: "egress",
				ln:   egressLn,
				srv: httpx.NewServer("", egGate, httpx.ServerOptions{
					ReadHeaderTimeout: 10 * time.Second,
					IdleTimeout:       120 * time.Second,
					MaxHeaderBytes:    64 << 10,
					Streaming:         true,
				}),
			},
			listenerServer{
				name: "acp",
				ln:   acpLn,
				srv: httpx.NewServer("", acpHandler, httpx.ServerOptions{
					ReadHeaderTimeout: 15 * time.Second,
					IdleTimeout:       120 * time.Second,
					MaxHeaderBytes:    64 << 10,
					Streaming:         true,
				}),
			},
		)
	}

	errCh := make(chan error, len(servers))
	var srvWG sync.WaitGroup
	for _, ls := range servers {
		log.Info("ao-control listener started",
			slog.String("role", string(cfg.Role)),
			slog.String("listener", ls.name),
			slog.String("addr", ls.ln.Addr().String()),
		)
		srvWG.Go(func() {
			if sErr := ls.srv.Serve(ls.ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
				errCh <- fmt.Errorf("%s server: %w", ls.name, sErr)
			}
		})
	}

	if onReady != nil {
		onReady(addrs)
	}

	var serveErr error
	select {
	case <-runCtx.Done():
	case serveErr = <-errCh:
		cancel()
	}

	shutCtx, shutCancel := context.WithTimeout(context.WithoutCancel(runCtx), 5*time.Second)
	defer shutCancel()
	for _, ls := range servers {
		_ = ls.srv.Shutdown(shutCtx)
	}
	srvWG.Wait()

	cancel()
	if ctrlRT != nil {
		ctrlRT.Close()
	}
	if egGate != nil {
		egGate.Close()
	}
	if acpGW != nil {
		acpGW.CloseContext(shutCtx)
	}
	bgWG.Wait()

	return serveErr
}

func startACPLoops(ctx context.Context, wg *sync.WaitGroup, gw *acpgateway.Gateway, sighupCh <-chan os.Signal) {
	if gw == nil {
		return
	}
	wg.Go(func() {
		gw.Run(ctx)
	})
	if sighupCh != nil {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case _, ok := <-sighupCh:
					if !ok {
						return
					}
					_ = gw.ReloadPolicy()
				}
			}
		})
	}
}

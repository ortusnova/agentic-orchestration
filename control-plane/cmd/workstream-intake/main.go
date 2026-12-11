// workstream-intake is the control-plane workstream intake service.
//
// By default it operates strictly outbound-only (Slack Socket Mode and/or
// Discord Gateway WebSocket) with zero public inbound ports. An internal HTTP
// listener is started only when -listen is configured (for internal MCP
// workstream intake, health checks, or opt-in HMAC-SHA256 webhook bridges).
package main

import (
	"context"
	"encoding/json"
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

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/intake"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)

	if err := runWithSignals(ctx, os.Args[1:], os.Stderr, sighupCh, nil); err != nil {
		fmt.Fprintln(os.Stderr, "workstream-intake:", err)
		os.Exit(1)
	}
}

func runWithSignals(ctx context.Context, args []string, stderr io.Writer, sighupCh <-chan os.Signal, onReady func(addr string)) error {
	fs := flag.NewFlagSet("workstream-intake", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		workclassesPath = fs.String("workclasses", "", "path to declarative workclasses.json overlay (defaults to embedded presets)")
		defaultWC       = fs.String("default-workclass", "", "optional fallback WorkClass ID when a request omits one")
		deployEnv       = fs.String("deploy-env", os.Getenv("DEPLOY_ENV"), "deployment environment tag stamped onto Hatchet metadata")

		hatchetURL       = fs.String("hatchet-url", os.Getenv("HATCHET_URL"), "Hatchet API base URL")
		hatchetTenant    = fs.String("hatchet-tenant", os.Getenv("HATCHET_TENANT"), "Hatchet tenant ID")
		hatchetTokenFile = fs.String("hatchet-token-file", "", "path to Hatchet API bearer token file")

		// Outbound-only Socket Mode / Gateway WebSocket connectors (default).
		slackEnabled         = fs.Bool("slack-enabled", false, "enable outbound Slack Socket Mode connector")
		slackAppTokenFile    = fs.String("slack-app-token-file", "", "path to Slack Socket Mode app-level token (xapp-...)")
		slackBotTokenFile    = fs.String("slack-bot-token-file", "", "path to Slack bot token (xoxb-...) for thread callbacks")
		slackAPIURL          = fs.String("slack-api-url", intake.DefaultSlackAPIBaseURL, "Slack Web API base URL")
		slackDefaultWC       = fs.String("slack-default-workclass", "", "optional default WorkClass for Slack mentions")
		slackAllowedChannels = fs.String("slack-allowed-channels", "", "comma-separated allowlist of Slack channel IDs")
		slackBotUserID       = fs.String("slack-bot-user-id", "", "optional Slack bot user ID")
		slackReconnectBase   = fs.Duration("slack-reconnect-base", time.Second, "initial Slack Socket Mode reconnect backoff")
		discordEnabled       = fs.Bool("discord-enabled", false, "enable outbound Discord Gateway WebSocket connector")
		discordBotTokenFile  = fs.String("discord-bot-token-file", "", "path to Discord bot token file")
		discordAPIURL        = fs.String("discord-api-url", intake.DefaultDiscordAPIBaseURL, "Discord REST API base URL")
		discordGatewayURL    = fs.String("discord-gateway-url", "", "optional Discord Gateway ws(s) URL override")
		discordDefaultWC     = fs.String("discord-default-workclass", "", "optional default WorkClass for Discord mentions")
		discordAllowedChans  = fs.String("discord-allowed-channels", "", "comma-separated allowlist of Discord channel IDs")
		discordBotUserID     = fs.String("discord-bot-user-id", "", "optional Discord bot user ID")
		discordReconnectBase = fs.Duration("discord-reconnect-base", time.Second, "initial Discord Gateway reconnect backoff")

		// Internal-only HTTP listener (empty by default -> zero inbound ports).
		listenAddr = fs.String("listen", "", "optional internal HTTP listen address for MCP/health/opt-in webhooks (empty = zero inbound ports)")

		// Authenticated MCP workstream intake.
		mcpTokenFile = fs.String("mcp-token-file", "", "path to bearer token file for authenticated MCP intake")
		mcpRoute     = fs.String("mcp-route", intake.DefaultMCPRoutePath, "HTTP route for MCP workstream intake")

		// Opt-in HMAC-SHA256 replay-protected webhook bridges (disabled by default).
		webhookEnabled     = fs.Bool("webhook-enabled", false, "opt-in to HMAC-SHA256 replay-protected webhook bridge endpoints (Teams/email)")
		webhookSecretFile  = fs.String("webhook-secret-file", "", "path to HMAC-SHA256 shared secret file (required when -webhook-enabled)")
		webhookBridge      = fs.String("webhook-bridge", "both", "enabled webhook bridge adapter: teams, email, or both")
		webhookCallbackURL = fs.String("webhook-callback-url", "", "optional outbound thread status callback URL for webhook bridges")
		webhookDefaultWC   = fs.String("webhook-default-workclass", "", "optional default WorkClass for webhook bridge requests")
		webhookMaxSkew     = fs.Duration("webhook-max-skew", intake.DefaultWebhookMaxSkew, "maximum allowed webhook timestamp skew")
	)

	if err := fs.Parse(args); err != nil {
		return err
	}

	log := slog.New(slog.NewTextHandler(stderr, nil))

	catalog, err := loadWorkClassCatalog(*workclassesPath)
	if err != nil {
		return err
	}
	policy := workclass.NewPolicyEvaluator(catalog)

	hatchetClient, err := workstream.NewHTTPHatchetClient(workstream.HTTPHatchetConfig{
		BaseURL:   *hatchetURL,
		Tenant:    *hatchetTenant,
		Token:     os.Getenv("HATCHET_TOKEN"),
		TokenFile: *hatchetTokenFile,
	})
	if err != nil {
		return fmt.Errorf("configure hatchet client: %w", err)
	}

	router := intake.NewRouter(intake.RouterConfig{
		Policy:           policy,
		Submitter:        hatchetClient,
		DefaultWorkClass: *defaultWC,
		DeployEnv:        *deployEnv,
		Logger:           log,
	})
	mgr := intake.NewManager(router, log)

	// Outbound Slack Socket Mode connector.
	if *slackEnabled || strings.TrimSpace(*slackAppTokenFile) != "" {
		slackConn, err := intake.NewSlackConnector(intake.SlackConfig{
			AppTokenFile:       *slackAppTokenFile,
			BotTokenFile:       *slackBotTokenFile,
			APIBaseURL:         *slackAPIURL,
			DefaultWorkClass:   *slackDefaultWC,
			AllowedChannels:    splitCSV(*slackAllowedChannels),
			BotUserID:          *slackBotUserID,
			ReconnectBaseDelay: *slackReconnectBase,
			Logger:             log,
		})
		if err != nil {
			return fmt.Errorf("configure slack connector: %w", err)
		}
		if err := mgr.Register(slackConn); err != nil {
			return err
		}
	}

	// Outbound Discord Gateway WebSocket connector.
	if *discordEnabled || strings.TrimSpace(*discordBotTokenFile) != "" {
		discordConn, err := intake.NewDiscordConnector(intake.DiscordConfig{
			BotTokenFile:       *discordBotTokenFile,
			APIBaseURL:         *discordAPIURL,
			GatewayURL:         *discordGatewayURL,
			DefaultWorkClass:   *discordDefaultWC,
			AllowedChannels:    splitCSV(*discordAllowedChans),
			BotUserID:          *discordBotUserID,
			ReconnectBaseDelay: *discordReconnectBase,
			Logger:             log,
		})
		if err != nil {
			return fmt.Errorf("configure discord connector: %w", err)
		}
		if err := mgr.Register(discordConn); err != nil {
			return err
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":     "ok",
			"connectors": len(mgr.Connectors()),
		})
	})

	httpFeaturesConfigured := false

	// Optional authenticated MCP workstream intake server.
	if strings.TrimSpace(*mcpTokenFile) != "" {
		auth, err := intake.NewBearerTokenAuthenticator(intake.BearerAuthConfig{
			TokenFile: *mcpTokenFile,
		})
		if err != nil {
			return fmt.Errorf("configure mcp auth: %w", err)
		}
		mcpSrv, err := intake.NewMCPServer(intake.MCPConfig{
			RoutePath:     *mcpRoute,
			Authenticator: auth,
			Router:        router,
			Logger:        log,
		})
		if err != nil {
			return fmt.Errorf("configure mcp server: %w", err)
		}
		mux.Handle(mcpSrv.RoutePath(), mcpSrv)
		httpFeaturesConfigured = true
	}

	// Strictly opt-in HMAC-SHA256 replay-protected webhook bridges (Teams/email).
	if *webhookEnabled {
		if strings.TrimSpace(*listenAddr) == "" {
			return errors.New("-webhook-enabled requires -listen to be explicitly set")
		}
		if strings.TrimSpace(*webhookSecretFile) == "" {
			return errors.New("-webhook-enabled requires -webhook-secret-file")
		}
		bridgeMode := strings.ToLower(strings.TrimSpace(*webhookBridge))
		if bridgeMode != "teams" && bridgeMode != "email" && bridgeMode != "both" {
			return fmt.Errorf("unsupported -webhook-bridge %q (want teams, email, or both)", *webhookBridge)
		}
		if bridgeMode == "teams" || bridgeMode == "both" {
			teamsAdapter, err := intake.NewTeamsWebhookAdapter(intake.BridgeAdapterConfig{
				Name:             "teams",
				DefaultWorkClass: *webhookDefaultWC,
				CallbackURL:      *webhookCallbackURL,
			})
			if err != nil {
				return fmt.Errorf("configure teams webhook adapter: %w", err)
			}
			teamsConn, err := intake.NewHMACWebhookConnector(intake.HMACWebhookConfig{
				Name:             "teams",
				SecretFile:       *webhookSecretFile,
				Adapter:          teamsAdapter,
				Router:           router,
				MaxTimestampSkew: *webhookMaxSkew,
				Logger:           log,
			})
			if err != nil {
				return fmt.Errorf("configure teams webhook connector: %w", err)
			}
			if err := mgr.Register(teamsConn); err != nil {
				return err
			}
			mux.Handle("/webhooks/teams", teamsConn)
		}
		if bridgeMode == "email" || bridgeMode == "both" {
			emailAdapter, err := intake.NewEmailWebhookAdapter(intake.BridgeAdapterConfig{
				Name:             "email",
				DefaultWorkClass: *webhookDefaultWC,
				CallbackURL:      *webhookCallbackURL,
			})
			if err != nil {
				return fmt.Errorf("configure email webhook adapter: %w", err)
			}
			emailConn, err := intake.NewHMACWebhookConnector(intake.HMACWebhookConfig{
				Name:             "email",
				SecretFile:       *webhookSecretFile,
				Adapter:          emailAdapter,
				Router:           router,
				MaxTimestampSkew: *webhookMaxSkew,
				Logger:           log,
			})
			if err != nil {
				return fmt.Errorf("configure email webhook connector: %w", err)
			}
			if err := mgr.Register(emailConn); err != nil {
				return err
			}
			mux.Handle("/webhooks/email", emailConn)
		}
		httpFeaturesConfigured = true
	}

	if len(mgr.Connectors()) == 0 && strings.TrimSpace(*listenAddr) == "" {
		return errors.New("no connectors enabled and -listen is empty; configure Slack/Discord Socket Mode or -listen")
	}
	if httpFeaturesConfigured && strings.TrimSpace(*listenAddr) == "" {
		return errors.New("MCP or webhook intake configured without -listen")
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// SIGHUP reloads workclasses.json atomically (keeping prior valid catalog on error).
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
				reloaded, err := loadWorkClassCatalog(*workclassesPath)
				if err != nil {
					log.Error("workclasses reload failed; keeping active policy",
						slog.String("path", *workclassesPath),
						slog.String("error", err.Error()))
					continue
				}
				router.SetPolicy(workclass.NewPolicyEvaluator(reloaded))
				log.Info("workclasses policy reloaded",
					slog.String("path", *workclassesPath),
					slog.Int("workclasses", len(reloaded.IDs())))
			}
		}
	}()
	defer func() {
		cancel()
		<-reloadDone
	}()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	// Start optional internal HTTP server only when -listen is explicitly set.
	if addr := strings.TrimSpace(*listenAddr); addr != "" {
		ln, err := (&net.ListenConfig{}).Listen(runCtx, "tcp", addr)
		if err != nil {
			return fmt.Errorf("listen %s: %w", addr, err)
		}
		srv := &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 15 * time.Second,
			MaxHeaderBytes:    64 << 10,
		}
		go func() {
			<-runCtx.Done()
			shutCtx, shutCancel := context.WithTimeout(context.WithoutCancel(runCtx), 5*time.Second)
			defer shutCancel()
			_ = srv.Shutdown(shutCtx)
		}()
		log.Info("workstream-intake http listener ready",
			slog.String("addr", ln.Addr().String()),
			slog.Bool("webhook_enabled", *webhookEnabled))
		if onReady != nil {
			onReady(ln.Addr().String())
		}
		wg.Go(func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				recordErr(fmt.Errorf("http server: %w", err))
			}
		})
	} else {
		log.Info("workstream-intake running strictly outbound-only with zero inbound ports",
			slog.Int("connectors", len(mgr.Connectors())))
		if onReady != nil {
			onReady("")
		}
	}

	if len(mgr.Connectors()) > 0 {
		wg.Go(func() {
			if err := mgr.Run(runCtx); err != nil {
				recordErr(err)
			}
		})
	}

	<-runCtx.Done()
	wg.Wait()
	return firstErr
}

func loadWorkClassCatalog(path string) (*workclass.Catalog, error) {
	if strings.TrimSpace(path) == "" {
		return workclass.LoadPresets()
	}
	return workclass.LoadOverlay(path)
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

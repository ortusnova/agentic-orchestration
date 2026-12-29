package main

import (
	"cmp"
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
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/agentproc"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/registry"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/resume"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/sessionclient"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/telemetry"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/telemetry/otlp"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transport"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// agentStopGrace bounds how long the agent may take to exit after the
// broker is asked to stop, before its process group is killed.
const agentStopGrace = 5 * time.Second

// sessionCloseBound bounds waiting for the session client to stop on exit.
const sessionCloseBound = 3 * time.Second

// brokerFlags are the options of the broker command.
type brokerFlags struct {
	key, socket, logPath, registryDir    string
	escalateAfter, permTimeout, handback time.Duration
	httpAddr, tokenFile, publicURL       string
	sourceURL                            string
	cookieTTL                            time.Duration
	replayEvents, replayBytes            int

	otlpEndpoint, otlpHeadersFile string
	telemetryContent              bool
	telemetryContentMax           int

	sessionMode string
	interactive bool
	headless    bool

	transcriptStore, snapshotStore                 string
	resumeWorkstream, resumeSession, resumeWorker  string
	resumeHarness, resumeSnapshot, resumeTokenFile string
	resumeClientCert, resumeClientKey, resumeCA    string
}

func parseBrokerFlags(args []string) (brokerFlags, []string, error) {
	var f brokerFlags
	fs := flag.NewFlagSet("acp-broker", flag.ContinueOnError)
	fs.StringVar(&f.key, "key", "", "registry key (default: AO_SESSION_ID, else the base name of the working directory)")
	fs.StringVar(&f.registryDir, "registry-dir", "", "registry directory for records and sockets (default: $XDG_RUNTIME_DIR/acp-broker)")
	fs.StringVar(&f.socket, "socket", "", "viewer socket path (default: KEY.PID.sock in the registry directory)")
	fs.StringVar(&f.logPath, "log", "", "log file path (default: KEY.log in the registry directory)")
	fs.DurationVar(&f.escalateAfter, "escalate-after", broker.DefaultEscalateAfter, "how long a permission request waits for a viewer before ao-control is asked to notify an operator")
	fs.DurationVar(&f.permTimeout, "permission-timeout", broker.DefaultAnswerTimeout, "how long a permission request waits for an answer before the driver decides (0 waits without a bound)")
	fs.DurationVar(&f.handback, "handback-grace", broker.DefaultHandbackGrace, "how long humans keep the floor after the last viewer leaves")
	fs.StringVar(&f.httpAddr, "http", "", "HTTP listen address for web and phone viewers, such as 127.0.0.1:7700 (default: no HTTP listener)")
	fs.StringVar(&f.tokenFile, "viewer-token-file", "", "file holding the viewer token the HTTP listener requires")
	fs.StringVar(&f.publicURL, "public-url", "", "URL people use to reach the HTTP listener; links escalations and makes the session cookie Secure when it is https")
	fs.DurationVar(&f.cookieTTL, "cookie-ttl", transport.DefaultCookieTTL, "lifetime of a browser session cookie")
	fs.StringVar(&f.sourceURL, "source-url", transport.DefaultSourceURL, "where people can get the source of this broker, served on GET /source; set it to yours if you run a modified broker")
	fs.IntVar(&f.replayEvents, "replay-events", broker.DefaultReplayEvents, "events kept for viewers that attach late")
	fs.IntVar(&f.replayBytes, "replay-bytes", broker.DefaultReplayBytes, "bytes of events kept for viewers that attach late")
	fs.StringVar(&f.otlpEndpoint, "otlp-endpoint", "", "OTLP/HTTP endpoint, such as http://127.0.0.1:4318, to export each turn as a trace to (default: no telemetry)")
	fs.StringVar(&f.otlpHeadersFile, "otlp-headers-file", "", "file of \"Name: value\" lines sent as headers with every export, such as credentials for the collector")
	fs.BoolVar(&f.telemetryContent, "telemetry-content", false, "also export prompt text, agent messages, and tool input and output, masked and cut to -telemetry-content-max")
	fs.IntVar(&f.telemetryContentMax, "telemetry-content-max", telemetry.DefaultContentMax, "bytes of each transcript value exported with -telemetry-content")
	fs.StringVar(&f.sessionMode, "session-mode", os.Getenv("ACP_SESSION_MODE"), "session mode: interactive (human-first) or autonomous")
	fs.BoolVar(&f.interactive, "interactive", false, "run in human-first interactive mode (shorthand for -session-mode=interactive)")
	fs.BoolVar(&f.headless, "headless", false, "in interactive mode, bootstrap the ACP session without an autonomous stdio driver")
	fs.StringVar(&f.transcriptStore, "transcript-store", "", "directory or http(s) URL of the central canonical transcript store, so the session can resume on another host (default: no transcript)")
	fs.StringVar(&f.snapshotStore, "snapshot-store", "", "directory or http(s) URL of the workspace snapshot store holding Git bundles and dirty diffs (default: no checkpoints)")
	fs.StringVar(&f.resumeWorkstream, "resume-workstream", "", "workstream.id transcripts and snapshots are keyed by")
	fs.StringVar(&f.resumeSession, "resume-session", "", "session.id transcripts and snapshots are keyed by (default: "+DefaultResumeSessionID+")")
	fs.StringVar(&f.resumeWorker, "resume-worker", "", "ID of this worker host in checkpoints and session metadata (default: the host name)")
	fs.StringVar(&f.resumeHarness, "resume-harness", "", "how another host rehydrates the session: "+resume.ModeSessionLoad+", when the agent loads it under the same ID, or "+resume.ModeHandoffReplay+" (default: "+DefaultResumeHarness+")")
	fs.StringVar(&f.resumeSnapshot, "resume-snapshot", "", "WORKSTREAM/SESSION/SNAPSHOT to restore into the workspace before relaying, for a cross-host resume")
	fs.StringVar(&f.resumeTokenFile, "resume-token-file", "", "file holding the bearer token the central stores require; required for an http(s) store")
	fs.StringVar(&f.resumeClientCert, "resume-client-cert", "", "client certificate the central stores are reached with, for mTLS")
	fs.StringVar(&f.resumeClientKey, "resume-client-key", "", "key of -resume-client-cert")
	fs.StringVar(&f.resumeCA, "resume-ca", "", "PEM file of extra certificate authorities the central stores' certificates chain to")
	if err := fs.Parse(args); err != nil {
		return f, nil, err
	}
	return f, fs.Args(), nil
}

func runBroker(args []string) int {
	f, agentArgv, err := parseBrokerFlags(args)
	if err != nil {
		return 2
	}
	if len(agentArgv) == 0 {
		fmt.Fprintln(os.Stderr, "acp-broker: missing agent command after --")
		return 2
	}
	session := sessionclient.SessionFromEnv(os.Getenv)
	// A credential check only relays: it registers nothing and serves no
	// viewer, so it never races the work session for a name.
	passThrough := session.CredentialCheck()

	sessionMode := strings.ToLower(strings.TrimSpace(f.sessionMode))
	if f.interactive {
		sessionMode = telemetry.SessionModeInteractive
	}
	if sessionMode != "" && sessionMode != telemetry.SessionModeInteractive && sessionMode != telemetry.SessionModeAutonomous {
		fmt.Fprintf(os.Stderr, "acp-broker: -session-mode %q: want %q or %q\n", f.sessionMode, telemetry.SessionModeInteractive, telemetry.SessionModeAutonomous)
		return 2
	}
	humanFirst := sessionMode == telemetry.SessionModeInteractive

	telCfg, err := telemetryFromFlags(f)
	if err != nil {
		fmt.Fprintln(os.Stderr, "acp-broker:", err)
		return 2
	}
	if telCfg != nil {
		telCfg.sessionMode = sessionMode
	}

	var viewerToken secret.Secret
	if f.httpAddr != "" && !passThrough {
		token, err := readToken(f.tokenFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "acp-broker: -http needs a viewer token: set -viewer-token-file:", err)
			return 2
		}
		viewerToken = token
	}
	redactor := secret.NewRedactor()
	if f.key == "" {
		cwd, _ := os.Getwd()
		f.key = registry.KeyFor(session.Identifier, cwd)
	}
	if f.registryDir == "" {
		f.registryDir = registry.Dir()
	}
	if f.socket == "" {
		f.socket = registry.SocketPath(f.registryDir, f.key, os.Getpid())
	}
	if f.logPath == "" {
		f.logPath = filepath.Join(f.registryDir, f.key+".log")
	}
	if err := os.MkdirAll(filepath.Dir(f.logPath), 0o700); err != nil {
		fmt.Fprintln(os.Stderr, "acp-broker:", err)
		return 1
	}
	logFile, err := os.OpenFile(f.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		fmt.Fprintln(os.Stderr, "acp-broker:", err)
		return 1
	}
	defer logFile.Close() //nolint:errcheck // the log is append-only; a close error has no reader
	logger := slog.New(slog.NewTextHandler(logFile, &slog.HandlerOptions{Level: slog.LevelDebug, ReplaceAttr: redactor.ReplaceAttr}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	// The final checkpoint below waits for no signal: stop runs first on
	// return so a second signal ends a broker that a store keeps waiting.
	var (
		interrupted bool
		resumption  *sessionResumption
	)
	defer func() {
		if resumption != nil {
			resumption.close(interrupted)
		}
	}()
	defer stop()

	var ln net.Listener
	if !passThrough {
		ln, err = transport.ListenUnix(ctx, f.socket)
		if err != nil {
			fmt.Fprintln(os.Stderr, "acp-broker:", err)
			return 1
		}
		defer ln.Close() //nolint:errcheck // closing the listener only stops accepting viewers
	}

	// The transcript and snapshot stores are optional. Without them the
	// broker relays exactly as it always has.
	resumeCfg, err := resumeFromFlags(f, workspaceDir())
	if err != nil {
		fmt.Fprintln(os.Stderr, "acp-broker:", redactor.Scrub(err.Error()))
		return 2
	}
	if !passThrough {
		registerBrokerSecrets(redactor, session, viewerToken, resumeCfg, telCfg)
	}
	if resumeCfg != nil && !passThrough {
		openCtx, cancelOpen := context.WithTimeout(context.Background(), resumeBound)
		resumption, err = openResumption(openCtx, resumeCfg, redactor, logger)
		cancelOpen()
		if err != nil {
			fmt.Fprintln(os.Stderr, "acp-broker:", redactor.Scrub(err.Error()))
			return 1
		}
	}

	var sessClient *sessionclient.Client
	if session.Supervised() {
		cfg := session.Config()
		cfg.Logger = logger
		sessClient = sessionclient.New(cfg)
		sessCtx, stopSess := context.WithCancel(context.Background())
		go sessClient.Run(sessCtx)
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), sessionCloseBound)
			defer cancel()
			sessClient.Close(closeCtx, stopSess)
		}()
		logger.Info("reporting session callbacks to control plane", slog.String("session_id", session.SessionID), slog.String("api", session.APIURL))
	}

	// A credential check exports nothing: it is not a session anyone
	// works in.
	var recorder *telemetry.Recorder
	if telCfg != nil && !passThrough {
		tel := startTelemetry(telCfg, session, redactor, logger)
		defer tel.finish()
		recorder = tel.recorder
	}

	var forgeProxyURL string
	if !passThrough {
		egURL := strings.TrimSpace(os.Getenv("AO_EGRESS_URL"))
		egTok := strings.TrimSpace(os.Getenv("AO_EGRESS_TOKEN"))
		forgeEnabled := strings.TrimSpace(os.Getenv("AO_FORGE_ENABLED")) == "1"
		if egURL != "" && egTok != "" {
			var allowedHosts []string
			if rawHosts := strings.TrimSpace(os.Getenv("AO_FORGE_HOSTS")); rawHosts != "" {
				for part := range strings.SplitSeq(rawHosts, ",") {
					if h := strings.TrimSpace(part); h != "" {
						allowedHosts = append(allowedHosts, h)
					}
				}
			} else if forgeEnabled {
				allowedHosts = []string{"github.com:443", "api.github.com:443"}
			}
			fp, fpErr := transport.StartLoopbackEgressProxy(ctx, egURL, secret.New(egTok), forgeEnabled, allowedHosts, logger)
			if fpErr != nil {
				logger.Warn("failed starting sandbox loopback egress proxy", slog.String("error", fpErr.Error()))
			} else {
				forgeProxyURL = fp.ProxyURL()
				defer func() { _ = fp.Close() }()
				logger.Info("sandbox loopback egress proxy started",
					slog.String("proxy_url", forgeProxyURL),
					slog.Bool("forge_connect", forgeEnabled),
				)
			}
		}
	}

	agentEnv := sessionclient.AgentEnv(os.Environ())
	if forgeProxyURL != "" {
		agentEnv = append(agentEnv, "AO_FORGE_PROXY_URL="+forgeProxyURL)
	}
	agent, err := startAgent(ctx, agentArgv, agentEnv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "acp-broker:", err)
		return 1
	}
	logger.Info("broker started", slog.String("key", f.key), slog.Bool("pass_through", passThrough), slog.Int("agent_pid", agent.PID), slog.Any("agent", agentArgv))

	rec := registry.Record{
		Key: f.key, PID: os.Getpid(), Socket: f.socket,
		Issue: session.Identifier, Rule: session.Rule, ChainID: session.ChainID, Attempt: session.Attempt,
		StartedAt: time.Now().UTC(),
	}
	records := make(chan broker.SessionInfo, 16)
	var supervisor broker.Supervisor
	if sessClient != nil {
		supervisor = sessionSupervisor{sessClient}
	}
	var (
		driverIn  io.Reader = os.Stdin
		driverOut io.Writer = os.Stdout
	)
	if humanFirst && f.headless {
		driverIn = nil
		driverOut = nil
	}
	bCfg := broker.Config{
		Supervisor:    supervisor,
		DriverIn:      driverIn,
		DriverOut:     driverOut,
		AgentIn:       agent.Stdin,
		AgentOut:      agent.Stdout,
		Logger:        logger,
		PassThrough:   passThrough,
		HumanFirst:    humanFirst,
		SessionMode:   sessionMode,
		EscalateAfter: f.escalateAfter,
		AnswerTimeout: f.permTimeout,
		PublicURL:     f.publicURL,
		HandbackGrace: f.handback,
		ReplayEvents:  f.replayEvents,
		ReplayBytes:   f.replayBytes,
		Telemetry:     recorder,
		OnSession: func(info broker.SessionInfo) {
			select {
			case records <- info:
			default:
			}
		},
	}
	if humanFirst && f.headless {
		bCfg.BootstrapCWD = workspaceDir()
		if f.resumeSession != "" {
			bCfg.BootstrapSessionID = f.resumeSession
		}
	}
	if resumption != nil {
		bCfg.Journal = resumption.journal
		bCfg.SupportsSessionLoad = resumeCfg.harness == resume.ModeSessionLoad
		bCfg.ReplayPrompt = resumption.harness.handoffPrompt()
	}
	b := broker.New(bCfg)

	if !passThrough {
		go func() { _ = transport.ServeUnix(ln, b) }()
		if f.httpAddr != "" {
			srv, err := serveHTTP(ctx, b, f.httpAddr, transport.HTTPConfig{
				Token: viewerToken, PublicURL: f.publicURL, CookieTTL: f.cookieTTL, SourceURL: f.sourceURL, Workdir: workspaceDir(), ForgeProxyURL: forgeProxyURL, Logger: logger,
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, "acp-broker:", err)
				return 1
			}
			defer func() {
				shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = srv.Shutdown(shutdownCtx)
			}()
			rec.HTTPURL = cmp.Or(f.publicURL, "http://"+srv.Addr)
			logger.Info("http viewers listening", slog.String("addr", srv.Addr))
			// The listener is up: register live viewer metadata with
			// ao-control. A failure only logs; the session runs either way.
			if sessClient != nil {
				go sessClient.ReportBroker(ctx, rec.HTTPURL, viewerToken)
			}
		}
		if err := registry.Write(f.registryDir, rec); err != nil {
			logger.Warn("registry record not written", slog.Any("error", err))
		}
		kept := make(chan struct{})
		go func() {
			defer close(kept)
			keepRecord(b, f.registryDir, rec, records, logger)
		}()
		defer func() {
			<-kept
			registry.Remove(f.registryDir, f.key, os.Getpid())
		}()
	}

	runErr := b.Run(ctx)
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		logger.Warn("broker stopped", slog.Any("error", runErr))
	}
	interrupted = errors.Is(runErr, context.Canceled) || errors.Is(ctx.Err(), context.Canceled)
	code := agent.wait()
	logger.Info("agent exited", slog.Int("exit_code", code))
	return code
}

// handoffPrompt is the restored session's canonical handoff, empty when the
// session was not replayed on this host.
func (o *sessionResumption) handoffPrompt() string {
	if o == nil || o.restore == nil {
		return ""
	}
	return o.restore.HandoffPrompt
}

// close takes the interrupted final checkpoint and stops the journal.
func (o *sessionResumption) close(interrupted bool) {
	if o == nil || o.journal == nil {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), resumeBound)
	defer cancel()
	o.journal.Close(closeCtx, interrupted)
}

// workspaceDir is where the agent runs: the directory a checkpoint captures
// and a restore fills.
func workspaceDir() string {
	cwd, err := os.Getwd()
	if err != nil {
		return "."
	}
	return cwd
}

// keepRecord rewrites the registry record as the session ID and the agent
// become known, until the broker stops.
func keepRecord(b *broker.Broker, dir string, rec registry.Record, updates <-chan broker.SessionInfo, logger *slog.Logger) {
	for {
		select {
		case <-b.Done():
			return
		case info := <-updates:
			rec.SessionID = info.SessionID
			rec.Agent = registry.Agent{Name: info.AgentName, Version: info.AgentVersion}
			if err := registry.Write(dir, rec); err != nil {
				logger.Warn("registry record not updated", slog.Any("error", err))
			}
		}
	}
}

// agentProcess is the launched agent, and the copy of its standard error
// to the broker's.
type agentProcess struct {
	*agentproc.Process
	stderr chan struct{}
}

// startAgent launches argv in its own process group with env, copying its
// standard error to the broker's. Cancelling ctx stops it gracefully, then
// kills its process group after agentStopGrace.
func startAgent(ctx context.Context, argv, env []string) (*agentProcess, error) {
	p, err := agentproc.Start(ctx, argv, env, agentStopGrace)
	if err != nil {
		return nil, err
	}
	a := &agentProcess{Process: p, stderr: make(chan struct{})}
	go func() {
		defer close(a.stderr)
		_, _ = io.Copy(os.Stderr, p.Stderr)
	}()
	return a, nil
}

// wait reaps the agent and returns its exit code.
func (a *agentProcess) wait() int {
	<-a.Done()
	select {
	case <-a.stderr:
	case <-time.After(agentproc.DrainGrace):
	}
	_ = a.Close()
	return a.ExitCode()
}

// sessionSupervisor delivers escalations to ao-control via sessionclient.
// Durable step liveness is owned by Hatchet, so SetHold is a no-op.
type sessionSupervisor struct{ c *sessionclient.Client }

func (sessionSupervisor) SetHold(string) {}

func (s sessionSupervisor) Escalate(kind, message, url string) {
	s.c.Escalate(sessionclient.Escalation{Kind: kind, Message: message, URL: url})
}

// readToken reads a viewer token from path, ignoring surrounding space.
func readToken(path string) (secret.Secret, error) {
	if path == "" {
		return secret.Secret{}, errors.New("no token file given")
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: the operator names the token file
	if err != nil {
		return secret.Secret{}, err
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return secret.Secret{}, fmt.Errorf("%s is empty", path)
	}
	return secret.New(token), nil
}

func registerBrokerSecrets(redactor *secret.Redactor, session sessionclient.Session, viewerToken secret.Secret, resumeCfg *resumeConfig, telCfg *telemetryConfig) {
	var headers http.Header
	if telCfg != nil {
		headers = telCfg.headers
	}
	otlp.RegisterSecrets(redactor, session.Token, os.Environ(), headers)
	if !viewerToken.IsEmpty() {
		redactor.AddSource("viewer token", viewerToken.Expose())
	}
	if resumeCfg != nil && !resumeCfg.token.IsEmpty() {
		redactor.AddSource("resume token", resumeCfg.token.Expose())
	}
}

// serveHTTP starts the HTTP viewer transport on addr.
func serveHTTP(ctx context.Context, b *broker.Broker, addr string, cfg transport.HTTPConfig) (*http.Server, error) {
	h, err := transport.NewHTTP(b, cfg)
	if err != nil {
		return nil, err
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           h.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() { _ = srv.Serve(ln) }()
	return srv, nil
}

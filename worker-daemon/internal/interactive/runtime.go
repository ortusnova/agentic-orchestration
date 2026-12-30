package interactive

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

// Workspaces returns the LeaseManager's configured WorkspaceProvider registry.
func (m *LeaseManager) Workspaces() *workspace.Registry { return m.workspaces }

// Leaser returns the LeaseManager's configured SandboxLeaser.
func (m *LeaseManager) Leaser() SandboxLeaser { return m.leaser }

// Broker returns the LeaseManager's configured BrokerStarter.
func (m *LeaseManager) Broker() BrokerStarter { return m.broker }

// Callbacks returns the LeaseManager's configured LeaseCallbacks.
func (m *LeaseManager) Callbacks() LeaseCallbacks { return m.callbacks }

// BackendLeaserConfig configures a real machine.Backend-backed SandboxLeaser
// targeting smolvm or k8s-sandbox.
type BackendLeaserConfig struct {
	Backend        machine.Backend
	WorkerID       string
	MachinePrefix  string
	DefaultPack    string
	PackResolver   func(profile string) (string, error)
	User           string
	DefaultCPUs    int
	DefaultMemMiB  int
	DefaultDiskGiB int
	Cgroup         *machine.Cgroup
}

// BackendSandboxLeaser acquires and releases real smolvm or k8s-sandbox
// machines for interactive:sandbox-lease runs, replacing noopSandboxLeaser.
type BackendSandboxLeaser struct {
	cfg      BackendLeaserConfig
	seq      atomic.Uint64
	mu       sync.RWMutex
	machines map[string]machine.Machine
}

// NewBackendSandboxLeaser constructs a BackendSandboxLeaser backed by cfg.Backend.
func NewBackendSandboxLeaser(cfg BackendLeaserConfig) (*BackendSandboxLeaser, error) {
	if cfg.Backend == nil {
		return nil, errors.New("interactive: machine backend is required")
	}
	if cfg.MachinePrefix == "" {
		cfg.MachinePrefix = "wd-int-"
	}
	if cfg.DefaultCPUs <= 0 {
		cfg.DefaultCPUs = 2
	}
	if cfg.DefaultMemMiB <= 0 {
		cfg.DefaultMemMiB = 2048
	}
	if cfg.DefaultDiskGiB <= 0 {
		cfg.DefaultDiskGiB = 20
	}
	return &BackendSandboxLeaser{
		cfg:      cfg,
		machines: make(map[string]machine.Machine),
	}, nil
}

// Acquire provisions and starts a machine on the configured smolvm or
// k8s-sandbox backend.
func (l *BackendSandboxLeaser) Acquire(ctx context.Context, spec SandboxSpec) (SandboxHandle, error) {
	if l == nil || l.cfg.Backend == nil {
		return SandboxHandle{}, errors.New("interactive: sandbox leaser has no machine backend")
	}
	pack := strings.TrimSpace(l.cfg.DefaultPack)
	if l.cfg.PackResolver != nil && strings.TrimSpace(spec.Profile) != "" {
		if resolved, err := l.cfg.PackResolver(strings.TrimSpace(spec.Profile)); err == nil && strings.TrimSpace(resolved) != "" {
			pack = strings.TrimSpace(resolved)
		}
	}
	if pack == "" && strings.TrimSpace(spec.Profile) != "" {
		pack = strings.TrimSpace(spec.Profile)
	}
	n := l.seq.Add(1)
	name := fmt.Sprintf("%s%s-%d", l.cfg.MachinePrefix, sanitizeSessionDir(spec.SessionID), n)
	labels := map[string]string{
		machine.LabelJob: "interactive-" + sanitizeSessionDir(spec.SessionID),
	}
	if l.cfg.WorkerID != "" {
		labels[machine.LabelWorker] = l.cfg.WorkerID
	}
	if strings.TrimSpace(spec.TenantID) != "" {
		labels["ao.tenant_id"] = strings.TrimSpace(spec.TenantID)
	}
	var mounts []machine.Mount
	if len(spec.Workspaces) > 0 {
		mounts = make([]machine.Mount, 0, len(spec.Workspaces))
		for i, ws := range spec.Workspaces {
			guestPath := strings.TrimSpace(ws.MountPath)
			if guestPath == "" {
				if i == 0 {
					guestPath = machine.GuestWorkspace
				} else {
					guestPath = fmt.Sprintf("/workspace-%d", i)
				}
			}
			mounts = append(mounts, machine.Mount{
				Host:        ws.LocalDir,
				Guest:       guestPath,
				ReadOnly:    ws.ReadOnly,
				CopyOnWrite: ws.CopyOnWrite,
			})
		}
	} else if dir := strings.TrimSpace(spec.WorkspaceDir); dir != "" {
		mounts = []machine.Mount{{
			Host:  dir,
			Guest: machine.GuestWorkspace,
		}}
	}
	mspec := machine.Spec{
		Name:    name,
		Pack:    pack,
		User:    l.cfg.User,
		CPUs:    l.cfg.DefaultCPUs,
		MemMiB:  l.cfg.DefaultMemMiB,
		DiskGiB: l.cfg.DefaultDiskGiB,
		Labels:  labels,
		Mounts:  mounts,
		Nested:  spec.Nested,
		Cgroup:  l.cfg.Cgroup,
	}
	m, err := l.cfg.Backend.Create(ctx, mspec)
	if err != nil {
		return SandboxHandle{}, fmt.Errorf("interactive: create %s sandbox for %s: %w", l.cfg.Backend.Name(), spec.SessionID, err)
	}
	id := m.Name()
	if id == "" {
		id = name
	}
	l.mu.Lock()
	l.machines[id] = m
	l.mu.Unlock()
	return SandboxHandle{
		ID:      id,
		Backend: l.cfg.Backend.Name(),
		Warm:    !spec.Nested,
	}, nil
}

// Release stops and deletes the machine associated with handle.
func (l *BackendSandboxLeaser) Release(ctx context.Context, handle SandboxHandle) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	m, ok := l.machines[handle.ID]
	delete(l.machines, handle.ID)
	l.mu.Unlock()
	if !ok || m == nil {
		return nil
	}
	stopErr := m.Stop(ctx)
	delErr := m.Delete(ctx)
	return errors.Join(stopErr, delErr)
}

// Machine returns the live machine.Machine for a leased sandbox ID.
func (l *BackendSandboxLeaser) Machine(id string) (machine.Machine, bool) {
	if l == nil {
		return nil, false
	}
	l.mu.RLock()
	m, ok := l.machines[id]
	l.mu.RUnlock()
	return m, ok
}

// SyncFromGuest pulls modified workspace files from a guest sandbox back into
// hostDir when the underlying machine backend copies mounts rather than sharing
// them live (e.g., k8s-sandbox emptyDir mounts).
func (l *BackendSandboxLeaser) SyncFromGuest(ctx context.Context, handle SandboxHandle, hostDir, guestPath string) error {
	m, ok := l.Machine(handle.ID)
	if !ok || m == nil {
		return nil
	}
	syncer, ok := m.(interface {
		SyncMountFromGuest(ctx context.Context, hostDir, guestPath string) error
	})
	if !ok {
		return nil
	}
	return syncer.SyncMountFromGuest(ctx, hostDir, guestPath)
}

// ACPBrokerConfig configures an ACPBrokerStarter launching acp-broker inside a
// leased interactive sandbox machine.
type ACPBrokerConfig struct {
	MachineLookup   func(id string) (machine.Machine, bool)
	Binary          string
	AgentCommand    []string
	ListenAddr      string
	PublicBaseURL   string
	ControlPlaneURL string
	EgressURL       string
	ACPURL          string
	// SessionTokenFunc mints a short-lived, session-scoped Attempt Token via
	// Control Plane POST /api/v1/tokens/mint (bound to session_id,
	// workstream_id, tenant_id, and minimal scopes). Fails closed on error.
	SessionTokenFunc func(ctx context.Context, spec BrokerSpec) (string, error)
	// TokenFile is rejected fail-closed in ACPBrokerStarter to guarantee raw
	// worker control tokens or Hatchet JWTs never leak into sandbox env.
	TokenFile       string
	BearerToken     secret.Secret
	TokenFunc       func(ctx context.Context) (string, error)
	ViewerTokenFile string
	// ReadyProbe optionally verifies the launched acp-broker HTTP endpoint is
	// accepting connections before Start returns (e.g. TCP dial to podIP:port).
	ReadyProbe func(ctx context.Context, addr string) error
	Log        *slog.Logger
}

// ACPBrokerStarter launches acp-broker in human-first interactive mode inside
// the leased sandbox machine with neutral AO_* session environment variables.
type ACPBrokerStarter struct {
	cfg ACPBrokerConfig
}

// NewACPBrokerStarter builds an ACPBrokerStarter from cfg.
func NewACPBrokerStarter(cfg ACPBrokerConfig) *ACPBrokerStarter {
	if strings.TrimSpace(cfg.Binary) == "" {
		cfg.Binary = "acp-broker"
	}
	if len(cfg.AgentCommand) == 0 {
		cfg.AgentCommand = []string{"agent-acp"}
	} else {
		cfg.AgentCommand = slices.Clone(cfg.AgentCommand)
	}
	if strings.TrimSpace(cfg.ListenAddr) == "" {
		cfg.ListenAddr = "127.0.0.1:7700"
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &ACPBrokerStarter{cfg: cfg}
}

// Start execs acp-broker inside spec.Sandbox and returns a BrokerHandle that
// cleanly terminates the broker process on Stop.
func (s *ACPBrokerStarter) Start(ctx context.Context, spec BrokerSpec) (BrokerHandle, error) {
	if s == nil || s.cfg.MachineLookup == nil {
		return BrokerHandle{}, errors.New("interactive: acp-broker starter requires a sandbox machine lookup")
	}
	m, ok := s.cfg.MachineLookup(spec.Sandbox.ID)
	if !ok || m == nil {
		return BrokerHandle{}, fmt.Errorf("interactive: leased sandbox %q not found", spec.Sandbox.ID)
	}
	mode := spec.SessionMode
	if mode == "" {
		mode = SessionModeInteractive
	}
	listenAddr := strings.TrimSpace(s.cfg.ListenAddr)
	if listenAddr == "" {
		listenAddr = "127.0.0.1:7700"
	}
	var podIP string
	if ipProv, hasIP := m.(interface {
		PodIP(context.Context) (string, error)
	}); hasIP {
		if ip, ipErr := ipProv.PodIP(ctx); ipErr == nil && strings.TrimSpace(ip) != "" {
			podIP = strings.TrimSpace(ip)
		} else if ipErr != nil {
			s.cfg.Log.Warn("interactive: failed resolving sandbox pod IP; falling back to configured listen address",
				slog.String("session_id", spec.SessionID),
				slog.String("sandbox_id", spec.Sandbox.ID),
				slog.String("error", ipErr.Error()),
			)
		}
	}
	listenHost, listenPort, splitErr := net.SplitHostPort(listenAddr)
	if splitErr != nil || listenPort == "" {
		listenPort = "7700"
	}
	if podIP != "" && (listenHost == "" || listenHost == "127.0.0.1" || listenHost == "localhost" || listenHost == "::1") {
		// Cross-pod reachability on k8s-sandbox requires binding all pod interfaces.
		listenAddr = net.JoinHostPort("0.0.0.0", listenPort)
	}
	argv := []string{
		s.cfg.Binary,
		"-session-mode=" + mode,
		"-headless",
		"-http", listenAddr,
	}
	viewerTokenFile := strings.TrimSpace(s.cfg.ViewerTokenFile)
	var ephemeralViewerToken string
	if viewerTokenFile == "" {
		tok, err := generateViewerToken()
		if err != nil {
			return BrokerHandle{}, fmt.Errorf("interactive: generate viewer token: %w", err)
		}
		ephemeralViewerToken = tok
		viewerTokenFile = "/tmp/acp-broker-viewer-" + sanitizeSessionDir(spec.SessionID) + ".token"
	}
	argv = append(argv, "-viewer-token-file", viewerTokenFile)
	brokerURL := strings.TrimRight(s.cfg.PublicBaseURL, "/")
	switch {
	case brokerURL != "":
		brokerURL = brokerURL + "/sessions/" + url.PathEscape(spec.SessionID)
		argv = append(argv, "-public-url", brokerURL)
	case podIP != "":
		brokerURL = "http://" + net.JoinHostPort(podIP, listenPort)
		argv = append(argv, "-public-url", brokerURL)
	default:
		brokerURL = "http://" + listenAddr
	}
	argv = append(argv, "--")
	argv = append(argv, s.cfg.AgentCommand...)

	execArgv := argv
	var execStdin io.Reader
	if ephemeralViewerToken != "" {
		// Write the ephemeral viewer token inside the leased sandbox with mode
		// 0600 via stdin (never placing the token in argv, env, or logs) before
		// exec-replacing into acp-broker.
		execArgv = append([]string{
			"sh", "-c",
			`umask 077 && IFS= read -r tok && printf '%s\n' "$tok" > "$1" && shift && exec "$@"`,
			"sh", viewerTokenFile,
		}, argv...)
		execStdin = strings.NewReader(ephemeralViewerToken + "\n")
	}

	env := []string{
		"ACP_SESSION_MODE=" + mode,
		"AO_SESSION_ID=" + spec.SessionID,
		"AO_SESSION_PURPOSE=" + mode,
	}
	if cpURL := strings.TrimSpace(s.cfg.ControlPlaneURL); cpURL != "" {
		env = append(env, "AO_CONTROL_URL="+cpURL)
	}
	if egURL := strings.TrimSpace(s.cfg.EgressURL); egURL != "" {
		env = append(env, "AO_EGRESS_URL="+egURL)
	}
	if acpURL := strings.TrimSpace(s.cfg.ACPURL); acpURL != "" {
		env = append(env, "AO_ACP_URL="+acpURL)
	}
	if model := strings.TrimSpace(spec.Model); model != "" {
		env = append(env, "AO_MODEL="+model)
	}
	var sessionTok string
	switch {
	case s.cfg.SessionTokenFunc != nil:
		tok, err := s.cfg.SessionTokenFunc(ctx, spec)
		if err != nil {
			return BrokerHandle{}, fmt.Errorf("interactive: mint scoped session attempt token: %w", err)
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return BrokerHandle{}, errors.New("interactive: scoped session attempt token minter returned empty token")
		}
		sessionTok = tok
	case strings.TrimSpace(s.cfg.TokenFile) != "":
		return BrokerHandle{}, errors.New("interactive: raw worker token_file must not be injected into sandbox AO_SESSION_TOKEN; configure SessionTokenFunc to mint a scoped attempt token")
	default:
		tok, err := resolveToken(ctx, s.cfg.TokenFunc, "", s.cfg.BearerToken.Expose())
		if err != nil {
			return BrokerHandle{}, fmt.Errorf("interactive: resolve acp-broker session token: %w", err)
		}
		sessionTok = tok
	}
	if sessionTok == "" && strings.TrimSpace(s.cfg.ControlPlaneURL) != "" {
		return BrokerHandle{}, errors.New("interactive: control_plane_url requires a scoped session token source (SessionTokenFunc or BearerToken); refusing to launch acp-broker without AO_SESSION_TOKEN")
	}
	if sessionTok != "" {
		env = append(env,
			"AO_SESSION_TOKEN="+sessionTok,
			"AO_EGRESS_TOKEN="+sessionTok,
		)
	}
	if len(spec.ForgeRepos) > 0 {
		env = append(env, "AO_FORGE_ENABLED=1")
	}

	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	var (
		exitMu     sync.Mutex
		exitCode   int
		exitErr    error
		exitStderr string
	)
	go func() {
		defer close(done)
		defer func() {
			if rec := recover(); rec != nil {
				exitMu.Lock()
				exitCode = 1
				exitErr = fmt.Errorf("interactive acp-broker exec panic: %v", rec)
				exitMu.Unlock()
				s.cfg.Log.Error("interactive acp-broker exec panicked",
					slog.String("session_id", spec.SessionID),
					slog.Any("panic", rec),
				)
			}
		}()
		stderr := &boundedBuffer{limit: 4096}
		code, err := m.Exec(runCtx, machine.Exec{
			Argv:    execArgv,
			Env:     env,
			Workdir: machine.GuestWorkspace,
			Stdin:   execStdin,
			Stderr:  stderr,
		})
		msg := strings.TrimSpace(stderr.String())
		exitMu.Lock()
		exitCode = code
		exitErr = err
		exitStderr = msg
		exitMu.Unlock()
		if runCtx.Err() == nil && (err != nil || code != 0) {
			attrs := []any{
				slog.String("session_id", spec.SessionID),
				slog.String("sandbox_id", spec.Sandbox.ID),
				slog.Int("exit_code", code),
			}
			if err != nil {
				attrs = append(attrs, slog.String("error", err.Error()))
			}
			if msg != "" {
				attrs = append(attrs, slog.String("stderr", msg))
			}
			s.cfg.Log.Warn("interactive acp-broker exited", attrs...)
		}
	}()

	if podIP != "" && s.cfg.ReadyProbe != nil {
		targetAddr := net.JoinHostPort(podIP, listenPort)
		if probeErr := waitForBrokerReady(ctx, targetAddr, 5*time.Second, done, s.cfg.ReadyProbe); probeErr != nil {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				s.cfg.Log.Warn("interactive acp-broker teardown drain timed out", slog.String("session_id", spec.SessionID))
			}
			exitMu.Lock()
			code, errVal, msg := exitCode, exitErr, exitStderr
			exitMu.Unlock()
			if msg != "" {
				return BrokerHandle{}, fmt.Errorf("interactive: acp-broker failed to start (exit=%d): %s", code, msg)
			}
			if errVal != nil && !errors.Is(errVal, context.Canceled) {
				return BrokerHandle{}, fmt.Errorf("interactive: acp-broker failed to start: %w", errVal)
			}
			return BrokerHandle{}, fmt.Errorf("interactive: acp-broker at %s did not become ready: %w", brokerURL, probeErr)
		}
	}

	return BrokerHandle{
		URL:         brokerURL,
		ViewerToken: secret.New(ephemeralViewerToken),
		Stop: func(stopCtx context.Context) error {
			cancel()
			select {
			case <-done:
				return nil
			case <-stopCtx.Done():
				return stopCtx.Err()
			}
		},
	}, nil
}

// DefaultTCPReadyProbe checks that addr is accepting TCP connections.
func DefaultTCPReadyProbe(ctx context.Context, addr string) error {
	var d net.Dialer
	d.Timeout = 250 * time.Millisecond
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

func waitForBrokerReady(ctx context.Context, addr string, timeout time.Duration, done <-chan struct{}, probe func(context.Context, string) error) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error
	for {
		select {
		case <-done:
			return errors.New("process exited before listening")
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			if lastErr != nil {
				return lastErr
			}
			return errors.New("timed out waiting for broker port")
		default:
		}
		if err := probe(ctx, addr); err == nil {
			return nil
		} else {
			lastErr = err
		}
		select {
		case <-done:
			return errors.New("process exited before listening")
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			if lastErr != nil {
				return lastErr
			}
			return errors.New("timed out waiting for broker port")
		case <-ticker.C:
		}
	}
}

type sessionCallbackMeta struct {
	workstreamID string
	principal    string
}

type sessionCallbackMetaKey struct{}

func withSessionCallbackMeta(ctx context.Context, workstreamID, principal string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, sessionCallbackMetaKey{}, sessionCallbackMeta{
		workstreamID: strings.TrimSpace(workstreamID),
		principal:    strings.TrimSpace(principal),
	})
}

func sessionCallbackMetaFrom(ctx context.Context) sessionCallbackMeta {
	if ctx == nil {
		return sessionCallbackMeta{}
	}
	meta, _ := ctx.Value(sessionCallbackMetaKey{}).(sessionCallbackMeta)
	return meta
}

// ControlPlaneCallbacksConfig configures ao-control HTTP session callbacks
// targeting POST /api/v1/sessions/{id}/broker and POST /api/v1/sessions/{id}/escalate.
type ControlPlaneCallbacksConfig struct {
	BaseURL          string
	HTTP             *http.Client
	TokenFile        string
	BearerToken      secret.Secret
	TokenFunc        func(ctx context.Context) (string, error)
	SessionTokenFunc func(ctx context.Context, sessionID, workstreamID, tenantID, principal string) (string, error)
	IdentityHeader   string
	WorkerID         string
	Timeout          time.Duration
	Log              *slog.Logger
}

// ControlPlaneCallbacks delivers interactive lease lifecycle metadata and
// failure escalations to ao-control.
type ControlPlaneCallbacks struct {
	cfg ControlPlaneCallbacksConfig
}

// NewControlPlaneCallbacks builds a ControlPlaneCallbacks client from cfg.
func NewControlPlaneCallbacks(cfg ControlPlaneCallbacksConfig) *ControlPlaneCallbacks {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}
	if cfg.HTTP == nil {
		cfg.HTTP = &http.Client{Timeout: cfg.Timeout}
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &ControlPlaneCallbacks{cfg: cfg}
}

// OnLeaseStarted registers the active interactive lease and live viewer URL at
// POST /api/v1/sessions/{id}/broker.
func (c *ControlPlaneCallbacks) OnLeaseStarted(ctx context.Context, status LeaseStatus) {
	payload := map[string]any{
		"session_id":     status.SessionID,
		"worker_id":      c.cfg.WorkerID,
		"sandbox_id":     status.SandboxID,
		"backend":        status.Backend,
		"state":          string(status.State),
		"http_url":       status.BrokerURL,
		"broker_url":     status.BrokerURL,
		"checkpoint_ref": status.CheckpointRef,
	}
	if tok := strings.TrimSpace(status.ViewerToken.Expose()); tok != "" {
		payload["viewer_token"] = tok
	}
	if strings.TrimSpace(status.TenantID) != "" {
		payload["tenant_id"] = strings.TrimSpace(status.TenantID)
		ctx = cp.WithTenantID(ctx, status.TenantID)
	}
	ctx = withSessionCallbackMeta(ctx, status.WorkstreamID, status.Principal)
	if err := c.postSession(ctx, status.SessionID, "broker", payload); err != nil {
		c.cfg.Log.Warn("control-plane lease started callback failed",
			slog.String("session_id", status.SessionID),
			slog.String("error", err.Error()),
		)
	}
}

// OnLeaseCheckpointed updates checkpoint metadata at POST /api/v1/sessions/{id}/broker.
func (c *ControlPlaneCallbacks) OnLeaseCheckpointed(ctx context.Context, sessionID, checkpointRef string) {
	payload := map[string]any{
		"session_id":     sessionID,
		"worker_id":      c.cfg.WorkerID,
		"state":          "checkpointed",
		"checkpoint_ref": checkpointRef,
	}
	if err := c.postSession(ctx, sessionID, "broker", payload); err != nil {
		c.cfg.Log.Warn("control-plane lease checkpoint callback failed",
			slog.String("session_id", sessionID),
			slog.String("error", err.Error()),
		)
	}
}

// OnLeaseEnded reports final lease state to POST /api/v1/sessions/{id}/broker
// and emits an escalation to POST /api/v1/sessions/{id}/escalate on failure.
func (c *ControlPlaneCallbacks) OnLeaseEnded(ctx context.Context, result LeaseResult) {
	payload := map[string]any{
		"session_id":     result.SessionID,
		"worker_id":      c.cfg.WorkerID,
		"sandbox_id":     result.SandboxID,
		"backend":        result.Backend,
		"state":          string(result.State),
		"http_url":       result.BrokerURL,
		"broker_url":     result.BrokerURL,
		"checkpoint_ref": result.CheckpointRef,
		"reason":         result.Reason,
	}
	if strings.TrimSpace(result.TenantID) != "" {
		payload["tenant_id"] = strings.TrimSpace(result.TenantID)
		ctx = cp.WithTenantID(ctx, result.TenantID)
	}
	ctx = withSessionCallbackMeta(ctx, result.WorkstreamID, result.Principal)
	if err := c.postSession(ctx, result.SessionID, "broker", payload); err != nil {
		c.cfg.Log.Warn("control-plane lease ended callback failed",
			slog.String("session_id", result.SessionID),
			slog.String("error", err.Error()),
		)
	}
	if result.State == LeaseStateFailed {
		if err := c.Escalate(ctx, result.SessionID, "lease_failed", result.Reason, result.BrokerURL); err != nil {
			c.cfg.Log.Warn("control-plane lease failure escalation failed",
				slog.String("session_id", result.SessionID),
				slog.String("error", err.Error()),
			)
		}
	}
}

// Escalate sends an attention_items escalation payload to
// POST /api/v1/sessions/{id}/escalate.
func (c *ControlPlaneCallbacks) Escalate(ctx context.Context, sessionID, kind, message, viewerURL string) error {
	payload := map[string]any{
		"session_id":    sessionID,
		"kind":          kind,
		"category":      "runtime",
		"source":        "worker-daemon",
		"severity":      "high",
		"title":         message,
		"message":       message,
		"url":           viewerURL,
		"decision_mode": "runtime_hitl",
	}
	return c.postSession(ctx, sessionID, "escalate", payload)
}

func (c *ControlPlaneCallbacks) postSession(ctx context.Context, sessionID, action string, body any) error {
	if c == nil || strings.TrimSpace(c.cfg.BaseURL) == "" {
		return errors.New("interactive: control-plane base URL is required")
	}
	if strings.TrimSpace(sessionID) == "" {
		return errors.New("interactive: session_id is required")
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	endpoint := strings.TrimRight(c.cfg.BaseURL, "/") + "/api/v1/sessions/" + url.PathEscape(sessionID) + "/" + action
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	tid := cp.TenantIDFromContext(ctx)
	var tok string
	if c.cfg.SessionTokenFunc != nil {
		meta := sessionCallbackMetaFrom(ctx)
		tok, err = c.cfg.SessionTokenFunc(rctx, sessionID, meta.workstreamID, tid, meta.principal)
		if err != nil {
			return fmt.Errorf("interactive: resolve session callback token: %w", err)
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return errors.New("interactive: session callback token func returned empty token")
		}
	} else {
		tok, err = resolveToken(rctx, c.cfg.TokenFunc, c.cfg.TokenFile, c.cfg.BearerToken.Expose())
		if err != nil {
			return err
		}
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if c.cfg.IdentityHeader != "" && c.cfg.WorkerID != "" {
		req.Header.Set(c.cfg.IdentityHeader, c.cfg.WorkerID)
	}
	if tid != "" {
		req.Header.Set(cp.HeaderTenantID, tid)
	}
	resp, err := c.cfg.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("POST %s: HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func resolveToken(ctx context.Context, fn func(context.Context) (string, error), file, static string) (string, error) {
	if fn != nil {
		tok, err := fn(ctx)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(tok), nil
	}
	if strings.TrimSpace(file) != "" {
		b, err := os.ReadFile(file) // #nosec G304 -- operator-configured token file
		if err != nil {
			return "", err
		}
		tok := strings.TrimSpace(string(b))
		clear(b)
		return tok, nil
	}
	return strings.TrimSpace(static), nil
}

func generateViewerToken() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(raw[:])
	clear(raw[:])
	return tok, nil
}

type boundedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.buf.Len() < b.limit {
		remain := b.limit - b.buf.Len()
		if len(p) > remain {
			_, _ = b.buf.Write(p[:remain])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string { return b.buf.String() }

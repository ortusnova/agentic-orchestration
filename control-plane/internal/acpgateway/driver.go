// Package acpgateway implements the centralized control-plane ACP gateway
// service: declarative policy routing, pluggable ACP agent drivers (defaulting
// to isolated agy acp subprocesses), loopback L7 CONNECT egress filtering,
// dual-path sandbox registration (outbound mTLS reverse tunnel and
// cluster-internal gVisor HTTP), fail-closed MCP tool permission enforcement,
// factory-wide quota/auth circuit-breaking, and OpenObserve OTLP telemetry.
package acpgateway

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
)

const (
	// DriverNameAgy is the built-in Antigravity CLI ACP driver name.
	DriverNameAgy = "agy"

	// DefaultInitTimeout bounds initial cold-start ACP handshakes.
	DefaultInitTimeout = 60 * time.Second
)

// ACPAgentSession is the runtime interface for one active ACP subprocess
// session driven by [ACPAgentDriver].
type ACPAgentSession interface {
	Initialize(ctx context.Context) (acpclient.InitializeResult, error)
	NewSession(ctx context.Context, opts acpclient.NewSessionOptions) (acpclient.SessionInfo, error)
	SetModel(ctx context.Context, sessionID, modelID string) error
	SetConfigOption(ctx context.Context, sessionID, configID, value string) ([]acpclient.ConfigOption, error)
	StartPrompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error)
	Prompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error)
	Cancel(sessionID string) error
	CloseSession(ctx context.Context, sessionID string) error
	PID() int
	DeniedRequests() int64
	AllowedRequests() int64
	Close() error
	Stop() error
}

// DriverStartOptions configures a single isolated agent session launch.
type DriverStartOptions struct {
	Agent             AgentConfig
	WorkDir           string
	ProxyURL          string
	Logger            *slog.Logger
	OnUpdate          acpclient.UpdateHandler
	PermissionHandler acpclient.PermissionHandler
}

// ACPAgentDriver abstracts launching and validating an isolated ACP CLI
// subprocess (such as `agy acp`) behind a pluggable driver interface.
type ACPAgentDriver interface {
	Name() string
	ValidateAgent(cfg AgentConfig) error
	Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error)
}

// DriverRegistry holds named [ACPAgentDriver] implementations.
type DriverRegistry struct {
	mu      sync.RWMutex
	drivers map[string]ACPAgentDriver
}

// NewDriverRegistry creates an empty driver registry.
func NewDriverRegistry() *DriverRegistry {
	return &DriverRegistry{
		drivers: make(map[string]ACPAgentDriver),
	}
}

// DefaultDrivers returns a registry populated with the built-in drivers.
func DefaultDrivers() *DriverRegistry {
	r := NewDriverRegistry()
	r.Register(AgyDriver{})
	return r
}

// Register adds or replaces driver under its Name().
func (r *DriverRegistry) Register(d ACPAgentDriver) {
	if d == nil || d.Name() == "" {
		return
	}
	r.mu.Lock()
	r.drivers[d.Name()] = d
	r.mu.Unlock()
}

// Lookup returns the registered driver named name.
func (r *DriverRegistry) Lookup(name string) (ACPAgentDriver, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	d, ok := r.drivers[name]
	r.mu.RUnlock()
	return d, ok
}

// Names returns all registered driver names in sorted order.
func (r *DriverRegistry) Names() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	names := make([]string, 0, len(r.drivers))
	for name := range r.drivers {
		names = append(names, name)
	}
	r.mu.RUnlock()
	slices.Sort(names)
	return names
}

// inheritedAgyEnv lists the minimal safe OS variables forwarded to agy child
// processes. Control tokens, sandbox tokens, and arbitrary host secrets are
// never inherited; HTTPS_PROXY/HTTP_PROXY are strictly overridden to point at
// the gateway's internal loopback CONNECT proxy.
var inheritedAgyEnv = []string{
	"PATH",
	"TMPDIR",
	"SSL_CERT_FILE",
	"SSL_CERT_DIR",
	"LANG",
	"LC_ALL",
	"TZ",
}

// AgyDriver is the built-in [ACPAgentDriver] for `agy acp --stdio
// --process-per-session --include-default-customizations=false --disable-telemetry`.
type AgyDriver struct{}

// Name returns "agy".
func (AgyDriver) Name() string { return DriverNameAgy }

// ValidateAgent validates agy-specific agent configuration.
func (AgyDriver) ValidateAgent(cfg AgentConfig) error {
	if strings.ContainsAny(cfg.Binary, "\r\n\x00") {
		return fmt.Errorf("agent %q: binary contains invalid control characters", cfg.Name)
	}
	for _, arg := range cfg.ExtraArgs {
		if strings.ContainsAny(arg, "\r\n\x00") {
			return fmt.Errorf("agent %q: extra_args contains invalid control characters", cfg.Name)
		}
	}
	return nil
}

// Start spawns an isolated agy acp subprocess with proxy env pinned strictly to
// the gateway's loopback HTTP CONNECT proxy.
func (AgyDriver) Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	reqTimeout := opts.Agent.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultInitTimeout
	}
	env := buildAgyEnv(opts.Agent, opts.ProxyURL)
	return acpclient.Start(ctx, acpclient.Options{
		Binary:            cmp.Or(opts.Agent.Binary, acpclient.DefaultBinary),
		AppDataDir:        opts.Agent.AppDataDir,
		GeminiDir:         opts.Agent.GeminiDir,
		Sandbox:           opts.Agent.Sandbox,
		WorkDir:           opts.WorkDir,
		Env:               env,
		ExtraArgs:         opts.Agent.ExtraArgs,
		RequestTimeout:    reqTimeout,
		PromptTimeout:     opts.Agent.PromptTimeout,
		StopGrace:         opts.Agent.StopGrace,
		ClientInfo:        acpclient.ClientInfo{Name: "acp-gateway", Version: "1"},
		Logger:            opts.Logger,
		OnUpdate:          opts.OnUpdate,
		PermissionHandler: opts.PermissionHandler,
	})
}

func buildAgyEnv(agent AgentConfig, proxyURL string) []string {
	env := make([]string, 0, len(inheritedAgyEnv)+8)
	for _, k := range inheritedAgyEnv {
		if v := os.Getenv(k); v != "" {
			env = append(env, k+"="+v)
		}
	}
	if agent.HomeDir != "" {
		env = append(env, "HOME="+agent.HomeDir)
	} else if home := os.Getenv("HOME"); home != "" {
		env = append(env, "HOME="+home)
	}
	if proxyURL != "" {
		env = append(env,
			"HTTPS_PROXY="+proxyURL,
			"HTTP_PROXY="+proxyURL,
			"https_proxy="+proxyURL,
			"http_proxy="+proxyURL,
		)
	}
	const noProxy = "127.0.0.1,localhost,::1"
	env = append(env, "NO_PROXY="+noProxy, "no_proxy="+noProxy)
	for _, k := range sortedKeys(agent.Env) {
		env = append(env, k+"="+agent.Env[k])
	}
	return env
}

func sortedKeys(m map[string]string) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

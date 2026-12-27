// Package acpgateway implements the centralized control-plane unified
// Provider Router and ACP gateway service: declarative policy & provider->models
// catalog routing across acp-sub (agy acp, pluggable claude-agent-acp / codex
// ACP drivers) and multiplexed pi-http adapters (via cp-egress), OpenBao-backed
// per-user credential hydration into pod-local emptyDir with versioned CAS
// refresh write-back, idle-reaped per-(user, provider) subprocess multiplexing,
// loopback L7 CONNECT egress filtering, dual-path sandbox registration
// (outbound mTLS reverse tunnel and cluster-internal gVisor HTTP), fail-closed
// MCP tool permission enforcement, compact transcript handoff fallback across
// adapters against the same live sandbox, factory-wide and per-scope quota/auth
// circuit-breaking, and OpenObserve OTLP telemetry.
package acpgateway

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// AdapterTypeACPSub runs an ACP CLI subscription subprocess (agy,
	// claude-agent-acp, codex) with OpenBao-hydrated per-user credentials.
	AdapterTypeACPSub = "acp-sub"

	// AdapterTypePiHTTP runs the lean multiplexed pi-http adapter with all
	// host fs/bash tools disabled, strictly sandboxmcp + session-scoped MCPs
	// attached, and all inference routed via cp-egress.
	AdapterTypePiHTTP = "pi-http"

	// DriverNameAgy is the built-in Antigravity CLI ACP driver name.
	DriverNameAgy = "agy"

	// DriverNameClaudeAgentACP is the pluggable Claude Code ACP CLI driver.
	DriverNameClaudeAgentACP = "claude-agent-acp"

	// DriverNameCodex is the pluggable OpenAI Codex ACP CLI driver.
	DriverNameCodex = "codex"

	// DriverNamePiHTTP is the built-in lean multiplexed pi-http driver.
	DriverNamePiHTTP = "pi-http"

	// DefaultInitTimeout bounds initial cold-start ACP handshakes.
	DefaultInitTimeout = 60 * time.Second
)

// ClaudePermittedEgressHosts lists the strict Anthropic endpoints permitted
// when a claude-agent-acp driver agent is configured.
var ClaudePermittedEgressHosts = []string{
	"api.anthropic.com",
	"console.anthropic.com",
	"claude.ai",
}

// CodexPermittedEgressHosts lists the strict OpenAI endpoints permitted when a
// codex ACP driver agent is configured.
var CodexPermittedEgressHosts = []string{
	"api.openai.com",
	"auth.openai.com",
	"chatgpt.com",
}

// ACPAgentSession is the runtime interface for one active ACP subprocess or
// multiplexed pi-http adapter session driven by [ACPAgentDriver].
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

// DriverStartOptions configures a single isolated or multiplexed agent launch.
type DriverStartOptions struct {
	Agent             AgentConfig
	WorkDir           string
	ProxyURL          string
	Multiplexed       bool
	HomeDirOverride   string
	AppDataOverride   string
	GeminiDirOverride string
	CredentialEnv     map[string]string
	EgressURL         string
	EgressToken       secret.Secret
	EgressHTTPClient  *http.Client
	Principal         PrincipalContext
	Provider          string
	Model             string
	TraceParent       string
	Logger            *slog.Logger
	OnUpdate          acpclient.UpdateHandler
	PermissionHandler acpclient.PermissionHandler
}

// ACPAgentDriver abstracts launching and validating an isolated ACP CLI
// subprocess (such as `agy acp`, `claude-agent-acp`, `codex`) or the
// multiplexed `pi-http` adapter behind a pluggable driver interface.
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

// DefaultDrivers returns a registry populated with all built-in drivers
// (`agy`, `claude-agent-acp`, `codex`, and `pi-http`).
func DefaultDrivers() *DriverRegistry {
	r := NewDriverRegistry()
	r.Register(AgyDriver{})
	r.Register(ClaudeAgentACPDriver{})
	r.Register(CodexACPDriver{})
	r.Register(NewPiHTTPDriver())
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

// inheritedAgyEnv lists the minimal safe OS variables forwarded to child
// processes. Control tokens, sandbox tokens, and arbitrary host secrets are
// never inherited; HTTPS_PROXY/HTTP_PROXY are strictly overridden to point at
// the gateway's internal loopback CONNECT proxy for acp-sub drivers.
var inheritedAgyEnv = []string{
	"PATH",
	"TMPDIR",
	"SSL_CERT_FILE",
	"SSL_CERT_DIR",
	"LANG",
	"LC_ALL",
	"TZ",
}

func validateCLIAgentBinaryAndArgs(cfg AgentConfig) error {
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

// AgyDriver is the built-in [ACPAgentDriver] for `agy acp --stdio ...`.
type AgyDriver struct{}

// Name returns "agy".
func (AgyDriver) Name() string { return DriverNameAgy }

// ValidateAgent validates agy-specific agent configuration.
func (AgyDriver) ValidateAgent(cfg AgentConfig) error {
	return validateCLIAgentBinaryAndArgs(cfg)
}

// Start spawns an isolated (or multiplexed) agy acp subprocess with proxy env
// pinned strictly to the gateway's loopback HTTP CONNECT proxy.
func (AgyDriver) Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	reqTimeout := opts.Agent.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultInitTimeout
	}
	env := buildSubprocessEnv(opts, true)
	appDataDir := cmp.Or(opts.AppDataOverride, opts.Agent.AppDataDir)
	geminiDir := cmp.Or(opts.GeminiDirOverride, opts.Agent.GeminiDir)
	return acpclient.Start(ctx, acpclient.Options{
		Binary:            cmp.Or(opts.Agent.Binary, acpclient.DefaultBinary),
		AppDataDir:        appDataDir,
		GeminiDir:         geminiDir,
		Sandbox:           opts.Agent.Sandbox,
		WorkDir:           opts.WorkDir,
		Env:               env,
		ExtraArgs:         opts.Agent.ExtraArgs,
		Multiplexed:       opts.Multiplexed,
		RequestTimeout:    reqTimeout,
		PromptTimeout:     opts.Agent.PromptTimeout,
		StopGrace:         opts.Agent.StopGrace,
		ClientInfo:        acpclient.ClientInfo{Name: "acp-gateway", Version: "1"},
		Logger:            opts.Logger,
		OnUpdate:          opts.OnUpdate,
		PermissionHandler: opts.PermissionHandler,
	})
}

// ClaudeAgentACPDriver is the pluggable [ACPAgentDriver] for `claude-agent-acp`
// speaking ACP JSON-RPC 2.0 over stdio with OpenBao-hydrated credentials.
type ClaudeAgentACPDriver struct{}

// Name returns "claude-agent-acp".
func (ClaudeAgentACPDriver) Name() string { return DriverNameClaudeAgentACP }

// ValidateAgent validates claude-agent-acp configuration.
func (ClaudeAgentACPDriver) ValidateAgent(cfg AgentConfig) error {
	return validateCLIAgentBinaryAndArgs(cfg)
}

// Start spawns an isolated or multiplexed claude-agent-acp subprocess.
func (ClaudeAgentACPDriver) Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	reqTimeout := opts.Agent.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultInitTimeout
	}
	env := buildSubprocessEnv(opts, true)
	return acpclient.Start(ctx, acpclient.Options{
		Binary:            cmp.Or(opts.Agent.Binary, DriverNameClaudeAgentACP),
		Args:              []string{"--stdio"},
		WorkDir:           opts.WorkDir,
		Env:               env,
		ExtraArgs:         opts.Agent.ExtraArgs,
		Multiplexed:       opts.Multiplexed,
		RequestTimeout:    reqTimeout,
		PromptTimeout:     opts.Agent.PromptTimeout,
		StopGrace:         opts.Agent.StopGrace,
		ClientInfo:        acpclient.ClientInfo{Name: "acp-gateway", Version: "1"},
		Logger:            opts.Logger,
		OnUpdate:          opts.OnUpdate,
		PermissionHandler: opts.PermissionHandler,
	})
}

// CodexACPDriver is the pluggable [ACPAgentDriver] for OpenAI `codex` ACP mode
// speaking ACP JSON-RPC 2.0 over stdio with OpenBao-hydrated credentials.
type CodexACPDriver struct{}

// Name returns "codex".
func (CodexACPDriver) Name() string { return DriverNameCodex }

// ValidateAgent validates codex ACP configuration.
func (CodexACPDriver) ValidateAgent(cfg AgentConfig) error {
	return validateCLIAgentBinaryAndArgs(cfg)
}

// Start spawns an isolated or multiplexed codex ACP subprocess.
func (CodexACPDriver) Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	reqTimeout := opts.Agent.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultInitTimeout
	}
	env := buildSubprocessEnv(opts, true)
	return acpclient.Start(ctx, acpclient.Options{
		Binary:            cmp.Or(opts.Agent.Binary, DriverNameCodex),
		Args:              []string{"acp", "--stdio"},
		WorkDir:           opts.WorkDir,
		Env:               env,
		ExtraArgs:         opts.Agent.ExtraArgs,
		Multiplexed:       opts.Multiplexed,
		RequestTimeout:    reqTimeout,
		PromptTimeout:     opts.Agent.PromptTimeout,
		StopGrace:         opts.Agent.StopGrace,
		ClientInfo:        acpclient.ClientInfo{Name: "acp-gateway", Version: "1"},
		Logger:            opts.Logger,
		OnUpdate:          opts.OnUpdate,
		PermissionHandler: opts.PermissionHandler,
	})
}

func buildSubprocessEnv(opts DriverStartOptions, includeProxy bool) []string {
	env := make([]string, 0, len(inheritedAgyEnv)+len(opts.Agent.Env)+len(opts.CredentialEnv)+10)
	for _, k := range inheritedAgyEnv {
		if v := os.Getenv(k); v != "" {
			env = append(env, k+"="+v)
		}
	}
	homeDir := cmp.Or(opts.HomeDirOverride, opts.Agent.HomeDir, os.Getenv("HOME"))
	if homeDir != "" {
		env = append(env, "HOME="+homeDir)
	}
	if includeProxy && opts.ProxyURL != "" {
		env = append(env,
			"HTTPS_PROXY="+opts.ProxyURL,
			"HTTP_PROXY="+opts.ProxyURL,
			"https_proxy="+opts.ProxyURL,
			"http_proxy="+opts.ProxyURL,
		)
	}
	const noProxy = "127.0.0.1,localhost,::1"
	env = append(env, "NO_PROXY="+noProxy, "no_proxy="+noProxy)
	for _, k := range sortedKeys(opts.Agent.Env) {
		env = append(env, k+"="+opts.Agent.Env[k])
	}
	for _, k := range sortedKeys(opts.CredentialEnv) {
		if reservedEnv[strings.ToUpper(k)] {
			continue
		}
		env = append(env, k+"="+opts.CredentialEnv[k])
	}
	return env
}

func isACPSubDriver(driver string) bool {
	switch driver {
	case DriverNameAgy, DriverNameClaudeAgentACP, DriverNameCodex:
		return true
	default:
		return false
	}
}

func defaultAdapterForDriver(driver string) string {
	if driver == DriverNamePiHTTP {
		return AdapterTypePiHTTP
	}
	return AdapterTypeACPSub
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

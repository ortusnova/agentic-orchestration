package aocli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"
)

// ClientConfigFile is the declarative workstation configuration for the `ao` CLI,
// loaded from $XDG_CONFIG_HOME/ao/config.yml (default ~/.config/ao/config.yml,
// overridable via --config or AO_CONFIG). Zero secrets belong in this file;
// authentication tokens live in 0600 credentials.json via `ao login`.
type ClientConfigFile struct {
	ControlPlaneURL string                              `yaml:"control_plane_url,omitempty" json:"control_plane_url,omitempty"`
	URL             string                              `yaml:"url,omitempty" json:"-"`
	Tenant          string                              `yaml:"tenant,omitempty" json:"tenant,omitempty"`
	Project         string                              `yaml:"project,omitempty" json:"project,omitempty"`
	CredentialsFile string                              `yaml:"credentials_file,omitempty" json:"credentials_file,omitempty"`
	TimeoutSeconds  float64                             `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
	ForgeAccess     string                              `yaml:"forge_access,omitempty" json:"forge_access,omitempty"`
	Workspace       WorkspaceClientConfig               `yaml:"workspace,omitempty" json:"workspace,omitempty"`
	AuthProviders   map[string]AuthProviderClientConfig `yaml:"auth_providers,omitempty" json:"auth_providers,omitempty"`
	Telemetry       TelemetryClientConfig               `yaml:"telemetry,omitempty" json:"telemetry"`
}

// WorkspaceClientConfig declares local workspace tier selection, Tier 1
// snapshot cutoffs, shallow Git packing depth, and Tier 2 local CoW host
// affinity in ~/.config/ao/config.yml.
type WorkspaceClientConfig struct {
	// Tier selects workspace transfer mode: "auto" (default: Tier 1 snapshot,
	// automatically flipping to Tier 2 local smolvm CoW when exceeding cutoff
	// and a matching host worker is online), "remote" (Tier 1 only), or "local"
	// (Tier 2 local smolvm CoW only).
	Tier string `yaml:"tier,omitempty" json:"tier,omitempty"`
	// Tier1MaxUncompressedMB optionally overrides the Tier 1 uncompressed
	// threshold in MiB (0 inherits the control plane's advertised limit).
	Tier1MaxUncompressedMB int64 `yaml:"tier1_max_uncompressed_mb,omitempty" json:"tier1_max_uncompressed_mb,omitempty"`
	// Tier1MaxCompressedMB optionally overrides the Tier 1 compressed .tar.gz
	// upload cap in MiB (0 inherits the control plane's advertised limit).
	Tier1MaxCompressedMB int64 `yaml:"tier1_max_compressed_mb,omitempty" json:"tier1_max_compressed_mb,omitempty"`
	// Tier1GitDepth sets the shallow Git pack depth for Tier 1 snapshots
	// (default: 1; set explicitly to 0 to pack full .git history).
	Tier1GitDepth *int `yaml:"tier1_git_depth,omitempty" json:"tier1_git_depth,omitempty"`
	// HostID identifies this workstation when matching a Tier 2 local smolvm
	// worker's local_cow_host Hatchet label (defaults to telemetry.host_name or
	// os.Hostname()).
	HostID string `yaml:"host_id,omitempty" json:"host_id,omitempty"`
}

// ResolvedWorkspaceConfig holds effective workspace tier & cutoff settings
// resolved from CLI flags > environment variables > ~/.config/ao/config.yml.
type ResolvedWorkspaceConfig struct {
	Tier                     string
	Tier1MaxUncompressedByte int64
	Tier1MaxCompressedByte   int64
	Tier1GitDepth            int
	HostID                   string
}

// NormalizeWorkspaceTier canonicalizes workspace tier selection to "auto",
// "remote", or "local", failing closed on unknown values.
func NormalizeWorkspaceTier(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return "auto", nil
	case "remote", "tier1", "snapshot":
		return "remote", nil
	case "local", "tier2", "cow", "local-cow":
		return "local", nil
	default:
		return "", fmt.Errorf("invalid workspace tier %q (want auto, remote, or local)", raw)
	}
}

func sanitizeLocalHostID(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < 128; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-._")
}

// ResolveWorkspaceConfig resolves effective workspace tier, Tier 1 snapshot
// cutoffs, Git shallow depth, and local host ID from explicit overrides, env
// vars, and config.yml.
func ResolveWorkspaceConfig(
	tierFlag string,
	maxUncompressedMBFlag int64,
	maxCompressedMBFlag int64,
	hostIDFlag string,
	getenv func(string) string,
	cfg ClientConfigFile,
) (ResolvedWorkspaceConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	tier, err := NormalizeWorkspaceTier(firstNonEmpty(tierFlag, getenv("AO_WORKSPACE_TIER"), cfg.Workspace.Tier))
	if err != nil {
		return ResolvedWorkspaceConfig{}, err
	}
	parsePositiveMB := func(flagVal int64, envKey string, cfgVal int64) (int64, error) {
		if flagVal < 0 {
			return 0, fmt.Errorf("workspace snapshot limit must be non-negative (got %d)", flagVal)
		}
		if flagVal > 0 {
			return flagVal << 20, nil
		}
		if raw := strings.TrimSpace(getenv(envKey)); raw != "" {
			n, perr := strconv.ParseInt(raw, 10, 64)
			if perr != nil || n < 0 {
				return 0, fmt.Errorf("invalid %s=%q (want non-negative integer MiB)", envKey, raw)
			}
			if n > 0 {
				return n << 20, nil
			}
		}
		if cfgVal < 0 {
			return 0, fmt.Errorf("workspace config limit must be non-negative (got %d)", cfgVal)
		}
		if cfgVal > 0 {
			return cfgVal << 20, nil
		}
		return 0, nil
	}
	maxUncomp, err := parsePositiveMB(maxUncompressedMBFlag, "AO_WORKSPACE_SNAPSHOT_MAX_UNCOMPRESSED_MB", cfg.Workspace.Tier1MaxUncompressedMB)
	if err != nil {
		return ResolvedWorkspaceConfig{}, err
	}
	maxComp, err := parsePositiveMB(maxCompressedMBFlag, "AO_WORKSPACE_SNAPSHOT_MAX_COMPRESSED_MB", cfg.Workspace.Tier1MaxCompressedMB)
	if err != nil {
		return ResolvedWorkspaceConfig{}, err
	}
	gitDepth := DefaultTier1GitDepth
	if cfg.Workspace.Tier1GitDepth != nil {
		if *cfg.Workspace.Tier1GitDepth < 0 {
			return ResolvedWorkspaceConfig{}, fmt.Errorf("invalid workspace.tier1_git_depth=%d (want >= 0)", *cfg.Workspace.Tier1GitDepth)
		}
		gitDepth = *cfg.Workspace.Tier1GitDepth
	}
	if raw := strings.TrimSpace(getenv("AO_WORKSPACE_GIT_DEPTH")); raw != "" {
		d, perr := strconv.Atoi(raw)
		if perr != nil || d < 0 {
			return ResolvedWorkspaceConfig{}, fmt.Errorf("invalid AO_WORKSPACE_GIT_DEPTH=%q (want >= 0)", raw)
		}
		gitDepth = d
	}
	hostID := sanitizeLocalHostID(firstNonEmpty(
		hostIDFlag,
		getenv("AO_WORKSPACE_HOST_ID"),
		cfg.Workspace.HostID,
		cfg.Telemetry.HostName,
	))
	if hostID == "" {
		if hn, herr := os.Hostname(); herr == nil {
			hostID = sanitizeLocalHostID(hn)
		}
	}
	return ResolvedWorkspaceConfig{
		Tier:                     tier,
		Tier1MaxUncompressedByte: maxUncomp,
		Tier1MaxCompressedByte:   maxComp,
		Tier1GitDepth:            gitDepth,
		HostID:                   hostID,
	}, nil
}

// AuthProviderClientConfig declares non-secret credential discovery rules for
// `ao auth connect <provider>` in ~/.config/ao/config.yml (never stores raw
// secrets in config.yml).
type AuthProviderClientConfig struct {
	CredentialFile    string   `yaml:"credential_file,omitempty" json:"credential_file,omitempty"`
	CredentialEnv     string   `yaml:"credential_env,omitempty" json:"credential_env,omitempty"`
	CredentialCommand string   `yaml:"credential_command,omitempty" json:"credential_command,omitempty"`
	CredentialDir     string   `yaml:"credential_dir,omitempty" json:"credential_dir,omitempty"`
	Account           string   `yaml:"account,omitempty" json:"account,omitempty"`
	OptInAutonomous   bool     `yaml:"opt_in_autonomous,omitempty" json:"opt_in_autonomous,omitempty"`
	Scopes            []string `yaml:"scopes,omitempty" json:"scopes,omitempty"`
}

// TelemetryClientConfig declares local loopback OTLP proxy settings shared by
// `ao telemetry-proxy`, `ao doctor`, `ao launch`, and local harness integrations.
type TelemetryClientConfig struct {
	Listen        string `yaml:"listen,omitempty" json:"listen,omitempty"`
	ProxyURL      string `yaml:"proxy_url,omitempty" json:"proxy_url,omitempty"`
	ExecutionMode string `yaml:"execution_mode,omitempty" json:"execution_mode,omitempty"`
	HostName      string `yaml:"host_name,omitempty" json:"host_name,omitempty"`
}

// EffectiveControlPlaneURL returns the normalized control-plane URL from config.
func (c ClientConfigFile) EffectiveControlPlaneURL() string {
	return strings.TrimRight(firstNonEmpty(c.ControlPlaneURL, c.URL), "/")
}

// EffectiveTelemetryListen returns the configured listen address or built-in loopback default.
func (c ClientConfigFile) EffectiveTelemetryListen() string {
	return firstNonEmpty(c.Telemetry.Listen, defaultTelemetryListenAddr)
}

// EffectiveTelemetryProxyURL returns telemetry.proxy_url if explicitly configured,
// otherwise derives http://<listen> from telemetry.listen (single declaration).
func (c ClientConfigFile) EffectiveTelemetryProxyURL() string {
	if u := strings.TrimRight(strings.TrimSpace(c.Telemetry.ProxyURL), "/"); u != "" {
		return u
	}
	listen := c.EffectiveTelemetryListen()
	if strings.HasPrefix(listen, "http://") || strings.HasPrefix(listen, "https://") {
		return strings.TrimRight(listen, "/")
	}
	host, port, err := net.SplitHostPort(listen)
	if err == nil && (host == "" || host == "0.0.0.0" || host == "::") {
		listen = net.JoinHostPort("127.0.0.1", port)
	}
	return "http://" + listen
}

// NormalizeExecutionMode canonicalizes execution mode names to "ao" or "direct"
// (mapping legacy "sandbox" to "ao"). Unknown non-empty values are returned
// trimmed and lowercased so callers can reject them fail-closed.
func NormalizeExecutionMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return ""
	case "ao", "sandbox":
		return "ao"
	case "direct":
		return "direct"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

// EffectiveExecutionMode returns the normalized telemetry.execution_mode or
// built-in default "direct".
func (c ClientConfigFile) EffectiveExecutionMode() string {
	if m := NormalizeExecutionMode(c.Telemetry.ExecutionMode); m != "" {
		return m
	}
	return "direct"
}

// NormalizeForgeAccess canonicalizes opt-in sandbox forge egress access to
// "off", "read", or "write", failing closed on unknown values.
func NormalizeForgeAccess(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "off", "none", "false", "disabled":
		return "off", nil
	case "read", "ro":
		return "read", nil
	case "write", "rw":
		return "write", nil
	default:
		return "", fmt.Errorf("invalid forge_access %q (want off, read, or write)", raw)
	}
}

func resolveForgeAccess(flagVal string, getenv func(string) string, cfg ClientConfigFile) (string, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	raw := firstNonEmpty(flagVal, getenv("AO_FORGE_ACCESS"), cfg.ForgeAccess)
	return NormalizeForgeAccess(raw)
}

// DefaultConfigPath returns the canonical XDG declarative config path for `ao`:
// $AO_CONFIG if set, otherwise $XDG_CONFIG_HOME/ao/config.yml (default ~/.config/ao/config.yml).
// If $AO_CONFIG is unset and config.yml does not exist while config.yaml does,
// it falls back to config.yaml for ergonomics.
func DefaultConfigPath(getenv func(string) string) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	if explicit := strings.TrimSpace(getenv("AO_CONFIG")); explicit != "" {
		return ExpandHome(explicit, getenv)
	}
	dir := defaultConfigDir(getenv)
	ymlPath := filepath.Join(dir, "config.yml")
	if _, err := os.Stat(ymlPath); err == nil {
		return ymlPath
	}
	yamlPath := filepath.Join(dir, "config.yaml")
	if _, err := os.Stat(yamlPath); err == nil {
		return yamlPath
	}
	return ymlPath
}

func defaultConfigDir(getenv func(string) string) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME"))
	if xdg != "" {
		return filepath.Join(ExpandHome(xdg, getenv), "ao")
	}
	home := strings.TrimSpace(getenv("HOME"))
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	return filepath.Join(home, ".config", "ao")
}

func resolveConfigPath(getenv func(string) string, explicitFlag string) (path string, explicit bool) {
	if strings.TrimSpace(explicitFlag) != "" {
		return ExpandHome(explicitFlag, getenv), true
	}
	if getenv != nil && strings.TrimSpace(getenv("AO_CONFIG")) != "" {
		return ExpandHome(getenv("AO_CONFIG"), getenv), true
	}
	return DefaultConfigPath(getenv), false
}

// LoadClientConfig loads and parses the declarative ao CLI config file.
// When the default XDG path does not exist, it returns an empty ClientConfigFile
// with exists=false and err=nil. When an explicit --config / AO_CONFIG path is
// missing or any present config file is malformed YAML, it returns an error.
func LoadClientConfig(getenv func(string) string, explicitFlag string) (ClientConfigFile, string, bool, error) {
	path, explicit := resolveConfigPath(getenv, explicitFlag)
	// #nosec G304 -- standard XDG or operator-supplied ao config path
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !explicit {
			return ClientConfigFile{}, path, false, nil
		}
		return ClientConfigFile{}, path, false, fmt.Errorf("cannot read ao config %s: %w", path, err)
	}
	var cfg ClientConfigFile
	if len(strings.TrimSpace(string(raw))) > 0 {
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return ClientConfigFile{}, path, true, fmt.Errorf("invalid YAML in ao config %s: %w", path, err)
		}
	}
	cfg.ControlPlaneURL = cfg.EffectiveControlPlaneURL()
	cfg.URL = ""
	cfg.Tenant = strings.TrimSpace(cfg.Tenant)
	cfg.Project = strings.TrimSpace(cfg.Project)
	cfg.CredentialsFile = strings.TrimSpace(cfg.CredentialsFile)
	cfg.Telemetry.Listen = strings.TrimSpace(cfg.Telemetry.Listen)
	cfg.Telemetry.ProxyURL = strings.TrimRight(strings.TrimSpace(cfg.Telemetry.ProxyURL), "/")
	cfg.Telemetry.ExecutionMode = strings.TrimSpace(cfg.Telemetry.ExecutionMode)
	cfg.Telemetry.HostName = strings.TrimSpace(cfg.Telemetry.HostName)
	return cfg, path, true, nil
}

// loadClientConfigOrReport loads declarative config for a CLI invocation,
// reporting parse/explicit-missing errors to stderr cleanly.
func loadClientConfigOrReport(g *globalFlags, opts Options) (ClientConfigFile, string, bool, int) {
	cfg, path, exists, err := LoadClientConfig(opts.Env, g.ConfigFile)
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ClientConfigFile{}, path, false, ExitUsage
	}
	return cfg, path, exists, ExitOK
}

// ---------------------------------------------------------------------------
// ao config <path|show>
// ---------------------------------------------------------------------------

func runConfigCmd(_ context.Context, args []string, g *globalFlags, opts Options) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		_, _ = fmt.Fprintln(opts.Stderr, "Usage: ao config <path|show> [flags]")
		if len(args) > 0 {
			return ExitOK
		}
		return ExitUsage
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "path":
		fs := flag.NewFlagSet("ao config path", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		path, _ := resolveConfigPath(opts.Env, g.ConfigFile)
		if g.JSON {
			_, err := os.Stat(path)
			_ = writeJSON(opts.Stdout, map[string]any{
				"path":   path,
				"exists": err == nil,
			})
			return ExitOK
		}
		_, _ = fmt.Fprintln(opts.Stdout, path)
		return ExitOK

	case "show", "view":
		fs := flag.NewFlagSet("ao config show", flag.ContinueOnError)
		fs.SetOutput(opts.Stderr)
		g.register(fs)
		if err := parseFlagsInterspersed(fs, subArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fs.Usage()
				return ExitOK
			}
			return ExitUsage
		}
		cfg, path, exists, rc := loadClientConfigOrReport(g, opts)
		if rc != ExitOK {
			return rc
		}
		baseURL := resolveBaseURLWithConfig(g, opts.Env, cfg)
		tenant := resolveTenantWithConfig(g, opts.Env, cfg)
		project := resolveProjectWithConfig(g, opts.Env, cfg)
		credsPath := resolveCredentialsPathWithConfig(opts.Env, g.CredentialsFile, cfg)
		timeout := resolveTimeoutWithConfig(g, cfg)
		listen := firstNonEmpty(opts.Env("AO_TELEMETRY_LISTEN"), cfg.EffectiveTelemetryListen())
		proxyURL := firstNonEmpty(opts.Env("AO_TELEMETRY_PROXY_URL"), cfg.EffectiveTelemetryProxyURL())
		execMode := firstNonEmpty(opts.Env("AO_EXECUTION_MODE"), cfg.EffectiveExecutionMode())
		hostName := firstNonEmpty(opts.Env("AO_TELEMETRY_HOST_NAME"), cfg.Telemetry.HostName)

		doc := map[string]any{
			"config_path":       path,
			"config_exists":     exists,
			"control_plane_url": baseURL,
			"tenant":            tenant,
			"project":           project,
			"credentials_file":  credsPath,
			"timeout_seconds":   timeout.Seconds(),
			"telemetry": map[string]any{
				"listen":         listen,
				"proxy_url":      proxyURL,
				"execution_mode": execMode,
				"host_name":      hostName,
			},
		}
		if g.JSON {
			_ = writeJSON(opts.Stdout, doc)
			return ExitOK
		}
		raw, err := yaml.Marshal(doc)
		if err != nil {
			_, _ = fmt.Fprintf(opts.Stderr, "ao: failed to render config: %v\n", err)
			return ExitError
		}
		_, _ = opts.Stdout.Write(raw)
		return ExitOK

	default:
		_, _ = fmt.Fprintf(opts.Stderr, "ao: unknown config subcommand %q (expected path, show)\n", sub)
		return ExitUsage
	}
}

// Shared resolution choke points (flag -> env -> config.yml -> credentials.json -> default).

func resolveCredentialsPathWithConfig(getenv func(string) string, credentialsFile string, cfg ClientConfigFile) string {
	if strings.TrimSpace(credentialsFile) != "" {
		return ExpandHome(credentialsFile, getenv)
	}
	if getenv != nil && strings.TrimSpace(getenv("AO_CREDENTIALS_FILE")) != "" {
		return ExpandHome(getenv("AO_CREDENTIALS_FILE"), getenv)
	}
	if strings.TrimSpace(cfg.CredentialsFile) != "" {
		return ExpandHome(cfg.CredentialsFile, getenv)
	}
	return DefaultCredentialsPath(getenv)
}

func resolveBaseURLWithConfig(g *globalFlags, getenv func(string) string, cfg ClientConfigFile) string {
	if u := strings.TrimRight(firstNonEmpty(
		g.URL,
		getenv("AO_URL"),
		getenv("AO_CONTROL_PLANE_URL"),
		getenv("WORKBENCH_URL"),
		cfg.EffectiveControlPlaneURL(),
	), "/"); u != "" {
		return u
	}
	credsPath := resolveCredentialsPathWithConfig(getenv, g.CredentialsFile, cfg)
	if stored, ok := LoadCredentials(credsPath); ok {
		return strings.TrimRight(strings.TrimSpace(stored.ControlPlaneURL), "/")
	}
	return ""
}

func resolveTenantWithConfig(g *globalFlags, getenv func(string) string, cfg ClientConfigFile) string {
	return firstNonEmpty(g.Tenant, getenv("AO_TENANT"), getenv("AO_TENANT_ID"), cfg.Tenant)
}

func resolveProjectWithConfig(g *globalFlags, getenv func(string) string, cfg ClientConfigFile) string {
	return firstNonEmpty(g.Project, getenv("AO_PROJECT"), cfg.Project)
}

func resolveTimeoutWithConfig(g *globalFlags, cfg ClientConfigFile) time.Duration {
	if g.TimeoutSet && g.Timeout > 0 {
		return time.Duration(g.Timeout * float64(time.Second))
	}
	if cfg.TimeoutSeconds > 0 {
		return time.Duration(cfg.TimeoutSeconds * float64(time.Second))
	}
	if g.Timeout > 0 {
		return time.Duration(g.Timeout * float64(time.Second))
	}
	return DefaultTimeout
}

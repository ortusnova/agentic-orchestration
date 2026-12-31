// Package config reads the worker daemon's configuration file, a JSON
// object. The file holds no credential: the one secret a worker keeps
// is its client certificate's key, which the file names by path.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// Config is the daemon's configuration.
type Config struct {
	// WorkerID names this worker to the control plane, in the identity
	// header. Behind a proxy that authenticates the client certificate,
	// the proxy sets the header and this value is overridden.
	WorkerID string `json:"worker_id"`

	ControlPlane ControlPlane `json:"control_plane"`

	// RunSlots is how many jobs run at once. Zero, the default, follows
	// the host's capacity: see [Config.Slots].
	RunSlots int `json:"run_slots"`

	// Reserve is what the daemon never declares free: memory and CPUs as
	// fixed amounts, and optionally a share of each.
	Reserve *Reserve `json:"reserve"`

	// Floor is the disk the daemon never declares free, and its share.
	Floor *Floor `json:"floor"`

	// Pressure optionally configures how the daemon reads the kernel's
	// pressure stalls: when to yield, how it recovers and where the
	// swap-in watermark sits (design D2).
	Pressure *Pressure `json:"pressure,omitempty"`

	// Cgroup optionally configures the cgroup v2 slice the sandboxes
	// run in, so they stay polite to the host's own work (design D3).
	Cgroup *Cgroup `json:"cgroup,omitempty"`

	// DiskPath is the file system whose free space is declared: where
	// smolvm keeps its machines. Default: StateDir.
	DiskPath string `json:"disk_path"`

	// SmallestJob is what the smallest job this worker takes needs; the
	// daemon does not poll while less than that is free.
	SmallestJob Size `json:"smallest_job"`

	// StateDir holds one directory per running job: the workspace seed,
	// the exported bundle and the forwarders' sockets. No token is
	// written there.
	StateDir string `json:"state_dir"`

	// Backend selects the machine backend: "smolvm" (default when unset)
	// or opt-in "k8s-sandbox".
	Backend string `json:"backend,omitempty"`

	Smolvm Smolvm `json:"smolvm"`

	// K8sSandbox optionally configures the Kubernetes agent-sandbox (gVisor)
	// backend when Backend is "k8s-sandbox". Absent when using smolvm.
	K8sSandbox *K8sSandbox `json:"k8s_sandbox,omitempty"`

	// UsageCommands maps an agent kind, the base name of the run's
	// command, to the command run in the machine after the run to read
	// its token usage. "*" applies to every other kind.
	UsageCommands map[string][]string `json:"usage_commands"`

	// LogLevel is debug, info, warn or error.
	LogLevel string `json:"log_level"`

	// DeployEnv is the environment this worker serves, declared at each
	// check-in, so that the control plane of another environment refuses
	// it. Empty declares none.
	DeployEnv string `json:"deploy_env"`

	// MachinePrefix starts the name of every machine the daemon creates
	// for a job. Default: [DefaultMachinePrefix].
	MachinePrefix string `json:"machine_prefix"`

	// MachineLabel, key=value, is on every machine the daemon creates for
	// a job; at start it adopts or deletes only machines that carry it,
	// so the daemons of two environments on one host leave each other's
	// machines alone. Default: [protocol.LabelWorker]=<worker_id>.
	MachineLabel string `json:"machine_label"`

	// Hatchet optionally configures durable Hatchet v1 worker registration
	// over Pomerium downstream_mtls (openspec hatchet-durable-deliverable-layer).
	Hatchet *Hatchet `json:"hatchet,omitempty"`

	// LocalCoW optionally enables Tier 2 client-local Copy-on-Write (`local://`)
	// workspace mounts on a `smolvm` worker (Host-RO virtiofs + guest kernel
	// overlayfs). Empty/omitted fails closed so shared workers never expose host dirs.
	LocalCoW *LocalCoW `json:"local_cow,omitempty"`
}

// LocalCoW configures opt-in Tier 2 client-local Copy-on-Write workspace mounts.
type LocalCoW struct {
	// AllowedRoots is the explicit allowlist of host directories beneath which
	// `local://<abs-path>` mounts are permitted. Empty disables Tier 2 mounts.
	AllowedRoots []string `json:"allowed_roots,omitempty"`
	// HostID identifies this workstation in Hatchet's `local_cow_host` label so
	// `ao-control` schedules `local://` sessions strictly to the matching host.
	// Defaults to the sanitized OS hostname when AllowedRoots is non-empty.
	HostID string `json:"host_id,omitempty"`
}

func sanitizeLocalCoWHostID(raw string) string {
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

func (l *LocalCoW) normalize(backend string) error {
	if l == nil {
		return nil
	}
	cleaned := make([]string, 0, len(l.AllowedRoots))
	seen := make(map[string]struct{}, len(l.AllowedRoots))
	for i, raw := range l.AllowedRoots {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return fieldError(fmt.Sprintf("local_cow.allowed_roots[%d]", i), "must not be empty")
		}
		if !filepath.IsAbs(trimmed) {
			return fieldError(fmt.Sprintf("local_cow.allowed_roots[%d]", i), "must be an absolute path")
		}
		for seg := range strings.SplitSeq(filepath.ToSlash(trimmed), "/") {
			if seg == ".." {
				return fieldError(fmt.Sprintf("local_cow.allowed_roots[%d]", i), "must not contain '..'")
			}
		}
		norm := filepath.Clean(trimmed)
		if norm == "/" {
			return fieldError(fmt.Sprintf("local_cow.allowed_roots[%d]", i), "must not be filesystem root '/'")
		}
		if _, dup := seen[norm]; !dup {
			seen[norm] = struct{}{}
			cleaned = append(cleaned, norm)
		}
	}
	l.AllowedRoots = cleaned
	if len(l.AllowedRoots) == 0 {
		l.HostID = ""
		return nil
	}
	if backend != BackendSmolvm {
		return fieldError("local_cow", fmt.Sprintf("requires backend %q (got %q)", BackendSmolvm, backend))
	}
	rawHost := strings.TrimSpace(l.HostID)
	if rawHost == "" {
		hn, err := os.Hostname()
		if err != nil {
			return fieldError("local_cow.host_id", fmt.Sprintf("resolve hostname: %v", err))
		}
		rawHost = hn
	}
	normHost := sanitizeLocalCoWHostID(rawHost)
	if normHost == "" {
		return fieldError("local_cow.host_id", "must contain at least one alphanumeric character")
	}
	l.HostID = normHost
	return nil
}

// Defaults of config durations and paths.

func normalizeOptionalDuration(field string, d *Duration, def time.Duration) error {
	if d.err != nil {
		return fieldError(field, d.err.Error())
	}
	if *d == (Duration{}) {
		*d = Duration{Seconds: def.Seconds()}
		return nil
	}
	if !isFiniteNonNeg(d.Seconds) || d.Seconds > maxDurationSeconds {
		return fieldError(field, fmt.Sprintf("must be a non-negative finite duration up to %gs", maxDurationSeconds))
	}
	return nil
}

// Hatchet configures durable Hatchet worker registration over Pomerium mTLS.
// No credential is kept in the config file: TokenFile names the deploy_env-scoped
// Hatchet tenant token file on disk.
type Hatchet struct {
	// URL is Pomerium's mTLS endpoint fronting Hatchet gRPC/HTTP2.
	// Defaults to ControlPlane.URL when empty.
	URL string `json:"url"`

	// TokenFile is the absolute path to the Hatchet tenant bearer token.
	TokenFile string `json:"token_file"`

	// TenantID optionally pins the expected Hatchet tenant identifier.
	TenantID string `json:"tenant_id,omitempty"`

	// Sticky advertises sticky worker affinity for same-host session continuity.
	Sticky bool `json:"sticky,omitempty"`

	// GPU optionally declares a GPU capability label (e.g. "rtx-4090").
	GPU string `json:"gpu,omitempty"`

	// GPUVRAMGiB optionally declares GPU VRAM in GiB.
	GPUVRAMGiB float64 `json:"gpu_vram_gib,omitempty"`

	// GPUArch optionally declares GPU architecture (e.g. "sm_89").
	GPUArch string `json:"gpu_arch,omitempty"`

	// Backend optionally overrides the advertised sandbox backend label
	// ("gvisor", "smolvm", "k8s-sandbox", "fake").
	Backend string `json:"backend,omitempty"`

	// ExtraLabels adds optional static worker labels without overriding
	// reserved capability keys (deploy_env, worker_id, nested, gpu, gpu_vram_gib,
	// gpu_arch, backend, kvm, cpu, mem_gib, disk_gib, os, arch, sticky, pressure,
	// psi_*_avg10, pressure_gate_open, deferral_reason, pack_*, baseline_*).
	ExtraLabels map[string]string `json:"extra_labels,omitempty"`

	// StewardWorkflowsConfig optionally names an absolute path to a
	// steward-workflows.yaml declaring which steward workflows (ops-triage,
	// ops-repair, release-steward, spec-steward, planner-steward) this worker
	// registers on Hatchet.
	StewardWorkflowsConfig string `json:"steward_workflows_config,omitempty"`

	// StewardWorkClassesConfig optionally names an absolute path to a
	// workclasses.json overlay applied to steward workflows.
	StewardWorkClassesConfig string `json:"steward_workclasses_config,omitempty"`

	// StewardRoles optionally restricts which steward workflows are registered
	// on this worker (subset of ops-triage, ops-repair, release-steward,
	// spec-steward, planner-steward). Empty registers all enabled workflows.
	StewardRoles []string `json:"steward_roles,omitempty"`

	// StewardDryRun forces dry_run: true across all steward workflows registered
	// on this worker.
	StewardDryRun bool `json:"steward_dry_run,omitempty"`

	// StewardRegisterWorkflows publishes enabled steward workflow definitions
	// via Hatchet AdminService on startup.
	StewardRegisterWorkflows bool `json:"steward_register_workflows,omitempty"`

	// ReleaseStewardConfig optionally names an absolute path to the JSON
	// deployment configuration for the release-steward Hatchet workflow.
	ReleaseStewardConfig string `json:"release_steward_config,omitempty"`

	// ACPGateway optionally routes Hatchet engineering:execute_session steps
	// centrally through agent-factory-acp-gateway (control-plane-acp-gateway).
	ACPGateway *HatchetACPGateway `json:"acp_gateway,omitempty"`

	// BundlesURL optionally overrides ControlPlane.URL as the base URL for
	// /api/v1/bundles/ and /api/v1/checkpoints/ shared storage.
	BundlesURL string `json:"bundles_url,omitempty"`

	// EgressURL optionally names the cp-egress CONNECT proxy URL used by
	// egress-routed GitHub SCM and CIGate REST calls.
	EgressURL string `json:"egress_url,omitempty"`

	// ReviewGatewayURL optionally overrides the LLM gateway base URL used by
	// GatewayAdversarialReviewer (defaults to ACPGateway.URL, then ControlPlane.URL).
	ReviewGatewayURL string `json:"review_gateway_url,omitempty"`

	// WorkClassOverlay optionally names an absolute path to a workclasses.json
	// deployment overlay loaded via pkg/workclass.LoadOverlay.
	WorkClassOverlay string `json:"workclass_overlay,omitempty"`

	// WebDAVURL optionally names the OpenCloud/WebDAV base URL for files://
	// interactive workspaces (defaults to ControlPlane.URL).
	WebDAVURL string `json:"webdav_url,omitempty"`

	// WebDAVSpacePrefix optionally overrides the WebDAV space path prefix
	// (defaults to "/dav/spaces").
	WebDAVSpacePrefix string `json:"webdav_space_prefix,omitempty"`

	// CASCacheURL optionally sets a remote HTTP/S3-compatible L2 CAS endpoint
	// used by the Track 4 fabric TieredCache. When unset, only the local L1
	// reflink/LRU cache is used (never probing an unconfigured control-plane path).
	CASCacheURL string `json:"cas_cache_url,omitempty"`

	// CIRehearsalCommand optionally names a host-side executable and arguments
	// (argv[0] must be an absolute path) that runs isolated ENV=vm CoW
	// ci-rehearsal jobs on this worker instead of invoking the default
	// in-pack rehearsal command.
	CIRehearsalCommand []string `json:"ci_rehearsal_command,omitempty"`

	// BaselineName optionally names the canonical warm nested-VM baseline
	// managed by this worker (default: "ci-base").
	BaselineName string `json:"baseline_name,omitempty"`

	// BaselineCompatHash optionally pins this worker's host storage
	// compatibility hash so nested workers advertise their compat cohort even
	// when the local baseline directory is missing on disk.
	BaselineCompatHash string `json:"baseline_compat_hash,omitempty"`

	// BaselineRefreshCommand optionally names a deployment-provided executable
	// and arguments (argv[0] must be an absolute path) executed inside a real
	// worker slot by the Hatchet warm-baseline-refresh workflow.
	BaselineRefreshCommand []string `json:"baseline_refresh_command,omitempty"`

	// OrphanGCCommand optionally names a deployment-provided executable and
	// arguments (argv[0] must be an absolute path) invoked periodically by
	// worker-daemon's in-process orphan sandbox GC ticker (default every 5m).
	OrphanGCCommand []string `json:"orphan_gc_command,omitempty"`

	// OrphanGCInterval optionally overrides the in-process orphan GC ticker
	// cadence (default: 5m).
	OrphanGCInterval Duration `json:"orphan_gc_interval,omitempty"`

	// ControlTokenFile optionally names an absolute path to a bearer token
	// authenticating ao-control bundle, checkpoint, review, egress, and session
	// callback requests (defaults to ACPGateway.TokenFile, then TokenFile).
	ControlTokenFile string `json:"control_token_file,omitempty"`

	// ForgeAPIURL optionally overrides the GitHub-compatible REST API base URL
	// (default: https://api.github.com). All HTTPS forges route through Control
	// Plane Egress + Credential Proxy; only anonymous local http:// test
	// fixtures bypass egress.
	ForgeAPIURL string `json:"forge_api_url,omitempty"`

	// ForgeGitURL optionally overrides the Git remote base URL used when
	// pushing story branches (default: https://github.com).
	ForgeGitURL string `json:"forge_git_url,omitempty"`

	// ForgeTokenFile is deprecated and rejected fail-closed at config parse
	// time; credentialed forges must route through Control Plane Egress +
	// Credential Proxy with zero worker-held forge secrets.
	ForgeTokenFile string `json:"forge_token_file,omitempty"`
}

// HatchetACPGateway configures centralized ACP gateway session execution for
// Hatchet deliverables without keeping credentials or model policy in config.
type HatchetACPGateway struct {
	// URL is the acp-gateway HTTP base URL (cluster-internal http:// or
	// Pomerium https:// URL serving /v1/acp/session).
	URL string `json:"url"`
	// TokenFile is the absolute path to the bearer token authenticating
	// /v1/acp/session and sandbox tunnel/registration calls.
	TokenFile string `json:"token_file"`
	// Policy optionally selects the declarative acp-gateway policy name.
	Policy string `json:"policy,omitempty"`
	// SandboxMode selects how per-job sandboxmcp reaches acp-gateway: "tunnel"
	// (outbound reverse tunnel Upgrade: ortus-sandbox-tunnel/1) or "http"
	// (cluster-internal POST /v1/sandbox/register). Empty defaults to "http"
	// when k8s_sandbox.sandbox_register_url or SandboxURL is http://, else "tunnel".
	SandboxMode string `json:"sandbox_mode,omitempty"`
	// SandboxURL optionally overrides URL for /v1/sandbox/tunnel or
	// /v1/sandbox/register calls.
	SandboxURL string `json:"sandbox_url,omitempty"`
	// ListenAddr optionally sets the cluster-internal bind address for "http" mode.
	ListenAddr string `json:"listen_addr,omitempty"`
	// AdvertiseHost optionally sets the host placed in endpoint_url for "http" mode.
	AdvertiseHost string `json:"advertise_host,omitempty"`
	// FallbackCommand optionally names the workspace fallback argv (for example
	// ["agent-acp", "--model", "build"]) run if acp-gateway signals quota/auth fallback.
	FallbackCommand []string `json:"fallback_command,omitempty"`
}

// ControlPlane is where and how the daemon dials the control plane.
type ControlPlane struct {
	// URL is the control plane's base URL: Pomerium's https URL, with
	// the client certificate in TLS (design D18).
	URL string `json:"url"`

	// IdentityHeader names the header that carries WorkerID.
	IdentityHeader string `json:"identity_header"`

	// TLS holds the client certificate the control plane issued, and
	// the CA that signs the control plane's certificate.
	TLS TLS `json:"tls"`
}

// TLS names the client certificate and trust files.
type TLS struct {
	CertFile   string `json:"cert_file"`
	KeyFile    string `json:"key_file"`
	CAFile     string `json:"ca_file"`
	ServerName string `json:"server_name"`
}

// Reserve is held back from the free memory and CPUs. MemGiB and CPU
// are fixed amounts, what a host keeps for itself whatever its size;
// MemPct and CPUPct are shares of its memory and CPUs. An axis's
// reserve is the larger of the two, max(fixed, pct * total), so a small
// host keeps its floor and a large one keeps its share.
type Reserve struct {
	MemGiB *float64 `json:"mem_gib"`
	CPU    float64  `json:"cpu"`
	// MemPct and CPUPct are percentages: 10 keeps 10%.
	MemPct float64 `json:"mem_pct"`
	CPUPct float64 `json:"cpu_pct"`
}

// Floor is held back from the free disk: DiskGiB, a fixed amount, and
// DiskPct, a percentage of the whole file system, whichever is larger.
type Floor struct {
	DiskGiB *float64 `json:"disk_gib"`
	DiskPct float64  `json:"disk_pct"`
}

// Recommended shares of a host: what a laptop and a big host alike keep
// for themselves with the proportional reserves. They are what the
// operator guide's example names.
const (
	// DefaultReserveCPUPct keeps a tenth of the CPUs.
	DefaultReserveCPUPct = 10.0
	// DefaultReserveMemPct keeps a tenth of the memory.
	DefaultReserveMemPct = 10.0
	// DefaultFloorDiskPct keeps a twentieth of the disk.
	DefaultFloorDiskPct = 5.0
)

// RecommendedReserves is the proportional-plus-floor reserve the
// operator guide recommends: a tenth of the CPUs and memory, a
// twentieth of the disk, with sensible workstation fixed floors so
// a small host keeps no less.
func RecommendedReserves() (Reserve, Floor) {
	mem := 16.0
	disk := 50.0
	return Reserve{CPU: 2, MemGiB: &mem, MemPct: DefaultReserveMemPct, CPUPct: DefaultReserveCPUPct},
		Floor{DiskGiB: &disk, DiskPct: DefaultFloorDiskPct}
}

// Pressure is how the daemon reads the kernel's pressure stalls and
// swap-ins: when a host is under pressure enough to yield, and when it
// has recovered enough to take work again.
type Pressure struct {
	// HighPct is the PSI percentage, in any window, at which the host
	// is under pressure enough to stop taking new work. Default:
	// [DefaultPressureHighPct].
	HighPct float64 `json:"high_pct"`
	// RecoveryPct is the PSI percentage it must fall below to take work
	// again: the hysteresis that keeps a host hovering at the
	// watermark from flapping. Default: half of HighPct.
	RecoveryPct float64 `json:"recovery_pct"`
	// SwapInPagesPerSec is how many pages a second the host may swap
	// in before it counts as thrashing. Default:
	// [DefaultSwapInPagesPerSec].
	SwapInPagesPerSec float64 `json:"swap_in_pages_per_sec"`
	// YieldAfter is how long the pressure or thrashing must hold before
	// the daemon yields a running job rather than merely declining new
	// ones. Default: [DefaultYieldAfter].
	YieldAfter Duration `json:"yield_after"`
}

// Defaults of the pressure block.
const (
	DefaultPressureHighPct   = 20.0
	DefaultSwapInPagesPerSec = 100.0
)

// DefaultYieldAfter is how long pressure or thrashing must hold before
// the daemon yields a running job.
var DefaultYieldAfter = Duration{Seconds: 30}

// minimumYieldAfter is the shortest yield_after the daemon accepts: a
// shorter one would yield on a single noisy sample.
var minimumYieldAfter = Duration{Seconds: 1}

// Cgroup is the cgroup v2 slice the sandboxes run in, with the weights
// and limits that keep them polite to the host.
type Cgroup struct {
	// Slice is the cgroup v2 slice, relative to /sys/fs/cgroup.
	// Default: [DefaultCgroupSlice].
	Slice string `json:"slice"`
	// CPUWeight is cpu.weight: the slice's share of a contended CPU.
	// Default: [DefaultCPUWeight].
	CPUWeight int `json:"cpu_weight"`
	// IOWeight is io.weight's default: its share of contended IO.
	// Default: [DefaultIOWeight].
	IOWeight int `json:"io_weight"`
	// Nice is the niceness the slice's tasks run at.
	// Default: [DefaultNice].
	Nice int `json:"nice"`
	// OOMScoreAdjust is how much likelier the kernel is to kill a
	// sandbox than other work. Default: [DefaultOOMScoreAdjust].
	OOMScoreAdjust int `json:"oom_score_adjust"`
	// MemoryHighPct is the slice's soft memory limit, a percentage of
	// the host's memory. Default: [DefaultMemoryHighPct].
	MemoryHighPct float64 `json:"memory_high_pct"`
}

// Defaults of the cgroup block.
const (
	DefaultCgroupSlice    = "ortus-sandboxes.slice"
	DefaultCPUWeight      = 15
	DefaultIOWeight       = 15
	DefaultNice           = 10
	DefaultOOMScoreAdjust = 500
	DefaultMemoryHighPct  = 90.0
)

// cpuWeightRange and ioWeightRange are the ranges cgroup v2 accepts.
const (
	minCPUWeight = 1
	maxCPUWeight = 10000
	minIOWeight  = 1
	maxIOWeight  = 10000
)

// Size is a job's CPUs, memory and disk.
type Size struct {
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
}

// Supported machine backends.
const (
	// BackendSmolvm is the default local KVM microVM backend.
	BackendSmolvm = "smolvm"
	// BackendK8sSandbox is the opt-in Kubernetes agent-sandbox (gVisor) backend.
	BackendK8sSandbox = "k8s-sandbox"
)

// Defaults of the Kubernetes agent-sandbox backend block.
const (
	DefaultK8sContainerName = "sandbox"
	DefaultK8sReadyTimeout  = 2 * time.Minute
)

// K8sSandbox configures the opt-in Kubernetes agent-sandbox (gVisor) backend.
// No raw credential is kept in the config file: authentication uses either
// in-cluster service-account credentials or kubeconfig / client-cert paths.
type K8sSandbox struct {
	// APIServer is an explicit https:// Kubernetes API server URL.
	// When empty, Kubeconfig or in-cluster configuration is used.
	APIServer string `json:"api_server,omitempty"`
	// Kubeconfig is the absolute path to a kubeconfig file.
	// When empty and APIServer is empty, in-cluster config is used.
	Kubeconfig string `json:"kubeconfig,omitempty"`
	// Namespace is the Kubernetes namespace for Sandbox and SandboxClaim
	// resources. Empty falls back to kubeconfig/in-cluster namespace or "default".
	Namespace string `json:"namespace,omitempty"`
	// Template optionally names a SandboxTemplate to claim via SandboxClaim.
	// When WarmPool is empty and Template is set, the backend discovers the
	// SandboxWarmPool referencing this template automatically.
	Template string `json:"template,omitempty"`
	// WarmPool optionally names an extensions.agents.x-k8s.io/v1beta1
	// SandboxWarmPool to claim via SandboxClaim (spec.warmPoolRef).
	WarmPool string `json:"warm_pool,omitempty"`
	// Image is the default container image used for direct Sandbox creation
	// when a job offer does not specify one.
	Image string `json:"image,omitempty"`
	// ContainerName names the container targeted by pod exec.
	// Default: [DefaultK8sContainerName].
	ContainerName string `json:"container_name,omitempty"`
	// RunAsUser sets the non-root UID for PodSecurity: restricted pods (> 0).
	RunAsUser *int64 `json:"run_as_user,omitempty"`
	// RunAsGroup sets the non-root GID for PodSecurity: restricted pods (> 0).
	RunAsGroup *int64 `json:"run_as_group,omitempty"`
	// RuntimeClass optionally overrides the required Kubernetes RuntimeClassName
	// for sandbox pods. When nil (default), "gvisor" is enforced fail-closed.
	// Setting an explicit "" (no runtimeClassName) or "runc" permits local dev
	// runtimes (such as kind) while keeping all PodSecurity: restricted checks
	// strictly enforced.
	RuntimeClass *string `json:"runtime_class,omitempty"`
	// TLS holds optional CA and client certificate paths for APIServer.
	TLS TLS `json:"tls,omitempty"`
	// TokenFile is an optional absolute path to a bearer token file.
	TokenFile string `json:"token_file,omitempty"`
	// ReadyTimeout bounds waiting for a Sandbox/SandboxClaim to become ready.
	// Default: [DefaultK8sReadyTimeout].
	ReadyTimeout Duration `json:"ready_timeout,omitempty"`
	// ForwarderHost is the cluster-reachable host/IP exposing the daemon's
	// forwarders to sandbox pods.
	ForwarderHost string `json:"forwarder_host,omitempty"`
	// ForwarderAddrs maps a flow name ("egress", "mcp", "llm") to its
	// host:port endpoint reachable from sandbox pods.
	ForwarderAddrs map[string]string `json:"forwarder_addrs,omitempty"`
	// SandboxRegisterURL optionally configures the cluster-internal
	// acp-gateway base or /v1/sandbox/register URL used by k8s-sandbox pods
	// when the control plane dispatches --acp-gateway-sandbox runs.
	SandboxRegisterURL string `json:"sandbox_register_url,omitempty"`
}

// K8sSandboxSettings returns the k8s_sandbox block, or its defaults when absent.
func (c Config) K8sSandboxSettings() K8sSandbox {
	if c.K8sSandbox != nil {
		return *c.K8sSandbox
	}
	k := K8sSandbox{}
	_ = k.normalize()
	return k
}

var (
	k8sDNSLabelPattern     = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	k8sDNSSubdomainPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$`)
)

func (k *K8sSandbox) normalize() error {
	if k == nil {
		return nil
	}
	if k.APIServer != "" {
		u, err := url.Parse(k.APIServer)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
			return fieldError("k8s_sandbox.api_server", fmt.Sprintf("must be an https URL without user information, got %q", k.APIServer))
		}
		k.APIServer = strings.TrimRight(k.APIServer, "/")
	}
	if k.Kubeconfig != "" && (!filepath.IsAbs(k.Kubeconfig) || strings.ContainsRune(k.Kubeconfig, 0)) {
		return fieldError("k8s_sandbox.kubeconfig", "must be an absolute path")
	}
	if k.Namespace != "" && !k8sDNSLabelPattern.MatchString(k.Namespace) {
		return fieldError("k8s_sandbox.namespace", fmt.Sprintf("must be a DNS label, got %q", k.Namespace))
	}
	if k.Template != "" && (!k8sDNSSubdomainPattern.MatchString(k.Template) || strings.Contains(k.Template, "..")) {
		return fieldError("k8s_sandbox.template", fmt.Sprintf("must be a DNS subdomain, got %q", k.Template))
	}
	if k.WarmPool != "" && (!k8sDNSSubdomainPattern.MatchString(k.WarmPool) || strings.Contains(k.WarmPool, "..")) {
		return fieldError("k8s_sandbox.warm_pool", fmt.Sprintf("must be a DNS subdomain, got %q", k.WarmPool))
	}
	if k.ContainerName == "" {
		k.ContainerName = DefaultK8sContainerName
	} else if !k8sDNSLabelPattern.MatchString(k.ContainerName) {
		return fieldError("k8s_sandbox.container_name", fmt.Sprintf("must be a DNS label, got %q", k.ContainerName))
	}
	if k.RunAsUser != nil && *k.RunAsUser <= 0 {
		return fieldError("k8s_sandbox.run_as_user", "must be > 0 (PodSecurity: restricted requires runAsNonRoot)")
	}
	if k.RunAsGroup != nil && *k.RunAsGroup <= 0 {
		return fieldError("k8s_sandbox.run_as_group", "must be > 0")
	}
	if k.RuntimeClass != nil && *k.RuntimeClass != "" && (!k8sDNSSubdomainPattern.MatchString(*k.RuntimeClass) || strings.Contains(*k.RuntimeClass, "..")) {
		return fieldError("k8s_sandbox.runtime_class", fmt.Sprintf("must be empty or a DNS subdomain, got %q", *k.RuntimeClass))
	}
	if (k.TLS.CertFile == "") != (k.TLS.KeyFile == "") {
		return fieldError("k8s_sandbox.tls", "cert_file and key_file go together")
	}
	for _, f := range []struct {
		name, path string
	}{
		{"k8s_sandbox.tls.cert_file", k.TLS.CertFile},
		{"k8s_sandbox.tls.key_file", k.TLS.KeyFile},
		{"k8s_sandbox.tls.ca_file", k.TLS.CAFile},
		{"k8s_sandbox.token_file", k.TokenFile},
	} {
		if f.path != "" && (!filepath.IsAbs(f.path) || strings.ContainsRune(f.path, 0)) {
			return fieldError(f.name, "must be an absolute path")
		}
	}
	if err := normalizeOptionalDuration("k8s_sandbox.ready_timeout", &k.ReadyTimeout, DefaultK8sReadyTimeout); err != nil {
		return err
	}
	if k.ForwarderHost != "" && strings.ContainsAny(k.ForwarderHost, " \t\r\n/\x00") {
		return fieldError("k8s_sandbox.forwarder_host", fmt.Sprintf("invalid host %q", k.ForwarderHost))
	}
	for name, addr := range k.ForwarderAddrs {
		host, portStr, err := net.SplitHostPort(addr)
		if err != nil || host == "" {
			return fieldError("k8s_sandbox.forwarder_addrs."+name, fmt.Sprintf("must be host:port, got %q", addr))
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return fieldError("k8s_sandbox.forwarder_addrs."+name, fmt.Sprintf("invalid port in %q", addr))
		}
	}
	if k.SandboxRegisterURL != "" {
		u, err := validateGatewayHTTPURL("k8s_sandbox.sandbox_register_url", k.SandboxRegisterURL)
		if err != nil {
			return err
		}
		k.SandboxRegisterURL = u
	}
	return nil
}

// Smolvm configures the smolvm backend.
type Smolvm struct {
	// Binary is the smolvm program. Default: smolvm on PATH.
	Binary string `json:"binary"`

	// Packs maps a run's image reference to a pack file on this host.
	Packs map[string]string `json:"packs"`

	// PackDir, when set, also resolves an image reference ending in
	// .smolmachine to the file of that base name in this directory.
	PackDir string `json:"pack_dir"`

	// User is the user commands in the machine run as; "" keeps the
	// pack's.
	User string `json:"user"`

	// Nested, when false, keeps this worker from declaring nested
	// virtualization although the host offers it, so the control plane
	// gives it no job that requires nested. Default: what the host offers.
	Nested *bool `json:"nested"`

	// Images holds what a job of an image reference gets on this host
	// beyond its pack: its user, guest kernel, host folders, environment
	// values, and setup commands.
	Images map[string]Image `json:"images"`

	// AllowUnsafeEnvFiles explicitly opts into raw host file injection via
	// smolvm.images.*.env_files for local development ONLY. Defaults to false
	// (fail-closed) so production sandboxes never receive raw host secrets.
	// Always forbidden on k8s-sandbox regardless of this flag.
	AllowUnsafeEnvFiles bool `json:"allow_unsafe_env_files,omitempty"`
}

// Image is what this host gives every job of one image.
type Image struct {
	// User overrides Smolvm.User for this image.
	User string `json:"user"`

	// LibDir is the guest kernel's directory, SMOLVM_LIB_DIR for every
	// smolvm call on the job's machine.
	LibDir string `json:"lib_dir"`

	// Mounts are host folders shared with the machine.
	Mounts []Mount `json:"mounts"`

	// Env holds plain values, no secret, for every command the daemon
	// runs in the machine.
	Env map[string]string `json:"env"`

	// EnvFiles maps a variable to a file on this host whose content,
	// less its final newline, is the variable's value in every command
	// the daemon runs in the machine. Read at each job's start; never
	// logged.
	EnvFiles map[string]string `json:"env_files"`

	// Setup holds shell scripts run in order in the machine, in
	// /workspace with the agent's environment, after the workspace is
	// seeded and before the agent starts. One that fails fails the job.
	Setup []string `json:"setup"`
}

// Mount is a host folder shared with a job's machine.
type Mount struct {
	Host     string `json:"host"`
	Guest    string `json:"guest"`
	ReadOnly bool   `json:"read_only"`
	// PerJob shares Host/<job>, created when the job starts and kept
	// after it ends, instead of Host itself.
	PerJob bool `json:"per_job"`
}

// DefaultHatchetTokenFile is where the Hatchet tenant token lives when the
// configuration names no other file: a host script mounts it for the
// worker's deploy_env.
const DefaultHatchetTokenFile = "/run/worker/hatchet-token" // #nosec G101 -- a path, not a credential

// Defaults.
const (
	DefaultLogLevel = "info"
	// DefaultMachinePrefix starts a job's machine name when the
	// configuration names no prefix.
	DefaultMachinePrefix = "wd-"
)

var (
	workerIDPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	deployEnvPattern     = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`)
	machinePrefixPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	labelKeyPattern      = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)
	labelValuePattern    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]*$`)
	// slicePattern is a cgroup v2 slice: one or more components, each a
	// non-dot-leading name and ".slice", such as ortus-nova.slice/agents.slice.
	slicePattern = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9_.-]*\.slice(/[A-Za-z0-9_-][A-Za-z0-9_.-]*\.slice)*$`)
)

// Label returns the machine label's key and value.
func (c Config) Label() (key, value string) {
	key, value, _ = strings.Cut(c.MachineLabel, "=")
	return key, value
}

// Load reads and validates the file at path.
func Load(path string) (Config, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- the operator names the file
	if err != nil {
		return Config{}, err
	}
	return Parse(b)
}

// Parse reads and validates a configuration document.
func Parse(b []byte) (Config, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err == nil {
		if _, deprecated := raw["agy_acp"]; deprecated {
			return Config{}, fieldError("agy_acp", "deprecated and removed in control-plane-acp-gateway: remove agy_acp from worker config and route ACP sessions centrally through agent-factory-acp-gateway")
		}
	}
	var c Config
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	if err := c.normalize(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func fieldError(field, msg string) error { return fmt.Errorf("config: %s: %s", field, msg) }

func (c *Config) normalize() error {
	if !workerIDPattern.MatchString(c.WorkerID) {
		return fieldError("worker_id", fmt.Sprintf("must be letters, digits, '.', '_' or '-', got %q", c.WorkerID))
	}
	u, err := url.Parse(c.ControlPlane.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fieldError("control_plane.url", fmt.Sprintf("must be an absolute http or https URL without user information, got %q", c.ControlPlane.URL))
	}
	c.ControlPlane.URL = strings.TrimRight(c.ControlPlane.URL, "/")
	if c.ControlPlane.IdentityHeader == "" {
		c.ControlPlane.IdentityHeader = protocol.DefaultIdentityHeader
	} else if strings.ContainsAny(c.ControlPlane.IdentityHeader, " \t:") {
		return fieldError("control_plane.identity_header", "must be an HTTP header name")
	}
	t := c.ControlPlane.TLS
	if (t.CertFile == "") != (t.KeyFile == "") {
		return fieldError("control_plane.tls", "cert_file and key_file go together")
	}
	if (t.CertFile != "" || t.CAFile != "") && u.Scheme != "https" {
		return fieldError("control_plane.tls", "a certificate needs an https control_plane.url")
	}
	if c.RunSlots < 0 {
		return fieldError("run_slots", "must be positive")
	}
	if err := c.Reserve.normalize(); err != nil {
		return err
	}
	if err := c.Floor.normalize(); err != nil {
		return err
	}
	if err := c.Pressure.normalize(); err != nil {
		return err
	}
	if err := c.Cgroup.normalize(); err != nil {
		return err
	}
	s := c.SmallestJob
	if !isFiniteNonNeg(s.CPU) || !isFiniteNonNeg(s.MemGiB) || !isFiniteNonNeg(s.DiskGiB) {
		return fieldError("smallest_job", "must be a non-negative finite number")
	}
	if c.StateDir == "" {
		return fieldError("state_dir", "is required")
	}
	if !filepath.IsAbs(c.StateDir) {
		return fieldError("state_dir", "must be absolute")
	}
	if c.DiskPath == "" {
		c.DiskPath = c.StateDir
	}
	switch c.Backend {
	case "":
		c.Backend = BackendSmolvm
	case BackendSmolvm, BackendK8sSandbox:
	default:
		return fieldError("backend", fmt.Sprintf("must be %q or %q, got %q", BackendSmolvm, BackendK8sSandbox, c.Backend))
	}
	if err := c.K8sSandbox.normalize(); err != nil {
		return err
	}
	if err := c.LocalCoW.normalize(c.Backend); err != nil {
		return err
	}
	if c.Smolvm.Binary == "" {
		c.Smolvm.Binary = "smolvm"
	}
	for ref, p := range c.Smolvm.Packs {
		if !filepath.IsAbs(p) {
			return fieldError("smolvm.packs."+ref, "must be an absolute path")
		}
	}
	if c.Smolvm.PackDir != "" && !filepath.IsAbs(c.Smolvm.PackDir) {
		return fieldError("smolvm.pack_dir", "must be absolute")
	}
	for ref, img := range c.Smolvm.Images {
		if err := img.validate("smolvm.images."+ref, c.Backend != BackendK8sSandbox && c.Smolvm.AllowUnsafeEnvFiles); err != nil {
			return err
		}
	}
	for kind, argv := range c.UsageCommands {
		if len(argv) == 0 || argv[0] == "" {
			return fieldError("usage_commands."+kind, "must be a non-empty argument list")
		}
	}
	switch c.LogLevel {
	case "":
		c.LogLevel = DefaultLogLevel
	case "debug", "info", "warn", "error":
	default:
		return fieldError("log_level", "must be debug, info, warn or error")
	}
	if c.DeployEnv != "" && !deployEnvPattern.MatchString(c.DeployEnv) {
		return fieldError("deploy_env", fmt.Sprintf("must be a DNS label ([a-z][a-z0-9-]*), got %q", c.DeployEnv))
	}
	if c.MachinePrefix == "" {
		c.MachinePrefix = DefaultMachinePrefix
	} else if !machinePrefixPattern.MatchString(c.MachinePrefix) {
		return fieldError("machine_prefix", fmt.Sprintf("must be letters, digits, '.', '_' or '-', got %q", c.MachinePrefix))
	}
	if c.MachineLabel == "" {
		c.MachineLabel = protocol.LabelWorker + "=" + c.WorkerID
	} else if k, v, ok := strings.Cut(c.MachineLabel, "="); !ok || !labelKeyPattern.MatchString(k) || !labelValuePattern.MatchString(v) {
		return fieldError("machine_label", fmt.Sprintf("must be key=value, the key lower-case letters, digits, '.', '_' or '-', the value also '/', got %q", c.MachineLabel))
	}
	if c.Hatchet != nil {
		if err := c.Hatchet.normalize(c.ControlPlane.URL, c.DeployEnv); err != nil {
			return err
		}
	}
	return nil
}

var reservedHatchetLabels = map[string]bool{
	"deploy_env":         true,
	"worker_id":          true,
	"nested":             true,
	"gpu":                true,
	"gpu_vram_gib":       true,
	"gpu_arch":           true,
	"backend":            true,
	"kvm":                true,
	"cpu":                true,
	"mem_gib":            true,
	"disk_gib":           true,
	"os":                 true,
	"arch":               true,
	"sticky":             true,
	"pressure":           true,
	"psi_cpu_avg10":      true,
	"psi_mem_avg10":      true,
	"psi_io_avg10":       true,
	"pressure_gate_open": true,
	"deferral_reason":    true,
}

var validStewardRoles = map[string]bool{
	"ops-triage":      true,
	"ops-repair":      true,
	"release-steward": true,
	"spec-steward":    true,
	"planner-steward": true,
}

func (h *Hatchet) normalize(defaultURL, deployEnv string) error {
	if err := h.Normalize(defaultURL, deployEnv); err != nil {
		return err
	}
	return nil
}

// Normalize validates a Hatchet block against the control plane's URL and
// the worker's deploy_env, filling the default token file. An operator
// command or a test that builds a configuration programmatically calls it,
// as Parse does for a file.
func (h *Hatchet) Normalize(defaultURL, deployEnv string) error {
	if h.TokenFile == "" {
		h.TokenFile = DefaultHatchetTokenFile
	}
	if h.URL == "" {
		h.URL = defaultURL
	}
	u, err := url.Parse(h.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fieldError("hatchet.url", fmt.Sprintf("must be an absolute http or https URL without user information, got %q", h.URL))
	}
	h.URL = strings.TrimRight(h.URL, "/")
	if h.TokenFile == "" || !filepath.IsAbs(h.TokenFile) {
		return fieldError("hatchet.token_file", "must be an absolute path")
	}
	if deployEnv == "" {
		return fieldError("hatchet", "requires deploy_env to isolate prod and dev workers")
	}
	if h.GPU != "" && !labelValuePattern.MatchString(h.GPU) {
		return fieldError("hatchet.gpu", fmt.Sprintf("invalid GPU label %q", h.GPU))
	}
	if !isFiniteNonNeg(h.GPUVRAMGiB) {
		return fieldError("hatchet.gpu_vram_gib", "must be a non-negative finite number")
	}
	if h.GPUVRAMGiB > 0 && h.GPU == "none" {
		return fieldError("hatchet.gpu_vram_gib", "cannot be set when hatchet.gpu is \"none\"")
	}
	if h.GPUArch != "" && !labelValuePattern.MatchString(h.GPUArch) {
		return fieldError("hatchet.gpu_arch", fmt.Sprintf("invalid GPU arch %q", h.GPUArch))
	}
	if h.Backend != "" && !labelValuePattern.MatchString(h.Backend) {
		return fieldError("hatchet.backend", fmt.Sprintf("invalid backend %q", h.Backend))
	}
	for k, v := range h.ExtraLabels {
		if reservedHatchetLabels[k] || strings.HasPrefix(k, "pack_") || strings.HasPrefix(k, "baseline_") {
			return fieldError("hatchet.extra_labels."+k, "overrides a reserved capability label")
		}
		if !labelKeyPattern.MatchString(k) || !labelValuePattern.MatchString(v) {
			return fieldError("hatchet.extra_labels."+k, fmt.Sprintf("invalid label %q=%q", k, v))
		}
	}
	if h.StewardWorkflowsConfig != "" && (!filepath.IsAbs(h.StewardWorkflowsConfig) || strings.ContainsRune(h.StewardWorkflowsConfig, 0)) {
		return fieldError("hatchet.steward_workflows_config", "must be an absolute path")
	}
	if h.StewardWorkClassesConfig != "" && (!filepath.IsAbs(h.StewardWorkClassesConfig) || strings.ContainsRune(h.StewardWorkClassesConfig, 0)) {
		return fieldError("hatchet.steward_workclasses_config", "must be an absolute path")
	}
	for _, role := range h.StewardRoles {
		if !validStewardRoles[role] {
			return fieldError("hatchet.steward_roles", fmt.Sprintf("unknown steward role %q", role))
		}
	}
	if h.ReleaseStewardConfig != "" && (!filepath.IsAbs(h.ReleaseStewardConfig) || strings.ContainsRune(h.ReleaseStewardConfig, 0)) {
		return fieldError("hatchet.release_steward_config", "must be an absolute path")
	}
	for _, cmdSpec := range []struct {
		field string
		argv  []string
	}{
		{"hatchet.ci_rehearsal_command", h.CIRehearsalCommand},
		{"hatchet.baseline_refresh_command", h.BaselineRefreshCommand},
		{"hatchet.orphan_gc_command", h.OrphanGCCommand},
	} {
		if len(cmdSpec.argv) > 0 {
			if !filepath.IsAbs(cmdSpec.argv[0]) || strings.ContainsRune(cmdSpec.argv[0], 0) {
				return fieldError(cmdSpec.field, "argv[0] must be an absolute path")
			}
			for i, arg := range cmdSpec.argv {
				if strings.ContainsRune(arg, 0) {
					return fieldError(cmdSpec.field, fmt.Sprintf("argument %d contains NUL byte", i))
				}
			}
		}
	}
	if h.BaselineName != "" && !workerIDPattern.MatchString(h.BaselineName) {
		return fieldError("hatchet.baseline_name", fmt.Sprintf("invalid baseline_name %q", h.BaselineName))
	}
	if h.BaselineCompatHash != "" && !labelValuePattern.MatchString(h.BaselineCompatHash) {
		return fieldError("hatchet.baseline_compat_hash", fmt.Sprintf("invalid baseline_compat_hash %q", h.BaselineCompatHash))
	}
	if h.OrphanGCInterval.err != nil {
		return fieldError("hatchet.orphan_gc_interval", h.OrphanGCInterval.err.Error())
	}
	if h.OrphanGCInterval != (Duration{}) && (!isFiniteNonNeg(h.OrphanGCInterval.Seconds) || h.OrphanGCInterval.Seconds > maxDurationSeconds) {
		return fieldError("hatchet.orphan_gc_interval", fmt.Sprintf("must be a non-negative finite duration up to %gs", maxDurationSeconds))
	}
	if h.ACPGateway != nil {
		if err := h.ACPGateway.normalize(); err != nil {
			return err
		}
	}
	for _, u := range []struct {
		field string
		ptr   *string
	}{
		{"hatchet.bundles_url", &h.BundlesURL},
		{"hatchet.cas_cache_url", &h.CASCacheURL},
		{"hatchet.egress_url", &h.EgressURL},
		{"hatchet.review_gateway_url", &h.ReviewGatewayURL},
		{"hatchet.webdav_url", &h.WebDAVURL},
		{"hatchet.forge_api_url", &h.ForgeAPIURL},
		{"hatchet.forge_git_url", &h.ForgeGitURL},
	} {
		if *u.ptr != "" {
			norm, err := validateGatewayHTTPURL(u.field, *u.ptr)
			if err != nil {
				return err
			}
			*u.ptr = norm
		}
	}
	for _, f := range []struct {
		name, path string
	}{
		{"hatchet.workclass_overlay", h.WorkClassOverlay},
		{"hatchet.control_token_file", h.ControlTokenFile},
	} {
		if f.path != "" && (!filepath.IsAbs(f.path) || strings.ContainsRune(f.path, 0)) {
			return fieldError(f.name, "must be an absolute path")
		}
	}
	if strings.TrimSpace(h.ForgeTokenFile) != "" {
		return fieldError("hatchet.forge_token_file", "raw worker forge_token_file is forbidden; route credentialed forges through Control Plane Egress + Credential Proxy")
	}
	if h.WebDAVSpacePrefix != "" && (strings.ContainsRune(h.WebDAVSpacePrefix, 0) || strings.Contains(h.WebDAVSpacePrefix, "..")) {
		return fieldError("hatchet.webdav_space_prefix", fmt.Sprintf("invalid prefix %q", h.WebDAVSpacePrefix))
	}
	return nil
}

// DefaultBaselineName is the canonical warm nested-VM baseline name when
// hatchet.baseline_name is omitted from worker.json.
const DefaultBaselineName = "ci-base"

// EffectiveBaselineName returns the configured warm baseline name, defaulting
// to DefaultBaselineName ("ci-base").
func (h *Hatchet) EffectiveBaselineName() string {
	if h != nil {
		if name := strings.TrimSpace(h.BaselineName); name != "" {
			return name
		}
	}
	return DefaultBaselineName
}

func (g *HatchetACPGateway) normalize() error {
	if g == nil {
		return nil
	}
	u, err := validateGatewayHTTPURL("hatchet.acp_gateway.url", g.URL)
	if err != nil {
		return err
	}
	g.URL = u
	if g.TokenFile == "" || !filepath.IsAbs(g.TokenFile) || strings.ContainsRune(g.TokenFile, 0) {
		return fieldError("hatchet.acp_gateway.token_file", "must be an absolute path")
	}
	switch g.SandboxMode {
	case "", protocol.SandboxTunnelModeTunnel, protocol.SandboxTunnelModeHTTP:
	default:
		return fieldError("hatchet.acp_gateway.sandbox_mode", fmt.Sprintf("must be %q or %q, got %q", protocol.SandboxTunnelModeTunnel, protocol.SandboxTunnelModeHTTP, g.SandboxMode))
	}
	if g.SandboxURL != "" {
		su, err := validateGatewayHTTPURL("hatchet.acp_gateway.sandbox_url", g.SandboxURL)
		if err != nil {
			return err
		}
		g.SandboxURL = su
	}
	if g.ListenAddr != "" {
		if _, _, err := net.SplitHostPort(g.ListenAddr); err != nil {
			return fieldError("hatchet.acp_gateway.listen_addr", fmt.Sprintf("must be host:port, got %q", g.ListenAddr))
		}
	}
	if g.AdvertiseHost != "" && strings.ContainsAny(g.AdvertiseHost, " \t\r\n/\x00") {
		return fieldError("hatchet.acp_gateway.advertise_host", fmt.Sprintf("invalid host %q", g.AdvertiseHost))
	}
	for i, arg := range g.FallbackCommand {
		if (i == 0 && strings.TrimSpace(arg) == "") || strings.ContainsRune(arg, 0) {
			return fieldError("hatchet.acp_gateway.fallback_command", "must not contain empty binary or NUL bytes")
		}
	}
	return nil
}

func validateGatewayHTTPURL(field, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fieldError(field, fmt.Sprintf("must be an absolute http or https URL without userinfo, query, or fragment, got %q", raw))
	}
	return strings.TrimRight(raw, "/"), nil
}

var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// guestReserved are the guest paths the daemon itself gives a machine.
var guestReserved = []string{"/workspace", "/run/worker"}

func (img Image) validate(field string, allowUnsafeEnvFiles bool) error {
	if img.LibDir != "" && !filepath.IsAbs(img.LibDir) {
		return fieldError(field+".lib_dir", "must be absolute")
	}
	for i, m := range img.Mounts {
		f := fmt.Sprintf("%s.mounts[%d]", field, i)
		for _, p := range []string{m.Host, m.Guest} {
			if !filepath.IsAbs(p) || strings.Contains(p, ":") {
				return fieldError(f, fmt.Sprintf("host and guest must be absolute paths without ':', got %q", p))
			}
		}
		g := filepath.Clean(m.Guest)
		for _, r := range guestReserved {
			if g == r || strings.HasPrefix(g, r+"/") || strings.HasPrefix(r, g+"/") {
				return fieldError(f+".guest", fmt.Sprintf("%s overlaps %s, which the daemon gives every machine", m.Guest, r))
			}
		}
	}
	for name := range img.Env {
		if !envNamePattern.MatchString(name) {
			return fieldError(field+".env", fmt.Sprintf("%q is not a variable name", name))
		}
		if _, dup := img.EnvFiles[name]; dup {
			return fieldError(field+".env."+name, "is in env_files too")
		}
	}
	if len(img.EnvFiles) > 0 && !allowUnsafeEnvFiles {
		return fieldError(field+".env_files", "raw host secret injection via env_files is forbidden (use Control Plane Egress + Credential Proxy, or set smolvm.allow_unsafe_env_files=true for unsafe local dev only)")
	}
	for name, path := range img.EnvFiles {
		if !envNamePattern.MatchString(name) {
			return fieldError(field+".env_files", fmt.Sprintf("%q is not a variable name", name))
		}
		if !filepath.IsAbs(path) {
			return fieldError(field+".env_files."+name, "must be an absolute path")
		}
	}
	for i, s := range img.Setup {
		if strings.TrimSpace(s) == "" {
			return fieldError(fmt.Sprintf("%s.setup[%d]", field, i), "must not be empty")
		}
	}
	return nil
}

// Slots is how many jobs run at once on a host of cpus CPUs and
// memTotalGiB memory: run_slots when it is set, else as many smallest
// jobs as fit in the host's CPUs and memory above the reserve, and at
// least one. The host's own figures, not a number written down once,
// so a host that gains or loses CPUs or memory gets its slots at the
// next check-in; what is free now still bounds each job.
func (c Config) Slots(cpus, memTotalGiB float64) int {
	if c.RunSlots > 0 {
		return c.RunSlots
	}
	if !isFiniteNonNeg(cpus) {
		cpus = 0
	}
	if !isFiniteNonNeg(memTotalGiB) {
		memTotalGiB = 0
	}
	n, sized := math.MaxInt, false
	for _, d := range [][2]float64{{cpus - c.ReserveCPU(cpus), c.SmallestJob.CPU}, {memTotalGiB - c.ReserveMemFor(memTotalGiB), c.SmallestJob.MemGiB}} {
		if !isFiniteNonNeg(d[1]) || d[1] <= 0 {
			continue
		}
		sized = true
		ratio := math.Floor(d[0]/d[1] + 1e-9)
		if math.IsNaN(ratio) || ratio < 1 {
			return 1
		}
		if ratio >= float64(math.MaxInt) {
			continue
		}
		n = min(n, int(ratio))
	}
	if !sized || n < 1 {
		return 1
	}
	return n
}

// ReserveMemGiB is the memory reserve a host keeps whatever its size:
// reserve.mem_gib, or 0 when the configuration names none and keeps a
// share instead. See [Config.ReserveMemFor] for the reserve on a host
// of a given size.
func (c Config) ReserveMemGiB() float64 {
	if c.Reserve == nil || c.Reserve.MemGiB == nil {
		return 0
	}
	return max(0, *c.Reserve.MemGiB)
}

// FloorDiskGiB is the fixed disk floor: floor.disk_gib, or 0 when the
// configuration names none and keeps a share instead. See
// [Config.FloorDiskFor] for the floor on a host of a given size.
func (c Config) FloorDiskGiB() float64 {
	if c.Floor == nil || c.Floor.DiskGiB == nil {
		return 0
	}
	return max(0, *c.Floor.DiskGiB)
}

// ReserveCPU is the CPU reserve of a host with cpus CPUs:
// max(reserve.cpu, reserve.cpu_pct% of them).
func (c Config) ReserveCPU(cpus float64) float64 {
	if c.Reserve == nil {
		return 0
	}
	fixed := c.Reserve.CPU
	return proportional(&fixed, c.Reserve.CPUPct, cpus)
}

// ReserveMemFor is the memory reserve of a host with memTotalGiB
// memory: max(reserve.mem_gib, reserve.mem_pct% of it).
func (c Config) ReserveMemFor(memTotalGiB float64) float64 {
	if c.Reserve == nil {
		return 0
	}
	return proportional(c.Reserve.MemGiB, c.Reserve.MemPct, memTotalGiB)
}

// FloorDiskFor is the disk floor of a host whose disk holds
// diskTotalGiB: max(floor.disk_gib, floor.disk_pct% of it).
func (c Config) FloorDiskFor(diskTotalGiB float64) float64 {
	if c.Floor == nil {
		return 0
	}
	return proportional(c.Floor.DiskGiB, c.Floor.DiskPct, diskTotalGiB)
}

func isFiniteNonNeg(x float64) bool {
	return !math.IsNaN(x) && !math.IsInf(x, 0) && x >= 0
}

// proportional is max(fixed, pct% of total), never negative or non-finite.
// A pct of zero keeps no share, so a fixed reserve that names none is
// exactly itself, and a negative or non-finite total is no information.
func proportional(fixed *float64, pct, total float64) float64 {
	f := 0.0
	if fixed != nil && isFiniteNonNeg(*fixed) {
		f = *fixed
	}
	if !isFiniteNonNeg(pct) {
		pct = 0
	}
	if !isFiniteNonNeg(total) {
		total = 0
	}
	share := pct / 100 * total
	if !isFiniteNonNeg(share) {
		share = 0
	}
	return max(0, f, share)
}

// maxDurationSeconds is the largest Duration representable in int64 nanoseconds (~292 years).
const maxDurationSeconds = float64(math.MaxInt64 / 1e9)

// Duration is a length of time in the configuration, as seconds. It
// keeps this package from importing time just to hold a number, and
// reads in JSON as a number of seconds or a Go duration string such as
// "30s".
type Duration struct {
	// Seconds is the length in seconds.
	Seconds float64

	// err is what UnmarshalJSON could not read; normalize reports it
	// against the field the block names it in.
	err error
}

// Nanoseconds is the length in nanoseconds, as time.Duration counts,
// clamped to [math.MinInt64, math.MaxInt64] (0 for NaN).
func (d Duration) Nanoseconds() int64 {
	if math.IsNaN(d.Seconds) {
		return 0
	}
	if d.Seconds >= maxDurationSeconds {
		return math.MaxInt64
	}
	if d.Seconds <= -maxDurationSeconds {
		return math.MinInt64
	}
	return int64(d.Seconds * 1e9)
}

// MarshalJSON writes the length in seconds.
func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatFloat(d.Seconds, 'f', -1, 64)), nil
}

// UnmarshalJSON reads a number of seconds, or a duration string such as
// "30s" or "1m30s".
func (d *Duration) UnmarshalJSON(b []byte) error {
	var secs float64
	if err := json.Unmarshal(b, &secs); err == nil {
		d.Seconds = secs
		return nil
	}
	var s string
	if json.Unmarshal(b, &s) == nil {
		if parsed, err := time.ParseDuration(s); err == nil {
			d.Seconds = parsed.Seconds()
		} else {
			d.err = fmt.Errorf("%q is not a duration such as \"30s\"", s)
		}
	} else {
		d.err = errors.New("must be seconds or a duration string such as \"30s\"")
	}
	return nil
}

// normalize validates the reserve and checks the shares it names.
// mem_gib and the fixed CPU reserve stay required and optional as
// before, so every existing file still parses with the same figures: a
// share is only added where the configuration names one as well.
func (r *Reserve) normalize() error {
	if r == nil {
		return fieldError("reserve.mem_gib", "is required: the memory this host keeps for itself, in GiB, or a share in reserve.mem_pct")
	}
	if r.MemGiB == nil && r.MemPct == 0 {
		return fieldError("reserve.mem_gib", "is required: the memory this host keeps for itself, in GiB, or a share in reserve.mem_pct")
	}
	if (r.MemGiB != nil && !isFiniteNonNeg(*r.MemGiB)) || !isFiniteNonNeg(r.CPU) {
		return fieldError("reserve", "must not be negative")
	}
	if err := percentInRange("reserve.mem_pct", r.MemPct); err != nil {
		return err
	}
	if err := percentInRange("reserve.cpu_pct", r.CPUPct); err != nil {
		return err
	}
	return nil
}

// normalize validates the disk floor and checks its share.
func (f *Floor) normalize() error {
	if f == nil {
		return fieldError("floor.disk_gib", "is required: the disk this host keeps free, in GiB, or a share in floor.disk_pct")
	}
	if f.DiskGiB == nil && f.DiskPct == 0 {
		return fieldError("floor.disk_gib", "is required: the disk this host keeps free, in GiB, or a share in floor.disk_pct")
	}
	if f.DiskGiB != nil && !isFiniteNonNeg(*f.DiskGiB) {
		return fieldError("floor.disk_gib", "must not be negative")
	}
	if err := percentInRange("floor.disk_pct", f.DiskPct); err != nil {
		return err
	}
	return nil
}

func percentInRange(field string, pct float64) error {
	if math.IsNaN(pct) || math.IsInf(pct, 0) || pct < 0 || pct > 100 {
		return fieldError(field, "must be a percentage from 0 to 100")
	}
	return nil
}

// normalize validates the optional pressure block, filling its
// defaults when it is present but partly unset. Absent, it reads as the
// defaults without being created, so nothing changes for a file that
// does not name it.
func (p *Pressure) normalize() error {
	if p == nil {
		return nil
	}
	if p.YieldAfter.err != nil {
		return fieldError("pressure.yield_after", p.YieldAfter.err.Error())
	}
	if err := percentInRange("pressure.high_pct", p.HighPct); err != nil {
		return err
	}
	if p.HighPct == 0 {
		p.HighPct = DefaultPressureHighPct
	}
	if p.RecoveryPct == 0 {
		p.RecoveryPct = p.HighPct / 2
	}
	if err := percentInRange("pressure.recovery_pct", p.RecoveryPct); err != nil {
		return err
	}
	if p.RecoveryPct >= p.HighPct {
		return fieldError("pressure.recovery_pct", fmt.Sprintf("must be below pressure.high_pct (%g): that is the recovery hysteresis", p.HighPct))
	}
	if p.SwapInPagesPerSec == 0 {
		p.SwapInPagesPerSec = DefaultSwapInPagesPerSec
	}
	if !isFiniteNonNeg(p.SwapInPagesPerSec) {
		return fieldError("pressure.swap_in_pages_per_sec", "must not be negative")
	}
	if p.YieldAfter == (Duration{}) {
		p.YieldAfter = DefaultYieldAfter
	}
	if math.IsNaN(p.YieldAfter.Seconds) || math.IsInf(p.YieldAfter.Seconds, 0) || p.YieldAfter.Seconds < minimumYieldAfter.Seconds || p.YieldAfter.Seconds > maxDurationSeconds {
		return fieldError("pressure.yield_after", fmt.Sprintf("must be from %gs to %gs", minimumYieldAfter.Seconds, maxDurationSeconds))
	}
	return nil
}

// normalize validates the optional cgroup block and fills its defaults.
func (g *Cgroup) normalize() error {
	if g == nil {
		return nil
	}
	if g.Slice == "" {
		g.Slice = DefaultCgroupSlice
	} else if strings.Contains(g.Slice, "..") || !slicePattern.MatchString(g.Slice) {
		return fieldError("cgroup.slice", fmt.Sprintf("must be one or more '.slice' names such as %s, got %q", DefaultCgroupSlice, g.Slice))
	}
	if g.CPUWeight == 0 {
		g.CPUWeight = DefaultCPUWeight
	}
	if g.CPUWeight < minCPUWeight || g.CPUWeight > maxCPUWeight {
		return fieldError("cgroup.cpu_weight", fmt.Sprintf("must be from %d to %d", minCPUWeight, maxCPUWeight))
	}
	if g.IOWeight == 0 {
		g.IOWeight = DefaultIOWeight
	}
	if g.IOWeight < minIOWeight || g.IOWeight > maxIOWeight {
		return fieldError("cgroup.io_weight", fmt.Sprintf("must be from %d to %d", minIOWeight, maxIOWeight))
	}
	if g.Nice == 0 {
		g.Nice = DefaultNice
	}
	if g.Nice < -20 || g.Nice > 19 {
		return fieldError("cgroup.nice", "must be from -20 to 19")
	}
	if g.OOMScoreAdjust == 0 {
		g.OOMScoreAdjust = DefaultOOMScoreAdjust
	}
	if g.OOMScoreAdjust < -1000 || g.OOMScoreAdjust > 1000 {
		return fieldError("cgroup.oom_score_adjust", "must be from -1000 to 1000")
	}
	if g.MemoryHighPct == 0 {
		g.MemoryHighPct = DefaultMemoryHighPct
	}
	if err := percentInRange("cgroup.memory_high_pct", g.MemoryHighPct); err != nil {
		return err
	}
	return nil
}

// PressureSettings is the pressure block, or its defaults when the
// configuration names none.
func (c Config) PressureSettings() Pressure {
	if c.Pressure != nil {
		return *c.Pressure
	}
	p := Pressure{}
	_ = p.normalize() // only fills defaults: no error without a file
	return p
}

// CgroupSettings is the cgroup block, or its defaults when the
// configuration names none.
func (c Config) CgroupSettings() Cgroup {
	if c.Cgroup != nil {
		return *c.Cgroup
	}
	g := Cgroup{}
	_ = g.normalize()
	return g
}

// UsageCommand returns the usage command of an agent command, or nil.
func (c Config) UsageCommand(agentCommand string) []string {
	if argv, ok := c.UsageCommands[filepath.Base(agentCommand)]; ok {
		return argv
	}
	return c.UsageCommands["*"]
}

// ErrNoPack reports an image this worker has no pack for.
var ErrNoPack = errors.New("no pack on this worker")

// Pack returns the pack file of an image reference.
func (s Smolvm) Pack(image string) (string, error) {
	if p, ok := s.Packs[image]; ok {
		return p, nil
	}
	if s.PackDir != "" && strings.HasSuffix(image, ".smolmachine") {
		base := filepath.Base(image)
		if base != "." && base != ".." && base != "/" {
			return filepath.Join(s.PackDir, base), nil
		}
	}
	return "", fmt.Errorf("image %q: %w (smolvm.packs and smolvm.pack_dir name none)", image, ErrNoPack)
}

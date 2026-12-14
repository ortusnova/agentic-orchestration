// Package protocol holds the wire types of worker API protocol 1
// (agent-platform/worker-api), as Sortie serves it under
// environment.kind remote, and the paths the daemon uses on each
// data-plane flow.
package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
)

// Version is the worker API protocol this daemon speaks.
const Version = 1

// Versions lists every worker API protocol version this daemon speaks.
var Versions = []int{Version}

// Header names.
const (
	// ProtocolHeader carries the protocol version on every request.
	ProtocolHeader = "X-Sortie-Worker-Protocol"
	// DefaultIdentityHeader names the worker when the configuration
	// names no other header.
	DefaultIdentityHeader = "X-Sortie-Worker-Identity"
	// JobHeader names the job on each CONNECT of the egress forwarder.
	// It is a claim: the egress gate admits by the job token, and logs
	// the claim only beside a refusal, as the job it was meant for.
	JobHeader = "X-Sortie-Job"
	// DispatchIDHeader carries the Sortie dispatch identifier on outbound
	// control-plane ACP gateway reverse tunnels and registrations.
	DispatchIDHeader = "X-Sortie-Dispatch-ID"
	// OrtusDispatchIDHeader, OrtusJobIDHeader, OrtusAttemptHeader, and
	// OrtusSandboxTokenHeader carry acp-gateway sandbox tunnel metadata.
	OrtusDispatchIDHeader   = "X-Ortus-Dispatch-ID"
	OrtusJobIDHeader        = "X-Ortus-Job-ID"
	OrtusAttemptHeader      = "X-Ortus-Attempt"
	OrtusSandboxTokenHeader = "X-Ortus-Sandbox-Token" // #nosec G101 -- HTTP header name, not a credential
)

// Control-plane ACP gateway sandbox endpoints and upgrade protocol.
const (
	// SandboxTunnelProtocol is the HTTP/1.1 Upgrade token for outbound worker
	// sandboxmcp reverse tunnels through Pomerium mTLS.
	SandboxTunnelProtocol = "ortus-sandbox-tunnel/1"
	// SandboxTunnelPath is acp-gateway's outbound reverse tunnel route.
	SandboxTunnelPath = "/v1/sandbox/tunnel"
	// SandboxRegisterPath is acp-gateway's cluster-internal gVisor HTTP
	// registration route (POST to register, DELETE to deregister).
	SandboxRegisterPath = "/v1/sandbox/register"
)

// Routes of the control plane, under its URL.
const (
	CheckInPath = "/api/v1/workers/checkin"
	PollPath    = "/api/v1/workers/poll"
)

// AttemptPath returns the path of an attempt's heartbeat, report or
// resume route; action is "heartbeat", "report" or "resume".
func AttemptPath(job string, attempt int, action string) string {
	return "/api/v1/workers/jobs/" + url.PathEscape(job) + "/attempts/" + strconv.Itoa(attempt) + "/" + action
}

// Free is what the worker has free after its reserve and floor.
type Free struct {
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
}

// Declaration is the check-in body. Every field up to Free is
// required. Used and Unmanaged say what the workbench shows of the
// worker (agent-platform/run-supervision); a control plane that does not
// know them ignores them, as Sortie ignores every unknown member.
type Declaration struct {
	OS       string   `json:"os"`
	Arch     string   `json:"arch"`
	KVM      bool     `json:"kvm"`
	Nested   bool     `json:"nested"`
	Backends []string `json:"backends"`
	RunSlots int      `json:"run_slots"`
	Running  int      `json:"running"`
	Free     Free     `json:"free"`
	// Used is what the running jobs were promised. Free plus Used is
	// what the worker can give jobs.
	Used Free `json:"used"`
	// Unmanaged lists the machines on this host that no Sortie started.
	Unmanaged []Unmanaged `json:"unmanaged"`
	// DeployEnv is the environment the worker serves; a control plane
	// whose workflow names another refuses the check-in. Omitted when the
	// worker names none.
	DeployEnv string `json:"deploy_env,omitempty"`
	// Pressure is the host's live pressure level, such as "ok", "high"
	// or "critical", when the worker measures one (adaptive-resource-
	// allocation).
	Pressure string `json:"pressure,omitempty"`
	// PressureGateOpen says whether the worker takes new work under that
	// pressure: false refuses every job, whatever it needs.
	PressureGateOpen *bool `json:"pressure_gate_open,omitempty"`
	// DeferralReason says why the worker is taking no work now: a
	// [Shortfall.Reason], such as "reserve_mem", or a worker's own.
	DeferralReason string `json:"deferral_reason,omitempty"`
	// GPU says whether the host has a GPU, GPUVRAMGiB how much VRAM it
	// has, and GPUArch its architecture. Omitted when the worker does not
	// report them.
	GPU        *bool   `json:"gpu,omitempty"`
	GPUVRAMGiB float64 `json:"gpu_vram_gib,omitempty"`
	GPUArch    string  `json:"gpu_arch,omitempty"`
}

// HasVRAM reports whether the worker's GPU has at least n GiB of VRAM.
// A host that reports no GPU has none.
func (d Declaration) HasVRAM(n float64) bool {
	if d.GPU == nil || !*d.GPU {
		return false
	}
	if n < 0 || !isFinite(n) || !isFinite(d.GPUVRAMGiB) {
		return false
	}
	return d.GPUVRAMGiB > 0 && d.GPUVRAMGiB >= n
}

// AcceptsWork reports whether the worker's pressure gate, when it reports
// one, is open. A worker that reports no gate accepts work.
func (d Declaration) AcceptsWork() bool {
	return d.PressureGateOpen == nil || *d.PressureGateOpen
}

// Unmanaged is a machine on the worker that no Sortie started: neither
// this daemon for a job nor a Sortie on the host.
type Unmanaged struct {
	Name string `json:"name"`
	// Since is when the machine was created, as smolvm says, or else
	// when the daemon first saw it.
	Since time.Time `json:"since"`
	// State is smolvm's word for it, such as "running"; "" when unknown.
	State string `json:"state,omitempty"`
}

// Beat is the heartbeat body: the step the job reports, as the job last
// wrote it to its step file. Every member is omitted until the job
// reports a step.
type Beat struct {
	Step   string     `json:"step,omitempty"`
	Phase  string     `json:"phase,omitempty"`
	StepAt *time.Time `json:"step_at,omitempty"`
}

// Timings is the check-in answer.
type Timings struct {
	HeartbeatMS int64 `json:"heartbeat_ms"`
	LeaseMS     int64 `json:"lease_ms"`
}

// Requires is what a job needs of a worker (adaptive-resource-allocation).
//
// Its capabilities and its resources are strictly separate. Capabilities
// are hard eligibility predicates: a worker either has them or the job
// never runs there, and neither form says anything about how much CPU,
// memory or disk a job needs. The three resources are independent axes,
// each with its own {min, max} bounds. A flat scalar, the protocol 1
// shape, reads as min == max: a job that asks for exactly one size.
type Requires struct {
	// Capabilities is the legacy capability list: names such as "smolvm"
	// or "nested" the worker must carry.
	Capabilities []string `json:"capabilities"`
	// Predicates are the same kind of test in a structured form. They do
	// not replace Capabilities, and carry no resource size. Nil when the
	// job sets none.
	Predicates *CapabilityPredicates `json:"predicates,omitempty"`
	// CPU, MemGiB and DiskGiB are the axes of the job's machine.
	CPU     AxisBounds `json:"cpu"`
	MemGiB  AxisBounds `json:"mem_gib"`
	DiskGiB AxisBounds `json:"disk_gib"`
}

// Validate reports every reason the requirement is malformed, one
// [Shortfall] per failing axis, or nil when it is well formed.
func (r Requires) Validate() []Shortfall {
	short, _ := r.validationIssues()
	return short
}

func (r Requires) validationIssues() ([]Shortfall, []string) {
	var short []Shortfall
	var reasons []string
	for _, a := range []struct {
		axis   string
		bounds AxisBounds
	}{{AxisCPU, r.CPU}, {AxisMem, r.MemGiB}, {AxisDisk, r.DiskGiB}} {
		if err := a.bounds.Validate(); err != nil {
			short = append(short, Shortfall{
				Reason: ReasonInvalidRequires,
				Axis:   a.axis,
				Need:   finiteOrZero(a.bounds.Min),
				Have:   finiteOrZero(a.bounds.Max),
			})
			reasons = append(reasons, fmt.Sprintf("%s: %s: %s", ReasonInvalidRequires, a.axis, err))
		}
	}
	if r.Predicates != nil {
		if err := r.Predicates.Validate(); err != nil {
			short = append(short, Shortfall{Reason: ReasonInvalidRequires})
			reasons = append(reasons, fmt.Sprintf("%s: predicates: %s", ReasonInvalidRequires, err))
		} else if r.Predicates.Nested != nil && !*r.Predicates.Nested && slices.Contains(r.Capabilities, "nested") {
			short = append(short, Shortfall{Reason: ReasonInvalidRequires})
			reasons = append(reasons, ReasonInvalidRequires+`: predicates.nested=false conflicts with capabilities "nested"`)
		}
	}
	if slices.ContainsFunc(r.Capabilities, func(c string) bool { return strings.TrimSpace(c) == "" }) {
		short = append(short, Shortfall{Reason: ReasonInvalidRequires})
		reasons = append(reasons, ReasonInvalidRequires+": capabilities must not contain blank entries")
	}
	return short, reasons
}

// Grants is the least the job needs on each axis: each axis's min.
func (r Requires) Grants() Term {
	return Term{CPU: r.CPU.Min, MemGiB: r.MemGiB.Min, DiskGiB: r.DiskGiB.Min}
}

// Issue names the issue a job runs.
type Issue struct {
	ID         string `json:"id"`
	Identifier string `json:"identifier"`
	Title      string `json:"title"`
}

// Job is the job of an offer.
type Job struct {
	ID       string   `json:"id"`
	Attempt  int      `json:"attempt"`
	Priority *int     `json:"priority"`
	Issue    Issue    `json:"issue"`
	Requires Requires `json:"requires"`
}

// RunCredential names a placeholder the egress flow replaces. It never
// holds a value.
type RunCredential struct {
	Name        string   `json:"name"`
	Env         string   `json:"env"`
	Placeholder string   `json:"placeholder"`
	Hosts       []string `json:"hosts"`
	Header      string   `json:"header,omitempty"`
}

// Run is the run descriptor: what to start, never a credential.
type Run struct {
	Backend        string            `json:"backend"`
	Image          string            `json:"image"`
	Command        string            `json:"command"`
	Args           []string          `json:"args"`
	Env            map[string]string `json:"env"`
	StallTimeoutMS int               `json:"stall_timeout_ms"`
	SeedPath       string            `json:"seed_path"`
	Credentials    []RunCredential   `json:"credentials"`
	// Egress is the job's egress policy (agent-platform/job-egress-policy),
	// kept as sent so that the daemon checks it strictly; absent, the
	// machine gets no network. See [Egress].
	Egress json.RawMessage `json:"egress,omitempty"`
	// Harness optionally names the execution harness, such as
	// [HarnessAgyACP] or [HarnessACPGateway]. Empty runs Command in the
	// machine, as every job did before.
	Harness string `json:"harness,omitempty"`
	// DispatchID binds this run's control-plane ACP gateway sandbox tunnel or
	// cluster-internal registration to a single dispatch (D1, D2, D4).
	DispatchID string `json:"dispatch_id,omitempty"`
	// SandboxTunnel configures pure-compute sandboxmcp exposure to the
	// control-plane acp-gateway when non-nil (D1, D2, D4). It holds no
	// credentials.
	SandboxTunnel *SandboxTunnel `json:"sandbox_tunnel,omitempty"`
	// Forge is the job's GitHub access as Sortie read it
	// (agent-platform/forge-access): repositories and permissions by
	// owner, never a token. Absent from a Sortie that sends none.
	Forge *Forge `json:"forge,omitempty"`
	// Repositories optionally declares multi-repo sandbox checkouts (primary
	// at /workspace plus sibling repositories at /workspace/.repos/<name> or a
	// validated relative path inside /workspace), with per-repository RO/RW
	// access and optional env binding hints (such as HOMELAB_DIR). Omitted on
	// single-repo runs for 100% backward compatibility.
	Repositories []RunRepository `json:"repositories,omitempty"`
	// WIPExclude optionally lists additional path or glob patterns (beyond
	// .git/, .sortie/, binaries, and standard build artifacts) to exclude
	// from pre-teardown uncommitted WIP patch capture.
	WIPExclude []string `json:"wip_exclude,omitempty"`
}

// SandboxTunnelMode values select how worker-daemon exposes per-job
// sandboxmcp to the control-plane acp-gateway.
const (
	// SandboxTunnelModeTunnel opens an outbound Pomerium downstream_mtls
	// reverse tunnel (Upgrade: ortus-sandbox-tunnel/1) with zero inbound
	// host ports on external compute workers.
	SandboxTunnelModeTunnel = "tunnel"
	// SandboxTunnelModeHTTP registers a cluster-internal gVisor sandboxmcp
	// HTTP endpoint via POST/DELETE /v1/sandbox/register.
	SandboxTunnelModeHTTP = "http"
)

// SandboxTunnel carries offer/run parameters for pure-compute control-plane
// ACP gateway execution. It never holds credentials.
type SandboxTunnel struct {
	// Mode is [SandboxTunnelModeTunnel] (default) or [SandboxTunnelModeHTTP].
	Mode string `json:"mode,omitempty"`
	// DispatchID optionally overrides Run.DispatchID for this sandbox exposure.
	DispatchID string `json:"dispatch_id,omitempty"`
	// Flow optionally selects which offer flow carries the acp-gateway URL and
	// bearer token (defaults to sandbox, sandbox-tunnel, or acp).
	Flow string `json:"flow,omitempty"`
	// RegisterURL optionally overrides the /v1/sandbox/register URL when Mode
	// is [SandboxTunnelModeHTTP].
	RegisterURL string `json:"register_url,omitempty"`
	// EndpointURL optionally sets the cluster-internal http:// URL registered
	// with acp-gateway in [SandboxTunnelModeHTTP]. When empty, the daemon
	// derives it from its cluster-internal sandboxmcp listener and
	// AdvertiseHost.
	EndpointURL string `json:"endpoint_url,omitempty"`
	// ListenAddr optionally sets the bind address for cluster-internal
	// [SandboxTunnelModeHTTP] (e.g. "<pod-ip>:0" or "0.0.0.0:0"). Ignored in
	// [SandboxTunnelModeTunnel], which opens zero inbound listeners.
	ListenAddr string `json:"listen_addr,omitempty"`
	// AdvertiseHost optionally sets the cluster-internal IP or DNS hostname
	// placed in endpoint_url when ListenAddr binds an ephemeral port.
	AdvertiseHost string `json:"advertise_host,omitempty"`
	// ForwardMCP enables sandbox_token-authenticated Sortie mcp flow
	// forwarding over the reverse tunnel alongside /mcp.
	ForwardMCP bool `json:"forward_mcp,omitempty"`
	// TTLSeconds optionally overrides the registration lease TTL in
	// [SandboxTunnelModeHTTP].
	TTLSeconds int64 `json:"ttl_seconds,omitempty"`
}

// Forge is run.forge: where Sortie read the job's GitHub access, and the
// access grouped by owner, since a GitHub token reaches one owner.
type Forge struct {
	Source ForgeSource  `json:"source"`
	Owners []ForgeOwner `json:"owners"`
}

// ForgeSource names where Sortie read the declaration. Declared is false
// when the commit holds no file and the job has the default access.
type ForgeSource struct {
	Repository string `json:"repository"`
	Branch     string `json:"branch"`
	Commit     string `json:"commit"`
	File       string `json:"file"`
	Declared   bool   `json:"declared"`
}

// ForgeOwner is the access granted on one owner's repositories, and
// Permissions what that owner's one token carries.
type ForgeOwner struct {
	Owner        string            `json:"owner"`
	Repositories []ForgeRepository `json:"repositories"`
	Permissions  map[string]string `json:"permissions"`
}

// ForgeRepository is one granted repository, owner/name, and its
// permissions.
type ForgeRepository struct {
	Repository  string            `json:"repository"`
	Permissions map[string]string `json:"permissions"`
}

// Egress is run.egress: the policies whose hosts the job's machine
// reaches directly, apart so that each host's source is known, and the
// hosts that stay on the egress flow.
type Egress struct {
	Source          *EgressSource `json:"source,omitempty"`
	Harness         *EgressPolicy `json:"harness,omitempty"`
	Repository      *EgressPolicy `json:"repository,omitempty"`
	CredentialHosts []string      `json:"credential_hosts,omitempty"`
}

// EgressSource names where Sortie read the repository's policy: the
// repository's name, its base branch, the commit read and the file.
type EgressSource struct {
	Repository string `json:"repository"`
	Branch     string `json:"branch"`
	Commit     string `json:"commit"`
	File       string `json:"file"`
}

// EgressPolicy is one policy in the format of .sortie/egress.yaml. An
// offer carries it without its version, its lists empty, never null.
type EgressPolicy struct {
	// Version, when sent, is 1.
	Version *int            `json:"version,omitempty"`
	Hosts   []EgressHost    `json:"hosts"`
	UDP     []EgressUDP     `json:"udp"`
	Private []EgressPrivate `json:"private"`
}

// EgressHost is a host the machine reaches by name: a DNS name, or
// *. and a domain.
type EgressHost struct {
	Host   string `json:"host"`
	Reason string `json:"reason"`
}

// EgressUDP is UDP to a CIDR on a port or a range of ports.
type EgressUDP struct {
	CIDR   string     `json:"cidr"`
	Port   EgressPort `json:"port"`
	Reason string     `json:"reason"`
}

// EgressPrivate is a private range the machine reaches.
type EgressPrivate struct {
	CIDR   string `json:"cidr"`
	Reason string `json:"reason"`
}

// EgressPort is a UDP port, N, or a range, N-M. An offer carries it as
// a string, such as "123" or "5000-5010"; a number is read too.
type EgressPort string

// UnmarshalJSON reads a number or a string.
func (p *EgressPort) UnmarshalJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return err
	}
	switch v := v.(type) {
	case json.Number:
		*p = EgressPort(v.String())
	case string:
		*p = EgressPort(v)
	default:
		return fmt.Errorf("port %s is neither a number nor a string", b)
	}
	return nil
}

// FlowAccess is where a job reaches one flow, and the job token that
// admits it.
type FlowAccess struct {
	URL   string       `json:"url"`
	Token secret.Token `json:"token"`
}

// Lease is when an offer's lease ends unless renewed.
type Lease struct {
	Expires time.Time `json:"expires"`
}

// Offer is a poll's answer.
type Offer struct {
	Job   Job                   `json:"job"`
	Lease Lease                 `json:"lease"`
	Run   Run                   `json:"run"`
	Flows map[string]FlowAccess `json:"flows"`
}

// Flow names.
const (
	FlowStdio   = "stdio"
	FlowEgress  = "egress"
	FlowMCP     = "mcp"
	FlowBundles = "bundles"
	FlowUsage   = "usage"
	// FlowLLM is the optional OpenAI-compatible control-plane LLM gateway flow.
	// Workflows that omit it retain legacy egress/credential behavior unchanged.
	FlowLLM = "llm"
	// FlowSandbox, FlowSandboxTunnel, and FlowACP are optional control-plane
	// ACP gateway flows admitted for outbound sandboxmcp reverse tunnels and
	// cluster-internal sandbox registrations.
	FlowSandbox       = "sandbox"
	FlowSandboxTunnel = "sandbox-tunnel"
	FlowACP           = "acp"
)

// Flows lists every required flow an offer carries.
var Flows = []string{FlowStdio, FlowEgress, FlowMCP, FlowBundles, FlowUsage}

// Report outcomes and machine states.
const (
	OutcomeSucceeded = "succeeded"
	OutcomeFailed    = "failed"

	MachineRunning = "running"
	MachineStopped = "stopped"
	MachineDeleted = "deleted"
)

// Harness names an execution harness a run may opt into. The empty name is
// the in-VM harness: run.command in the job's machine.
const (
	// HarnessAgyACP identifies legacy host-side agy-acp offers, now refused
	// fail-closed by worker-daemon in favor of centralized acp-gateway.
	HarnessAgyACP = "agy-acp"
	// HarnessACPGateway runs the worker in pure-compute sandboxmcp tunnel
	// mode while centralized control-plane acp-gateway runs agy acp
	// (control-plane-acp-gateway, design D1/D2/D4).
	HarnessACPGateway = "acp-gateway"
	// HarnessSandboxTunnel is an alias for [HarnessACPGateway].
	HarnessSandboxTunnel = "sandbox-tunnel"
	// HarnessOpencode is the gateway-backed opencode harness, the
	// fallback: run.command in the job's machine.
	HarnessOpencode = "opencode"
)

// Why the control-plane ACP gateway harness stopped before the job's work was
// done, in the report's stop cause. Both signals fall back cleanly to the
// gateway-backed opencode harness in the same sandboxed machine.
const (
	// StopQuotaExceeded is an Antigravity subscription quota or rate-limit
	// failure (429, RESOURCE_EXHAUSTED).
	StopQuotaExceeded = "quota_exceeded"
	// StopAuthRequired is an Antigravity authentication failure: centralized
	// acp-gateway Antigravity credentials are missing or expired.
	StopAuthRequired = "auth_required"
)

// Report is the report body. Every member past Machine is optional: a
// control plane that does not know it ignores it, as Sortie ignores
// every unknown member, so the report stays protocol 1 compatible.
type Report struct {
	Outcome string `json:"outcome"`
	Reason  string `json:"reason"`
	Machine string `json:"machine"`
	// Allocated is what the attempt was granted per axis
	// (adaptive-resource-allocation). Omitted when the worker measured
	// none.
	Allocated *Term `json:"allocated,omitempty"`
	// Peak is the highest the attempt used per axis, nil when the worker
	// measured none.
	Peak *Peak `json:"peak,omitempty"`
	// Yielded says the attempt stopped early to give its share back.
	Yielded bool `json:"yielded,omitempty"`
	// YieldReason says why it yielded: "pressure", a [Shortfall.Reason],
	// or a worker's own.
	YieldReason string `json:"yield_reason,omitempty"`
	// ResumeSnapshotRef names where the worker kept what the attempt
	// needs to resume it.
	ResumeSnapshotRef string `json:"resume_snapshot_ref,omitempty"`
	// StopCause says why an opt-in harness stopped before the job's work
	// was done, such as [StopQuotaExceeded]: the attempt can be taken
	// again with the fallback harness. Omitted otherwise.
	StopCause string `json:"stop_cause,omitempty"`
	// FallbackHarness names the harness that carried the attempt after
	// StopCause, so the work it did is not mistaken for the named
	// harness's.
	FallbackHarness string `json:"fallback_harness,omitempty"`
	// Workspace holds the final pre-teardown /workspace state snapshot when
	// probed. Omitted when not probed; older control planes ignore it.
	Workspace *WorkspaceState `json:"workspace,omitempty"`
	// WIP holds pre-teardown uncommitted WIP patch capture and upload
	// metadata when WIP preservation ran. Omitted when no WIP preservation
	// was needed (clean working tree or clean normal completion).
	WIP *WIPSummary `json:"wip,omitempty"`
}

// WorkspaceState is a lightweight, bounded snapshot of /workspace inside the
// job's machine, returned in answer to a sortie-stdio/3 workspace probe
// (W -> P frame) and summarized before teardown.
type WorkspaceState struct {
	// Branch is the job's issue branch name, when known.
	Branch string `json:"branch,omitempty"`
	// HeadSHA is the current commit SHA of the workspace HEAD, when known.
	HeadSHA string `json:"head_sha,omitempty"`
	// CommitsAhead is the number of commits reachable from HEAD beyond the
	// seed tip.
	CommitsAhead int `json:"commits_ahead"`
	// RecentCommits holds bounded commit subjects for commits ahead of the
	// seed tip (newest first, at most MaxWorkspaceProbeCommits).
	RecentCommits []string `json:"recent_commits,omitempty"`
	// DirtyFiles holds bounded paths of modified, staged, or deleted tracked
	// files in /workspace (excluding .git/ and .sortie/, at most
	// MaxWorkspaceProbeFiles).
	DirtyFiles []string `json:"dirty_files,omitempty"`
	// DirtyCount is the total number of dirty tracked files observed before
	// bounding DirtyFiles.
	DirtyCount int `json:"dirty_count"`
	// UntrackedFiles holds bounded paths of untracked non-ignored files in
	// /workspace (excluding .git/ and .sortie/, at most
	// MaxWorkspaceProbeFiles).
	UntrackedFiles []string `json:"untracked_files,omitempty"`
	// UntrackedCount is the total number of untracked files observed before
	// bounding UntrackedFiles.
	UntrackedCount int `json:"untracked_count"`
	// HasPR reports whether .sortie/pr.json exists and is a regular file.
	HasPR bool `json:"has_pr"`
	// HasCriteria reports whether .sortie/criteria.json exists and is a
	// regular file.
	HasCriteria bool `json:"has_criteria"`
	// HasStatus reports whether .sortie/status exists and is a regular file.
	HasStatus bool `json:"has_status"`
	// ProbeError records a non-fatal error when probing /workspace failed
	// partially or completely; empty on a clean probe.
	ProbeError string `json:"probe_error,omitempty"`
}

// HasUncommittedWork reports whether /workspace contains any dirty tracked or
// untracked files (excluding .git/ and .sortie/).
func (w WorkspaceState) HasUncommittedWork() bool {
	return w.DirtyCount > 0 || w.UntrackedCount > 0 || len(w.DirtyFiles) > 0 || len(w.UntrackedFiles) > 0
}

// WIPSummary describes a pre-teardown uncommitted WIP patch capture and upload.
type WIPSummary struct {
	// Captured reports whether a non-empty WIP patch was captured.
	Captured bool `json:"captured"`
	// Uploaded reports whether the WIP patch was accepted by the control
	// plane in the result upload.
	Uploaded bool `json:"uploaded"`
	// Bytes is the byte size of the captured WIP patch.
	Bytes int `json:"bytes,omitempty"`
	// FilesIncluded is the number of files represented in the captured WIP
	// patch.
	FilesIncluded int `json:"files_included,omitempty"`
	// Truncated reports whether the WIP patch hit MaxWIPPatchFile and omitted
	// one or more files cleanly at file diff boundaries.
	Truncated bool `json:"truncated,omitempty"`
	// ExcludedCount is the number of dirty/untracked files excluded from the
	// WIP patch (binaries, build artifacts, or configured exclusions).
	ExcludedCount int `json:"excluded_count,omitempty"`
	// ExcludedFiles holds a bounded sample of excluded file paths.
	ExcludedFiles []string `json:"excluded_files,omitempty"`
	// TruncatedFiles holds a bounded list of file paths omitted because
	// including them would have exceeded MaxWIPPatchFile.
	TruncatedFiles []string `json:"truncated_files,omitempty"`
	// FallbackReason records why Uploaded is false when Captured is true
	// (for example, "control_plane_rejected_wip_patch").
	FallbackReason string `json:"fallback_reason,omitempty"`
	// Error records a non-fatal capture failure when WIP preservation was
	// attempted on a dirty workspace.
	Error string `json:"error,omitempty"`
}

// Peak is the highest use of each axis an attempt made.
type Peak struct {
	CPUPeak     float64 `json:"cpu_peak"`
	MemPeakGiB  float64 `json:"mem_peak_gib"`
	DiskPeakGiB float64 `json:"disk_peak_gib"`
}

// ErrorBody is the control plane's error answer.
type ErrorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Supported []int `json:"supported,omitempty"`
}

// AttemptSuffix is the path, under a flow's URL, that names one
// attempt: the stdio stream, the usage report, and the root of the MCP
// endpoint use it.
func AttemptSuffix(job string, attempt int) string {
	return "/jobs/" + url.PathEscape(job) + "/attempts/" + strconv.Itoa(attempt)
}

// ResultPath is where, on the bundles flow, the daemon uploads the
// bundle of the run's commits.
func ResultPath(job string, attempt int) string {
	return AttemptSuffix(job, attempt) + "/result"
}

// SeedPath is where, on the bundles flow, the workspace seed of an
// attempt is fetched, when the run descriptor names no seed_path.
func SeedPath(job string, attempt int) string {
	return AttemptSuffix(job, attempt) + "/seed"
}

// RepoSeedPath is where, on the bundles flow, a sibling repository's seed
// bundle is fetched when its [RunRepository] names no seed_path:
// /jobs/{job}/attempts/{attempt}/repos/{owner}/{name}/seed.
func RepoSeedPath(job string, attempt int, repo string) string {
	owner, name, ok := strings.Cut(repo, "/")
	if ok && owner != "" && name != "" {
		return AttemptSuffix(job, attempt) + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name) + "/seed"
	}
	return AttemptSuffix(job, attempt) + "/repos/" + url.PathEscape(repo) + "/seed"
}

// Result parts and their limit.
const (
	// ResultBundlePart holds the bundle of the issue branch.
	ResultBundlePart = "bundle"
	// ResultPRPart holds the agent's .sortie/pr.json.
	ResultPRPart = "pr"
	// MaxPRFile bounds the pr part.
	MaxPRFile = 64 << 10
	// ResultStatusPart holds the agent's .sortie/status.
	ResultStatusPart = "status"
	// MaxStatusFile bounds the status part.
	MaxStatusFile = 4 << 10
	// ResultCriteriaPart holds a criteria review's .sortie/criteria.json,
	// its verdict on each acceptance criterion.
	ResultCriteriaPart = "criteria"
	// MaxCriteriaFile bounds the criteria part.
	MaxCriteriaFile = 64 << 10
	// ResultWIPPatchPart holds a bounded git-apply-compatible unified diff
	// of uncommitted modified and untracked workspace edits captured before
	// machine teardown.
	ResultWIPPatchPart = "wip_patch"
	// MaxWIPPatchFile bounds the wip_patch part (2 MiB).
	MaxWIPPatchFile = 2 << 20
	// MaxWorkspaceProbeFiles bounds DirtyFiles and UntrackedFiles in a
	// WorkspaceState probe response.
	MaxWorkspaceProbeFiles = 64
	// MaxWorkspaceProbeCommits bounds RecentCommits in a WorkspaceState probe
	// response.
	MaxWorkspaceProbeCommits = 16
	// MaxWorkspaceProbeSubjectLen bounds each commit subject in
	// RecentCommits.
	MaxWorkspaceProbeSubjectLen = 200
	// LabelWorker is the default machine label key naming the worker whose
	// daemon created a sandbox machine.
	LabelWorker = "worker-daemon.worker"
)

// Usage is the body the daemon posts on the usage flow: the attempt's
// token totals so far. Measured false says spend occurred and its
// amount is unknown; the counts are then zero and mean nothing.
type Usage struct {
	InputTokens      int64  `json:"input_tokens"`
	OutputTokens     int64  `json:"output_tokens"`
	CacheReadTokens  int64  `json:"cache_read_tokens"`
	CacheWriteTokens int64  `json:"cache_write_tokens"`
	Model            string `json:"model"`
	Measured         bool   `json:"measured"`
}

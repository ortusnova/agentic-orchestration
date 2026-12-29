// Package machine runs a job's machine: create it with its shared
// directory and forwarders, run commands in it, and stop and delete it.
package machine

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"path"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// Guest paths every backend provides.
const (
	// GuestWorkspace is the agent's working tree.
	GuestWorkspace = "/workspace"
	// GuestShare is the job's shared directory: the workspace seed in,
	// the exported bundle out. No token is ever written there.
	GuestShare = "/run/worker"
)

// Forward joins a guest loopback port to a host Unix socket the daemon
// serves. Without a [Network], it is the machine's only way off the
// guest.
type Forward struct {
	Name       string
	HostSocket string
	GuestPort  int
}

// Cgroup configures the Linux cgroup v2 back-seat slice and scheduling
// priority for sandboxes (design D3). On non-Linux hosts or hosts lacking
// cgroup v2 delegation, sandbox launch degrades gracefully with a warning.
type Cgroup struct {
	// Slice is the cgroup v2 slice, relative to /sys/fs/cgroup.
	// Default: "ortus-sandboxes.slice".
	Slice string
	// CPUWeight is cpu.weight (1..10000). Default: 15.
	CPUWeight int
	// IOWeight is io.weight (1..10000). Default: 15.
	IOWeight int
	// Nice is the task niceness (-20..19). Default: 10.
	Nice int
	// OOMScoreAdjust is /proc/<pid>/oom_score_adj (-1000..1000). Default: 500.
	OOMScoreAdjust int
	// MemoryHighPct is the soft memory.high limit as a percentage of host
	// memory, set below the host swap threshold. Default: 90.
	MemoryHighPct float64
	// MemTotalBytes is the host's total memory in bytes, used to compute
	// memory.high from MemoryHighPct. When zero, the Linux launcher reads
	// MemTotal from /proc/meminfo.
	MemTotalBytes uint64
}

// DefaultCgroup returns the default back-seat cgroup v2 slice settings.
func DefaultCgroup() Cgroup {
	return Cgroup{
		Slice:          "ortus-sandboxes.slice",
		CPUWeight:      15,
		IOWeight:       15,
		Nice:           10,
		OOMScoreAdjust: 500,
		MemoryHighPct:  90,
	}
}

func (c Cgroup) normalized() Cgroup {
	def := DefaultCgroup()
	if c.Slice == "" {
		c.Slice = def.Slice
	}
	if c.CPUWeight <= 0 {
		c.CPUWeight = def.CPUWeight
	}
	if c.IOWeight <= 0 {
		c.IOWeight = def.IOWeight
	}
	if c.Nice == 0 {
		c.Nice = def.Nice
	}
	if c.OOMScoreAdjust == 0 {
		c.OOMScoreAdjust = def.OOMScoreAdjust
	}
	if c.MemoryHighPct <= 0 {
		c.MemoryHighPct = def.MemoryHighPct
	}
	return c
}

// Spec describes a machine.
type Spec struct {
	Name string
	// Pack is the pack file the machine is created from.
	Pack string
	// User is the user commands run as; "" keeps the pack's.
	User    string
	CPUs    int
	MemMiB  int
	DiskGiB int
	Labels  map[string]string
	// Share is the host directory mounted at [GuestShare].
	Share    string
	Forwards []Forward
	// Nested gives the machine nested virtualization, for a job that
	// requires the nested capability.
	Nested bool
	// Mounts are the image's host folders (config smolvm.images).
	Mounts []Mount
	// RepoMounts are declarative sibling repository mounts inside
	// [GuestWorkspace]. Backends validate every mount strictly inside
	// /workspace before machine start and clean them up on Delete.
	RepoMounts []RepoMount
	// HostEnv holds KEY=VALUE entries for every backend command on this
	// machine, such as SMOLVM_LIB_DIR for an image's guest kernel.
	HostEnv []string
	// Network, when not nil, gives the machine a network that reaches
	// only what it allows; nil gives it none.
	Network *Network
	// Cgroup, when not nil, overrides the backend's cgroup v2 back-seat
	// slice settings for this machine.
	Cgroup *Cgroup
}

// ResourceStats reports a machine's live and peak CPU, memory, and disk usage.
type ResourceStats struct {
	// RSSBytes is the machine's live resident memory in bytes (cgroup memory.current).
	RSSBytes uint64
	// PeakMemBytes is the machine's peak memory in bytes (cgroup memory.peak).
	PeakMemBytes uint64
	// CPUUsage is the machine's live CPU usage in CPUs (cores).
	CPUUsage float64
	// CPUPeak is the peak CPU usage in CPUs observed for the machine.
	CPUPeak float64
	// CPUUsageTotal is cumulative CPU time consumed by the machine.
	CPUUsageTotal time.Duration
	// DiskBytes is the machine's live disk usage in bytes.
	DiskBytes uint64
	// PeakDiskBytes is the machine's peak disk usage in bytes.
	PeakDiskBytes uint64
}

// ResourceMeter is implemented by machines that can report live RSS, peak
// memory (memory.peak), CPU usage, and disk usage.
type ResourceMeter interface {
	ResourceStats(ctx context.Context) (ResourceStats, error)
}

// Network is a machine's egress allowlist (designs D8 and D15): smolvm's
// virtio-net stack with private ranges blocked, reaching only these.
type Network struct {
	// Hosts are DNS names, or *. and a domain, matched by name when
	// the guest resolves them.
	Hosts []string
	// UDP entries are cidr:port or cidr:N-M.
	UDP []string
	// Private entries are private CIDRs the machine still reaches.
	Private []string
	// Deny are the CIDRs the machine is refused, checked before
	// anything is allowed: the private ranges less Private (design D15).
	Deny []string
}

// EgressEventer is a machine whose egress refusals can be read, as
// smolvm records them.
type EgressEventer interface {
	// EgressEvents returns the machine's egress events as the backend
	// prints them, in JSON.
	EgressEvents(ctx context.Context) ([]byte, error)
}

// Mount is a host folder shared with the machine.
type Mount struct {
	Host     string
	Guest    string
	ReadOnly bool
	// CopyOnWrite mounts Host strictly read-only at the hypervisor/virtiofs
	// layer and overlays a writable guest-local upperdir at Guest (O(1) mount
	// for multi-GiB trees on Tier 2 client-local smolvm workers; never mutates
	// Host). Ignored when ReadOnly is true.
	CopyOnWrite bool
}

// RepoMount declares one sibling repository mounted strictly inside
// [GuestWorkspace] (for example "/workspace/.repos/homelab").
type RepoMount struct {
	// Name is the short repository name (e.g. "homelab").
	Name string
	// Repo is the declared repository identifier (e.g. "ortusnova/homelab").
	Repo string
	// RelPath is the validated relative path inside GuestWorkspace (e.g. ".repos/homelab").
	RelPath string
	// GuestPath is the absolute path inside the guest, strictly inside
	// GuestWorkspace (e.g. "/workspace/.repos/homelab").
	GuestPath string
	// HostPath optionally names a host directory bind-mounted into the guest
	// (used by smolvm when host-staged; empty when seeded in-guest from share).
	HostPath string
	// ReadOnly enforces read-only guest access when true.
	ReadOnly bool
}

// ResolvedGuestPath returns the normalized absolute guest path for rm,
// deriving it from [GuestWorkspace] and RelPath when GuestPath is empty.
func (rm RepoMount) ResolvedGuestPath() string {
	if rm.GuestPath != "" {
		return path.Clean(rm.GuestPath)
	}
	if rm.RelPath != "" {
		return GuestWorkspace + "/" + path.Clean(rm.RelPath)
	}
	return ""
}

// ValidateRepoMounts checks that every RepoMount stays strictly inside
// [GuestWorkspace], rejects ".." traversal, reserved control paths (.git,
// .ao), forbidden characters (':', '\', NUL), and duplicate or overlapping
// mounts fail-closed.
func ValidateRepoMounts(mounts []RepoMount) error {
	if len(mounts) == 0 {
		return nil
	}
	seen := make(map[string]int, len(mounts))
	for i, rm := range mounts {
		raw := rm.GuestPath
		if raw == "" && rm.RelPath != "" {
			raw = GuestWorkspace + "/" + rm.RelPath
		}
		if raw == "" {
			return fmt.Errorf("repo_mounts[%d]: mount path is required", i)
		}
		if strings.ContainsRune(raw, 0) || strings.ContainsAny(raw, "\r\n:\\") {
			return fmt.Errorf("repo_mounts[%d]: mount path %q contains forbidden characters", i, raw)
		}
		if strings.TrimSpace(raw) != raw {
			return fmt.Errorf("repo_mounts[%d]: mount path %q must not have leading or trailing whitespace", i, raw)
		}
		for seg := range strings.SplitSeq(raw, "/") {
			if seg == ".." {
				return fmt.Errorf("repo_mounts[%d]: mount path %q contains traversal '..' escaping %s", i, raw, GuestWorkspace)
			}
		}
		rel, ok := strings.CutPrefix(raw, GuestWorkspace+"/")
		if !ok {
			return fmt.Errorf("repo_mounts[%d]: mount path %q must be strictly inside %s", i, raw, GuestWorkspace)
		}
		clean := path.Clean(rel)
		if clean == "" || clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
			return fmt.Errorf("repo_mounts[%d]: mount path %q escapes %s", i, raw, GuestWorkspace)
		}
		if clean == ".git" || strings.HasPrefix(clean, ".git/") || clean == ".ao" || strings.HasPrefix(clean, ".ao/") {
			return fmt.Errorf("repo_mounts[%d]: mount path %q targets reserved workspace control path", i, raw)
		}
		if rm.RelPath != "" {
			if strings.ContainsRune(rm.RelPath, 0) || strings.ContainsAny(rm.RelPath, "\r\n:\\") {
				return fmt.Errorf("repo_mounts[%d]: rel_path %q contains forbidden characters", i, rm.RelPath)
			}
			for seg := range strings.SplitSeq(rm.RelPath, "/") {
				if seg == ".." {
					return fmt.Errorf("repo_mounts[%d]: rel_path %q contains traversal '..'", i, rm.RelPath)
				}
			}
			if path.Clean(rm.RelPath) != clean {
				return fmt.Errorf("repo_mounts[%d]: rel_path %q does not match guest_path %q", i, rm.RelPath, raw)
			}
		}
		if rm.HostPath != "" && (strings.ContainsRune(rm.HostPath, 0) || strings.ContainsAny(rm.HostPath, "\r\n:")) {
			return fmt.Errorf("repo_mounts[%d]: host_path %q contains forbidden characters", i, rm.HostPath)
		}
		if prev, dup := seen[clean]; dup {
			return fmt.Errorf("repo_mounts[%d]: duplicate mount %q (already declared at index %d)", i, clean, prev)
		}
		for existing, prev := range seen {
			if strings.HasPrefix(clean, existing+"/") || strings.HasPrefix(existing, clean+"/") {
				return fmt.Errorf("repo_mounts[%d]: mount %q overlaps %q at index %d", i, clean, existing, prev)
			}
		}
		seen[clean] = i
	}
	return nil
}

// Exec is one command in the machine.
type Exec struct {
	Argv []string
	// Env holds KEY=VALUE entries for the command.
	Env     []string
	Workdir string
	// Stdin, when not nil, is copied to the command's standard input,
	// which closes at its end.
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
}

// Backend creates machines.
type Backend interface {
	// Name is the run.backend value the backend serves.
	Name() string
	// Available reports whether the backend can run machines here.
	Available(ctx context.Context) error
	// Create creates and starts a machine with its forwarders up.
	Create(ctx context.Context, spec Spec) (Machine, error)
}

// Machine is one running machine.
type Machine interface {
	Name() string
	// Exec runs a command and returns its exit status. Cancelling ctx
	// ends the command.
	Exec(ctx context.Context, e Exec) (int, error)
	// GuestAddr is the host:port, inside the guest, of a forward.
	GuestAddr(forward string) string
	// Stop stops the machine; its disk stays.
	Stop(ctx context.Context) error
	// Delete deletes the machine and its disk.
	Delete(ctx context.Context) error
}

// Labels that say who started a machine.
const (
	// LabelJob is on every machine the daemon creates for a job.
	LabelJob = "worker-daemon.job"
	// LabelWorker names the worker whose daemon created the machine.
	LabelWorker = protocol.LabelWorker
	// LabelWorkerManaged is on every machine created by an AO smolvm
	// environment on its host.
	LabelWorkerManaged = "ao.managed"
)

// Listed is one machine a backend has on this host, whoever made it.
type Listed struct {
	Name   string
	Labels map[string]string
	// Created is when it was created; zero when the backend does not say.
	Created time.Time
	State   string
}

// Unmanaged reports whether no worker started the machine: it carries
// neither the daemon's job label nor the AO managed label.
func (l Listed) Unmanaged() bool {
	_, job := l.Labels[LabelJob]
	_, managed := l.Labels[LabelWorkerManaged]
	return !job && !managed
}

// Reopener is a backend that takes again a machine it created before,
// as a daemon that restarts takes its jobs' machines: spec is the spec
// the machine was created with. It returns nil when the machine is gone.
type Reopener interface {
	Reopen(ctx context.Context, spec Spec) (Machine, error)
}

// Lister is a backend that lists every machine on its host.
type Lister interface {
	List(ctx context.Context) ([]Listed, error)
}

// StartStdin gives cmd a standard input fed from r by a goroutine that
// the command's end does not wait for: a stream such as the stdio flow
// stays open after the agent exits, and the caller closes r then.
func StartStdin(cmd *exec.Cmd, r io.Reader) error {
	if r == nil {
		return nil
	}
	w, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	go func() {
		_, _ = io.Copy(w, r)
		_ = w.Close()
	}()
	return nil
}

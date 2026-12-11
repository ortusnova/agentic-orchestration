package daemon

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// A job's forwarder sockets fit a unix socket path whatever the job's ID:
// a plan story is named <change>--<story>, and the daemon's state
// directory sits deep in the operator's home.
func TestJobDirKeepsEverySocketPathBindable(t *testing.T) {
	t.Parallel()
	state := "/home/brian/.local/share/ortus-nova/dev/worker"
	d := &Daemon{cfg: config.Config{StateDir: state}}
	long := "repo-declared-egress--kit-credential-egress-rework"

	dir := d.JobDir(long, 2)
	for _, sock := range []string{"egress.sock", "mcp.sock"} {
		if p := filepath.Join(dir, sock); len(p) > maxSocketPath {
			t.Errorf("%s is %d bytes, more than a unix socket path holds (%d)", p, len(p), maxSocketPath)
		}
	}
	if !strings.HasPrefix(filepath.Base(dir), "repo-declared-egress") || !strings.HasSuffix(dir, "-2") {
		t.Errorf("JobDir = %s, want a prefix of the ID and the attempt", dir)
	}
	if d.JobDir(long, 2) != dir {
		t.Error("JobDir is not the same for the same job and attempt")
	}
	if other := d.JobDir(long+"-b", 2); other == dir {
		t.Errorf("two jobs share the directory %s", dir)
	}
	if got := d.JobDir("ONS-7", 1); got != filepath.Join(state, "jobs", "ONS-7-1") {
		t.Errorf("a short ID's directory = %s, want it unchanged", got)
	}

}

// A machine's name never has consecutive hyphens, which smolvm refuses,
// and stays within a DNS label; a short job's name is as before.
func TestMachineNameIsOneSmolvmTakes(t *testing.T) {
	t.Parallel()
	d := &Daemon{cfg: config.Config{MachinePrefix: "wd-"}}
	long := "repo-declared-egress--kit-credential-egress-rework"
	name := d.MachineName(long, 2)
	if strings.Contains(name, "--") || len(name) > maxMachineName {
		t.Errorf("MachineName = %s (%d bytes), want no consecutive hyphens and at most %d bytes", name, len(name), maxMachineName)
	}
	if !strings.HasPrefix(name, "wd-repo-declared-egress-kit") || !strings.HasSuffix(name, "-2") || name != d.MachineName(long, 2) {
		t.Errorf("MachineName = %s, want a stable name from the prefix, the job and the attempt", name)
	}
	if d.MachineName("repo-declared-egress-kit-credential-egress-rework", 2) == name {
		t.Error("two jobs whose names differ only in a hyphen share a machine name")
	}
	if got := d.MachineName("ONS-7", 1); got != "wd-ONS-7-1" {
		t.Errorf("a short job's machine = %s, want wd-ONS-7-1", got)
	}
}

func TestConfiguredWIPExcludesAnchorsReadOnlySiblingMount(t *testing.T) {
	t.Parallel()
	run := protocol.Run{
		Repositories: []protocol.RunRepository{
			{Repo: "ortusnova/homelab-estate", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
			{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "homelab"},
		},
	}
	excludes := configuredWIPExcludes(run)
	if !shouldExcludeWIPPath("homelab/lib/fleet-baseline/policy.txt", excludes) {
		t.Fatalf("expected RO sibling path homelab/lib/fleet-baseline/policy.txt to be excluded; excludes=%v", excludes)
	}
	if shouldExcludeWIPPath("tests/homelab/test.py", excludes) {
		t.Fatalf("nested primary repo path tests/homelab/test.py must not be excluded by root-anchored RO sibling mount; excludes=%v", excludes)
	}
}

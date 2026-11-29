package daemon

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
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

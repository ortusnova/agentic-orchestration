package daemon

import (
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// ListEvery is how often the daemon lists the host's machines for unmanaged
// ones not started by this daemon.
var ListEvery = 30 * time.Second

// unmanagedSeen is the last list of unmanaged machines on this host; never nil.
func (d *Daemon) unmanagedSeen() []protocol.Unmanaged {
	d.umu.Lock()
	defer d.umu.Unlock()
	return append([]protocol.Unmanaged{}, d.unmanaged...)
}

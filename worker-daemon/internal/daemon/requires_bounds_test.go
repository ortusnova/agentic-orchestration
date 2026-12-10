package daemon_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// A job whose {min, max} bounds are valid starts its machine at the
// minimum on each axis: the bounds ask for no more than that.
func TestRequiresBoundsStartAtMin(t *testing.T) {
	h := newHarness(t, defaults())
	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Requires = protocol.Requires{
			Capabilities: []string{"smolvm"},
			CPU:          protocol.Range(1, 8),
			MemGiB:       protocol.Range(2, 16),
			DiskGiB:      protocol.Range(4, 40),
		}
	})
	resultOf(t, h)
	m := h.machine("ONS-7", 1)
	if m == nil {
		t.Fatalf("no machine: %s", h.describe())
	}
	if m.Spec().CPUs != 1 || m.Spec().MemMiB != 2*1024 || m.Spec().DiskGiB != 4 {
		t.Fatalf("machine sized %d CPU, %d MiB, %d GiB; want the mins 1, 2048, 4", m.Spec().CPUs, m.Spec().MemMiB, m.Spec().DiskGiB)
	}
}

// A job whose bounds are invalid never starts: the daemon refuses it
// before a machine exists, and says which axis is malformed.
func TestRequiresInvalidBoundsRefused(t *testing.T) {
	h := newHarness(t, defaults())
	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Requires.CPU = protocol.Range(8, 2)
	})
	h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if m := h.machine("ONS-7", 1); m != nil {
		t.Fatalf("an invalid job started a machine: %+v", m.Spec())
	}
	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeFailed ||
		!strings.Contains(r[0].Reason, protocol.ReasonInvalidRequires) || !strings.Contains(r[0].Reason, protocol.AxisCPU) {
		t.Fatalf("reports = %+v, want one failure naming invalid_requires on cpu", r)
	}
}

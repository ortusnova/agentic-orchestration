package daemon_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// A job whose {min, max} bounds are valid is dynamically sized between
// {min, max} from live surplus via protocol.SolveAllocation: on an idle
// 8 CPU / 24 GiB free mem / 190 GiB free disk host, {1..8} CPU scales to
// 1 + 0.5*(8-1) = 4.5 (4 vCPUs), {2..16} GiB mem scales to 2 + 0.5*(24-2)
// = 13 GiB (13312 MiB), and {4..40} GiB disk scales to cap 40 GiB.
func TestRequiresBoundsDynamicSizing(t *testing.T) {
	t.Parallel()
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
	if m.Spec().CPUs != 4 || m.Spec().MemMiB != 13*1024 || m.Spec().DiskGiB != 40 {
		t.Fatalf("machine sized %d CPU, %d MiB, %d GiB; want dynamic solver grant 4, 13312, 40",
			m.Spec().CPUs, m.Spec().MemMiB, m.Spec().DiskGiB)
	}
}

// A job whose bounds are invalid never starts: the daemon refuses it
// before a machine exists, and says which axis is malformed.
func TestRequiresInvalidBoundsRefused(t *testing.T) {
	t.Parallel()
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

// A job requiring nested via structured Predicates starts its machine
// with Nested enabled when the host supports it.
func TestRequiresPredicatesNestedStartsNestedMachine(t *testing.T) {
	t.Parallel()
	s := defaults()
	s.host.Nested = true
	h := newHarness(t, s)
	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Requires = protocol.Requires{
			Capabilities: []string{"smolvm"},
			Predicates:   &protocol.CapabilityPredicates{Nested: new(true)},
			CPU:          protocol.Range(0.5, 4),
			MemGiB:       protocol.Range(2, 8),
			DiskGiB:      protocol.Min(4),
		}
	})
	resultOf(t, h)
	m := h.machine("ONS-7", 1)
	if m == nil {
		t.Fatalf("no machine: %s", h.describe())
	}
	if !m.Spec().Nested {
		t.Fatal("machine.Spec().Nested = false, want true from Predicates.Nested")
	}
	// On an idle 8-CPU host, Range(0.5, 4) scales up to its max of 4 CPUs.
	if m.Spec().CPUs != 4 {
		t.Fatalf("machine.Spec().CPUs = %d, want 4 from dynamic solver", m.Spec().CPUs)
	}
}

// A job whose Predicates do not match the worker is refused before a
// machine exists.
func TestRequiresUnmatchedPredicatesRefused(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Requires.Predicates = &protocol.CapabilityPredicates{GPU: new(true)}
	})
	h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if m := h.machine("ONS-7", 1); m != nil {
		t.Fatalf("an unmatched predicate job started a machine: %+v", m.Spec())
	}
	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeFailed || !strings.Contains(r[0].Reason, "predicates") {
		t.Fatalf("reports = %+v, want one failure naming predicates", r)
	}
}

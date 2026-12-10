package protocol_test

import (
	"math"
	"reflect"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// close reports whether got is within a hundredth of want.
func close(got, want float64) bool {
	d := got - want
	return d <= 1e-9 && d >= -1e-9
}

// sameTerm reports whether every axis of got is within a hundredth of
// want.
func sameTerm(got, want protocol.Term) bool {
	return close(got.CPU, want.CPU) && close(got.MemGiB, want.MemGiB) && close(got.DiskGiB, want.DiskGiB)
}

// job is a job that runs near its min on a laptop and scales toward its
// max on an idle host.
func job() protocol.Requires {
	return protocol.Requires{
		Capabilities: []string{"smolvm"},
		Predicates:   &protocol.CapabilityPredicates{Nested: new(true)},
		CPU:          protocol.Range(2, 12),
		MemGiB:       protocol.Range(4, 24),
		DiskGiB:      protocol.Range(10, 40),
	}
}

// TestSolveAllocationHosts is the heart of the story: the same job on a
// 4C/16G laptop and on an idle 32C/91G host.
func TestSolveAllocationHosts(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		in       protocol.AllocationInput
		admitted bool
		want     protocol.Term
	}{
		{
			// Headroom is what the host has above its reserve: the laptop
			// reserves 1 CPU and 4 GiB, the idle host 8 CPUs and 3 GiB.
			name:     "4C/16G laptop runs near min",
			in:       protocol.AllocationInput{Requires: job(), Headroom: protocol.Term{CPU: 3, MemGiB: 12, DiskGiB: 400}},
			admitted: true,
			want:     protocol.Term{CPU: 2.5, MemGiB: 8, DiskGiB: 40},
		},
		{
			name:     "idle 32C/91G host scales up",
			in:       protocol.AllocationInput{Requires: job(), Headroom: protocol.Term{CPU: 24, MemGiB: 88, DiskGiB: 4000}},
			admitted: true,
			want:     protocol.Term{CPU: 12, MemGiB: 24, DiskGiB: 40},
		},
		{
			// Headroom exactly at min admits at min, no surplus to share.
			name:     "headroom at min",
			in:       protocol.AllocationInput{Requires: job(), Headroom: protocol.Term{CPU: 2, MemGiB: 4, DiskGiB: 10}},
			admitted: true,
			want:     protocol.Term{CPU: 2, MemGiB: 4, DiskGiB: 10},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := protocol.SolveAllocation(c.in)
			if got.Admitted() != c.admitted {
				t.Fatalf("admitted = %v, deferred %v; want %v", got.Admitted(), got.Deferred, c.admitted)
			}
			if !sameTerm(got.Grant(), c.want) {
				t.Fatalf("grant %+v, want %+v", got.Grant(), c.want)
			}
			// A grant never leaves its axis's bounds.
			r := c.in.Requires
			for _, a := range []struct {
				name string
				b    protocol.AxisBounds
				g    float64
			}{{"cpu", r.CPU, got.CPU}, {"mem", r.MemGiB, got.MemGiB}, {"disk", r.DiskGiB, got.DiskGiB}} {
				if a.g < a.b.Min || a.g > a.b.Max {
					t.Errorf("%s grant %g outside [%g, %g]", a.name, a.g, a.b.Min, a.b.Max)
				}
			}
		})
	}
}

// TestSolveAllocationNonGreedy proves a job never takes the whole surplus
// above its min that the host has.
func TestSolveAllocationNonGreedy(t *testing.T) {
	t.Parallel()
	in := protocol.AllocationInput{
		Requires: protocol.Requires{CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
		Headroom: protocol.Term{CPU: 32, MemGiB: 91, DiskGiB: 100},
	}
	got := protocol.SolveAllocation(in)
	// A flat scalar has no surplus to scale into: min == max.
	if want := (protocol.Term{CPU: 2, MemGiB: 4, DiskGiB: 8}); !sameTerm(got.Grant(), want) {
		t.Fatalf("a flat job's grant %+v, want its one size %+v", got.Grant(), want)
	}

	in.Requires = protocol.Requires{CPU: protocol.Range(2, 100), MemGiB: protocol.Range(4, 200), DiskGiB: protocol.Range(8, 500)}
	got = protocol.SolveAllocation(in)
	if !got.Admitted() {
		t.Fatalf("deferred on an idle host: %+v", got.Deferred)
	}
	for _, a := range []struct {
		name      string
		grant, hd float64
		min       float64
	}{{"cpu", got.CPU, in.Headroom.CPU, 2}, {"mem", got.MemGiB, in.Headroom.MemGiB, 4}, {"disk", got.DiskGiB, in.Headroom.DiskGiB, 8}} {
		if !close(a.grant, a.min+protocol.SurplusFraction*(a.hd-a.min)) {
			t.Errorf("%s grant %g, want min + half the surplus (%g)", a.name, a.grant, a.min+protocol.SurplusFraction*(a.hd-a.min))
		}
		if a.grant >= a.hd {
			t.Errorf("%s grant %g takes the whole headroom %g", a.name, a.grant, a.hd)
		}
	}

	// The greedy policy is still bounded by max.
	in.Policy.SurplusFraction = 1
	got = protocol.SolveAllocation(in)
	if !close(got.CPU, 32) || !close(got.MemGiB, 91) || !close(got.DiskGiB, 100) {
		t.Fatalf("greedy grant %+v, want the whole headroom up to max", got.Grant())
	}
	in.Policy.SurplusFraction = 0.1
	got = protocol.SolveAllocation(in)
	if !close(got.CPU, 2+0.1*30) {
		t.Fatalf("a tenth of the surplus grant %g, want %g", got.CPU, 2+0.1*30)
	}
}

// TestSolveAllocationDeferrals names a typed reason per failing axis.
func TestSolveAllocationDeferrals(t *testing.T) {
	t.Parallel()
	idle := protocol.Term{CPU: 32, MemGiB: 91, DiskGiB: 400}
	cases := []struct {
		name     string
		requires protocol.Requires
		headroom protocol.Term
		policy   protocol.Policy
		want     []protocol.Shortfall
	}{
		{
			name:     "cpu short",
			requires: protocol.Requires{CPU: protocol.Min(8), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
			headroom: protocol.Term{CPU: 4, MemGiB: 32, DiskGiB: 100},
			want:     []protocol.Shortfall{{Reason: protocol.ReasonReserveCPU, Axis: protocol.AxisCPU, Need: 8, Have: 4}},
		},
		{
			name:     "memory short",
			requires: protocol.Requires{CPU: protocol.Min(4), MemGiB: protocol.Range(16, 32), DiskGiB: protocol.Min(8)},
			headroom: protocol.Term{CPU: 32, MemGiB: 8, DiskGiB: 100},
			want:     []protocol.Shortfall{{Reason: protocol.ReasonReserveMem, Axis: protocol.AxisMem, Need: 16, Have: 8}},
		},
		{
			name:     "disk short",
			requires: protocol.Requires{CPU: protocol.Min(1), MemGiB: protocol.Min(1), DiskGiB: protocol.Min(50)},
			headroom: protocol.Term{CPU: 32, MemGiB: 91, DiskGiB: 10},
			want:     []protocol.Shortfall{{Reason: protocol.ReasonReserveDisk, Axis: protocol.AxisDisk, Need: 50, Have: 10}},
		},
		{
			name:     "every axis short lists them in order",
			requires: protocol.Requires{CPU: protocol.Min(8), MemGiB: protocol.Min(16), DiskGiB: protocol.Min(50)},
			headroom: protocol.Term{},
			want: []protocol.Shortfall{
				{Reason: protocol.ReasonReserveCPU, Axis: protocol.AxisCPU, Need: 8, Have: 0},
				{Reason: protocol.ReasonReserveMem, Axis: protocol.AxisMem, Need: 16, Have: 0},
				{Reason: protocol.ReasonReserveDisk, Axis: protocol.AxisDisk, Need: 50, Have: 0},
			},
		},
		{
			name:     "a negative headroom reads as none free",
			requires: protocol.Requires{CPU: protocol.Min(1), MemGiB: protocol.Min(1), DiskGiB: protocol.Min(1)},
			headroom: protocol.Term{CPU: -5, MemGiB: -2, DiskGiB: -1},
			want: []protocol.Shortfall{
				{Reason: protocol.ReasonReserveCPU, Axis: protocol.AxisCPU, Need: 1, Have: 0},
				{Reason: protocol.ReasonReserveMem, Axis: protocol.AxisMem, Need: 1, Have: 0},
				{Reason: protocol.ReasonReserveDisk, Axis: protocol.AxisDisk, Need: 1, Have: 0},
			},
		},
		{
			name:     "non-sandbox cpu set aside",
			requires: protocol.Requires{CPU: protocol.Min(8), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
			headroom: idle,
			policy:   protocol.Policy{NonSandboxCPU: 26},
			want:     []protocol.Shortfall{{Reason: protocol.ReasonNonSandboxCPU, Axis: protocol.AxisCPU, Need: 8, Have: 6}},
		},
		{
			name:     "invalid requires defer, never run",
			requires: protocol.Requires{CPU: protocol.Range(8, 2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
			headroom: idle,
			want:     []protocol.Shortfall{{Reason: protocol.ReasonInvalidRequires, Axis: protocol.AxisCPU, Need: 8, Have: 2}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := protocol.SolveAllocation(protocol.AllocationInput{Requires: c.requires, Headroom: c.headroom, Policy: c.policy})
			if got.Admitted() {
				t.Fatalf("admitted with grant %+v; want a deferral", got.Grant())
			}
			if got.Grant() != (protocol.Term{}) {
				t.Fatalf("a deferred job got a grant %+v", got.Grant())
			}
			if !reflect.DeepEqual(got.Deferred, c.want) {
				t.Fatalf("deferred %#v, want %#v", got.Deferred, c.want)
			}
			for _, s := range got.Deferred {
				if s.String() == "" {
					t.Errorf("shortfall %#v writes nothing", s)
				}
			}
		})
	}
}

// TestSolveAllocationSandboxSurplus proves non-sandbox CPU reduces
// usable sandbox headroom for both admission and opportunistic grants so
// sandboxes never oversubscribe busy host CPUs.
func TestSolveAllocationSandboxSurplus(t *testing.T) {
	t.Parallel()
	got := protocol.SolveAllocation(protocol.AllocationInput{
		Requires: protocol.Requires{CPU: protocol.Range(2, 12), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
		Headroom: protocol.Term{CPU: 32, MemGiB: 91, DiskGiB: 100},
		Policy:   protocol.Policy{NonSandboxCPU: 26},
	})
	if !got.Admitted() {
		t.Fatalf("deferred: %+v", got.Deferred)
	}
	// Usable CPU headroom is 32 - 26 = 6; grant is 2 + 0.5*(6 - 2) = 4 <= 6.
	if !close(got.CPU, 4) {
		t.Fatalf("cpu grant %g, want 4 (must not exceed cpuFree 6)", got.CPU)
	}
	// A subsequent job sees remaining cpuFree = 2 and still fits at min=2 without overcommit.
	second := protocol.SolveAllocation(protocol.AllocationInput{
		Requires: protocol.Requires{CPU: protocol.Range(2, 12), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
		Headroom: protocol.Term{CPU: 32 - got.CPU, MemGiB: 91 - got.MemGiB, DiskGiB: 100 - got.DiskGiB},
		Policy:   protocol.Policy{NonSandboxCPU: 26},
	})
	if !second.Admitted() || !close(second.CPU, 2) {
		t.Fatalf("second job = %+v, want admitted at CPU=2", second)
	}
	if got.CPU+second.CPU > 32-26 {
		t.Fatalf("combined cpu grants %g exceeded usable headroom 6", got.CPU+second.CPU)
	}
	// With nothing set aside, the same host grants half the surplus.
	got = protocol.SolveAllocation(protocol.AllocationInput{
		Requires: protocol.Requires{CPU: protocol.Range(2, 40), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
		Headroom: protocol.Term{CPU: 32, MemGiB: 91, DiskGiB: 100},
	})
	if !close(got.CPU, 2+0.5*30) {
		t.Fatalf("cpu grant %g, want %g", got.CPU, 2+0.5*30)
	}
}

// TestSolveAllocationMultiJob simulates a burst on a 32C/91G host: each
// admitted job's grant is set aside before the next is solved, and no
// job takes so much that the last one starves.
func TestSolveAllocationMultiJob(t *testing.T) {
	t.Parallel()
	const host = 32.0
	headroom := protocol.Term{CPU: host, MemGiB: 91, DiskGiB: 1000}
	requires := protocol.Requires{CPU: protocol.Range(2, 16), MemGiB: protocol.Range(4, 32), DiskGiB: protocol.Min(16)}
	var admitted, deferred int
	for i := range 8 {
		got := protocol.SolveAllocation(protocol.AllocationInput{Requires: requires, Headroom: headroom})
		if !got.Admitted() {
			if got.Deferred[0].Reason != protocol.ReasonReserveCPU {
				t.Fatalf("job %d deferred for %+v, want reserve_cpu", i, got.Deferred)
			}
			deferred++
			continue
		}
		admitted++
		g := got.Grant()
		if g.CPU < requires.CPU.Min || g.CPU > requires.CPU.Max {
			t.Fatalf("job %d cpu grant %g outside [%g, %g]", i, g.CPU, requires.CPU.Min, requires.CPU.Max)
		}
		if g.CPU >= headroom.CPU {
			t.Fatalf("job %d took the whole free cpu: %g of %g", i, g.CPU, headroom.CPU)
		}
		headroom.CPU -= g.CPU
		headroom.MemGiB -= g.MemGiB
		headroom.DiskGiB -= g.DiskGiB
	}
	if admitted < 3 {
		t.Fatalf("only %d jobs admitted on a 32C host, want at least 3 (each takes min 2)", admitted)
	}
	if deferred == 0 {
		t.Fatal("a burst of 8 jobs never ran the host out of cpu")
	}
	if headroom.CPU < 0 || headroom.MemGiB < 0 || headroom.DiskGiB < 0 {
		t.Fatalf("grants overdrew the host: %+v", headroom)
	}
}

// TestSolveAllocationDeterministic proves the solver is a pure function
// of its input.
func TestSolveAllocationDeterministic(t *testing.T) {
	t.Parallel()
	in := protocol.AllocationInput{Requires: job(), Headroom: protocol.Term{CPU: 13.25, MemGiB: 37.5, DiskGiB: 99}}
	first := protocol.SolveAllocation(in)
	for range 100 {
		if got := protocol.SolveAllocation(in); !reflect.DeepEqual(got, first) {
			t.Fatalf("solver gave %+v then %+v", got, first)
		}
	}
	if in.Requires.CPU != protocol.Range(2, 12) {
		t.Fatalf("solving altered its input: %+v", in.Requires)
	}
}

// TestSolveAllocationIdleLargeHost is the 32C/91G host with nothing
// running on it: the whole host is headroom. A job scales well past its
// min, but well short of the host, and leaves enough for a peer.
func TestSolveAllocationIdleLargeHost(t *testing.T) {
	t.Parallel()
	in := protocol.AllocationInput{
		Requires: job(),
		Headroom: protocol.Term{CPU: 32, MemGiB: 91, DiskGiB: 2000},
	}
	got := protocol.SolveAllocation(in)
	if !got.Admitted() {
		t.Fatalf("deferred on an idle host: %+v", got.Deferred)
	}
	// Every axis scales: past min, and no further than max.
	for _, a := range []struct {
		name      string
		b         protocol.AxisBounds
		grant, hd float64
	}{{"cpu", in.Requires.CPU, got.CPU, in.Headroom.CPU}, {"mem", in.Requires.MemGiB, got.MemGiB, in.Headroom.MemGiB}, {"disk", in.Requires.DiskGiB, got.DiskGiB, in.Headroom.DiskGiB}} {
		if a.grant <= a.b.Min {
			t.Errorf("%s grant %g did not scale past min %g on an idle host", a.name, a.grant, a.b.Min)
		}
		if a.grant > a.b.Max {
			t.Errorf("%s grant %g exceeds max %g", a.name, a.grant, a.b.Max)
		}
		if a.grant >= a.hd {
			t.Errorf("%s grant %g takes the whole idle headroom %g", a.name, a.grant, a.hd)
		}
		// Formula: min + clamp(fraction*(headroom-min), 0, max-min).
		surplus := a.hd - a.b.Min
		want := min(a.b.Min+protocol.SurplusFraction*surplus, a.b.Max)
		if !close(a.grant, want) {
			t.Errorf("%s grant %g, want %g", a.name, a.grant, want)
		}
	}
	// Memory is close enough to its max that it fits the cap; cpu is
	// capped by max too; a peer still has room for its min afterwards.
	peer := protocol.Requires{CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)}
	rest := protocol.Term{CPU: in.Headroom.CPU - got.CPU, MemGiB: in.Headroom.MemGiB - got.MemGiB, DiskGiB: in.Headroom.DiskGiB - got.DiskGiB}
	if p := protocol.SolveAllocation(protocol.AllocationInput{Requires: peer, Headroom: rest}); !p.Admitted() {
		t.Fatalf("a peer was starved by the first job: %+v left, %+v deferred", rest, p.Deferred)
	}
}

// TestSolveAllocationSmallLaptop is the 4C/16G laptop: the host is just
// above the job's mins, so the job runs cleanly, granted above min but
// bounded by what little headroom there is, never the whole of it.
func TestSolveAllocationSmallLaptop(t *testing.T) {
	t.Parallel()
	in := protocol.AllocationInput{
		Requires: job(),
		Headroom: protocol.Term{CPU: 4, MemGiB: 16, DiskGiB: 200},
	}
	got := protocol.SolveAllocation(in)
	if !got.Admitted() {
		t.Fatalf("deferred on a 4C/16G laptop: %+v", got.Deferred)
	}
	want := protocol.Term{CPU: 2 + 0.5*(4-2), MemGiB: 4 + 0.5*(16-4), DiskGiB: 40}
	if !sameTerm(got.Grant(), want) {
		t.Fatalf("grant %+v, want %+v on a 4C/16G laptop", got.Grant(), want)
	}
	if got.CPU < in.Requires.CPU.Min || got.MemGiB < in.Requires.MemGiB.Min {
		t.Fatalf("grant %+v is below min", got.Grant())
	}
	// A copy of the very same job on this host is deferred: the laptop
	// has no second share of its CPUs at the job's min.
	rest := protocol.Term{CPU: in.Headroom.CPU - got.CPU, MemGiB: in.Headroom.MemGiB - got.MemGiB, DiskGiB: in.Headroom.DiskGiB - got.DiskGiB}
	second := protocol.SolveAllocation(protocol.AllocationInput{Requires: in.Requires, Headroom: rest})
	if second.Admitted() {
		t.Fatalf("a second full job was admitted to 4C/16G: %+v", second.Grant())
	}
	if second.Deferred[0].Reason != protocol.ReasonReserveCPU {
		t.Fatalf("second job deferred for %+v, want reserve_cpu", second.Deferred)
	}
}

// TestSolveAllocationNonFiniteFailClosed ensures NaN and Inf in headroom or
// NonSandboxCPU always defer fail-closed, even when job mins are zero.
func TestSolveAllocationNonFiniteFailClosed(t *testing.T) {
	t.Parallel()
	zeroReq := protocol.Requires{}
	normalReq := protocol.Requires{CPU: protocol.Min(1), MemGiB: protocol.Min(1), DiskGiB: protocol.Min(1)}
	okHeadroom := protocol.Term{CPU: 8, MemGiB: 16, DiskGiB: 100}

	badHeadrooms := []struct {
		name string
		hd   protocol.Term
		axis string
	}{
		{"nan cpu", protocol.Term{CPU: math.NaN(), MemGiB: 16, DiskGiB: 100}, protocol.AxisCPU},
		{"inf cpu", protocol.Term{CPU: math.Inf(1), MemGiB: 16, DiskGiB: 100}, protocol.AxisCPU},
		{"neg inf cpu", protocol.Term{CPU: math.Inf(-1), MemGiB: 16, DiskGiB: 100}, protocol.AxisCPU},
		{"nan mem", protocol.Term{CPU: 8, MemGiB: math.NaN(), DiskGiB: 100}, protocol.AxisMem},
		{"inf mem", protocol.Term{CPU: 8, MemGiB: math.Inf(1), DiskGiB: 100}, protocol.AxisMem},
		{"nan disk", protocol.Term{CPU: 8, MemGiB: 16, DiskGiB: math.NaN()}, protocol.AxisDisk},
		{"inf disk", protocol.Term{CPU: 8, MemGiB: 16, DiskGiB: math.Inf(1)}, protocol.AxisDisk},
	}
	for _, req := range []protocol.Requires{zeroReq, normalReq} {
		for _, tc := range badHeadrooms {
			got := protocol.SolveAllocation(protocol.AllocationInput{Requires: req, Headroom: tc.hd})
			if got.Admitted() {
				t.Fatalf("%s admitted on non-finite headroom %+v: %+v", tc.name, tc.hd, got.Grant())
			}
			if len(got.Deferred) != 1 || got.Deferred[0].Axis != tc.axis || got.Deferred[0].Have != 0 {
				t.Fatalf("%s deferred = %+v, want axis %s with have=0", tc.name, got.Deferred, tc.axis)
			}
		}
		for _, badNonSandbox := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			got := protocol.SolveAllocation(protocol.AllocationInput{
				Requires: req,
				Headroom: okHeadroom,
				Policy:   protocol.Policy{NonSandboxCPU: badNonSandbox},
			})
			if got.Admitted() {
				t.Fatalf("admitted on NonSandboxCPU=%v: %+v", badNonSandbox, got.Grant())
			}
			if len(got.Deferred) != 1 || got.Deferred[0].Reason != protocol.ReasonNonSandboxCPU {
				t.Fatalf("NonSandboxCPU=%v deferred = %+v, want %s", badNonSandbox, got.Deferred, protocol.ReasonNonSandboxCPU)
			}
		}
	}
}

// TestSolveAllocationEdgeCases covers zero/equal bounds, fractional CPUs,
// symmetric negative headroom with zero mins, and out-of-range surplus fractions.
func TestSolveAllocationEdgeCases(t *testing.T) {
	t.Parallel()
	// Zero mins on negative headroom defer all 3 axes symmetrically.
	neg := protocol.SolveAllocation(protocol.AllocationInput{
		Requires: protocol.Requires{},
		Headroom: protocol.Term{CPU: -5, MemGiB: -2, DiskGiB: -1},
	})
	if neg.Admitted() || len(neg.Deferred) != 3 {
		t.Fatalf("zero req on negative headroom = %+v, want 3 deferrals", neg)
	}

	// Fractional CPU and memory bounds.
	frac := protocol.SolveAllocation(protocol.AllocationInput{
		Requires: protocol.Requires{CPU: protocol.Range(0.5, 4.5), MemGiB: protocol.Range(1.5, 8.5), DiskGiB: protocol.Min(10)},
		Headroom: protocol.Term{CPU: 2.5, MemGiB: 4.5, DiskGiB: 10},
	})
	if !frac.Admitted() || !sameTerm(frac.Grant(), protocol.Term{CPU: 1.5, MemGiB: 3, DiskGiB: 10}) {
		t.Fatalf("fractional grant = %+v, want {1.5, 3, 10}", frac)
	}

	// Out-of-range or NaN SurplusFraction safely falls back to SurplusFraction (0.5).
	for _, badFrac := range []float64{-0.5, 1.5, math.NaN(), math.Inf(1)} {
		got := protocol.SolveAllocation(protocol.AllocationInput{
			Requires: protocol.Requires{CPU: protocol.Range(2, 20), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(8)},
			Headroom: protocol.Term{CPU: 12, MemGiB: 16, DiskGiB: 100},
			Policy:   protocol.Policy{SurplusFraction: badFrac},
		})
		if !got.Admitted() || !close(got.CPU, 2+0.5*(12-2)) {
			t.Fatalf("SurplusFraction=%v gave %+v, want CPU=%g", badFrac, got, 2+0.5*(12-2))
		}
	}
}

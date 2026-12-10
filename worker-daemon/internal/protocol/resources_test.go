package protocol_test

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// TestAxisBoundsJSON reads every shape a bound may take on the wire, and
// writes the normalized one back.
func TestAxisBoundsJSON(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   string
		want protocol.AxisBounds
		out  string
	}{
		{"flat zero", "0", protocol.AxisBounds{}, `0`},
		{"flat scalar", "4", protocol.AxisBounds{Min: 4, Max: 4}, `4`},
		{"flat fraction", "1.5", protocol.AxisBounds{Min: 1.5, Max: 1.5}, `1.5`},
		{"bounds", `{"min": 2, "max": 12}`, protocol.AxisBounds{Min: 2, Max: 12}, `{"min":2,"max":12}`},
		{"omitted max defaults to min", `{"min": 2}`, protocol.AxisBounds{Min: 2, Max: 2}, `2`},
		{"null max defaults to min", `{"min": 2, "max": null}`, protocol.AxisBounds{Min: 2, Max: 2}, `2`},
		{"omitted min defaults to max", `{"max": 3}`, protocol.AxisBounds{Min: 3, Max: 3}, `3`},
		{"empty object", `{}`, protocol.AxisBounds{}, `0`},
		{"flat scalar in whitespace", " 7\n", protocol.AxisBounds{Min: 7, Max: 7}, `7`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var got protocol.AxisBounds
			if err := json.Unmarshal([]byte(c.in), &got); err != nil {
				t.Fatalf("unmarshal %s: %v", c.in, err)
			}
			if got != c.want {
				t.Fatalf("unmarshal %s = %+v, want %+v", c.in, got, c.want)
			}
			out, err := json.Marshal(got)
			if err != nil {
				t.Fatalf("marshal %+v: %v", got, err)
			}
			if string(out) != c.out {
				t.Fatalf("marshal %+v = %s, want %s", got, out, c.out)
			}
			var back protocol.AxisBounds
			if err := json.Unmarshal(out, &back); err != nil || back != got {
				t.Fatalf("round trip of %s = %+v, %v; want %+v", out, back, err, got)
			}
		})
	}
}

// TestAxisBoundsJSONErrors reads what is not a bound at all.
func TestAxisBoundsJSONErrors(t *testing.T) {
	t.Parallel()
	for _, in := range []string{
		`"4"`, `true`, `[]`, `null`, `{"min": "2"}`, ``, `nope`, `{"min": 1,}`, `{"min": [1]}`,
		`{"min": 2, "maxx": 12}`, `{"minimum": 4, "maximum": 16}`, `{"min": 1} extra`,
		`1e309`, `{"min": 1e309}`, `NaN`, `Infinity`, `-Infinity`,
	} {
		var a protocol.AxisBounds
		if err := json.Unmarshal([]byte(in), &a); err == nil {
			t.Errorf("unmarshal %q: want an error, got %+v", in, a)
		}
	}
}

// TestAxisBoundsNegativeZeroNormalized ensures -0 does not leak onto the wire.
func TestAxisBoundsNegativeZeroNormalized(t *testing.T) {
	t.Parallel()
	var a protocol.AxisBounds
	if err := json.Unmarshal([]byte(`{"min": -0, "max": -0}`), &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if math.Signbit(a.Min) || math.Signbit(a.Max) {
		t.Fatalf("unmarshaled negative zero signbit: %+v", a)
	}
	neg := math.Copysign(0, -1)
	out, err := json.Marshal(protocol.AxisBounds{Min: neg, Max: neg})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(out) != "0" {
		t.Fatalf("marshal -0 = %s, want 0", out)
	}
}

// TestAxisBoundsValidate rejects the bounds a job may not ask for, and
// accepts the ones it may.
func TestAxisBoundsValidate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		a    protocol.AxisBounds
		ok   bool
		says string
	}{
		{"zero", protocol.AxisBounds{}, true, ""},
		{"flat", protocol.Min(4), true, ""},
		{"range", protocol.Range(2, 12), true, ""},
		{"min equals max", protocol.Range(3, 3), true, ""},
		{"negative min", protocol.Range(-1, 2), false, "negative"},
		{"negative flat", protocol.Min(-4), false, "negative"},
		{"max below min", protocol.Range(8, 4), false, "below min"},
		{"nan min", protocol.AxisBounds{Min: math.NaN(), Max: 2}, false, "finite"},
		{"nan max", protocol.AxisBounds{Min: 1, Max: math.NaN()}, false, "finite"},
		{"infinite max", protocol.AxisBounds{Min: 1, Max: math.Inf(1)}, false, "finite"},
		{"neg infinite min", protocol.AxisBounds{Min: math.Inf(-1), Max: 2}, false, "finite"},
		{"neg infinite max", protocol.AxisBounds{Min: 1, Max: math.Inf(-1)}, false, "finite"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := c.a.Validate()
			if (err == nil) != c.ok {
				t.Fatalf("Validate(%+v) = %v, want ok=%v", c.a, err, c.ok)
			}
			if c.ok != c.a.Valid() {
				t.Fatalf("Valid(%+v) = %v disagrees with Validate", c.a, c.a.Valid())
			}
			if err != nil && !strings.Contains(err.Error(), c.says) {
				t.Fatalf("Validate(%+v) = %q, want it to say %q", c.a, err, c.says)
			}
		})
	}
}

// TestRequiresFlatScalarsBackwardCompatible reads the protocol 1 shape: a
// job's requirements as flat scalars, with its legacy capability list,
// and nothing else on the wire it did not send.
func TestRequiresFlatScalarsBackwardCompatible(t *testing.T) {
	t.Parallel()
	doc := `{"capabilities":["smolvm","nested"],"cpu":4,"mem_gib":8,"disk_gib":20}`
	var r protocol.Requires
	if err := json.Unmarshal([]byte(doc), &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	want := protocol.Requires{
		Capabilities: []string{"smolvm", "nested"},
		CPU:          protocol.Min(4),
		MemGiB:       protocol.Min(8),
		DiskGiB:      protocol.Min(20),
	}
	if !reflect.DeepEqual(r, want) {
		t.Fatalf("read %+v, want %+v", r, want)
	}
	if got := r.Grants(); got != (protocol.Term{CPU: 4, MemGiB: 8, DiskGiB: 20}) {
		t.Fatalf("grants %+v, want 4/8/20", got)
	}
	if short := r.Validate(); len(short) != 0 {
		t.Fatalf("Validate = %v, want none", short)
	}

	out, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// The bounds marshal back as the flat scalars protocol 1 sent, so a
	// reader of either protocol, the workbench among them, still reads a
	// job that asks for exactly one size; the predicates it did not set
	// are absent.
	var m map[string]json.RawMessage
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("marshal %s: %v", out, err)
	}
	if _, ok := m["predicates"]; ok {
		t.Fatalf("marshaled unset predicates: %s", out)
	}
	// A job that asks for exactly one size writes protocol 1's flat
	// scalars back, byte for byte, so an older reader still reads it.
	if want := `{"capabilities":["smolvm","nested"],"cpu":4,"mem_gib":8,"disk_gib":20}`; string(out) != want {
		t.Fatalf("marshaled %s, want the protocol 1 shape %s", out, want)
	}
	var back protocol.Requires
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	if !reflect.DeepEqual(back, r) {
		t.Fatalf("round trip %s = %+v, want %+v", out, back, r)
	}
}

// TestRequiresBoundsWithPredicates reads the independent {min, max}
// bounds beside every structured capability predicate.
func TestRequiresBoundsWithPredicates(t *testing.T) {
	t.Parallel()
	doc := `{
		"capabilities": ["smolvm"],
		"predicates": {"nested": true, "gpu": true, "gpu_vram_gib": 24, "gpu_arch": "sm_90",
		               "os": "linux", "arch": "amd64", "deploy_env": "prod"},
		"cpu": {"min": 2, "max": 12},
		"mem_gib": {"min": 4, "max": 24},
		"disk_gib": {"min": 10, "max": 40}
	}`
	var r protocol.Requires
	if err := json.Unmarshal([]byte(doc), &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	yes := true
	want := protocol.Requires{
		Capabilities: []string{"smolvm"},
		Predicates: &protocol.CapabilityPredicates{
			Nested: &yes, GPU: &yes, GPUVRAMGiB: new(24.0),
			GPUArch: "sm_90", OS: "linux", Arch: "amd64", DeployEnv: "prod",
		},
		CPU:     protocol.Range(2, 12),
		MemGiB:  protocol.Range(4, 24),
		DiskGiB: protocol.Range(10, 40),
	}
	if !reflect.DeepEqual(r, want) {
		t.Fatalf("read %+v, want %+v", r, want)
	}
	if got := r.Grants(); got != (protocol.Term{CPU: 2, MemGiB: 4, DiskGiB: 10}) {
		t.Fatalf("grants %+v, want the mins 2/4/10", got)
	}
	out, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back protocol.Requires
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	if !reflect.DeepEqual(back, r) {
		t.Fatalf("round trip %s = %+v, want %+v", out, back, r)
	}
}

// TestCapabilitiesDoNotAlterBounds proves the orthogonality: the same
// resource bounds read identically whatever capabilities and predicates
// sit beside them, and capabilities read identically whatever the bounds.
func TestCapabilitiesDoNotAlterBounds(t *testing.T) {
	t.Parallel()
	bounds := `"cpu": {"min": 2, "max": 12}, "mem_gib": {"min": 4, "max": 24}, "disk_gib": {"min": 10, "max": 40}`
	caps := []string{
		`"capabilities": []`,
		`"capabilities": ["smolvm", "nested", "gpu", "kvm"]`,
		`"predicates": {}`,
		`"predicates": {"nested": false, "gpu": false, "gpu_vram_gib": 0, "gpu_arch": "", "os": "", "arch": "", "deploy_env": ""}`,
		`"capabilities": ["nested"], "predicates": {"nested": true, "gpu": true, "gpu_vram_gib": 80, "os": "darwin", "deploy_env": "metal"}`,
	}
	var want protocol.Requires
	if err := json.Unmarshal([]byte(`{`+bounds+`}`), &want); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, c := range caps {
		var r protocol.Requires
		if err := json.Unmarshal([]byte(`{`+c+`, `+bounds+`}`), &r); err != nil {
			t.Fatalf("%s: unmarshal: %v", c, err)
		}
		if r.CPU != want.CPU || r.MemGiB != want.MemGiB || r.DiskGiB != want.DiskGiB {
			t.Fatalf("%s changed the bounds: %+v, want %+v", c, r, want)
		}
		if got, wantG := r.Grants(), want.Grants(); got != wantG {
			t.Fatalf("%s changed the grants: %+v, want %+v", c, got, wantG)
		}
		// Nor do bounds say anything about capabilities: the legacy list
		// reads exactly as sent, and predicates are set only when sent.
		var sent struct {
			Capabilities []string                       `json:"capabilities"`
			Predicates   *protocol.CapabilityPredicates `json:"predicates"`
		}
		if err := json.Unmarshal([]byte(`{`+c+`}`), &sent); err != nil {
			t.Fatalf("%s: unmarshal: %v", c, err)
		}
		if !reflect.DeepEqual(r.Capabilities, sent.Capabilities) {
			t.Fatalf("%s: bounds changed the capabilities to %v", c, r.Capabilities)
		}
		if !reflect.DeepEqual(r.Predicates, sent.Predicates) {
			t.Fatalf("%s: bounds changed the predicates to %v", c, r.Predicates)
		}
	}
	// And a scalar bound beside a predicate pair neither normalizes to
	// the other: flat stays flat.
	var flat protocol.Requires
	if err := json.Unmarshal([]byte(`{"predicates": {"gpu": true}, "cpu": 4, "mem_gib": 8, "disk_gib": 20}`), &flat); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if flat.CPU != protocol.Min(4) || flat.MemGiB != protocol.Min(8) || flat.DiskGiB != protocol.Min(20) {
		t.Fatalf("gpu predicate altered the flat bounds: %+v", flat)
	}
}

// TestRequiresValidate names each malformed axis, and no valid one.
func TestRequiresValidate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   string
		want []string // "axis:reason"
	}{
		{"valid", `{"cpu": 1, "mem_gib": {"min": 1, "max": 4}, "disk_gib": 2}`, nil},
		{"negative cpu", `{"cpu": -1, "mem_gib": 1, "disk_gib": 2}`, []string{"cpu:" + protocol.ReasonInvalidRequires}},
		{"max below min", `{"cpu": 1, "mem_gib": {"min": 8, "max": 4}, "disk_gib": 2}`, []string{"mem_gib:" + protocol.ReasonInvalidRequires}},
		{"negative disk", `{"cpu": 1, "mem_gib": 1, "disk_gib": {"min": -2, "max": 3}}`, []string{"disk_gib:" + protocol.ReasonInvalidRequires}},
		{"two bad axes", `{"cpu": {"min": 4, "max": 2}, "mem_gib": 1, "disk_gib": -3}`, []string{"cpu:" + protocol.ReasonInvalidRequires, "disk_gib:" + protocol.ReasonInvalidRequires}},
		{"bad vram", `{"predicates": {"gpu_vram_gib": -1}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`, []string{":" + protocol.ReasonInvalidRequires}},
		{"gpu false with positive vram", `{"predicates": {"gpu": false, "gpu_vram_gib": 24}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`, []string{":" + protocol.ReasonInvalidRequires}},
		{"gpu false with arch", `{"predicates": {"gpu": false, "gpu_arch": "sm_90"}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`, []string{":" + protocol.ReasonInvalidRequires}},
		{"blank os predicate", `{"predicates": {"os": "   "}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`, []string{":" + protocol.ReasonInvalidRequires}},
		{"nested capability conflict", `{"capabilities": ["nested"], "predicates": {"nested": false}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`, []string{":" + protocol.ReasonInvalidRequires}},
		{"blank capability entry", `{"capabilities": ["smolvm", " "], "cpu": 1, "mem_gib": 1, "disk_gib": 1}`, []string{":" + protocol.ReasonInvalidRequires}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var r protocol.Requires
			if err := json.Unmarshal([]byte(c.in), &r); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			short := r.Validate()
			var got []string
			for _, s := range short {
				got = append(got, s.Axis+":"+s.Reason)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("Validate = %v, want %v", got, c.want)
			}
			if refusal := protocol.RequireRefusal(r); (refusal == "") != (c.want == nil) {
				t.Fatalf("RequireRefusal = %q, want a refusal=%v", refusal, c.want != nil)
			}
		})
	}
}

// TestPredicatesMatchDeclaration proves the predicates read exactly what
// a declaration says, and nothing else.
func TestPredicatesMatchDeclaration(t *testing.T) {
	t.Parallel()
	yes, no := true, false
	worker := protocol.Declaration{
		OS: "linux", Arch: "amd64", KVM: true, Nested: true, DeployEnv: "prod",
		GPU: &yes, GPUVRAMGiB: 24, GPUArch: "sm_90",
	}
	cases := []struct {
		name string
		p    protocol.CapabilityPredicates
		want bool
	}{
		{"empty", protocol.CapabilityPredicates{}, true},
		{"nested", protocol.CapabilityPredicates{Nested: &yes}, true},
		{"not nested", protocol.CapabilityPredicates{Nested: &no}, false},
		{"gpu", protocol.CapabilityPredicates{GPU: &yes}, true},
		{"no gpu demanded", protocol.CapabilityPredicates{GPU: &no}, false},
		{"vram fits", protocol.CapabilityPredicates{GPUVRAMGiB: new(24.0)}, true},
		{"vram fits with less", protocol.CapabilityPredicates{GPUVRAMGiB: new(8.0)}, true},
		{"vram does not fit", protocol.CapabilityPredicates{GPUVRAMGiB: new(48.0)}, false},
		{"gpu arch", protocol.CapabilityPredicates{GPUArch: "sm_90"}, true},
		{"other gpu arch", protocol.CapabilityPredicates{GPUArch: "sm_80"}, false},
		{"os", protocol.CapabilityPredicates{OS: "linux"}, true},
		{"other os", protocol.CapabilityPredicates{OS: "darwin"}, false},
		{"arch", protocol.CapabilityPredicates{Arch: "amd64"}, true},
		{"other arch", protocol.CapabilityPredicates{Arch: "arm64"}, false},
		{"deploy env", protocol.CapabilityPredicates{DeployEnv: "prod"}, true},
		{"other deploy env", protocol.CapabilityPredicates{DeployEnv: "dev"}, false},
		{"many", protocol.CapabilityPredicates{Nested: &yes, GPU: &yes, GPUVRAMGiB: new(16.0), OS: "linux", DeployEnv: "prod"}, true},
		{"one of many fails", protocol.CapabilityPredicates{Nested: &yes, GPU: &yes, OS: "linux", DeployEnv: "dev"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if got := c.p.Matches(worker); got != c.want {
				t.Fatalf("Matches(%+v) = %v, want %v", c.p, got, c.want)
			}
			// A capability never changes a resource bound: matching is a
			// pure read of the declaration.
			if worker.Nested != true || worker.DeployEnv != "prod" {
				t.Fatalf("matching altered the declaration: %+v", worker)
			}
		})
	}

	// A job that asks for no GPU runs on a worker without one; it does
	// not run on a worker that has one, since that worker cannot give it
	// none.
	noGPU := protocol.Declaration{OS: "linux", Arch: "amd64"}
	if !(protocol.CapabilityPredicates{GPU: &no}).Matches(noGPU) {
		t.Error("a no-gpu job did not match a worker with no GPU")
	}

	bare := protocol.Declaration{OS: "linux", Arch: "amd64"}
	for _, p := range []protocol.CapabilityPredicates{
		{GPU: &yes}, {GPUVRAMGiB: new(8.0)}, {Nested: &yes}, {DeployEnv: "prod"},
	} {
		if p.Matches(bare) {
			t.Errorf("a bare worker matched %+v", p)
		}
	}
	if (protocol.CapabilityPredicates{}).Matches(bare) != true {
		t.Error("an empty predicate set did not match a bare worker")
	}
	if !(protocol.CapabilityPredicates{}).Empty() {
		t.Error("the zero predicates are not empty")
	}

	// Workers with missing or false GPU must fail closed even if stale VRAM/arch is populated,
	// and non-finite/negative VRAM requests fail closed.
	staleNoGPU := protocol.Declaration{OS: "linux", Arch: "amd64", GPU: &no, GPUVRAMGiB: 24, GPUArch: "sm_90"}
	staleNilGPU := protocol.Declaration{OS: "linux", Arch: "amd64", GPUVRAMGiB: 24, GPUArch: "sm_90"}
	for _, d := range []protocol.Declaration{staleNoGPU, staleNilGPU} {
		if d.HasVRAM(8) {
			t.Errorf("HasVRAM succeeded without gpu=true: %+v", d)
		}
		if (protocol.CapabilityPredicates{GPUVRAMGiB: new(8.0)}).Matches(d) {
			t.Errorf("GPUVRAMGiB matched declaration without gpu=true: %+v", d)
		}
		if (protocol.CapabilityPredicates{GPUArch: "sm_90"}).Matches(d) {
			t.Errorf("GPUArch matched declaration without gpu=true: %+v", d)
		}
	}
	for _, bad := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if worker.HasVRAM(bad) {
			t.Errorf("HasVRAM(%v) succeeded, want false", bad)
		}
	}
}

// TestCapabilityPredicatesJSONErrors rejects unknown fields and malformed predicate payloads.
func TestCapabilityPredicatesJSONErrors(t *testing.T) {
	t.Parallel()
	for _, in := range []string{
		`{"predicates": {"gpu_vram": 24}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`,
		`{"predicates": {"require_nested": true}, "cpu": 1, "mem_gib": 1, "disk_gib": 1}`,
		`{"predicates": "linux", "cpu": 1, "mem_gib": 1, "disk_gib": 1}`,
		`{"predicates": [], "cpu": 1, "mem_gib": 1, "disk_gib": 1}`,
	} {
		var r protocol.Requires
		if err := json.Unmarshal([]byte(in), &r); err == nil {
			t.Errorf("unmarshal %s: want error for malformed predicates, got %+v", in, r.Predicates)
		}
	}
	var p protocol.CapabilityPredicates
	if err := json.Unmarshal([]byte(`{"nested": true} extra`), &p); err == nil {
		t.Error("expected trailing token error on direct CapabilityPredicates unmarshal")
	}
}

// TestRequiresInvalidShortfallJSONSafeAndDescriptive checks that non-finite bounds
// sanitize Shortfall values for JSON marshaling and RequireRefusal explains predicate errors.
func TestRequiresInvalidShortfallJSONSafeAndDescriptive(t *testing.T) {
	t.Parallel()
	r := protocol.Requires{
		CPU:        protocol.AxisBounds{Min: math.NaN(), Max: math.Inf(1)},
		MemGiB:     protocol.Range(8, 2),
		DiskGiB:    protocol.Min(1),
		Predicates: &protocol.CapabilityPredicates{GPUVRAMGiB: new(-1.0)},
	}
	short := r.Validate()
	if len(short) != 3 {
		t.Fatalf("Validate = %+v, want 3 shortfalls", short)
	}
	if _, err := json.Marshal(short); err != nil {
		t.Fatalf("Shortfall JSON marshal failed on NaN/Inf bounds: %v", err)
	}
	for _, s := range short {
		if strings.Contains(s.String(), "free") {
			t.Errorf("invalid_requires shortfall %q should not claim free resources", s.String())
		}
	}
	refusal := protocol.RequireRefusal(r)
	for _, want := range []string{protocol.ReasonInvalidRequires, protocol.AxisCPU, protocol.AxisMem, "gpu_vram_gib"} {
		if !strings.Contains(refusal, want) {
			t.Errorf("RequireRefusal(%q) missing %q", refusal, want)
		}
	}
}

// TestDeclarationFieldsRoundTrip reads the optional live pressure/gate
// and GPU members, and proves a declaration that sets none is unchanged
// on the wire.
func TestDeclarationFieldsRoundTrip(t *testing.T) {
	t.Parallel()
	doc := `{
		"os": "linux", "arch": "amd64", "kvm": true, "nested": true,
		"backends": ["smolvm"], "run_slots": 2, "running": 1,
		"free": {"cpu": 4, "mem_gib": 8, "disk_gib": 20},
		"used": {"cpu": 2, "mem_gib": 4, "disk_gib": 10},
		"unmanaged": [],
		"deploy_env": "prod",
		"pressure": "high", "pressure_gate_open": false, "deferral_reason": "reserve_mem",
		"gpu": true, "gpu_vram_gib": 24, "gpu_arch": "sm_90"
	}`
	var d protocol.Declaration
	if err := json.Unmarshal([]byte(doc), &d); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if d.Pressure != "high" || d.PressureGateOpen == nil || *d.PressureGateOpen || d.AcceptsWork() {
		t.Fatalf("pressure gate %q/%v/%v, want high and closed", d.Pressure, d.PressureGateOpen, d.AcceptsWork())
	}
	if d.DeferralReason != "reserve_mem" || d.GPU == nil || !*d.GPU || d.GPUVRAMGiB != 24 || d.GPUArch != "sm_90" {
		t.Fatalf("gpu %+v", d)
	}
	if !d.HasVRAM(24) || d.HasVRAM(25) {
		t.Fatalf("HasVRAM(24) = %v, HasVRAM(25) should be false", d.HasVRAM(24))
	}

	bare, err := json.Marshal(protocol.Declaration{OS: "linux", Arch: "arm64", Backends: []string{}, Unmanaged: []protocol.Unmanaged{}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, key := range []string{"pressure", "pressure_gate_open", "deferral_reason", "gpu", "gpu_vram_gib", "gpu_arch"} {
		if strings.Contains(string(bare), `"`+key+`"`) {
			t.Errorf("a declaration that sets %s declared it: %s", key, bare)
		}
	}
	var back protocol.Declaration
	if err := json.Unmarshal(bare, &back); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	if !back.AcceptsWork() || back.HasVRAM(1) {
		t.Fatalf("a declaration with no gate or GPU accepts work=%v, has VRAM=%v", back.AcceptsWork(), back.HasVRAM(1))
	}
}

// TestReportFieldsRoundTrip reads the optional exit telemetry and
// pressure-yield handoff members, and proves the protocol 1 report is
// unchanged when they are absent.
func TestReportFieldsRoundTrip(t *testing.T) {
	t.Parallel()
	doc := `{
		"outcome": "failed", "reason": "pressure", "machine": "deleted",
		"allocated": {"cpu": 6, "mem_gib": 12, "disk_gib": 30},
		"peak": {"cpu_peak": 5.5, "mem_peak_gib": 11, "disk_peak_gib": 18},
		"yielded": true, "yield_reason": "pressure", "resume_snapshot_ref": "snap-7"
	}`
	var r protocol.Report
	if err := json.Unmarshal([]byte(doc), &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if r.Allocated == nil || *r.Allocated != (protocol.Term{CPU: 6, MemGiB: 12, DiskGiB: 30}) {
		t.Fatalf("allocated %+v", r.Allocated)
	}
	if r.Peak == nil || *r.Peak != (protocol.Peak{CPUPeak: 5.5, MemPeakGiB: 11, DiskPeakGiB: 18}) {
		t.Fatalf("peak %+v", r.Peak)
	}
	if !r.Yielded || r.YieldReason != "pressure" || r.ResumeSnapshotRef != "snap-7" {
		t.Fatalf("handoff %+v", r)
	}
	bare, err := json.Marshal(protocol.Report{Outcome: protocol.OutcomeSucceeded, Machine: protocol.MachineDeleted})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if want := `{"outcome":"succeeded","reason":"","machine":"deleted"}`; string(bare) != want {
		t.Fatalf("a bare report = %s, want the protocol 1 body %s", bare, want)
	}
}

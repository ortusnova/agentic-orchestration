package config

import (
	"math"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

const minimal = `{"worker_id":"worker-gpu-1","control_plane":{"url":"http://127.0.0.1:7690/"},
	"reserve":{"mem_gib":16},"floor":{"disk_gib":50},"state_dir":"/var/lib/worker-daemon"}`

func TestParseDefaults(t *testing.T) {
	c, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if c.ControlPlane.URL != "http://127.0.0.1:7690" || c.ControlPlane.IdentityHeader != "X-Sortie-Worker-Identity" ||
		c.RunSlots != 0 || c.DiskPath != c.StateDir || c.Smolvm.Binary != "smolvm" || c.LogLevel != "info" ||
		c.ReserveMemGiB() != 16 || c.FloorDiskGiB() != 50 {
		t.Errorf("defaults: %+v", c)
	}
	// With no deploy_env, machine_prefix or machine_label, the daemon
	// declares no environment and names and labels machines as before.
	if k, v := c.Label(); c.DeployEnv != "" || c.MachinePrefix != "wd-" || k != "worker-daemon.worker" || v != "worker-gpu-1" {
		t.Errorf("environment defaults: deploy_env %q, machine_prefix %q, machine_label %s=%s", c.DeployEnv, c.MachinePrefix, k, v)
	}
}

// Scenario: worker-side agy_acp configuration was decommissioned under
// control-plane-acp-gateway; any presence of agy_acp fails closed with an
// actionable migration diagnostic referencing control-plane-acp-gateway.
func TestParseRejectsDeprecatedAgyACP(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"populated", `"agy_acp":{"home_dir":"/home/worker","model":"gemini-4-neon-high","default":true}`},
		{"empty object", `"agy_acp":{}`},
		{"null", `"agy_acp":null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1",`+tc.raw, 1)
			_, err := Parse([]byte(doc))
			if err == nil {
				t.Fatalf("expected error rejecting deprecated agy_acp (%s)", tc.name)
			}
			msg := err.Error()
			if !strings.Contains(msg, "agy_acp") || !strings.Contains(msg, "control-plane-acp-gateway") || !strings.Contains(msg, "agent-factory-acp-gateway") {
				t.Errorf("error = %q, want diagnostic naming agy_acp, control-plane-acp-gateway, and agent-factory-acp-gateway", msg)
			}
		})
	}
}

func TestParseEnvironment(t *testing.T) {
	doc := strings.Replace(minimal, `"worker_id":"worker-gpu-1"`,
		`"worker_id":"worker-gpu-1","deploy_env":"test-a","machine_prefix":"wd-test-a-","machine_label":"ortus-nova.worker=test-a/worker-gpu-1"`, 1)
	c, err := Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if k, v := c.Label(); c.DeployEnv != "test-a" || c.MachinePrefix != "wd-test-a-" || k != "ortus-nova.worker" || v != "test-a/worker-gpu-1" {
		t.Errorf("deploy_env %q, machine_prefix %q, machine_label %s=%s", c.DeployEnv, c.MachinePrefix, k, v)
	}
}

// Scenario: run_slots follows the host. Without run_slots, a worker
// runs as many smallest jobs as its CPUs and memory above the reserve
// hold, at least one; run_slots overrides it.
func TestSlotsFollowTheHost(t *testing.T) {
	c, err := Parse([]byte(`{"worker_id":"worker-gpu-1","control_plane":{"url":"http://h"},
		"reserve":{"mem_gib":8,"cpu":2},"floor":{"disk_gib":50},
		"smallest_job":{"cpu":4,"mem_gib":8,"disk_gib":20},"state_dir":"/s"}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		cpus, mem float64
		want      int
	}{
		{"worker-gpu-1, 32 CPUs and 91.8 GiB", 32, 91.8, 7},
		{"p1, 22 CPUs and 62 GiB", 22, 62, 5},
		{"memory bounds it", 32, 40, 4},
		{"an exact fit", 18, 40, 4},
		{"too small for one job still runs one", 2, 4, 1},
		{"no memory figure", 32, 0, 1},
	} {
		if got := c.Slots(tc.cpus, tc.mem); got != tc.want {
			t.Errorf("%s: %d slots, want %d", tc.name, got, tc.want)
		}
	}
	c.RunSlots = 2
	if got := c.Slots(32, 91.8); got != 2 {
		t.Errorf("run_slots 2: %d slots", got)
	}
	unsized, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if got := unsized.Slots(32, 91.8); got != 1 {
		t.Errorf("no smallest_job: %d slots, want 1", got)
	}
}

func TestParseRefuses(t *testing.T) {
	for name, tc := range map[string]struct{ doc, field string }{
		"no reserve":               {`{"worker_id":"w","control_plane":{"url":"http://h"},"floor":{"disk_gib":1},"state_dir":"/s"}`, "reserve.mem_gib"},
		"no floor":                 {`{"worker_id":"w","control_plane":{"url":"http://h"},"reserve":{"mem_gib":1},"state_dir":"/s"}`, "floor.disk_gib"},
		"no url":                   {`{"worker_id":"w","reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/s"}`, "control_plane.url"},
		"user in url":              {`{"worker_id":"w","control_plane":{"url":"https://u:p@h"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/s"}`, "control_plane.url"},
		"cert over http":           {`{"worker_id":"w","control_plane":{"url":"http://h","tls":{"cert_file":"/c","key_file":"/k"}},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/s"}`, "control_plane.tls"},
		"cert, no key":             {`{"worker_id":"w","control_plane":{"url":"https://h","tls":{"cert_file":"/c"}},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/s"}`, "control_plane.tls"},
		"negative":                 {`{"worker_id":"w","control_plane":{"url":"http://h"},"reserve":{"mem_gib":-1},"floor":{"disk_gib":1},"state_dir":"/s"}`, "reserve"},
		"unknown field":            {`{"worker_id":"w","model_key":"x"}`, "model_key"},
		"bad worker id":            {`{"worker_id":"a b"}`, "worker_id"},
		"bad deploy_env":           {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"Dev_1"`, 1), "deploy_env"},
		"bad prefix":               {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","machine_prefix":"wd dev"`, 1), "machine_prefix"},
		"label, no '='":            {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","machine_label":"ortus-nova.worker"`, 1), "machine_label"},
		"label, empty":             {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","machine_label":"ortus-nova.worker="`, 1), "machine_label"},
		"relative state":           {`{"worker_id":"w","control_plane":{"url":"http://h"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"s"}`, "state_dir"},
		"hatchet no env":           {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","hatchet":{"token_file":"/run/secrets/hatchet"}`, 1), "hatchet"},
		"hatchet rel tok":          {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"rel"}`, 1), "hatchet.token_file"},
		"hatchet rel rs config":    {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","release_steward_config":"rel.json"}`, 1), "hatchet.release_steward_config"},
		"hatchet rel steward wf":   {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","steward_workflows_config":"rel.yaml"}`, 1), "hatchet.steward_workflows_config"},
		"hatchet rel steward wc":   {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","steward_workclasses_config":"rel.json"}`, 1), "hatchet.steward_workclasses_config"},
		"hatchet bad steward role": {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","steward_roles":["unknown-steward"]}`, 1), "hatchet.steward_roles"},
		"hatchet reserved label":   {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","extra_labels":{"deploy_env":"dev"}}`, 1), "hatchet.extra_labels.deploy_env"},
		"deprecated agy_acp":       {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","agy_acp":{"home_dir":"/home/worker"}`, 1), "control-plane-acp-gateway"},
		"hatchet reserved gate":    {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","extra_labels":{"pressure_gate_open":"true"}}`, 1), "hatchet.extra_labels.pressure_gate_open"},
		"hatchet bad vram":         {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","gpu_vram_gib":-1}`, 1), "hatchet.gpu_vram_gib"},
		"hatchet gpu none vram":    {strings.Replace(minimal, `"worker_id":"worker-gpu-1"`, `"worker_id":"worker-gpu-1","deploy_env":"prod","hatchet":{"token_file":"/tok","gpu":"none","gpu_vram_gib":24}`, 1), "hatchet.gpu_vram_gib"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.doc))
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want one naming %s", err, tc.field)
			}
		})
	}
}

func TestPackAndUsageCommand(t *testing.T) {
	c, err := Parse([]byte(strings.Replace(minimal, `"state_dir"`, `"smolvm":{"packs":{"ghcr.io/x/agent:1":"/packs/a.smolmachine"},"pack_dir":"/packs"},
		"usage_commands":{"opencode":["agent-usage","opencode"],"*":["agent-usage"]},"state_dir"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if p, err := c.Smolvm.Pack("ghcr.io/x/agent:1"); err != nil || p != "/packs/a.smolmachine" {
		t.Errorf("Pack = %s, %v", p, err)
	}
	if p, err := c.Smolvm.Pack("../../etc/b.smolmachine"); err != nil || p != "/packs/b.smolmachine" {
		t.Errorf("Pack by base name = %s, %v", p, err)
	}
	if _, err := c.Smolvm.Pack("ghcr.io/x/other:1"); err == nil {
		t.Error("an unknown image should have no pack")
	}
	if got := c.UsageCommand("/usr/bin/opencode"); len(got) != 2 {
		t.Errorf("opencode usage = %v", got)
	}
	if got := c.UsageCommand("claude-agent-acp"); len(got) != 1 {
		t.Errorf("default usage = %v", got)
	}
}

func TestParseImages(t *testing.T) {
	// Default fail-closed: env_files without allow_unsafe_env_files is rejected.
	docForbidden := strings.Replace(minimal, `"state_dir"`, `"smolvm":{"images":{"custom.smolmachine":{"env_files":{"VM_AGE_KEY":"/s/inputs/vm-age/keys.txt"}}}},"state_dir"`, 1)
	if _, err := Parse([]byte(docForbidden)); err == nil || !strings.Contains(err.Error(), "env_files") {
		t.Fatalf("expected fail-closed error for env_files without allow_unsafe_env_files, got %v", err)
	}

	// Explicit unsafe dev opt-in allows smolvm env_files with validation.
	doc := strings.Replace(minimal, `"state_dir"`, `"smolvm":{"allow_unsafe_env_files":true,"images":{"custom.smolmachine":{"user":"builder","lib_dir":"/k",
		"mounts":[{"host":"/c/sources","guest":"/home/builder/.cache/sources","read_only":true},
		{"host":"/s/recorder","guest":"/var/log/recorder","per_job":true}],
		"env_files":{"VM_AGE_KEY":"/s/inputs/vm-age/keys.txt"},"setup":["true"]}}},"state_dir"`, 1)
	c, err := Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	img := c.Smolvm.Images["custom.smolmachine"]
	if img.User != "builder" || len(img.Mounts) != 2 || !img.Mounts[0].ReadOnly || !img.Mounts[1].PerJob ||
		img.EnvFiles["VM_AGE_KEY"] == "" || len(img.Setup) != 1 {
		t.Errorf("image = %+v", img)
	}
	for name, tc := range map[string]struct{ image, field string }{
		"relative host":   {`{"mounts":[{"host":"c","guest":"/g"}]}`, "mounts[0]"},
		"colon":           {`{"mounts":[{"host":"/c:d","guest":"/g"}]}`, "mounts[0]"},
		"over workspace":  {`{"mounts":[{"host":"/c","guest":"/workspace/x"}]}`, "mounts[0].guest"},
		"over the share":  {`{"mounts":[{"host":"/c","guest":"/run"}]}`, "mounts[0].guest"},
		"bad variable":    {`{"env_files":{"A-B":"/f"}}`, "env_files"},
		"bad plain name":  {`{"env":{"1A":"x"}}`, "env"},
		"env twice":       {`{"env":{"A":"x"},"env_files":{"A":"/f"}}`, "env.A"},
		"relative file":   {`{"env_files":{"A":"f"}}`, "env_files.A"},
		"relative kernel": {`{"lib_dir":"k"}`, "lib_dir"},
		"empty setup":     {`{"setup":[" "]}`, "setup[0]"},
		"unknown key":     {`{"net":"virtio"}`, "net"},
	} {
		t.Run(name, func(t *testing.T) {
			doc := strings.Replace(minimal, `"state_dir"`, `"smolvm":{"allow_unsafe_env_files":true,"images":{"i":`+tc.image+`}},"state_dir"`, 1)
			_, err := Parse([]byte(doc))
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want one naming %s", err, tc.field)
			}
		})
	}
}

// Scenario: proportional-plus-floor reserves. An axis reserve is
// max(fixed, pct * total) on the shapes the fleet runs; the default
// shares keep a tenth of the CPUs and memory and a twentieth of the
// disk when a host names no fixed figures or shares.
func TestReservesProportionalPlusFloor(t *testing.T) {
	c, err := Parse([]byte(`{"worker_id":"w","control_plane":{"url":"http://h"},
		"reserve":{"cpu_pct":10,"mem_pct":10},"floor":{"disk_pct":5},"state_dir":"/s"}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                  string
		cpus, mem, disk       float64
		cpu, wantMem, wantDsk float64
	}{
		{"4C/16G laptop, 500G disk", 4, 16, 500, 0.4, 1.6, 25},
		{"32C/91G worker-gpu-1, 2T disk", 32, 91, 2000, 3.2, 9.1, 100},
		{"a Talos node, 16C/64G, 1T", 16, 64, 1000, 1.6, 6.4, 50},
	} {
		if got := c.ReserveCPU(tc.cpus); got != tc.cpu {
			t.Errorf("%s: cpu reserve %g, want %g", tc.name, got, tc.cpu)
		}
		if got := c.ReserveMemFor(tc.mem); got != tc.wantMem {
			t.Errorf("%s: mem reserve %g, want %g", tc.name, got, tc.wantMem)
		}
		if got := c.FloorDiskFor(tc.disk); got != tc.wantDsk {
			t.Errorf("%s: disk floor %g, want %g", tc.name, got, tc.wantDsk)
		}
	}

	// A floor and a share together: whichever is larger wins on each
	// host size.
	p, err := Parse([]byte(`{"worker_id":"w","control_plane":{"url":"http://h"},
		"reserve":{"cpu":8,"cpu_pct":10,"mem_gib":16,"mem_pct":10},
		"floor":{"disk_gib":50,"disk_pct":5},"state_dir":"/s"}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		cpus, mem, disk       float64
		cpu, wantMem, wantDsk float64
	}{
		{4, 16, 500, 8, 16, 50},       // the floors win
		{32, 91, 2000, 8, 16, 100},    // the CPU and memory floors, the disk share
		{160, 400, 4000, 16, 40, 200}, // the shares win
	} {
		if got := p.ReserveCPU(tc.cpus); got != tc.cpu {
			t.Errorf("%g CPUs: %g, want %g", tc.cpus, got, tc.cpu)
		}
		if got := p.ReserveMemFor(tc.mem); got != tc.wantMem {
			t.Errorf("%g GiB: %g, want %g", tc.mem, got, tc.wantMem)
		}
		if got := p.FloorDiskFor(tc.disk); got != tc.wantDsk {
			t.Errorf("%g GiB disk: %g, want %g", tc.disk, got, tc.wantDsk)
		}
	}
}

// A configuration written before the proportional reserves keeps
// exactly its fixed figures: no share is added behind its back, and
// run_slots stays capacity driven at 0.
func TestReservesAreBackwardCompatible(t *testing.T) {
	c, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if c.Reserve.CPUPct != 0 || c.Reserve.MemPct != 0 || c.Floor.DiskPct != 0 {
		t.Errorf("shares invented: %+v %+v", c.Reserve, c.Floor)
	}
	for _, cpus := range []float64{4, 32, 160} {
		if got := c.ReserveCPU(cpus); got != 0 {
			t.Errorf("%g CPUs: fixed reserve %g, want 0", cpus, got)
		}
	}
	if got := c.ReserveMemFor(91); got != 16 {
		t.Errorf("memory reserve %g, want 16", got)
	}
	if got := c.FloorDiskFor(2000); got != 50 {
		t.Errorf("disk floor %g, want 50", got)
	}
	if c.RunSlots != 0 {
		t.Errorf("run_slots %d, want 0 (capacity driven)", c.RunSlots)
	}
	// Slots stay what they were: capacity driven on the host's own
	// figures.
	if got := c.Slots(32, 91.8); got != 1 {
		t.Errorf("no smallest_job: %d slots, want 1", got)
	}
}

// Scenario: the pressure block. Its recovery watermark defaults below
// its high one, and a sustained yield defaults to 30 s.
func TestPressureDefaultsAndHysteresis(t *testing.T) {
	c, err := Parse([]byte(strings.Replace(minimal, `"state_dir"`, `"pressure":{"high_pct":25},"state_dir"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	p := c.PressureSettings()
	if p.HighPct != 25 || p.RecoveryPct != 12.5 {
		t.Errorf("watermarks: high %g recovery %g, want 25 and 12.5", p.HighPct, p.RecoveryPct)
	}
	if p.SwapInPagesPerSec != DefaultSwapInPagesPerSec {
		t.Errorf("swap-in threshold %g", p.SwapInPagesPerSec)
	}
	if p.YieldAfter.Seconds != 30 || p.YieldAfter.Nanoseconds() != 30_000_000_000 {
		t.Errorf("yield_after %g s, want 30", p.YieldAfter.Seconds)
	}

	// An absent block reads as the defaults without being created.
	if c, err := Parse([]byte(minimal)); err != nil || c.Pressure != nil || c.PressureSettings().HighPct != DefaultPressureHighPct {
		t.Errorf("absent pressure block: %+v, %v", c.Pressure, err)
	}

	// A duration string is read as well as a number of seconds.
	d, err := Parse([]byte(strings.Replace(minimal, `"state_dir"`, `"pressure":{"yield_after":"1m30s","swap_in_pages_per_sec":5},"state_dir"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if got := d.PressureSettings().YieldAfter.Seconds; got != 90 {
		t.Errorf(`yield_after "1m30s" = %g s, want 90`, got)
	}

	for name, tc := range map[string]struct{ block, field string }{
		"recovery not below high":  {`{"high_pct":20,"recovery_pct":20}`, "pressure.recovery_pct"},
		"negative high":            {`{"high_pct":-1}`, "pressure.high_pct"},
		"high over 100":            {`{"high_pct":101}`, "pressure.high_pct"},
		"negative swap-in":         {`{"swap_in_pages_per_sec":-1}`, "pressure.swap_in_pages_per_sec"},
		"yield_after too short":    {`{"yield_after":0.5}`, "pressure.yield_after"},
		"yield_after overflows":    {`{"yield_after":1e12}`, "pressure.yield_after"},
		"yield_after a bad string": {`{"yield_after":"soon"}`, "pressure.yield_after"},
	} {
		t.Run(name, func(t *testing.T) {
			doc := strings.Replace(minimal, `"state_dir"`, `"pressure":`+tc.block+`,"state_dir"`, 1)
			if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want one naming %s", err, tc.field)
			}
		})
	}
}

// Scenario: the cgroup block. It defaults to the ortus-sandboxes.slice
// at low weights, a nice task, a first-to-kill sandbox and a soft
// memory limit.
func TestCgroupDefaultsAndValidation(t *testing.T) {
	c, err := Parse([]byte(strings.Replace(minimal, `"state_dir"`, `"cgroup":{},"state_dir"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	g := c.CgroupSettings()
	if g.Slice != "ortus-sandboxes.slice" || g.CPUWeight != 15 || g.IOWeight != 15 || g.Nice != 10 ||
		g.OOMScoreAdjust != 500 || g.MemoryHighPct != 90 {
		t.Errorf("cgroup defaults: %+v", g)
	}
	if c.Cgroup == nil {
		t.Error("an explicit block should be filled in")
	}
	// Absent, it reads as the defaults without being created.
	if plain, err := Parse([]byte(minimal)); err != nil || plain.Cgroup != nil || plain.CgroupSettings().Slice != DefaultCgroupSlice {
		t.Errorf("absent cgroup block: %+v, %v", plain.Cgroup, err)
	}

	custom, err := Parse([]byte(strings.Replace(minimal, `"state_dir"`,
		`"cgroup":{"slice":"ortus-nova.slice/agents.slice","cpu_weight":10,"io_weight":5,"nice":5,
		"oom_score_adjust":800,"memory_high_pct":80},"state_dir"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if g := custom.CgroupSettings(); g.Slice != "ortus-nova.slice/agents.slice" || g.CPUWeight != 10 || g.Nice != 5 {
		t.Errorf("custom cgroup: %+v", g)
	}

	for name, tc := range map[string]struct{ block, field string }{
		"bare name":      {`{"slice":"sandboxes"}`, "cgroup.slice"},
		"dot slice":      {`{"slice":".slice"}`, "cgroup.slice"},
		"dotdot slice":   {`{"slice":"..slice"}`, "cgroup.slice"},
		"hidden slice":   {`{"slice":"ortus.slice/.hidden.slice"}`, "cgroup.slice"},
		"inner dotdot":   {`{"slice":"a..b.slice"}`, "cgroup.slice"},
		"absolute":       {`{"slice":"/ortus-sandboxes.slice"}`, "cgroup.slice"},
		"bad cpu weight": {`{"cpu_weight":20000}`, "cgroup.cpu_weight"},
		"bad io weight":  {`{"io_weight":-1}`, "cgroup.io_weight"},
		"bad nice":       {`{"nice":20}`, "cgroup.nice"},
		"bad oom score":  {`{"oom_score_adjust":2000}`, "cgroup.oom_score_adjust"},
		"bad memory pct": {`{"memory_high_pct":101}`, "cgroup.memory_high_pct"},
	} {
		t.Run(name, func(t *testing.T) {
			doc := strings.Replace(minimal, `"state_dir"`, `"cgroup":`+tc.block+`,"state_dir"`, 1)
			if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want one naming %s", err, tc.field)
			}
		})
	}
}

// The operator guide's recommended reserve is proportional-plus-floor:
// a laptop keeps its floors, a big host its shares.
func TestRecommendedReserves(t *testing.T) {
	reserve, floor := RecommendedReserves()
	c := Config{Reserve: &reserve, Floor: &floor}
	for _, tc := range []struct {
		name                  string
		cpus, mem, disk       float64
		cpu, wantMem, wantDsk float64
	}{
		{"4C/16G laptop", 4, 16, 500, 2, 16, 50},
		{"32C/91G worker-gpu-1, 2T disk", 32, 91, 2000, 3.2, 16, 100},
		{"160C/400G host", 160, 400, 4000, 16, 40, 200},
	} {
		if got := c.ReserveCPU(tc.cpus); got != tc.cpu {
			t.Errorf("%s: cpu %g, want %g", tc.name, got, tc.cpu)
		}
		if got := c.ReserveMemFor(tc.mem); got != tc.wantMem {
			t.Errorf("%s: mem %g, want %g", tc.name, got, tc.wantMem)
		}
		if got := c.FloorDiskFor(tc.disk); got != tc.wantDsk {
			t.Errorf("%s: disk %g, want %g", tc.name, got, tc.wantDsk)
		}
	}
}

func TestConfigOutOfBox4C16GAndEdgeGuards(t *testing.T) {
	// 4C / 16 GiB host with proportional-plus-floor reserves and run_slots: 0.
	c, err := Parse([]byte(`{"worker_id":"laptop","control_plane":{"url":"http://h"},
		"reserve":{"cpu":1,"cpu_pct":15,"mem_gib":4,"mem_pct":15},
		"floor":{"disk_gib":10,"disk_pct":10},
		"smallest_job":{"cpu":2,"mem_gib":4,"disk_gib":20},"state_dir":"/s"}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.RunSlots != 0 {
		t.Fatalf("RunSlots = %d, want 0", c.RunSlots)
	}
	if got := c.Slots(4, 16); got != 1 {
		t.Errorf("4C/16G Slots = %d, want 1", got)
	}
	if c.ReserveCPU(math.NaN()) != 1 || c.ReserveMemFor(math.Inf(1)) != 4 {
		t.Errorf("non-finite totals leaked: cpu=%v mem=%v", c.ReserveCPU(math.NaN()), c.ReserveMemFor(math.Inf(1)))
	}
	if ns := (Duration{Seconds: 1e12}).Nanoseconds(); ns != math.MaxInt64 {
		t.Errorf("Duration(1e12).Nanoseconds() = %d, want MaxInt64", ns)
	}
	if ns := (Duration{Seconds: math.NaN()}).Nanoseconds(); ns != 0 {
		t.Errorf("Duration(NaN).Nanoseconds() = %d, want 0", ns)
	}
}

func TestBackendDefaultsAndK8sSandboxConfig(t *testing.T) {
	// Default config leaves smolvm 100% unchanged and k8s_sandbox absent.
	def, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if def.Backend != BackendSmolvm {
		t.Fatalf("default Backend = %q, want %q", def.Backend, BackendSmolvm)
	}
	if def.K8sSandbox != nil {
		t.Fatalf("default K8sSandbox = %+v, want nil", def.K8sSandbox)
	}
	if def.Smolvm.Binary != "smolvm" {
		t.Fatalf("default Smolvm.Binary = %q, want smolvm", def.Smolvm.Binary)
	}

	// Opt-in k8s-sandbox with full settings parses and fills defaults.
	doc := strings.Replace(minimal, `"state_dir"`,
		`"backend":"k8s-sandbox","k8s_sandbox":{`+
			`"api_server":"https://k8s.internal:6443/",`+
			`"namespace":"agent-sandboxes",`+
			`"template":"gvisor-restricted",`+
			`"warm_pool":"agent-gvisor-warm",`+
			`"image":"ghcr.io/ortusnova/agent:v1",`+
			`"run_as_user":1000,"run_as_group":1000,`+
			`"tls":{"ca_file":"/etc/k8s/ca.crt","cert_file":"/etc/k8s/client.crt","key_file":"/etc/k8s/client.key"},`+
			`"token_file":"/var/run/secrets/kubernetes.io/serviceaccount/token",`+
			`"ready_timeout":"90s",`+
			`"forwarder_host":"10.244.0.9",`+
			`"forwarder_addrs":{"egress":"cp-egress.sandboxes.svc:47801"},`+
			`"sandbox_register_url":"http://agent-factory-acp-gateway.homelab.svc:7692/"`+
			`},"state_dir"`, 1)
	cfg, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse(k8s-sandbox) = %v", err)
	}
	if cfg.Backend != BackendK8sSandbox {
		t.Fatalf("Backend = %q, want %q", cfg.Backend, BackendK8sSandbox)
	}
	ks := cfg.K8sSandboxSettings()
	if ks.APIServer != "https://k8s.internal:6443" || ks.Namespace != "agent-sandboxes" ||
		ks.Template != "gvisor-restricted" || ks.WarmPool != "agent-gvisor-warm" ||
		ks.ContainerName != DefaultK8sContainerName ||
		ks.ReadyTimeout.Seconds != 90 || ks.ForwarderHost != "10.244.0.9" ||
		ks.ForwarderAddrs["egress"] != "cp-egress.sandboxes.svc:47801" ||
		ks.SandboxRegisterURL != "http://agent-factory-acp-gateway.homelab.svc:7692" {
		t.Fatalf("k8s_sandbox settings = %+v", ks)
	}

	// Hatchet acp_gateway block validates cleanly.
	hatDoc := strings.Replace(minimal, `"state_dir"`,
		`"deploy_env":"prod","hatchet":{"token_file":"/tok","acp_gateway":{"url":"http://acp-gateway.homelab.svc:7692/","token_file":"/run/secrets/gw-token","policy":"build","sandbox_mode":"tunnel","sandbox_url":"https://talos-prod:31443/acp-tunnel/","fallback_command":["agent-acp","--model","build"]}},"state_dir"`, 1)
	hatCfg, err := Parse([]byte(hatDoc))
	if err != nil {
		t.Fatalf("Parse(hatchet.acp_gateway) = %v", err)
	}
	gw := hatCfg.Hatchet.ACPGateway
	if gw == nil || gw.URL != "http://acp-gateway.homelab.svc:7692" || gw.SandboxURL != "https://talos-prod:31443/acp-tunnel" || gw.Policy != "build" || gw.SandboxMode != protocol.SandboxTunnelModeTunnel || len(gw.FallbackCommand) != 3 {
		t.Fatalf("hatchet.acp_gateway = %+v", gw)
	}

	// Validation refusals.
	for name, tc := range map[string]struct{ patch, field string }{
		"unknown backend":       {`"backend":"docker"`, "backend"},
		"http api_server":       {`"backend":"k8s-sandbox","k8s_sandbox":{"api_server":"http://127.0.0.1:8080"}`, "k8s_sandbox.api_server"},
		"relative kubeconfig":   {`"backend":"k8s-sandbox","k8s_sandbox":{"kubeconfig":"rel/kubeconfig"}`, "k8s_sandbox.kubeconfig"},
		"bad namespace":         {`"backend":"k8s-sandbox","k8s_sandbox":{"namespace":"Bad_NS"}`, "k8s_sandbox.namespace"},
		"bad warm_pool":         {`"backend":"k8s-sandbox","k8s_sandbox":{"warm_pool":"Bad_Pool"}`, "k8s_sandbox.warm_pool"},
		"root run_as_user":      {`"backend":"k8s-sandbox","k8s_sandbox":{"run_as_user":0}`, "k8s_sandbox.run_as_user"},
		"negative run_as_group": {`"backend":"k8s-sandbox","k8s_sandbox":{"run_as_group":-1}`, "k8s_sandbox.run_as_group"},
		"cert without key":      {`"backend":"k8s-sandbox","k8s_sandbox":{"tls":{"cert_file":"/c"}}`, "k8s_sandbox.tls"},
		"relative token_file":   {`"backend":"k8s-sandbox","k8s_sandbox":{"token_file":"tok"}`, "k8s_sandbox.token_file"},
		"bad forwarder_addrs":   {`"backend":"k8s-sandbox","k8s_sandbox":{"forwarder_addrs":{"egress":"not-a-host-port"}}`, "k8s_sandbox.forwarder_addrs.egress"},
		"bad sandbox_reg_url":   {`"backend":"k8s-sandbox","k8s_sandbox":{"sandbox_register_url":"ftp://bad"}`, "k8s_sandbox.sandbox_register_url"},
		"hatchet gw bad url":    {`"deploy_env":"prod","hatchet":{"token_file":"/tok","acp_gateway":{"url":"ftp://bad","token_file":"/gw"}}`, "hatchet.acp_gateway.url"},
		"hatchet gw rel token":  {`"deploy_env":"prod","hatchet":{"token_file":"/tok","acp_gateway":{"url":"http://gw:7692","token_file":"rel"}}`, "hatchet.acp_gateway.token_file"},
		"hatchet gw bad mode":   {`"deploy_env":"prod","hatchet":{"token_file":"/tok","acp_gateway":{"url":"http://gw:7692","token_file":"/gw","sandbox_mode":"bogus"}}`, "hatchet.acp_gateway.sandbox_mode"},
		"hatchet gw empty fb":   {`"deploy_env":"prod","hatchet":{"token_file":"/tok","acp_gateway":{"url":"http://gw:7692","token_file":"/gw","fallback_command":[""]}}`, "hatchet.acp_gateway.fallback_command"},
	} {
		t.Run(name, func(t *testing.T) {
			badDoc := strings.Replace(minimal, `"state_dir"`, tc.patch+`,"state_dir"`, 1)
			if _, err := Parse([]byte(badDoc)); err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want one naming %s", err, tc.field)
			}
		})
	}
}

func TestHatchetExtraLabelsRejectsPackAndBaselinePrefixes(t *testing.T) {
	for name, tc := range map[string]struct {
		doc   string
		field string
	}{
		"pack prefix": {
			doc:   `{"worker_id":"worker-a","deploy_env":"prod","control_plane":{"url":"https://cp.example"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/tok","extra_labels":{"pack_homelab_smolmachine":"true"}}}`,
			field: "hatchet.extra_labels.pack_homelab_smolmachine",
		},
		"baseline prefix": {
			doc:   `{"worker_id":"worker-a","deploy_env":"prod","control_plane":{"url":"https://cp.example"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/tok","extra_labels":{"baseline_ci_master":"fake"}}}`,
			field: "hatchet.extra_labels.baseline_ci_master",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.doc)); err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("Parse err = %v, want error naming %s", err, tc.field)
			}
		})
	}
}

func TestEnableSortiePollingDefaultsFalse(t *testing.T) {
	base := `{"worker_id":"worker-a","deploy_env":"prod","control_plane":{"url":"https://cp.example"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/run/worker/hatchet-token"}}`
	cfg, err := Parse([]byte(base))
	if err != nil {
		t.Fatalf("Parse default: %v", err)
	}
	if cfg.EnableSortiePolling {
		t.Fatal("EnableSortiePolling defaulted to true, want false")
	}

	optIn := `{"worker_id":"worker-a","deploy_env":"prod","control_plane":{"url":"https://cp.example"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","enable_sortie_polling":true}`
	cfgOptIn, err := Parse([]byte(optIn))
	if err != nil {
		t.Fatalf("Parse opt-in: %v", err)
	}
	if !cfgOptIn.EnableSortiePolling {
		t.Fatal("EnableSortiePolling opt-in parsed false, want true")
	}
}

func TestK8sSandboxRuntimeClassConfig(t *testing.T) {
	// Omitted runtime_class remains nil (fail-closed default "gvisor" in k8ssandbox).
	base := strings.Replace(minimal, `"state_dir"`, `"backend":"k8s-sandbox","k8s_sandbox":{"template":"ao-sandbox"},"state_dir"`, 1)
	cfg, err := Parse([]byte(base))
	if err != nil {
		t.Fatalf("Parse default k8s_sandbox: %v", err)
	}
	if cfg.K8sSandboxSettings().RuntimeClass != nil {
		t.Fatalf("default RuntimeClass = %v, want nil", *cfg.K8sSandboxSettings().RuntimeClass)
	}

	// Explicit "" and "runc" parse cleanly.
	for _, rc := range []string{"", "runc", "gvisor"} {
		doc := strings.Replace(minimal, `"state_dir"`, `"backend":"k8s-sandbox","k8s_sandbox":{"template":"ao-sandbox","runtime_class":"`+rc+`"},"state_dir"`, 1)
		c, err := Parse([]byte(doc))
		if err != nil {
			t.Fatalf("Parse runtime_class=%q: %v", rc, err)
		}
		if c.K8sSandboxSettings().RuntimeClass == nil || *c.K8sSandboxSettings().RuntimeClass != rc {
			t.Fatalf("RuntimeClass = %v, want %q", c.K8sSandboxSettings().RuntimeClass, rc)
		}
	}

	// Invalid runtime_class fails validation.
	bad := strings.Replace(minimal, `"state_dir"`, `"backend":"k8s-sandbox","k8s_sandbox":{"runtime_class":"BAD..CLASS"},"state_dir"`, 1)
	if _, err := Parse([]byte(bad)); err == nil || !strings.Contains(err.Error(), "k8s_sandbox.runtime_class") {
		t.Fatalf("invalid runtime_class err = %v, want k8s_sandbox.runtime_class error", err)
	}
}

func TestHatchetBaselineAndOrphanGCConfig(t *testing.T) {
	doc := `{"worker_id":"worker-a","deploy_env":"dev","control_plane":{"url":"http://ao-control:8793"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/run/worker/hatchet-token","baseline_name":"ci-base","baseline_compat_hash":"aabbccddeeff0011","baseline_refresh_command":["/opt/bin/refresh.sh","--non-interactive"],"orphan_gc_command":["/opt/bin/gc.sh","--ttl","60"],"orphan_gc_interval":"5m"}}`
	cfg, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse baseline/GC config: %v", err)
	}
	if cfg.Hatchet.EffectiveBaselineName() != "ci-base" || cfg.Hatchet.BaselineCompatHash != "aabbccddeeff0011" {
		t.Fatalf("unexpected baseline fields: %+v", cfg.Hatchet)
	}
	if len(cfg.Hatchet.BaselineRefreshCommand) != 2 || len(cfg.Hatchet.OrphanGCCommand) != 3 {
		t.Fatalf("unexpected commands: refresh=%v gc=%v", cfg.Hatchet.BaselineRefreshCommand, cfg.Hatchet.OrphanGCCommand)
	}
	if cfg.Hatchet.OrphanGCInterval.Seconds != 300 {
		t.Fatalf("OrphanGCInterval = %v, want 300s", cfg.Hatchet.OrphanGCInterval.Seconds)
	}

	// Default baseline_name is "ci-base".
	defDoc := `{"worker_id":"worker-a","deploy_env":"dev","control_plane":{"url":"http://ao-control:8793"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/run/worker/hatchet-token"}}`
	defCfg, err := Parse([]byte(defDoc))
	if err != nil || defCfg.Hatchet.EffectiveBaselineName() != DefaultBaselineName {
		t.Fatalf("default baseline name = %q err=%v", defCfg.Hatchet.EffectiveBaselineName(), err)
	}

	// Relative refresh or GC command paths must fail closed.
	for _, badField := range []string{
		`"baseline_refresh_command":["relative/refresh.sh"]`,
		`"orphan_gc_command":["relative/gc.sh"]`,
		`"baseline_name":"../bad"`,
	} {
		badDoc := `{"worker_id":"worker-a","deploy_env":"dev","control_plane":{"url":"http://ao-control:8793"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/run/worker/hatchet-token",` + badField + `}}`
		if _, err := Parse([]byte(badDoc)); err == nil {
			t.Fatalf("expected error for %s", badField)
		}
	}
}

func TestHatchetForgeURLConfig(t *testing.T) {
	doc := `{"worker_id":"worker-a","deploy_env":"dev","control_plane":{"url":"http://ao-control:8793"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/run/worker/hatchet-token","forge_api_url":"http://fake-git:8091/","forge_git_url":"http://fake-git:8091/","forge_token_file":"/run/worker/forge-token"}}`
	cfg, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse forge URLs: %v", err)
	}
	if cfg.Hatchet.ForgeAPIURL != "http://fake-git:8091" || cfg.Hatchet.ForgeGitURL != "http://fake-git:8091" || cfg.Hatchet.ForgeTokenFile != "/run/worker/forge-token" {
		t.Fatalf("Hatchet forge fields = %+v", cfg.Hatchet)
	}
	for name, patch := range map[string]string{
		"bad forge_api_url":    `"forge_api_url":"ftp://fake-git"`,
		"bad forge_git_url":    `"forge_git_url":"http://user:pass@fake-git"`,
		"rel forge_token_file": `"forge_token_file":"relative/tok"`,
	} {
		t.Run(name, func(t *testing.T) {
			badDoc := `{"worker_id":"worker-a","deploy_env":"dev","control_plane":{"url":"http://ao-control:8793"},"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"/var/lib/wd","hatchet":{"token_file":"/run/worker/hatchet-token",` + patch + `}}`
			if _, err := Parse([]byte(badDoc)); err == nil {
				t.Fatalf("%s: expected validation error", name)
			}
		})
	}
}

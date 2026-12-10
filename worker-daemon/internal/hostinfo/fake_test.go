package hostinfo

import "errors"

// fakeSource is a host's fixtures: the bytes its kernel files hold, its
// counters, and a clock the test advances. A field left nil is a file
// the host does not have.
type fakeSource struct {
	now    Duration
	stat   []byte
	psi    map[string][]byte
	vmstat []byte
	// cgroup holds a slice's files by name: cpu.stat, memory.current,
	// memory.peak.
	cgroup map[string][]byte
	// mem is MemAvailable and MemTotal, in bytes.
	mem  [2]uint64
	disk map[string][2]uint64
	err  error
}

func (f *fakeSource) BootTime() Duration { return f.now }

func (f *fakeSource) Stat() (CPUTicks, bool, error) {
	if f.stat == nil {
		return CPUTicks{}, false, nil
	}
	return parseProcStat(f.stat, f.now)
}

func (f *fakeSource) Pressure(res string) (Pressure, bool, error) {
	b, ok := f.psi[res]
	if !ok {
		return Pressure{}, false, nil
	}
	p, err := parsePSI(b)
	return p, err == nil, err
}

func (f *fakeSource) SwapIn() (uint64, bool, error) {
	if f.vmstat == nil {
		return 0, false, nil
	}
	return parseSwapInPages(f.vmstat)
}

func (f *fakeSource) Cgroup(path string) (Cgroup, bool, error) {
	cpu, ok := f.cgroup["cpu.stat"]
	if !ok {
		return Cgroup{}, false, nil
	}
	usage, ok, err := parseCgroupUsage(cpu)
	if err != nil || !ok {
		return Cgroup{}, false, err
	}
	cg := Cgroup{Slice: path, Usage: SampledMicros{Value: usage, At: f.now}}
	current, _, _ := keyedUint(f.cgroup["memory.current"], "mem")
	peak, _, _ := keyedUint(f.cgroup["memory.peak"], "mem")
	cg.MemoryCurrentBytes, cg.MemoryPeakBytes = current, peak
	return cg, true, nil
}

func (f *fakeSource) Disk(path string) (total, available uint64, err error) {
	if f.err != nil {
		return 0, 0, f.err
	}
	d, ok := f.disk[path]
	if !ok {
		return 0, 0, errors.New("hostinfo: fake: no file system at " + path)
	}
	return d[0], d[1], nil
}

// env is the fake host's OS facts.
func (f *fakeSource) env(cpus int) *Environment {
	return &Environment{
		OS: "linux", Arch: "amd64", CPUs: cpus,
		MemInfo: func() (available, total uint64, err error) { return f.mem[0], f.mem[1], nil },
	}
}

// Package fakemachine is a machine backend for tests. A machine is a
// directory on this host: its commands run as host processes with only
// the environment they are given, and the guest paths
// [machine.GuestWorkspace] and [machine.GuestShare] map into it. Each
// forward listens on host loopback. It records everything a guest is
// given, so a test can look for what must not be there.
package fakemachine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// Backend creates fake machines under Dir.
type Backend struct {
	Dir string
	// BackendName is the backend the fake stands in for; default smolvm.
	BackendName string

	mu       sync.Mutex
	machines []*Machine
	foreign  []machine.Listed
	refused  map[string][]string
	// sandboxTokens holds, per machine name, every bearer token a
	// host-side tool server that is not given to the guest was started
	// with; a test reads them to prove the guest never holds one.
	sandboxTokens map[string][]string
	// stats holds per-machine ResourceStats configured before or during a run.
	stats map[string]machine.ResourceStats
}

// SetResourceStats configures the live and peak ResourceStats reported by
// the machine named name (whether already created or created later).
func (b *Backend) SetResourceStats(name string, stats machine.ResourceStats) {
	b.mu.Lock()
	if b.stats == nil {
		b.stats = map[string]machine.ResourceStats{}
	}
	b.stats[name] = stats
	var target *Machine
	for _, m := range b.machines {
		if m.spec.Name == name {
			target = m
			break
		}
	}
	b.mu.Unlock()
	if target != nil {
		target.SetResourceStats(stats)
	}
}

// RecordSandboxToken records that the host-side tool server of the
// machine named name was started with token. The fake keeps it apart from
// the spec and the guest's environment, so a test can look for it there.
func (b *Backend) RecordSandboxToken(name, token string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sandboxTokens == nil {
		b.sandboxTokens = map[string][]string{}
	}
	b.sandboxTokens[name] = append(b.sandboxTokens[name], token)
}

// SandboxTokens returns the host-side tool server tokens recorded for the
// machine named name.
func (b *Backend) SandboxTokens(name string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.sandboxTokens[name]...)
}

// Refuse records that the machine named name, now or once it exists,
// was refused host, as smolvm records an egress refusal.
func (b *Backend) Refuse(name, host string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.refused == nil {
		b.refused = map[string][]string{}
	}
	b.refused[name] = append(b.refused[name], host)
}

// EgressEvent is one refusal as the fake prints it.
type EgressEvent struct {
	Host   string `json:"host"`
	Action string `json:"action"`
}

// Name implements [machine.Backend].
func (b *Backend) Name() string {
	if b.BackendName == "" {
		return "smolvm"
	}
	return b.BackendName
}

// Available implements [machine.Backend].
func (b *Backend) Available(context.Context) error { return nil }

// AddForeign puts a machine on the host that the backend did not create,
// as a person or another program would; List lists it.
func (b *Backend) AddForeign(l machine.Listed) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.foreign = append(b.foreign, l)
}

// RemoveForeign takes a machine AddForeign put there off the host.
func (b *Backend) RemoveForeign(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.foreign = slices.DeleteFunc(b.foreign, func(l machine.Listed) bool { return l.Name == name })
}

// List implements [machine.Lister]: every machine created and not
// deleted, then the foreign ones.
func (b *Backend) List(context.Context) ([]machine.Listed, error) {
	var out []machine.Listed
	for _, m := range b.Machines() {
		if !m.Deleted() {
			out = append(out, machine.Listed{Name: m.spec.Name, Labels: m.spec.Labels, State: "running"})
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return append(out, b.foreign...), nil
}

// Machines returns every machine created so far.
func (b *Backend) Machines() []*Machine {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]*Machine(nil), b.machines...)
}

// Machine returns the machine named name, or nil.
func (b *Backend) Machine(name string) *Machine {
	for _, m := range b.Machines() {
		if m.spec.Name == name {
			return m
		}
	}
	return nil
}

// Reopen implements [machine.Reopener]: the machine named in spec,
// while it is not deleted.
func (b *Backend) Reopen(_ context.Context, spec machine.Spec) (machine.Machine, error) {
	if m := b.Machine(spec.Name); m != nil && !m.Deleted() {
		return m, nil
	}
	return nil, nil
}

// Create implements [machine.Backend].
func (b *Backend) Create(ctx context.Context, spec machine.Spec) (machine.Machine, error) {
	if err := machine.ValidateRepoMounts(spec.RepoMounts); err != nil {
		return nil, fmt.Errorf("fakemachine: %w", err)
	}
	root := filepath.Join(b.Dir, spec.Name)
	for _, d := range []string{"workspace", "home"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o750); err != nil {
			return nil, err
		}
	}
	mctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	m := &Machine{b: b, spec: spec, root: root, cancel: cancel, stopped: make(chan struct{}), addrs: map[string]string{}}
	for _, f := range spec.Forwards {
		var lc net.ListenConfig
		ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			m.shutdown()
			return nil, err
		}
		m.listeners = append(m.listeners, ln)
		m.addrs[f.Name] = ln.Addr().String()
		go serveForward(mctx, ln, f.HostSocket)
	}
	b.mu.Lock()
	if preset, ok := b.stats[spec.Name]; ok {
		m.stats = preset
	}
	b.machines = append(b.machines, m)
	b.mu.Unlock()
	return m, nil
}

func serveForward(ctx context.Context, ln net.Listener, socket string) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer func() { _ = c.Close() }()
			var d net.Dialer
			u, err := d.DialContext(ctx, "unix", socket)
			if err != nil {
				return
			}
			defer func() { _ = u.Close() }()
			done := make(chan struct{}, 2)
			go func() { _, _ = io.Copy(u, c); done <- struct{}{} }()
			go func() { _, _ = io.Copy(c, u); done <- struct{}{} }()
			<-done
		}()
	}
}

// ExecRecord is one command a machine was asked to run, as the guest
// sees it.
type ExecRecord struct {
	Argv    []string
	Env     []string
	Workdir string
}

// Machine is a fake machine.
type Machine struct {
	b         *Backend
	spec      machine.Spec
	root      string
	cancel    context.CancelFunc
	stopOnce  sync.Once
	stopped   chan struct{}
	listeners []net.Listener
	addrs     map[string]string

	mu        sync.Mutex
	execs     []ExecRecord
	stoppedAt time.Time
	deleted   bool
	stats     machine.ResourceStats
	statsErr  error
}

var _ machine.ResourceMeter = (*Machine)(nil)

// SetResourceStats sets the live and peak resource stats reported by this machine.
func (m *Machine) SetResourceStats(stats machine.ResourceStats) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats = stats
}

// SetResourceStatsError configures an error returned by ResourceStats.
func (m *Machine) SetResourceStatsError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statsErr = err
}

// ResourceStats implements [machine.ResourceMeter].
func (m *Machine) ResourceStats(context.Context) (machine.ResourceStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.statsErr != nil {
		return machine.ResourceStats{}, m.statsErr
	}
	return m.stats, nil
}

// Spec returns the spec the machine was created with.
func (m *Machine) Spec() machine.Spec { return m.spec }

// Root is the machine's directory.
func (m *Machine) Root() string { return m.root }

// Execs returns every command run so far.
func (m *Machine) Execs() []ExecRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]ExecRecord(nil), m.execs...)
}

// StoppedAt is when the machine was stopped or deleted; zero while it
// runs.
func (m *Machine) StoppedAt() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stoppedAt
}

// Deleted reports whether the machine was deleted.
func (m *Machine) Deleted() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.deleted
}

// Name implements [machine.Machine].
func (m *Machine) Name() string { return m.spec.Name }

// GuestAddr implements [machine.Machine].
func (m *Machine) GuestAddr(forward string) string { return m.addrs[forward] }

// HostPath maps a guest path into the machine's directory.
func (m *Machine) HostPath(guest string) string {
	return m.mapPaths(guest)
}

func (m *Machine) mapPaths(s string) string {
	s = strings.ReplaceAll(s, machine.GuestWorkspace, filepath.Join(m.root, "workspace"))
	if m.spec.Share != "" {
		s = strings.ReplaceAll(s, machine.GuestShare, m.spec.Share)
	}
	return s
}

// Exec implements [machine.Machine].
func (m *Machine) Exec(ctx context.Context, e machine.Exec) (int, error) {
	m.mu.Lock()
	m.execs = append(m.execs, ExecRecord{Argv: append([]string(nil), e.Argv...), Env: append([]string(nil), e.Env...), Workdir: e.Workdir})
	stopped := !m.stoppedAt.IsZero()
	m.mu.Unlock()
	if stopped {
		return -1, errors.New("fakemachine: machine is stopped")
	}
	if len(e.Argv) == 0 {
		return -1, errors.New("fakemachine: empty command")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	doneExec := make(chan struct{})
	defer close(doneExec)
	go func() {
		select {
		case <-m.stopped:
			cancel()
		case <-doneExec:
		}
	}()
	argv := make([]string, len(e.Argv))
	for i, a := range e.Argv {
		argv[i] = m.mapPaths(a)
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) // #nosec G204 -- a test backend runs what it is given
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + filepath.Join(m.root, "home")}
	for _, kv := range e.Env {
		cmd.Env = append(cmd.Env, m.mapPaths(kv))
	}
	cmd.Dir = filepath.Join(m.root, "home")
	if e.Workdir != "" {
		cmd.Dir = m.mapPaths(e.Workdir)
	}
	cmd.Stdout, cmd.Stderr = e.Stdout, e.Stderr
	cmd.WaitDelay = 2 * time.Second
	if err := machine.StartStdin(cmd, e.Stdin); err != nil {
		return -1, err
	}
	err := cmd.Run()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && ctx.Err() == nil {
		return exitErr.ExitCode(), nil
	}
	if err != nil {
		return -1, fmt.Errorf("fakemachine: %w", err)
	}
	return 0, nil
}

func (m *Machine) shutdown() {
	m.stopOnce.Do(func() {
		close(m.stopped)
	})
	m.cancel()
	for _, ln := range m.listeners {
		_ = ln.Close()
	}
}

// Stop implements [machine.Machine]: every command ends.
func (m *Machine) Stop(context.Context) error {
	m.shutdown()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stoppedAt.IsZero() {
		m.stoppedAt = time.Now()
	}
	return nil
}

// EgressEvents implements [machine.EgressEventer]: the refusals
// [Backend.Refuse] recorded, while the machine is not deleted, as
// smolvm forgets a deleted machine's.
func (m *Machine) EgressEvents(context.Context) ([]byte, error) {
	if m.Deleted() {
		return nil, errors.New("fakemachine: machine is deleted")
	}
	m.b.mu.Lock()
	hosts := slices.Clone(m.b.refused[m.spec.Name])
	m.b.mu.Unlock()
	events := make([]EgressEvent, 0, len(hosts))
	for _, h := range hosts {
		events = append(events, EgressEvent{Host: h, Action: "refused"})
	}
	return json.Marshal(events)
}

// Delete implements [machine.Machine]. The directory stays, so a test
// can read what the guest held. Directory write permissions inside the
// workspace are restored so temporary test directories clean up cleanly.
func (m *Machine) Delete(ctx context.Context) error {
	_ = m.Stop(ctx)
	wsRoot := filepath.Join(m.root, "workspace")
	if r, err := os.OpenRoot(wsRoot); err == nil {
		_ = filepath.WalkDir(wsRoot, func(p string, d os.DirEntry, werr error) error {
			if werr == nil && d.IsDir() && p != wsRoot {
				if rel, rerr := filepath.Rel(wsRoot, p); rerr == nil && rel != "." {
					_ = r.Chmod(rel, 0o750) // #nosec G302 -- test workspace directory needs rwx for traversal and cleanup
				}
			}
			return nil
		})
		_ = r.Close()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleted = true
	return nil
}

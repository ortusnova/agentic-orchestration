package daemon_test

import (
	"bufio"
	"context"
	"crypto/sha1" // #nosec G505 -- RFC 6455 section 1.3 handshake accept hash in test fake
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestK8sSandboxDeclarationDeclaresNoKVMNoNested(t *testing.T) {
	t.Parallel()
	host := hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		KVM:              true,
		Nested:           true,
		CPUs:             16,
		MemTotalGiB:      64,
		MemAvailableGiB:  48,
		DiskTotalGiB:     500,
		DiskAvailableGiB: 400,
	}

	// Default smolvm keeps KVM: true and Nested: true unchanged.
	s := defaults()
	s.host = host
	smol := newHarness(t, s)
	smol.waitFor("smolvm check-in", 5*time.Second, func() bool {
		_, ok := smol.fake.Declaration("worker-gpu-1")
		return ok
	})
	sd, _ := smol.fake.Declaration("worker-gpu-1")
	if !sd.KVM || !sd.Nested || len(sd.Backends) != 1 || sd.Backends[0] != "smolvm" {
		t.Fatalf("smolvm Declaration = %+v, want kvm=true nested=true backends=[smolvm]", sd)
	}

	// Opt-in k8s-sandbox declares KVM: false, Nested: false, Backends: ["k8s-sandbox"].
	fake := fakecp.New()
	t.Cleanup(fake.Close)
	state := t.TempDir()
	cfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-w1",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"reserve": {"mem_gib": 4},
		"floor": {"disk_gib": 10},
		"state_dir": %q,
		"enable_sortie_polling": true
	}`, fake.URL(), state)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: host},
		Backend: &fakemachine.Backend{Dir: t.TempDir(), BackendName: config.BackendK8sSandbox},
		Log:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	deadline := time.Now().Add(5 * time.Second)
	var kd protocol.Declaration
	for {
		var ok bool
		if kd, ok = fake.Declaration("k8s-w1"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for k8s-sandbox check-in")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if kd.KVM || kd.Nested {
		t.Fatalf("k8s-sandbox Declaration = %+v, want kvm=false nested=false", kd)
	}
	if len(kd.Backends) != 1 || kd.Backends[0] != "k8s-sandbox" {
		t.Fatalf("k8s-sandbox Backends = %v, want [k8s-sandbox]", kd.Backends)
	}
}

func TestK8sSandboxRefusesNestedOffersFailClosed(t *testing.T) {
	t.Parallel()
	nestedTrue := true
	cases := map[string]protocol.Requires{
		"CapabilityNested": {
			Capabilities: []string{config.BackendK8sSandbox, daemon.CapabilityNested},
			CPU:          protocol.Min(2),
			MemGiB:       protocol.Min(4),
			DiskGiB:      protocol.Min(10),
		},
		"Predicates.Nested": {
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{Nested: &nestedTrue},
			CPU:          protocol.Min(2),
			MemGiB:       protocol.Min(4),
			DiskGiB:      protocol.Min(10),
		},
	}

	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			fake := fakecp.New()
			t.Cleanup(fake.Close)
			mb := &fakemachine.Backend{Dir: t.TempDir(), BackendName: config.BackendK8sSandbox}
			cfg, err := config.Parse([]byte(fmt.Sprintf(`{
				"worker_id": "k8s-w1",
				"backend": "k8s-sandbox",
				"control_plane": {"url": %q},
				"reserve": {"mem_gib": 4},
				"floor": {"disk_gib": 10},
				"state_dir": %q,
				"enable_sortie_polling": true
			}`, fake.URL(), t.TempDir())))
			if err != nil {
				t.Fatal(err)
			}
			d, err := daemon.New(daemon.Options{
				Config:  cfg,
				Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", KVM: true, Nested: true, CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
				Backend: mb,
				Log:     slog.New(slog.DiscardHandler),
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); _ = d.Run(ctx) }()
			t.Cleanup(func() { cancel(); <-done })

			fake.Offer(fakecp.Job{
				ID:       "ONS-NESTED",
				Attempt:  1,
				Requires: req,
				Run: protocol.Run{
					Backend: config.BackendK8sSandbox,
					Image:   "ghcr.io/ortusnova/agent:v1",
					Command: "true",
				},
				Seed: seedBundle(t, "sortie/ONS-NESTED"),
			})

			deadline := time.Now().Add(5 * time.Second)
			var rep *protocol.Report
			for time.Now().Before(deadline) {
				for _, e := range fake.Events() {
					if e.Kind == "report" && e.Job == "ONS-NESTED" {
						var r protocol.Report
						_ = json.Unmarshal(e.Body, &r)
						rep = &r
						break
					}
				}
				if rep != nil {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if rep == nil {
				t.Fatal("timed out waiting for refusal report")
			}
			if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
				t.Fatalf("report = %+v, want failed/deleted", rep)
			}
			if !strings.Contains(strings.ToLower(rep.Reason), "nested") && !strings.Contains(strings.ToLower(rep.Reason), "predicate") {
				t.Errorf("reason = %q, want nested/predicate refusal", rep.Reason)
			}
			if len(mb.Machines()) != 0 {
				t.Fatalf("refused nested offer created %d machines, want 0", len(mb.Machines()))
			}
		})
	}
}

func TestK8sSandboxWaivesSmolvmPackLookupAndPreservesSmolvmDefault(t *testing.T) {
	t.Parallel()
	// 1. Default smolvm daemon with no pack refuses an unpacked image.
	s := defaults()
	smol := newHarness(t, s)
	smol.offerJob("ONS-NOPACK", 1, nil, func(j *fakecp.Job) {
		j.Run.Image = "ghcr.io/ortusnova/unpacked:v1"
	})
	smol.waitFor("smolvm no-pack refusal", 5*time.Second, func() bool { return len(smol.reports("ONS-NOPACK", 1)) == 1 })
	if r := smol.reports("ONS-NOPACK", 1)[0]; r.Outcome != protocol.OutcomeFailed || !strings.Contains(r.Reason, "no pack") {
		t.Fatalf("smolvm report = %+v, want no-pack failure", r)
	}

	// 2. k8s-sandbox daemon with zero smolvm.packs accepts and executes an OCI image.
	fake := fakecp.New()
	t.Cleanup(fake.Close)
	mb := &fakemachine.Backend{Dir: t.TempDir(), BackendName: config.BackendK8sSandbox}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	state, err := os.MkdirTemp("", "wdk8s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(state) })
	cfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-nopack",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"reserve": {"mem_gib": 4},
		"floor": {"disk_gib": 10},
		"state_dir": %q,
		"enable_sortie_polling": true
	}`, fake.URL(), state)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: mb,
		Log:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	fake.Offer(fakecp.Job{
		ID:       "ONS-K8S-IMG",
		Attempt:  1,
		Requires: protocol.Requires{Capabilities: []string{config.BackendK8sSandbox}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/unpacked-agent:v9",
			Command: self,
			Args:    []string{"fake-agent"},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER": "ONS-K8S-IMG",
				"SORTIE_ISSUE_BRANCH":     "sortie/ONS-K8S-IMG",
				"GIT_CONFIG_GLOBAL":       "/dev/null",
			},
		},
		Seed:       seedBundle(t, "sortie/ONS-K8S-IMG"),
		StdioInput: []string{"go\n"},
	})

	deadline := time.Now().Add(10 * time.Second)
	var rep *protocol.Report
	for time.Now().Before(deadline) {
		for _, e := range fake.Events() {
			if e.Kind == "report" && e.Job == "ONS-K8S-IMG" {
				var r protocol.Report
				_ = json.Unmarshal(e.Body, &r)
				rep = &r
				break
			}
		}
		if rep != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if rep == nil {
		t.Fatal("timed out waiting for k8s-sandbox job report")
	}
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("k8s-sandbox report = %+v, want succeeded/deleted", rep)
	}
	ms := mb.Machines()
	if len(ms) != 1 || ms[0].Spec().Pack != "ghcr.io/ortusnova/unpacked-agent:v9" {
		t.Fatalf("k8s-sandbox machine spec pack = %+v, want ghcr.io/ortusnova/unpacked-agent:v9", ms)
	}
}

// TestK8sSandboxEndToEndWithFakeK8sAPIServer exercises a full non-nested job
// through daemon.Daemon + real k8ssandbox.Backend against an offline httptest
// TLS fake Kubernetes API server: gvisor + PodSecurity: restricted creation,
// /run/worker seed/result file copy, /workspace exec, forwarder routing with
// zero raw credentials in the pod, and sandbox deletion on completion.
func TestK8sSandboxEndToEndWithFakeK8sAPIServer(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	t.Cleanup(fakeCP.Close)

	podRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(podRoot, "workspace"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(podRoot, "run", "worker"), 0o750); err != nil {
		t.Fatal(err)
	}

	var (
		k8sMu          sync.Mutex
		createdSandbox *k8ssandbox.Sandbox
		sandboxes      = map[string]*k8ssandbox.Sandbox{}
		deleted        = false
	)
	k8sSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer e2e-sa-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
				GroupVersion: k8ssandbox.GroupVersion,
				Resources:    []k8ssandbox.APIResource{{Name: "sandboxes", Namespaced: true, Kind: "Sandbox"}},
			})
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes" && r.Method == http.MethodPost:
			var sb k8ssandbox.Sandbox
			if err := json.NewDecoder(r.Body).Decode(&sb); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			sb.Status = k8ssandbox.SandboxStatus{
				PodName:    sb.Metadata.Name + "-pod",
				Replicas:   1,
				Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
			}
			k8sMu.Lock()
			cpSB := sb
			createdSandbox = &cpSB
			sandboxes[sb.Metadata.Name] = &cpSB
			k8sMu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sb)
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes" && r.Method == http.MethodGet:
			k8sMu.Lock()
			items := make([]k8ssandbox.Sandbox, 0, len(sandboxes))
			for _, sb := range sandboxes {
				items = append(items, *sb)
			}
			k8sMu.Unlock()
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxList{Items: items})
		case strings.HasPrefix(r.URL.Path, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes/")
			k8sMu.Lock()
			defer k8sMu.Unlock()
			switch r.Method {
			case http.MethodGet:
				sb, ok := sandboxes[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(sb)
			case http.MethodDelete:
				delete(sandboxes, name)
				deleted = true
				_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
			}
		case strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/sandboxes/pods/") && strings.HasSuffix(r.URL.Path, "/exec"):
			serveDaemonTestExec(w, r, podRoot)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	t.Cleanup(k8sSrv.Close)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k8sSrv.Certificate().Raw})

	state, err := os.MkdirTemp("", "wdk8se2e")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(state) })

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-e2e",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"reserve": {"mem_gib": 4},
		"floor": {"disk_gib": 10},
		"state_dir": %q,
		"usage_commands": {"*": [%q, "fake-usage"]},
		"enable_sortie_polling": true
	}`, fakeCP.URL(), state, self)))
	if err != nil {
		t.Fatal(err)
	}

	// Compute the deterministic job directory to bridge TCP forwarder listeners
	// to the daemon's job Unix sockets, simulating cluster forwarder routing.
	dummyD, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{},
		Backend: &fakemachine.Backend{Dir: t.TempDir(), BackendName: config.BackendK8sSandbox},
		Log:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	jobDir := dummyD.JobDir("ONS-K8S-E2E", 1)
	fwdAddrs := map[string]string{
		protocol.FlowEgress: startUnixTCPBridge(t, filepath.Join(jobDir, "egress.sock")),
		protocol.FlowMCP:    startUnixTCPBridge(t, filepath.Join(jobDir, "mcp.sock")),
		protocol.FlowLLM:    startUnixTCPBridge(t, filepath.Join(jobDir, "llm.sock")),
	}

	k8sBackend, err := k8ssandbox.New(k8ssandbox.Options{
		ClientConfig: k8ssandbox.ClientConfig{
			APIServer:   k8sSrv.URL,
			CAData:      caPEM,
			BearerToken: "e2e-sa-token",
			Namespace:   "sandboxes",
		},
		Namespace:      "sandboxes",
		Image:          "ghcr.io/ortusnova/agent:v1",
		WorkerID:       "k8s-e2e",
		PollInterval:   5 * time.Millisecond,
		ForwarderAddrs: fwdAddrs,
	})
	if err != nil {
		t.Fatal(err)
	}

	logs := &syncBuffer{}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", KVM: true, Nested: true, CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: k8sBackend,
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		if t.Failed() {
			t.Logf("daemon log:\n%s", logs.String())
		}
	})

	fakeCP.Offer(fakecp.Job{
		ID:       "ONS-K8S-E2E",
		Attempt:  1,
		Requires: protocol.Requires{Capabilities: []string{config.BackendK8sSandbox}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/agent:v2",
			Command: self,
			Args:    []string{"fake-agent"},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER": "ONS-K8S-E2E",
				"SORTIE_ISSUE_BRANCH":     "sortie/ONS-K8S-E2E",
				"GIT_CONFIG_GLOBAL":       "/dev/null",
				"AGENT_USE_LLM_FLOW":      "1",
			},
		},
		IncludeLLM: true,
		Seed:       seedBundle(t, "sortie/ONS-K8S-E2E"),
		StdioInput: []string{"build feature\n"},
	})

	deadline := time.Now().Add(15 * time.Second)
	var rep *protocol.Report
	for time.Now().Before(deadline) {
		for _, e := range fakeCP.Events() {
			if e.Kind == "report" && e.Job == "ONS-K8S-E2E" {
				var r protocol.Report
				_ = json.Unmarshal(e.Body, &r)
				rep = &r
				break
			}
		}
		if rep != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if rep == nil {
		t.Fatal("timed out waiting for e2e k8s-sandbox report")
	}
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("e2e report = %+v, want succeeded/deleted", rep)
	}

	k8sMu.Lock()
	sb := createdSandbox
	wasDeleted := deleted
	k8sMu.Unlock()
	if sb == nil {
		t.Fatal("expected Sandbox to be created")
	}
	if err := k8ssandbox.ValidateSandboxSecurity(sb); err != nil {
		t.Fatalf("created Sandbox failed security validation: %v", err)
	}
	if !wasDeleted {
		t.Fatal("expected Sandbox to be deleted on job completion")
	}
	// Verify no raw flow tokens leaked into the Sandbox spec or guest environment.
	rawSB, _ := json.Marshal(sb)
	guestEnv, _ := os.ReadFile(filepath.Join(podRoot, "workspace", "guest-env.txt"))
	for flow, tok := range fakeCP.Tokens("ONS-K8S-E2E", 1) {
		if strings.Contains(string(rawSB), tok) {
			t.Errorf("flow %s token leaked into Sandbox manifest", flow)
		}
		if strings.Contains(string(guestEnv), tok) {
			t.Errorf("flow %s token leaked into guest environment", flow)
		}
	}
	// Verify result bundle and .sortie/pr.json were returned via /run/worker copy.
	res, ok := fakeCP.Result("ONS-K8S-E2E", 1)
	if !ok || len(res.Bundle) == 0 {
		t.Fatal("expected result.bundle to be copied from /run/worker and uploaded")
	}
	if gotPR := string(res.PR); gotPR != testPR {
		t.Errorf("uploaded .sortie/pr.json = %q, want %q", gotPR, testPR)
	}
}

func startUnixTCPBridge(t *testing.T, sockPath string) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				var d net.Dialer
				u, err := d.DialContext(context.Background(), "unix", sockPath)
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
	}()
	return ln.Addr().String()
}

func serveDaemonTestExec(w http.ResponseWriter, r *http.Request, podRoot string) {
	wsKey := r.Header.Get("Sec-WebSocket-Key")
	q := r.URL.Query()
	argv := q["command"]
	wantStdin := q.Get("stdin") == "true"

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()

	sum := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")) // #nosec G401 -- RFC 6455 test fake
	accept := base64.StdEncoding.EncodeToString(sum[:])
	_, err = fmt.Fprintf(rw,
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: v5.channel.k8s.io\r\n\r\n",
		accept)
	if err != nil || rw.Flush() != nil {
		return
	}

	var wmu sync.Mutex
	sendFrame := func(op byte, payload []byte) error {
		wmu.Lock()
		defer wmu.Unlock()
		var hdr [10]byte
		hdr[0] = 0x80 | op
		n := len(payload)
		hLen := 2
		switch {
		case n < 126:
			hdr[1] = byte(n)
		case n <= 0xFFFF:
			hdr[1] = 126
			binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
			hLen = 4
		default:
			hdr[1] = 127
			binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
			hLen = 10
		}
		if _, err := conn.Write(hdr[:hLen]); err != nil {
			return err
		}
		if n > 0 {
			_, err := conn.Write(payload)
			return err
		}
		return nil
	}
	sendCh := func(ch byte, data []byte) error {
		msg := make([]byte, 1+len(data))
		msg[0] = ch
		copy(msg[1:], data)
		return sendFrame(0x2, msg)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdinR io.Reader
	var stdinW *io.PipeWriter
	if wantStdin {
		pr, pw := io.Pipe()
		stdinR, stdinW = pr, pw
	}

	go func() {
		defer func() {
			if stdinW != nil {
				_ = stdinW.Close()
			}
		}()
		for {
			op, payload, rerr := readTestWSFrame(rw.Reader)
			if rerr != nil {
				cancel()
				return
			}
			switch op {
			case 0x8:
				cancel()
				return
			case 0x2:
				if len(payload) == 0 {
					continue
				}
				switch payload[0] {
				case 0:
					if stdinW != nil && len(payload) > 1 {
						_, _ = stdinW.Write(payload[1:])
					}
				case 255:
					if len(payload) >= 2 && payload[1] == 0 && stdinW != nil {
						_ = stdinW.Close()
					}
				}
			}
		}
	}()

	mapped := make([]string, len(argv))
	for i, a := range argv {
		a = strings.ReplaceAll(a, machine.GuestWorkspace, filepath.Join(podRoot, "workspace"))
		a = strings.ReplaceAll(a, machine.GuestShare, filepath.Join(podRoot, "run", "worker"))
		mapped[i] = a
	}
	cmd := exec.CommandContext(ctx, mapped[0], mapped[1:]...)
	cmd.Dir = filepath.Join(podRoot, "workspace")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + podRoot}
	cmd.Stdin = stdinR
	cmd.Stdout = &testWSWriter{ch: 1, send: sendCh}
	cmd.Stderr = &testWSWriter{ch: 2, send: sendCh}
	runErr := cmd.Run()

	var st k8ssandbox.Status
	if exitErr, ok := errors.AsType[*exec.ExitError](runErr); ok && ctx.Err() == nil {
		st = k8ssandbox.Status{
			Status: "Failure",
			Reason: "NonZeroExitCode",
			Details: &k8ssandbox.StatusDetails{
				Causes: []k8ssandbox.StatusCause{{Type: "ExitCode", Message: strconv.Itoa(exitErr.ExitCode())}},
			},
		}
	} else if runErr != nil {
		st = k8ssandbox.Status{Status: "Failure", Reason: "InternalError", Message: runErr.Error()}
	} else {
		st = k8ssandbox.Status{Status: "Success"}
	}
	b, _ := json.Marshal(st)
	_ = sendCh(3, b)
	_ = sendFrame(0x8, nil)
}

type testWSWriter struct {
	ch   byte
	send func(byte, []byte) error
}

func (w *testWSWriter) Write(p []byte) (int, error) {
	if err := w.send(w.ch, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func readTestWSFrame(r *bufio.Reader) (byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	op := hdr[0] & 0x0F
	masked := hdr[1]&0x80 != 0
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload, nil
}

package daemon_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

// fakeK8sCluster is an in-process TLS Kubernetes API server serving
// agents.x-k8s.io/v1beta1 SandboxClaim warm-pool binding, Sandbox lifecycle,
// and v5.channel.k8s.io WebSocket pod exec across one or more namespaces.
type fakeK8sCluster struct {
	t      *testing.T
	srv    *httptest.Server
	caPEM  []byte
	token  string
	root   string
	seq    atomic.Int64
	active atomic.Int64
	execs  atomic.Int64

	mu               sync.Mutex
	templateRuntime  map[string]*string // template name -> runtimeClassName override (nil key = gvisor)
	poolTemplate     map[string]string  // warm pool name -> template name
	claims           map[string]*k8ssandbox.SandboxClaim
	sandboxes        map[string]*k8ssandbox.Sandbox
	createdClaims    []k8ssandbox.SandboxClaim
	createdSandboxes []k8ssandbox.Sandbox
	stoppedSandboxes []string
	deletedClaims    []string
	deletedSandboxes []string
	podRoots         map[string]string
}

func newFakeK8sCluster(t *testing.T, token string) *fakeK8sCluster {
	t.Helper()
	c := &fakeK8sCluster{
		t:               t,
		token:           token,
		root:            t.TempDir(),
		templateRuntime: map[string]*string{},
		poolTemplate: map[string]string{
			"agent-sandbox-gvisor-warm":   "agent-sandbox-gvisor",
			"agent-sandbox-insecure-warm": "agent-sandbox-insecure",
		},
		claims:    map[string]*k8ssandbox.SandboxClaim{},
		sandboxes: map[string]*k8ssandbox.Sandbox{},
		podRoots:  map[string]string{},
	}
	c.srv = httptest.NewTLSServer(http.HandlerFunc(c.serveHTTP))
	c.caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.srv.Certificate().Raw})
	t.Cleanup(c.srv.Close)
	return c
}

func (c *fakeK8sCluster) setTemplateRuntimeClass(template string, rc *string) {
	c.mu.Lock()
	c.templateRuntime[template] = rc
	c.poolTemplate[template+"-warm"] = template
	c.mu.Unlock()
}

func (c *fakeK8sCluster) close() {
	c.srv.Close()
}

func (c *fakeK8sCluster) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+c.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	p := r.URL.Path
	if p == "/apis/"+k8ssandbox.GroupVersion && r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
			GroupVersion: k8ssandbox.GroupVersion,
			Resources: []k8ssandbox.APIResource{
				{Name: "sandboxes", Namespaced: true, Kind: "Sandbox"},
			},
		})
		return
	}
	if p == "/apis/"+k8ssandbox.ExtensionsGroupVersion && r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
			GroupVersion: k8ssandbox.ExtensionsGroupVersion,
			Resources: []k8ssandbox.APIResource{
				{Name: "sandboxclaims", Namespaced: true, Kind: "SandboxClaim"},
				{Name: "sandboxwarmpools", Namespaced: true, Kind: "SandboxWarmPool"},
			},
		})
		return
	}
	// Pod exec: /api/v1/namespaces/{ns}/pods/{pod}/exec
	if rest, ok := strings.CutPrefix(p, "/api/v1/namespaces/"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) == 4 && parts[1] == "pods" && parts[3] == "exec" {
			podKey := parts[0] + "/" + parts[2]
			podRoot := c.ensurePodRoot(podKey)
			c.execs.Add(1)
			c.active.Add(1)
			defer c.active.Add(-1)
			serveDaemonTestExec(w, r, podRoot)
			return
		}
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if rest, ok := strings.CutPrefix(p, "/apis/"+k8ssandbox.ExtensionsGroupVersion+"/namespaces/"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) < 2 || len(parts) > 3 {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		ns, res := parts[0], parts[1]
		name := ""
		if len(parts) == 3 {
			name = parts[2]
		}
		switch res {
		case "sandboxclaims":
			c.handleClaims(w, r, ns, name)
		case "sandboxwarmpools":
			c.handleWarmPools(w, r, ns)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
		return
	}
	// Agent-sandbox resources: /apis/agents.x-k8s.io/v1beta1/namespaces/{ns}/{resource}[/{name}]
	rest, ok := strings.CutPrefix(p, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/")
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	parts := strings.Split(rest, "/")
	if len(parts) < 2 || len(parts) > 3 {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	ns, res := parts[0], parts[1]
	name := ""
	if len(parts) == 3 {
		name = parts[2]
	}
	switch res {
	case "sandboxes":
		c.handleSandboxes(w, r, ns, name)
	default:
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func (c *fakeK8sCluster) handleWarmPools(w http.ResponseWriter, r *http.Request, ns string) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	c.mu.Lock()
	items := make([]k8ssandbox.SandboxWarmPool, 0, len(c.poolTemplate))
	for poolName, tmplName := range c.poolTemplate {
		items = append(items, k8ssandbox.SandboxWarmPool{
			APIVersion: k8ssandbox.ExtensionsGroupVersion,
			Kind:       "SandboxWarmPool",
			Metadata:   k8ssandbox.ObjectMeta{Name: poolName, Namespace: ns},
			Spec:       k8ssandbox.SandboxWarmPoolSpec{SandboxTemplateRef: k8ssandbox.SandboxTemplateRef{Name: tmplName}},
		})
	}
	c.mu.Unlock()
	_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxWarmPoolList{APIVersion: k8ssandbox.ExtensionsGroupVersion, Kind: "SandboxWarmPoolList", Items: items})
}

func (c *fakeK8sCluster) ensurePodRoot(podKey string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if dir, ok := c.podRoots[podKey]; ok {
		return dir
	}
	safe := strings.ReplaceAll(podKey, "/", "_")
	dir := filepath.Join(c.root, safe)
	_ = os.MkdirAll(filepath.Join(dir, "workspace"), 0o750)
	_ = os.MkdirAll(filepath.Join(dir, "run", "worker"), 0o750)
	c.podRoots[podKey] = dir
	return dir
}

func (c *fakeK8sCluster) handleClaims(w http.ResponseWriter, r *http.Request, ns, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case name == "" && r.Method == http.MethodGet:
		items := make([]k8ssandbox.SandboxClaim, 0)
		for k, cl := range c.claims {
			if strings.HasPrefix(k, ns+"/") {
				items = append(items, *cl)
			}
		}
		_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxClaimList{Items: items})
	case name == "" && r.Method == http.MethodPost:
		var claim k8ssandbox.SandboxClaim
		if err := json.NewDecoder(r.Body).Decode(&claim); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if claim.Spec.WarmPoolRef == nil || claim.Spec.WarmPoolRef.Name == "" {
			http.Error(w, "warmPoolRef.name is required", http.StatusBadRequest)
			return
		}
		poolName := claim.Spec.WarmPoolRef.Name
		tmplName := c.poolTemplate[poolName]
		if tmplName == "" {
			tmplName = poolName
		}
		claim.Metadata.Namespace = ns
		n := c.seq.Add(1)
		sbName := fmt.Sprintf("warm-%s-%d", poolName, n)
		podName := sbName + "-pod"

		// Construct the bound warm Sandbox with gVisor + PodSecurity: restricted
		// unless this template has an explicit runtimeClassName test override.
		rcVal := k8ssandbox.RuntimeClassGVisor
		rc := &rcVal
		if override, hasOverride := c.templateRuntime[tmplName]; hasOverride {
			rc = override
		}
		automount := false
		nonRoot := true
		allowPrivEsc := false
		privileged := false
		uid := k8ssandbox.DefaultRunAsUser
		gid := k8ssandbox.DefaultRunAsGroup
		replicas := int32(1)
		labels := map[string]string{}
		maps.Copy(labels, claim.Metadata.Labels)
		annotations := map[string]string{
			k8ssandbox.AnnotationClaimName: claim.Metadata.Name,
			k8ssandbox.AnnotationPodName:   podName,
		}
		maps.Copy(annotations, claim.Metadata.Annotations)
		sb := k8ssandbox.Sandbox{
			APIVersion: k8ssandbox.GroupVersion,
			Kind:       "Sandbox",
			Metadata: k8ssandbox.ObjectMeta{
				Name:        sbName,
				Namespace:   ns,
				Labels:      labels,
				Annotations: annotations,
			},
			Spec: k8ssandbox.SandboxSpec{
				Replicas: &replicas,
				PodTemplate: k8ssandbox.PodTemplateSpec{
					Metadata: k8ssandbox.ObjectMeta{Labels: labels},
					Spec: k8ssandbox.PodSpec{
						RuntimeClassName:             rc,
						AutomountServiceAccountToken: &automount,
						SecurityContext: &k8ssandbox.PodSecurityContext{
							RunAsNonRoot:   &nonRoot,
							RunAsUser:      &uid,
							RunAsGroup:     &gid,
							FSGroup:        &gid,
							SeccompProfile: &k8ssandbox.SeccompProfile{Type: k8ssandbox.SeccompRuntimeDefault},
						},
						Containers: []k8ssandbox.Container{{
							Name:       k8ssandbox.DefaultContainerName,
							Image:      "ghcr.io/ortusnova/agent-sandbox-warm:v1",
							WorkingDir: machine.GuestWorkspace,
							VolumeMounts: []k8ssandbox.VolumeMount{
								{Name: "workspace", MountPath: machine.GuestWorkspace},
								{Name: "worker-share", MountPath: machine.GuestShare},
							},
							SecurityContext: &k8ssandbox.SecurityContext{
								RunAsNonRoot:             &nonRoot,
								RunAsUser:                &uid,
								RunAsGroup:               &gid,
								AllowPrivilegeEscalation: &allowPrivEsc,
								Privileged:               &privileged,
								Capabilities:             &k8ssandbox.Capabilities{Drop: []string{k8ssandbox.CapabilityAll}},
								SeccompProfile:           &k8ssandbox.SeccompProfile{Type: k8ssandbox.SeccompRuntimeDefault},
							},
						}},
						Volumes: []k8ssandbox.Volume{
							{Name: "workspace", EmptyDir: &k8ssandbox.EmptyDirVolumeSource{}},
							{Name: "worker-share", EmptyDir: &k8ssandbox.EmptyDirVolumeSource{}},
						},
					},
				},
			},
			Status: k8ssandbox.SandboxStatus{
				PodName:    podName,
				Replicas:   1,
				Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
			},
		}
		claim.Status = k8ssandbox.SandboxClaimStatus{
			Sandbox:    &k8ssandbox.SandboxRef{Name: sbName},
			Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
		}
		cpClaim := claim
		cpSB := sb
		c.claims[ns+"/"+claim.Metadata.Name] = &cpClaim
		c.sandboxes[ns+"/"+sbName] = &cpSB
		c.createdClaims = append(c.createdClaims, cpClaim)
		c.createdSandboxes = append(c.createdSandboxes, cpSB)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(claim)
	case name != "" && r.Method == http.MethodGet:
		claim, ok := c.claims[ns+"/"+name]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(claim)
	case name != "" && r.Method == http.MethodDelete:
		key := ns + "/" + name
		if _, ok := c.claims[key]; !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		delete(c.claims, key)
		c.deletedClaims = append(c.deletedClaims, key)
		_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (c *fakeK8sCluster) handleSandboxes(w http.ResponseWriter, r *http.Request, ns, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case name == "" && r.Method == http.MethodGet:
		items := make([]k8ssandbox.Sandbox, 0)
		for k, sb := range c.sandboxes {
			if strings.HasPrefix(k, ns+"/") {
				items = append(items, *sb)
			}
		}
		_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxList{Items: items})
	case name == "" && r.Method == http.MethodPost:
		var sb k8ssandbox.Sandbox
		if err := json.NewDecoder(r.Body).Decode(&sb); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sb.Metadata.Namespace = ns
		sb.Status = k8ssandbox.SandboxStatus{
			PodName:    sb.Metadata.Name + "-pod",
			Replicas:   1,
			Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
		}
		cpSB := sb
		c.sandboxes[ns+"/"+sb.Metadata.Name] = &cpSB
		c.createdSandboxes = append(c.createdSandboxes, cpSB)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(sb)
	case name != "" && r.Method == http.MethodGet:
		sb, ok := c.sandboxes[ns+"/"+name]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(sb)
	case name != "" && r.Method == http.MethodPatch:
		key := ns + "/" + name
		sb, ok := c.sandboxes[key]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		var patch struct {
			Spec struct {
				OperatingMode string `json:"operatingMode"`
				Replicas      *int32 `json:"replicas"`
			} `json:"spec"`
		}
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if patch.Spec.OperatingMode != "" {
			sb.Spec.OperatingMode = patch.Spec.OperatingMode
			if strings.EqualFold(patch.Spec.OperatingMode, k8ssandbox.OperatingModeSuspended) {
				c.stoppedSandboxes = append(c.stoppedSandboxes, key)
			}
		}
		if patch.Spec.Replicas != nil {
			rVal := *patch.Spec.Replicas
			sb.Spec.Replicas = &rVal
			sb.Status.Replicas = rVal
			if rVal == 0 {
				c.stoppedSandboxes = append(c.stoppedSandboxes, key)
			}
		}
		_ = json.NewEncoder(w).Encode(sb)
	case name != "" && r.Method == http.MethodDelete:
		key := ns + "/" + name
		if _, ok := c.sandboxes[key]; !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		delete(c.sandboxes, key)
		c.deletedSandboxes = append(c.deletedSandboxes, key)
		_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (c *fakeK8sCluster) liveCounts() (claims, sandboxes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.claims), len(c.sandboxes)
}

func (c *fakeK8sCluster) snapshot() (createdClaims []k8ssandbox.SandboxClaim, createdSandboxes []k8ssandbox.Sandbox, stopped, deletedClaims, deletedSandboxes []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.createdClaims), slices.Clone(c.createdSandboxes),
		slices.Clone(c.stoppedSandboxes), slices.Clone(c.deletedClaims), slices.Clone(c.deletedSandboxes)
}

func (c *fakeK8sCluster) podRootFor(ns, podName string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.podRoots[ns+"/"+podName]
}

// dynamicUnixTCPBridge forwards TCP connections to the active job's Unix
// forwarder socket under <stateDir>/jobs/*/<sockName> and tracks every active
// connection so close() tears down all bridge goroutines cleanly.
type dynamicUnixTCPBridge struct {
	ln       net.Listener
	stateDir string
	sockName string

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

func startDynamicUnixTCPBridge(t *testing.T, stateDir, sockName string) *dynamicUnixTCPBridge {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &dynamicUnixTCPBridge{
		ln:       ln,
		stateDir: stateDir,
		sockName: sockName,
		conns:    map[net.Conn]struct{}{},
	}
	b.wg.Go(b.acceptLoop)
	t.Cleanup(b.close)
	return b
}

func (b *dynamicUnixTCPBridge) addr() string { return b.ln.Addr().String() }

func (b *dynamicUnixTCPBridge) close() {
	_ = b.ln.Close()
	b.mu.Lock()
	for c := range b.conns {
		_ = c.Close()
	}
	b.mu.Unlock()
	b.wg.Wait()
}

func (b *dynamicUnixTCPBridge) track(c net.Conn) {
	b.mu.Lock()
	b.conns[c] = struct{}{}
	b.mu.Unlock()
}

func (b *dynamicUnixTCPBridge) untrack(c net.Conn) {
	b.mu.Lock()
	delete(b.conns, c)
	b.mu.Unlock()
}

func (b *dynamicUnixTCPBridge) findSocket() string {
	matches, _ := filepath.Glob(filepath.Join(b.stateDir, "jobs", "*", b.sockName))
	if len(matches) == 0 {
		return ""
	}
	return matches[0]
}

func (b *dynamicUnixTCPBridge) acceptLoop() {
	for {
		c, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.track(c)
		b.wg.Go(func() {
			defer func() {
				b.untrack(c)
				_ = c.Close()
			}()
			sock := b.findSocket()
			if sock == "" {
				return
			}
			var d net.Dialer
			u, err := d.DialContext(context.Background(), "unix", sock)
			if err != nil {
				return
			}
			b.track(u)
			defer func() {
				b.untrack(u)
				_ = u.Close()
			}()
			var copyWG sync.WaitGroup
			copyWG.Go(func() {
				_, _ = io.Copy(u, c)
				if cw, ok := u.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
				}
			})
			copyWG.Go(func() {
				_, _ = io.Copy(c, u)
				if cw, ok := c.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
				}
			})
			copyWG.Wait()
		})
	}
}

type k8sWorkerHandle struct {
	d       *daemon.Daemon
	cfg     config.Config
	state   string
	logs    *syncBuffer
	bridges []*dynamicUnixTCPBridge
	cancel  context.CancelFunc
	done    chan struct{}
}

func (h *k8sWorkerHandle) stop() {
	if h.cancel != nil {
		h.cancel()
		<-h.done
		h.cancel = nil
	}
	for _, b := range h.bridges {
		b.close()
	}
}

type k8sWorkerOpts struct {
	workerID      string
	deployEnv     string
	namespace     string
	template      string
	machinePrefix string
	machineLabel  string
	host          hostinfo.Snapshot
}

func startK8sSandboxWorker(t *testing.T, cpURL string, cluster *fakeK8sCluster, opt k8sWorkerOpts) *k8sWorkerHandle {
	t.Helper()
	state, err := os.MkdirTemp("", "wdk8se2e")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(state) })
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ns := opt.namespace
	if ns == "" {
		ns = "sandboxes"
	}
	doc := map[string]any{
		"worker_id":             opt.workerID,
		"backend":               config.BackendK8sSandbox,
		"control_plane":         map[string]any{"url": cpURL},
		"run_slots":             1,
		"reserve":               map[string]any{"mem_gib": 4},
		"floor":                 map[string]any{"disk_gib": 10},
		"state_dir":             state,
		"log_level":             "debug",
		"usage_commands":        map[string][]string{"*": {self, "fake-usage"}},
		"enable_sortie_polling": true,
	}
	if opt.deployEnv != "" {
		doc["deploy_env"] = opt.deployEnv
	}
	if opt.machinePrefix != "" {
		doc["machine_prefix"] = opt.machinePrefix
	}
	if opt.machineLabel != "" {
		doc["machine_label"] = opt.machineLabel
	}
	raw, _ := json.Marshal(doc)
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}

	bEgress := startDynamicUnixTCPBridge(t, state, "egress.sock")
	bMCP := startDynamicUnixTCPBridge(t, state, "mcp.sock")
	bLLM := startDynamicUnixTCPBridge(t, state, "llm.sock")
	fwdAddrs := map[string]string{
		protocol.FlowEgress: bEgress.addr(),
		protocol.FlowMCP:    bMCP.addr(),
		protocol.FlowLLM:    bLLM.addr(),
	}

	k8sBackend, err := k8ssandbox.New(k8ssandbox.Options{
		ClientConfig: k8ssandbox.ClientConfig{
			APIServer:   cluster.srv.URL,
			CAData:      cluster.caPEM,
			BearerToken: cluster.token,
			Namespace:   ns,
		},
		Namespace:      ns,
		Template:       opt.template,
		Image:          "ghcr.io/ortusnova/agent:v1",
		WorkerID:       opt.workerID,
		PollInterval:   5 * time.Millisecond,
		ForwarderAddrs: fwdAddrs,
	})
	if err != nil {
		t.Fatal(err)
	}
	host := opt.host
	if host.OS == "" {
		host = hostinfo.Snapshot{OS: "linux", Arch: "amd64", KVM: true, Nested: true, CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 48, DiskTotalGiB: 500, DiskAvailableGiB: 400}
	}
	logs := &syncBuffer{}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: host},
		Backend: k8sBackend,
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := d.Run(ctx); err != nil {
			t.Errorf("k8s worker %s Run: %v", opt.workerID, err)
		}
	}()
	h := &k8sWorkerHandle{
		d:       d,
		cfg:     cfg,
		state:   state,
		logs:    logs,
		bridges: []*dynamicUnixTCPBridge{bEgress, bMCP, bLLM},
		cancel:  cancel,
		done:    done,
	}
	t.Cleanup(func() {
		h.stop()
		if t.Failed() {
			t.Logf("k8s worker %s log:\n%s", opt.workerID, logs.String())
		}
	})
	return h
}

func startSmolvmWorkerOnCP(t *testing.T, cpURL, workerID, deployEnv string, host hostinfo.Snapshot) (*daemon.Daemon, *fakemachine.Backend, *syncBuffer, func()) {
	t.Helper()
	state, err := os.MkdirTemp("", "wdsmol")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(state) })
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	nestedTrue := true
	doc := map[string]any{
		"worker_id":             workerID,
		"deploy_env":            deployEnv,
		"control_plane":         map[string]any{"url": cpURL},
		"run_slots":             2,
		"reserve":               map[string]any{"mem_gib": 8},
		"floor":                 map[string]any{"disk_gib": 10},
		"state_dir":             state,
		"log_level":             "debug",
		"smolvm":                map[string]any{"packs": map[string]string{testImage: "/packs/agent.smolmachine"}, "nested": nestedTrue},
		"usage_commands":        map[string][]string{"*": {self, "fake-usage"}},
		"enable_sortie_polling": true,
	}
	raw, _ := json.Marshal(doc)
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	mb := &fakemachine.Backend{Dir: t.TempDir()}
	logs := &syncBuffer{}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: host},
		Backend: mb,
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := d.Run(ctx); err != nil {
			t.Errorf("smolvm worker %s Run: %v", workerID, err)
		}
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(func() {
		stop()
		if t.Failed() {
			t.Logf("smolvm worker %s log:\n%s", workerID, logs.String())
		}
	})
	return d, mb, logs, stop
}

func waitUntil(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

//nolint:unparam // helper checks attempt 1 in all e2e scenarios
func reportOf(fake *fakecp.Fake, jobID string, attempt int) (protocol.Report, bool) {
	for _, e := range fake.Events() {
		if e.Kind == "report" && e.Job == jobID && e.Attempt == attempt {
			var r protocol.Report
			if json.Unmarshal(e.Body, &r) == nil {
				return r, true
			}
		}
	}
	return protocol.Report{}, false
}

// TestConcurrentSmolvmAndK8sSandboxCapabilityRoutingE2E runs concurrent smolvm
// (fakemachine, nested=true) and k8s-sandbox (fake K8s API server, nested=false)
// workers against one in-process control plane, proving that nested: true jobs
// route exclusively to smolvm (and are refused fail-closed by k8s-sandbox)
// while non-nested coding and review jobs claim warm gVisor SandboxClaims on
// k8s-sandbox.
func TestConcurrentSmolvmAndK8sSandboxCapabilityRoutingE2E(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	fakeCP.LeaseMS = 600
	t.Cleanup(fakeCP.Close)

	// Capability-aware control plane routing:
	// - deploy_env must match when declared in Predicates
	// - nested: true jobs route strictly to nested+kvm smolvm workers
	// - non-nested jobs route to k8s-sandbox workers (preserving scarce KVM/nested hosts)
	fakeCP.MatchWorker = func(_ string, decl protocol.Declaration, j fakecp.Job) bool {
		if j.Requires.Predicates != nil && !j.Requires.Predicates.Matches(decl) {
			return false
		}
		needsNested := slices.Contains(j.Requires.Capabilities, daemon.CapabilityNested) ||
			(j.Requires.Predicates != nil && j.Requires.Predicates.Nested != nil && *j.Requires.Predicates.Nested)
		if needsNested {
			return decl.Nested && decl.KVM && slices.Contains(decl.Backends, "smolvm")
		}
		return !decl.Nested && slices.Contains(decl.Backends, config.BackendK8sSandbox)
	}

	cluster := newFakeK8sCluster(t, "e2e-routing-token")
	host := hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", KVM: true, Nested: true,
		CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 48, DiskTotalGiB: 500, DiskAvailableGiB: 400,
	}

	smolD, smolMB, _, _ := startSmolvmWorkerOnCP(t, fakeCP.URL(), "smolvm-kvm-1", "prod", host)
	_ = startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
		workerID:  "k8s-gvisor-1",
		deployEnv: "prod",
		namespace: "sandboxes-prod",
		template:  "agent-sandbox-gvisor",
		host:      host,
	})

	// Wait for both workers to check in and assert capability separation.
	waitUntil(t, "both workers to check in", 5*time.Second, func() bool {
		_, ok1 := fakeCP.Declaration("smolvm-kvm-1")
		_, ok2 := fakeCP.Declaration("k8s-gvisor-1")
		return ok1 && ok2
	})
	smolDecl, _ := fakeCP.Declaration("smolvm-kvm-1")
	if !smolDecl.KVM || !smolDecl.Nested || !slices.Equal(smolDecl.Backends, []string{"smolvm"}) || smolDecl.DeployEnv != "prod" {
		t.Fatalf("smolvm declaration = %+v, want kvm=true nested=true backends=[smolvm] deploy_env=prod", smolDecl)
	}
	k8sDecl, _ := fakeCP.Declaration("k8s-gvisor-1")
	if k8sDecl.KVM || k8sDecl.Nested || !slices.Equal(k8sDecl.Backends, []string{config.BackendK8sSandbox}) || k8sDecl.DeployEnv != "prod" {
		t.Fatalf("k8s-sandbox declaration = %+v, want kvm=false nested=false backends=[k8s-sandbox] deploy_env=prod", k8sDecl)
	}

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	nestedTrue := true
	reviewCriteria := `{"criteria":[{"criterion":"tests pass","verdict":"met","evidence":"go test -race ok"}]}`

	// Offer nested KVM job, non-nested coding job, and non-nested review job concurrently.
	fakeCP.Offer(fakecp.Job{
		ID:      "ONS-NESTED-1",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{"smolvm", daemon.CapabilityNested},
			Predicates:   &protocol.CapabilityPredicates{Nested: &nestedTrue, DeployEnv: "prod"},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
		Run: protocol.Run{
			Backend: "smolvm",
			Image:   testImage,
			Command: self,
			Args:    []string{"fake-agent"},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER": "ONS-NESTED-1",
				"SORTIE_ISSUE_BRANCH":     "sortie/ONS-NESTED-1",
				"GIT_CONFIG_GLOBAL":       "/dev/null",
			},
		},
		Seed:       seedBundle(t, "sortie/ONS-NESTED-1"),
		StdioInput: []string{"run nested vm job\n"},
	})

	fakeCP.Offer(fakecp.Job{
		ID:      "ONS-CODE-1",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{DeployEnv: "prod"},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/coding-agent:v1",
			Command: self,
			Args:    []string{"fake-agent"},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER":       "ONS-CODE-1",
				"SORTIE_ISSUE_BRANCH":           "sortie/ONS-CODE-1",
				"GIT_CONFIG_GLOBAL":             "/dev/null",
				"AGENT_USE_BOTH_EGRESS_AND_LLM": "1",
			},
		},
		IncludeLLM: true,
		Seed:       seedBundle(t, "sortie/ONS-CODE-1"),
		StdioInput: []string{"implement feature\n"},
	})

	fakeCP.Offer(fakecp.Job{
		ID:      "ONS-REVIEW-1",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{DeployEnv: "prod"},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/review-agent:v1",
			Command: self,
			Args:    []string{"fake-agent"},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER": "ONS-REVIEW-1",
				"SORTIE_ISSUE_BRANCH":     "sortie/ONS-REVIEW-1",
				"GIT_CONFIG_GLOBAL":       "/dev/null",
				"AGENT_CRITERIA":          reviewCriteria,
			},
		},
		Seed:       seedBundle(t, "sortie/ONS-REVIEW-1"),
		StdioInput: []string{"review pr\n"},
	})

	waitUntil(t, "all three jobs to report", 20*time.Second, func() bool {
		_, okN := reportOf(fakeCP, "ONS-NESTED-1", 1)
		_, okC := reportOf(fakeCP, "ONS-CODE-1", 1)
		_, okR := reportOf(fakeCP, "ONS-REVIEW-1", 1)
		return okN && okC && okR
	})

	// 1. Nested job ran exclusively on smolvm-kvm-1 with Nested=true.
	if got := fakeCP.LeaseWorker("ONS-NESTED-1", 1); got != "smolvm-kvm-1" {
		t.Fatalf("ONS-NESTED-1 leased by %q, want smolvm-kvm-1", got)
	}
	repN, _ := reportOf(fakeCP, "ONS-NESTED-1", 1)
	if repN.Outcome != protocol.OutcomeSucceeded || repN.Machine != protocol.MachineDeleted {
		t.Fatalf("ONS-NESTED-1 report = %+v, want succeeded/deleted", repN)
	}
	smolM := smolMB.Machine(smolD.MachineName("ONS-NESTED-1", 1))
	if smolM == nil || !smolM.Spec().Nested || !smolM.Deleted() {
		t.Fatalf("smolvm nested machine = %+v, want Nested=true and Deleted=true", smolM)
	}
	if len(smolMB.Machines()) != 1 {
		t.Fatalf("smolvm worker created %d machines, want 1 (only ONS-NESTED-1)", len(smolMB.Machines()))
	}

	// 2. Non-nested coding & review jobs ran exclusively on k8s-gvisor-1 via warm gVisor SandboxClaims.
	for _, id := range []string{"ONS-CODE-1", "ONS-REVIEW-1"} {
		if got := fakeCP.LeaseWorker(id, 1); got != "k8s-gvisor-1" {
			t.Fatalf("%s leased by %q, want k8s-gvisor-1", id, got)
		}
		rep, _ := reportOf(fakeCP, id, 1)
		if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
			t.Fatalf("%s report = %+v, want succeeded/deleted", id, rep)
		}
	}
	reviewRes, ok := fakeCP.Result("ONS-REVIEW-1", 1)
	if !ok || string(reviewRes.Criteria) != reviewCriteria {
		t.Fatalf("ONS-REVIEW-1 criteria = %q (%v), want %q", string(reviewRes.Criteria), ok, reviewCriteria)
	}

	createdClaims, createdSandboxes, _, deletedClaims, deletedSandboxes := cluster.snapshot()
	if len(createdClaims) != 2 {
		t.Fatalf("created SandboxClaims = %d, want 2 (coding + review)", len(createdClaims))
	}
	for _, cl := range createdClaims {
		if cl.Spec.WarmPoolRef == nil || cl.Spec.WarmPoolRef.Name != "agent-sandbox-gvisor-warm" {
			t.Errorf("claim %s warmPoolRef = %+v, want agent-sandbox-gvisor-warm", cl.Metadata.Name, cl.Spec.WarmPoolRef)
		}
		if cl.Metadata.Namespace != "sandboxes-prod" {
			t.Errorf("claim %s namespace = %q, want sandboxes-prod", cl.Metadata.Name, cl.Metadata.Namespace)
		}
	}
	for i := range createdSandboxes {
		if err := k8ssandbox.ValidateSandboxSecurity(&createdSandboxes[i]); err != nil {
			t.Errorf("bound sandbox %s failed gVisor/restricted security validation: %v", createdSandboxes[i].Metadata.Name, err)
		}
	}
	if len(deletedClaims) != 2 || len(deletedSandboxes) != 2 {
		t.Fatalf("deleted claims=%d sandboxes=%d, want 2 and 2", len(deletedClaims), len(deletedSandboxes))
	}
	if liveC, liveS := cluster.liveCounts(); liveC != 0 || liveS != 0 {
		t.Fatalf("orphaned K8s resources remain: claims=%d sandboxes=%d", liveC, liveS)
	}
}

// TestK8sSandboxNetworkAndCredentialIsolationE2E verifies end-to-end that a
// k8s-sandbox warm SandboxClaim job routes egress, MCP, and LLM flows
// exclusively through the worker forwarders -> cp-egress/control-plane with
// zero raw provider, forge, or flow tokens in pod specs, guest env vars, or
// /run/worker, and keeps credential hosts off NO_PROXY.
func TestK8sSandboxNetworkAndCredentialIsolationE2E(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	fakeCP.LeaseMS = 1000
	t.Cleanup(fakeCP.Close)

	const (
		rawProviderSecret = "sk-ant-api03-REAL-PROVIDER-SECRET-NEVER-IN-SANDBOX"
		rawForgeSecret    = "ghp_REALFORGESECRETTOKENNEVERINSANDBOX123456"
	)

	var (
		llmMu          sync.Mutex
		llmAuthHeaders []string
		guestKeyLeaked bool
	)
	cluster := newFakeK8sCluster(t, "e2e-net-iso-token")
	w := startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
		workerID:  "k8s-iso-1",
		deployEnv: "prod",
		namespace: "sandboxes-prod",
		template:  "agent-sandbox-gvisor",
	})
	waitUntil(t, "k8s-iso-1 check-in", 5*time.Second, func() bool {
		_, ok := fakeCP.Declaration("k8s-iso-1")
		return ok
	})

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	fakeCP.Offer(fakecp.Job{
		ID:      "ONS-ISO-1",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{DeployEnv: "prod"},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
		Egress: &protocol.Egress{
			Source: &protocol.EgressSource{Repository: "ortusnova/agentic-orchestration", Branch: "main", Commit: "deadbeef", File: ".sortie/egress.yaml"},
			Repository: &protocol.EgressPolicy{
				Hosts: []protocol.EgressHost{
					{Host: "registry.npmjs.org", Reason: "package downloads"},
					{Host: "api.anthropic.com", Reason: "attempted direct override of credential host"},
					{Host: "api.github.com", Reason: "attempted direct override of forge credential host"},
				},
			},
			CredentialHosts: []string{"api.anthropic.com", "api.github.com"},
		},
		IncludeLLM: true,
		LLMHandler: func(w http.ResponseWriter, r *http.Request) {
			llmMu.Lock()
			llmAuthHeaders = append(llmAuthHeaders, r.Header.Get("Authorization"))
			for _, hdr := range []string{"X-Api-Key", "Api-Key", "X-Goog-Api-Key"} {
				if r.Header.Get(hdr) != "" {
					guestKeyLeaked = true
				}
			}
			llmMu.Unlock()
			switch r.URL.Path {
			case "/v1/llm/models":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"build","object":"model"}]}`)
			case "/v1/llm/chat/completions":
				w.Header().Set("Content-Type", "text/event-stream")
				fl, _ := w.(http.Flusher)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
				if fl != nil {
					fl.Flush()
				}
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
			case "/v1/llm/responses":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"resp-1","output_text":"ok"}`)
			default:
				http.NotFound(w, r)
			}
		},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/agent:v2",
			Command: self,
			Args:    []string{"fake-agent"},
			Credentials: []protocol.RunCredential{
				{Name: "anthropic", Env: "ANTHROPIC_API_KEY", Placeholder: "sortie-credential-anthropic", Hosts: []string{"api.anthropic.com"}},
				{Name: "github", Env: "GITHUB_TOKEN", Placeholder: "sortie-credential-github", Hosts: []string{"api.github.com"}},
			},
			Forge: &protocol.Forge{
				Source: protocol.ForgeSource{Repository: "ortusnova/agentic-orchestration", Branch: "main", Commit: "deadbeef", File: ".sortie/forge.yaml", Declared: true},
				Owners: []protocol.ForgeOwner{{
					Owner:        "ortusnova",
					Repositories: []protocol.ForgeRepository{{Repository: "ortusnova/agentic-orchestration", Permissions: map[string]string{"contents": "write"}}},
					Permissions:  map[string]string{"contents": "write"},
				}},
			},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER":       "ONS-ISO-1",
				"SORTIE_ISSUE_BRANCH":           "sortie/ONS-ISO-1",
				"GIT_CONFIG_GLOBAL":             "/dev/null",
				"ANTHROPIC_API_KEY":             "sortie-credential-anthropic",
				"GITHUB_TOKEN":                  "sortie-credential-github",
				"AGENT_MODEL_HOST":              "api.anthropic.com",
				"AGENT_DIRECT_HOSTS":            "registry.npmjs.org",
				"AGENT_PROXIED_HOSTS":           "api.anthropic.com,api.github.com,evil.example",
				"AGENT_USE_BOTH_EGRESS_AND_LLM": "1",
			},
		},
		Seed:       seedBundle(t, "sortie/ONS-ISO-1"),
		StdioInput: []string{"verify isolation\n"},
	})

	var capturedTokens map[string]string
	waitUntil(t, "ONS-ISO-1 report", 15*time.Second, func() bool {
		if capturedTokens == nil {
			if tk := fakeCP.Tokens("ONS-ISO-1", 1); len(tk) == len(protocol.Flows)+1 {
				capturedTokens = tk
			}
		}
		_, ok := reportOf(fakeCP, "ONS-ISO-1", 1)
		return ok
	})

	rep, _ := reportOf(fakeCP, "ONS-ISO-1", 1)
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("report = %+v, want succeeded/deleted", rep)
	}

	// Verify all three flows (egress, mcp, llm) reached cp-egress/control-plane with HTTP 200.
	events := fakeCP.Events()
	var sawEgress, sawMCP, sawLLM bool
	for _, e := range events {
		if e.Job != "ONS-ISO-1" {
			continue
		}
		if e.Status == http.StatusUnauthorized || e.Status == http.StatusProxyAuthRequired {
			t.Errorf("unauthorized flow event: %+v", e)
		}
		switch e.Kind {
		case "egress":
			if bytes.HasPrefix(e.Body, []byte("POST api.anthropic.com:443/v1/messages")) {
				sawEgress = true
			}
		case "mcp":
			if e.Status == http.StatusOK {
				sawMCP = true
			}
		case "llm":
			if e.Status == http.StatusOK {
				sawLLM = true
			}
		}
	}
	if !sawEgress || !sawMCP || !sawLLM {
		t.Fatalf("missing expected cp-egress/forwarder flow events: egress=%v mcp=%v llm=%v", sawEgress, sawMCP, sawLLM)
	}

	// Verify LLM gateway received ONLY the scoped llm flow token and stripped all guest API keys.
	llmMu.Lock()
	if len(llmAuthHeaders) != 3 {
		t.Errorf("upstream LLM calls = %d, want 3", len(llmAuthHeaders))
	}
	for i, hdr := range llmAuthHeaders {
		if hdr != "Bearer "+capturedTokens[protocol.FlowLLM] {
			t.Errorf("LLM request %d Authorization = %q, want scoped llm flow token", i, hdr)
		}
	}
	if guestKeyLeaked {
		t.Error("guest API key header leaked to upstream LLM gateway")
	}
	llmMu.Unlock()

	// Verify pod spec, claim spec, guest env, and /run/worker contain zero raw tokens or control-plane URL.
	createdClaims, createdSandboxes, _, _, _ := cluster.snapshot()
	if len(createdClaims) != 1 || len(createdSandboxes) != 1 {
		t.Fatalf("created claims=%d sandboxes=%d, want 1 and 1", len(createdClaims), len(createdSandboxes))
	}
	if err := k8ssandbox.ValidateSandboxSecurity(&createdSandboxes[0]); err != nil {
		t.Fatalf("Sandbox security validation failed: %v", err)
	}
	rawClaim, _ := json.Marshal(createdClaims[0])
	rawSandbox, _ := json.Marshal(createdSandboxes[0])
	podRoot := cluster.podRootFor("sandboxes-prod", createdSandboxes[0].Status.PodName)
	guestEnvBytes, err := os.ReadFile(filepath.Join(podRoot, "workspace", "guest-env.txt"))
	if err != nil {
		t.Fatalf("read guest-env.txt: %v", err)
	}
	guestEnv := string(guestEnvBytes)
	runWorkerTree := readTree(t, filepath.Join(podRoot, "run", "worker"))
	stateTree := readTree(t, w.state)

	// Confirm guest env points exclusively at the local forwarders, never upstream CP URL.
	if !strings.Contains(guestEnv, "HTTPS_PROXY=http://"+w.bridges[0].addr()) {
		t.Errorf("guest env missing egress forwarder HTTPS_PROXY:\n%s", guestEnv)
	}
	if !strings.Contains(guestEnv, daemon.MCPURLEnv+"=http://"+w.bridges[1].addr()+"/") {
		t.Errorf("guest env missing MCP forwarder URL:\n%s", guestEnv)
	}
	if !strings.Contains(guestEnv, daemon.LLMURLEnv+"=http://"+w.bridges[2].addr()+"/v1") {
		t.Errorf("guest env missing LLM forwarder URL:\n%s", guestEnv)
	}

	// Confirm zero raw provider/forge/flow tokens or upstream CP URLs anywhere in sandbox artifacts.
	forbidden := map[string]string{
		"raw provider secret": rawProviderSecret,
		"raw forge secret":    rawForgeSecret,
		"control-plane URL":   fakeCP.URL(),
	}
	for flow, tok := range capturedTokens {
		forbidden["flow token "+flow] = tok
	}
	surfaces := map[string]string{
		"SandboxClaim": string(rawClaim),
		"Sandbox":      string(rawSandbox),
		"guest env":    guestEnv,
		"/run/worker":  runWorkerTree,
	}
	for secretName, secretVal := range forbidden {
		for surfaceName, content := range surfaces {
			if strings.Contains(content, secretVal) {
				t.Errorf("%s leaked into %s", secretName, surfaceName)
			}
		}
	}
	// State dir must also never hold flow tokens at rest.
	for flow, tok := range capturedTokens {
		if strings.Contains(stateTree, tok) {
			t.Errorf("flow %s token persisted in daemon state_dir", flow)
		}
	}
	if liveC, liveS := cluster.liveCounts(); liveC != 0 || liveS != 0 {
		t.Fatalf("orphaned K8s resources remain: claims=%d sandboxes=%d", liveC, liveS)
	}
}

// TestK8sSandboxDeployEnvIsolationE2E verifies strict deploy_env isolation
// between dev and prod k8s-sandbox workers in both routed dispatch and direct
// defense-in-depth misrouting refusal.
func TestK8sSandboxDeployEnvIsolationE2E(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	fakeCP.LeaseMS = 600
	t.Cleanup(fakeCP.Close)

	fakeCP.MatchWorker = func(_ string, decl protocol.Declaration, j fakecp.Job) bool {
		if j.Requires.Predicates != nil && !j.Requires.Predicates.Matches(decl) {
			return false
		}
		return slices.Contains(decl.Backends, config.BackendK8sSandbox)
	}

	cluster := newFakeK8sCluster(t, "e2e-env-iso-token")
	_ = startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
		workerID:      "k8s-dev-1",
		deployEnv:     "dev",
		namespace:     "sandboxes-dev",
		template:      "agent-sandbox-gvisor",
		machinePrefix: "wd-dev-",
		machineLabel:  "ortus-nova.worker=dev/k8s-dev-1",
	})
	_ = startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
		workerID:      "k8s-prod-1",
		deployEnv:     "prod",
		namespace:     "sandboxes-prod",
		template:      "agent-sandbox-gvisor",
		machinePrefix: "wd-prod-",
		machineLabel:  "ortus-nova.worker=prod/k8s-prod-1",
	})
	waitUntil(t, "dev and prod workers check-in", 5*time.Second, func() bool {
		d1, ok1 := fakeCP.Declaration("k8s-dev-1")
		d2, ok2 := fakeCP.Declaration("k8s-prod-1")
		return ok1 && ok2 && d1.DeployEnv == "dev" && d2.DeployEnv == "prod"
	})

	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	offerEnvJob := func(id, env string) {
		fakeCP.Offer(fakecp.Job{
			ID:      id,
			Attempt: 1,
			Requires: protocol.Requires{
				Capabilities: []string{config.BackendK8sSandbox},
				Predicates:   &protocol.CapabilityPredicates{DeployEnv: env},
				CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
			},
			Run: protocol.Run{
				Backend: config.BackendK8sSandbox,
				Image:   "ghcr.io/ortusnova/agent:v1",
				Command: self,
				Args:    []string{"fake-agent"},
				Env: map[string]string{
					"SORTIE_ISSUE_IDENTIFIER": id,
					"SORTIE_ISSUE_BRANCH":     "sortie/" + id,
					"GIT_CONFIG_GLOBAL":       "/dev/null",
				},
			},
			Seed:       seedBundle(t, "sortie/"+id),
			StdioInput: []string{"env work\n"},
		})
	}
	offerEnvJob("ONS-DEV-1", "dev")
	offerEnvJob("ONS-PROD-1", "prod")

	waitUntil(t, "dev and prod jobs to finish", 15*time.Second, func() bool {
		_, okD := reportOf(fakeCP, "ONS-DEV-1", 1)
		_, okP := reportOf(fakeCP, "ONS-PROD-1", 1)
		return okD && okP
	})
	if got := fakeCP.LeaseWorker("ONS-DEV-1", 1); got != "k8s-dev-1" {
		t.Fatalf("ONS-DEV-1 leased by %q, want k8s-dev-1", got)
	}
	if got := fakeCP.LeaseWorker("ONS-PROD-1", 1); got != "k8s-prod-1" {
		t.Fatalf("ONS-PROD-1 leased by %q, want k8s-prod-1", got)
	}
	createdClaims, _, _, _, _ := cluster.snapshot()
	if len(createdClaims) != 2 {
		t.Fatalf("created claims = %d, want 2", len(createdClaims))
	}
	seenNS := map[string]bool{}
	for _, cl := range createdClaims {
		seenNS[cl.Metadata.Namespace] = true
	}
	if !seenNS["sandboxes-dev"] || !seenNS["sandboxes-prod"] {
		t.Fatalf("claims namespaces = %v, want both sandboxes-dev and sandboxes-prod", seenNS)
	}

	// Defense-in-depth: directly misroute a prod offer to an isolated dev worker
	// (no MatchWorker filter) and verify fail-closed refusal with zero K8s claims.
	misrouteCP := fakecp.New()
	misrouteCP.LeaseMS = 600
	t.Cleanup(misrouteCP.Close)
	misrouteCluster := newFakeK8sCluster(t, "e2e-misroute-token")
	_ = startK8sSandboxWorker(t, misrouteCP.URL(), misrouteCluster, k8sWorkerOpts{
		workerID:  "k8s-dev-only",
		deployEnv: "dev",
		namespace: "sandboxes-dev",
		template:  "agent-sandbox-gvisor",
	})
	waitUntil(t, "dev-only check-in", 5*time.Second, func() bool {
		_, ok := misrouteCP.Declaration("k8s-dev-only")
		return ok
	})
	misrouteCP.Offer(fakecp.Job{
		ID:      "ONS-PROD-MISROUTED",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{DeployEnv: "prod"},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/agent:v1",
			Command: "true",
		},
		Seed: seedBundle(t, "sortie/ONS-PROD-MISROUTED"),
	})
	waitUntil(t, "misrouted prod job refusal on dev worker", 5*time.Second, func() bool {
		_, ok := reportOf(misrouteCP, "ONS-PROD-MISROUTED", 1)
		return ok
	})
	rep, _ := reportOf(misrouteCP, "ONS-PROD-MISROUTED", 1)
	if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("misrouted prod report = %+v, want failed/deleted", rep)
	}
	if cl, sb, _, _, _ := misrouteCluster.snapshot(); len(cl) != 0 || len(sb) != 0 || misrouteCluster.execs.Load() != 0 {
		t.Fatalf("misrouted prod offer touched K8s: claims=%d sandboxes=%d execs=%d", len(cl), len(sb), misrouteCluster.execs.Load())
	}
}

// TestK8sSandboxFailsClosedOnNonGVisorRuntimeClassAndNestedE2E proves fail-closed
// rejection (with immediate cleanup and zero execs) when a SandboxClaim binds a
// Sandbox with a non-gvisor runtimeClassName or when nested: true is requested.
func TestK8sSandboxFailsClosedOnNonGVisorRuntimeClassAndNestedE2E(t *testing.T) {
	t.Parallel()
	runc := "runc"
	runtimeCases := []struct {
		name         string
		runtimeClass *string
	}{
		{name: "RuntimeClassRunc", runtimeClass: &runc},
		{name: "RuntimeClassOmitted", runtimeClass: nil},
	}
	for _, tc := range runtimeCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeCP := fakecp.New()
			fakeCP.LeaseMS = 600
			t.Cleanup(fakeCP.Close)
			cluster := newFakeK8sCluster(t, "e2e-failclosed-token")
			cluster.setTemplateRuntimeClass("agent-sandbox-insecure", tc.runtimeClass)

			_ = startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
				workerID:  "k8s-fc-1",
				deployEnv: "prod",
				namespace: "sandboxes-prod",
				template:  "agent-sandbox-insecure",
			})
			waitUntil(t, "worker check-in", 5*time.Second, func() bool {
				_, ok := fakeCP.Declaration("k8s-fc-1")
				return ok
			})

			fakeCP.Offer(fakecp.Job{
				ID:      "ONS-INSECURE-1",
				Attempt: 1,
				Requires: protocol.Requires{
					Capabilities: []string{config.BackendK8sSandbox},
					Predicates:   &protocol.CapabilityPredicates{DeployEnv: "prod"},
					CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
				},
				Run: protocol.Run{
					Backend: config.BackendK8sSandbox,
					Image:   "ghcr.io/ortusnova/agent:v1",
					Command: "true",
				},
				Seed: seedBundle(t, "sortie/ONS-INSECURE-1"),
			})

			waitUntil(t, "fail-closed report", 10*time.Second, func() bool {
				_, ok := reportOf(fakeCP, "ONS-INSECURE-1", 1)
				return ok
			})
			rep, _ := reportOf(fakeCP, "ONS-INSECURE-1", 1)
			if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
				t.Fatalf("report = %+v, want failed/deleted", rep)
			}
			if !strings.Contains(rep.Reason, k8ssandbox.RuntimeClassGVisor) {
				t.Errorf("reason = %q, want mention of %q", rep.Reason, k8ssandbox.RuntimeClassGVisor)
			}
			if cluster.execs.Load() != 0 {
				t.Fatalf("insecure sandbox executed %d pod execs, want 0", cluster.execs.Load())
			}
			if liveC, liveS := cluster.liveCounts(); liveC != 0 || liveS != 0 {
				t.Fatalf("insecure sandbox left orphans: claims=%d sandboxes=%d", liveC, liveS)
			}
		})
	}

	nestedTrue := true
	nestedCases := map[string]protocol.Requires{
		"NestedCapability": {
			Capabilities: []string{config.BackendK8sSandbox, daemon.CapabilityNested},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
		"NestedPredicate": {
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{Nested: &nestedTrue, DeployEnv: "prod"},
			CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
		},
	}
	for name, req := range nestedCases {
		t.Run(name, func(t *testing.T) {
			fakeCP := fakecp.New()
			fakeCP.LeaseMS = 600
			t.Cleanup(fakeCP.Close)
			cluster := newFakeK8sCluster(t, "e2e-nested-refuse-token")
			_ = startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
				workerID:  "k8s-nested-fc",
				deployEnv: "prod",
				namespace: "sandboxes-prod",
				template:  "agent-sandbox-gvisor",
			})
			waitUntil(t, "worker check-in", 5*time.Second, func() bool {
				_, ok := fakeCP.Declaration("k8s-nested-fc")
				return ok
			})
			fakeCP.Offer(fakecp.Job{
				ID:       "ONS-NESTED-REFUSED",
				Attempt:  1,
				Requires: req,
				Run: protocol.Run{
					Backend: config.BackendK8sSandbox,
					Image:   "ghcr.io/ortusnova/agent:v1",
					Command: "true",
				},
				Seed: seedBundle(t, "sortie/ONS-NESTED-REFUSED"),
			})
			waitUntil(t, "nested refusal report", 5*time.Second, func() bool {
				_, ok := reportOf(fakeCP, "ONS-NESTED-REFUSED", 1)
				return ok
			})
			rep, _ := reportOf(fakeCP, "ONS-NESTED-REFUSED", 1)
			if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
				t.Fatalf("report = %+v, want failed/deleted", rep)
			}
			if cl, sb, _, _, _ := cluster.snapshot(); len(cl) != 0 || len(sb) != 0 || cluster.execs.Load() != 0 {
				t.Fatalf("refused nested job touched K8s: claims=%d sandboxes=%d execs=%d", len(cl), len(sb), cluster.execs.Load())
			}
		})
	}
}

// assertNoLeakedWorkerGoroutines verifies that after tearing down a worker
// daemon and its test servers, no worker-daemon / k8s-sandbox / flows
// goroutines remain leaked and the overall goroutine count settles near baseline.
func assertNoLeakedWorkerGoroutines(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastStacks string
	var lastN int
	for time.Now().Before(deadline) {
		runtime.GC()
		lastN = runtime.NumGoroutine()
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		lastStacks = string(buf[:n])
		leaked := false
		for _, marker := range []string{
			"internal/machine/k8ssandbox.(*Client).Exec",
			"internal/daemon.(*job).",
			"internal/flows.Serve",
			"serveDaemonTestExec",
			"dynamicUnixTCPBridge",
		} {
			if strings.Contains(lastStacks, marker) {
				leaked = true
				break
			}
		}
		if !leaked && lastN <= baseline+3 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("goroutine leak detected: baseline=%d current=%d\nstacks:\n%s", baseline, lastN, lastStacks)
}

// TestK8sSandboxLifecycleTeardownE2E proves that job timeout (stall_timeout_ms),
// control-plane lease loss (HTTP 409), job cancellation (HTTP 410), and daemon
// context cancellation each terminate in-flight K8s pod exec streams promptly,
// invoke Stop and Delete to remove the SandboxClaim and Sandbox via the K8s API,
// and leave zero orphaned claims or leaked goroutines.
func TestK8sSandboxLifecycleTeardownE2E(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	type scenario struct {
		name           string
		stallTimeoutMS int
		trigger        func(t *testing.T, fakeCP *fakecp.Fake, w *k8sWorkerHandle, jobID string)
		wantReport     bool
		wantReasonSub  string
	}
	scenarios := []scenario{
		{
			name:           "JobTimeout",
			stallTimeoutMS: 250,
			trigger:        func(*testing.T, *fakecp.Fake, *k8sWorkerHandle, string) {},
			wantReport:     true,
			wantReasonSub:  "timed out",
		},
		{
			name: "LeaseLoss409",
			trigger: func(_ *testing.T, fakeCP *fakecp.Fake, _ *k8sWorkerHandle, jobID string) {
				fakeCP.AnswerHeartbeat(jobID, 1, http.StatusConflict)
			},
			wantReport: false,
		},
		{
			name: "JobCancel410",
			trigger: func(_ *testing.T, fakeCP *fakecp.Fake, _ *k8sWorkerHandle, jobID string) {
				fakeCP.Cancel(jobID, 1)
			},
			wantReport: false,
		},
		{
			name: "DaemonContextCancellation",
			trigger: func(_ *testing.T, _ *fakecp.Fake, w *k8sWorkerHandle, _ string) {
				w.stop()
			},
			wantReport: false,
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			runtime.GC()
			time.Sleep(20 * time.Millisecond)
			baseline := runtime.NumGoroutine()

			fakeCP := fakecp.New()
			fakeCP.LeaseMS = 450
			cluster := newFakeK8sCluster(t, "e2e-teardown-"+sc.name)

			w := startK8sSandboxWorker(t, fakeCP.URL(), cluster, k8sWorkerOpts{
				workerID:  "k8s-td-" + sc.name,
				deployEnv: "prod",
				namespace: "sandboxes-prod",
				template:  "agent-sandbox-gvisor",
			})
			waitUntil(t, "worker check-in", 5*time.Second, func() bool {
				_, ok := fakeCP.Declaration("k8s-td-" + sc.name)
				return ok
			})

			jobID := "ONS-TD-" + sc.name
			fakeCP.Offer(fakecp.Job{
				ID:      jobID,
				Attempt: 1,
				Requires: protocol.Requires{
					Capabilities: []string{config.BackendK8sSandbox},
					Predicates:   &protocol.CapabilityPredicates{DeployEnv: "prod"},
					CPU:          protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10),
				},
				Run: protocol.Run{
					Backend:        config.BackendK8sSandbox,
					Image:          "ghcr.io/ortusnova/agent:v1",
					Command:        self,
					Args:           []string{"fake-agent"},
					StallTimeoutMS: sc.stallTimeoutMS,
					Env: map[string]string{
						"SORTIE_ISSUE_IDENTIFIER": jobID,
						"SORTIE_ISSUE_BRANCH":     "sortie/" + jobID,
						"GIT_CONFIG_GLOBAL":       "/dev/null",
						"AGENT_MODE":              "sleep",
					},
				},
				Seed:       seedBundle(t, "sortie/"+jobID),
				StdioInput: []string{"hang in sandbox\n"},
			})

			// Wait until the sleeping agent is actively executing inside the claimed gVisor pod.
			waitUntil(t, "in-flight K8s exec to start sleeping", 15*time.Second, func() bool {
				return strings.Contains(fakeCP.StdioOutput(jobID, 1), "sleeping") && cluster.active.Load() > 0
			})
			if liveC, liveS := cluster.liveCounts(); liveC != 1 || liveS != 1 {
				t.Fatalf("while running: live claims=%d sandboxes=%d, want 1 and 1", liveC, liveS)
			}

			startTeardown := time.Now()
			sc.trigger(t, fakeCP, w, jobID)

			// Verify in-flight exec terminates promptly and SandboxClaim + Sandbox are deleted.
			waitUntil(t, "exec stream termination and SandboxClaim/Sandbox deletion", 5*time.Second, func() bool {
				liveC, liveS := cluster.liveCounts()
				return cluster.active.Load() == 0 && liveC == 0 && liveS == 0 && len(w.d.Listeners()) == 0
			})
			if elapsed := time.Since(startTeardown); elapsed > 4*time.Second {
				t.Errorf("teardown took %s, want prompt termination", elapsed)
			}

			createdClaims, createdSandboxes, stopped, deletedClaims, deletedSandboxes := cluster.snapshot()
			if len(createdClaims) != 1 || len(createdSandboxes) != 1 {
				t.Fatalf("created claims=%d sandboxes=%d, want 1 and 1", len(createdClaims), len(createdSandboxes))
			}
			if len(stopped) != 1 {
				t.Errorf("Stop (PATCH replicas=0) calls = %d, want 1", len(stopped))
			}
			if len(deletedClaims) != 1 || len(deletedSandboxes) != 1 {
				t.Errorf("Delete calls: claims=%d sandboxes=%d, want 1 and 1", len(deletedClaims), len(deletedSandboxes))
			}
			if sc.wantReport {
				waitUntil(t, "timeout failure report", 5*time.Second, func() bool {
					_, ok := reportOf(fakeCP, jobID, 1)
					return ok
				})
				rep, _ := reportOf(fakeCP, jobID, 1)
				if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
					t.Errorf("report = %+v, want failed/deleted", rep)
				}
				if sc.wantReasonSub != "" && !strings.Contains(strings.ToLower(rep.Reason), sc.wantReasonSub) {
					t.Errorf("report reason = %q, want substring %q", rep.Reason, sc.wantReasonSub)
				}
			} else {
				for _, e := range fakeCP.Events() {
					if e.Kind == "report" && e.Job == jobID && e.Status != http.StatusGone && e.Status != http.StatusConflict {
						t.Errorf("unexpected report sent for %s: status=%d body=%s", sc.name, e.Status, e.Body)
					}
				}
			}
			// Job directory must be cleaned up.
			waitUntil(t, "job dir removal", 5*time.Second, func() bool {
				_, statErr := os.Stat(w.d.JobDir(jobID, 1))
				return os.IsNotExist(statErr)
			})

			// Tear down worker and test servers, then verify zero leaked goroutines.
			w.stop()
			cluster.close()
			fakeCP.Close()
			assertNoLeakedWorkerGoroutines(t, baseline)
		})
	}
}

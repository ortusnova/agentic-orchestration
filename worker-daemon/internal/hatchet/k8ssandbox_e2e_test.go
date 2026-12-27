package hatchet

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1" // #nosec G505 -- RFC 6455 section 1.3 handshake accept hash in test fake
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
)

// multiWorkerEngine is an in-process Hatchet dispatcher supporting multiple
// concurrent workers over Pomerium downstream_mtls, routing each worker's
// ListenV2 stream by worker_id so tests can dispatch steps concurrently to
// smolvm and k8s-sandbox workers.
type multiWorkerEngine struct {
	dispatcher.UnimplementedDispatcherServer
	t         *testing.T
	addr      string
	caFile    string
	caCert    *x509.Certificate
	caKey     any
	server    *grpc.Server
	token     string
	tenant    string
	deployEnv string

	mu         sync.Mutex
	registered map[string]*dispatcher.WorkerRegisterRequest
	streams    map[string]chan *dispatcher.AssignedAction
	events     []*dispatcher.StepActionEvent
	unsubbed   []string
}

func newMultiWorkerEngine(t *testing.T, deployEnv, tenant, token string) (*multiWorkerEngine, func(cn string) workerFixtures) {
	t.Helper()
	caCert, caKey, caDER := newPKI(t)
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	write(t, caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	tokenFile := filepath.Join(dir, "hatchet-token")
	write(t, tokenFile, []byte(token+"\n"))
	srvCert, _, _ := issueCert(t, caCert, caKey, "pomerium.test", true)

	e := &multiWorkerEngine{
		t:          t,
		caFile:     caFile,
		caCert:     caCert,
		caKey:      caKey,
		token:      token,
		tenant:     tenant,
		deployEnv:  deployEnv,
		registered: map[string]*dispatcher.WorkerRegisterRequest{},
		streams:    map[string]chan *dispatcher.AssignedAction{},
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e.addr = lis.Addr().String()
	e.server = grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})))
	dispatcher.RegisterDispatcherServer(e.server, e)
	go func() { _ = e.server.Serve(lis) }()
	t.Cleanup(e.server.Stop)

	issueWorker := func(cn string) workerFixtures {
		_, certFile, keyFile := issueCert(t, caCert, caKey, cn, false)
		return workerFixtures{
			certFile:  certFile,
			keyFile:   keyFile,
			caFile:    caFile,
			tokenFile: tokenFile,
		}
	}
	return e, issueWorker
}

func (e *multiWorkerEngine) close() {
	e.server.Stop()
}

func (e *multiWorkerEngine) auth(ctx context.Context) error {
	helper := &engine{token: e.token}
	return helper.authenticate(ctx)
}

func (e *multiWorkerEngine) Register(ctx context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	if err := e.auth(ctx); err != nil {
		return nil, err
	}
	if e.deployEnv != "" {
		if l, ok := req.GetLabels()["deploy_env"]; !ok || l.GetStrValue() != e.deployEnv {
			return nil, status.Errorf(codes.PermissionDenied, "worker deploy_env %q is not tenant %q", l.GetStrValue(), e.deployEnv)
		}
	}
	wid := "w-" + sanitizeName(req.GetWorkerName())
	e.mu.Lock()
	e.registered[wid] = req
	if _, ok := e.streams[wid]; !ok {
		e.streams[wid] = make(chan *dispatcher.AssignedAction, 16)
	}
	e.mu.Unlock()
	return &dispatcher.WorkerRegisterResponse{
		TenantId:   e.tenant,
		WorkerId:   wid,
		WorkerName: req.GetWorkerName(),
	}, nil
}

func (e *multiWorkerEngine) ListenV2(req *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	if err := e.auth(stream.Context()); err != nil {
		return err
	}
	wid := req.GetWorkerId()
	e.mu.Lock()
	ch, ok := e.streams[wid]
	if !ok {
		ch = make(chan *dispatcher.AssignedAction, 16)
		e.streams[wid] = ch
	}
	e.mu.Unlock()
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case a := <-ch:
			if err := stream.Send(a); err != nil {
				return err
			}
		}
	}
}

func (e *multiWorkerEngine) Heartbeat(ctx context.Context, _ *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	if err := e.auth(ctx); err != nil {
		return nil, err
	}
	return &dispatcher.HeartbeatResponse{}, nil
}

func (e *multiWorkerEngine) Unsubscribe(ctx context.Context, req *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	if err := e.auth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.unsubbed = append(e.unsubbed, req.GetWorkerId())
	e.mu.Unlock()
	return &dispatcher.WorkerUnsubscribeResponse{TenantId: e.tenant, WorkerId: req.GetWorkerId()}, nil
}

func (e *multiWorkerEngine) SendStepActionEvent(ctx context.Context, ev *dispatcher.StepActionEvent) (*dispatcher.ActionEventResponse, error) {
	if err := e.auth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.events = append(e.events, ev)
	e.mu.Unlock()
	return &dispatcher.ActionEventResponse{TenantId: e.tenant, WorkerId: ev.GetWorkerId()}, nil
}

func (e *multiWorkerEngine) dispatchTo(workerID string, a *dispatcher.AssignedAction) {
	e.mu.Lock()
	ch := e.streams[workerID]
	e.mu.Unlock()
	ch <- a
}

func (e *multiWorkerEngine) eventsForTask(taskRunID string) []*dispatcher.StepActionEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []*dispatcher.StepActionEvent
	for _, ev := range e.events {
		if ev.GetTaskRunExternalId() == taskRunID {
			out = append(out, ev)
		}
	}
	return out
}

func (e *multiWorkerEngine) hasEvent(taskRunID string, typ dispatcher.StepActionEventType) (*dispatcher.StepActionEvent, bool) {
	for _, ev := range e.eventsForTask(taskRunID) {
		if ev.GetEventType() == typ {
			return ev, true
		}
	}
	return nil, false
}

func (e *multiWorkerEngine) unsubscribed(workerID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Contains(e.unsubbed, workerID)
}

func (e *multiWorkerEngine) workerConfig(f workerFixtures, workerID, backend, deployEnv string) config.Config {
	mem, disk := 8.0, 20.0
	nestedTrue := true
	cfg := config.Config{
		WorkerID:  workerID,
		Backend:   backend,
		DeployEnv: deployEnv,
		StateDir:  e.t.TempDir(),
		ControlPlane: config.ControlPlane{
			URL: "https://" + e.addr,
			TLS: config.TLS{CertFile: f.certFile, KeyFile: f.keyFile, CAFile: f.caFile, ServerName: "pomerium.test"},
		},
		Reserve: &config.Reserve{MemGiB: &mem, CPU: 2},
		Floor:   &config.Floor{DiskGiB: &disk},
		Smolvm:  config.Smolvm{Packs: map[string]string{"pack": "/pack"}, Nested: &nestedTrue},
		Hatchet: &config.Hatchet{
			URL:       "https://" + e.addr,
			TokenFile: f.tokenFile,
			TenantID:  e.tenant,
			Sticky:    true,
			GPU:       "none",
		},
	}
	return cfg
}

// fakeHatchetK8sAPI is a TLS Kubernetes API server for Hatchet worker E2E
// tests, backing k8ssandbox.Backend with warm SandboxClaims and WebSocket exec.
type fakeHatchetK8sAPI struct {
	srv    *httptest.Server
	caPEM  []byte
	token  string
	root   string
	seq    atomic.Int64
	active atomic.Int64
	execs  atomic.Int64

	mu               sync.Mutex
	templateRuntime  map[string]*string
	claims           map[string]*k8ssandbox.SandboxClaim
	sandboxes        map[string]*k8ssandbox.Sandbox
	createdClaims    []k8ssandbox.SandboxClaim
	createdSandboxes []k8ssandbox.Sandbox
	stoppedSandboxes []string
	deletedClaims    []string
	deletedSandboxes []string
	podRoots         map[string]string
}

func newFakeHatchetK8sAPI(t *testing.T, token string) *fakeHatchetK8sAPI {
	t.Helper()
	k := &fakeHatchetK8sAPI{
		token:           token,
		root:            t.TempDir(),
		templateRuntime: map[string]*string{},
		claims:          map[string]*k8ssandbox.SandboxClaim{},
		sandboxes:       map[string]*k8ssandbox.Sandbox{},
		podRoots:        map[string]string{},
	}
	k.srv = httptest.NewTLSServer(http.HandlerFunc(k.serveHTTP))
	k.caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k.srv.Certificate().Raw})
	t.Cleanup(k.srv.Close)
	return k
}

func (k *fakeHatchetK8sAPI) close() { k.srv.Close() }

func (k *fakeHatchetK8sAPI) backend(t *testing.T, workerID, ns, template string) *k8ssandbox.Backend {
	t.Helper()
	b, err := k8ssandbox.New(k8ssandbox.Options{
		ClientConfig: k8ssandbox.ClientConfig{
			APIServer:   k.srv.URL,
			CAData:      k.caPEM,
			BearerToken: secret.New(k.token),
			Namespace:   ns,
		},
		Namespace:    ns,
		Template:     template,
		Image:        "ghcr.io/ortusnova/agent:v1",
		WorkerID:     workerID,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (k *fakeHatchetK8sAPI) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+k.token {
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
	if rest, ok := strings.CutPrefix(p, "/api/v1/namespaces/"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) == 4 && parts[1] == "pods" && parts[3] == "exec" {
			podRoot := k.ensurePodRoot(parts[0] + "/" + parts[2])
			k.execs.Add(1)
			k.active.Add(1)
			defer k.active.Add(-1)
			serveHatchetTestExec(w, r, podRoot)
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
			k.handleClaims(w, r, ns, name)
		case "sandboxwarmpools":
			k.handleWarmPools(w, r, ns)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
		return
	}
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
		k.handleSandboxes(w, r, ns, name)
	default:
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func (k *fakeHatchetK8sAPI) handleWarmPools(w http.ResponseWriter, r *http.Request, ns string) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	k.mu.Lock()
	pools := make([]k8ssandbox.SandboxWarmPool, 0, len(k.templateRuntime)+1)
	seen := map[string]bool{}
	for tmpl := range k.templateRuntime {
		seen[tmpl] = true
		pools = append(pools, k8ssandbox.SandboxWarmPool{
			APIVersion: k8ssandbox.ExtensionsGroupVersion,
			Kind:       "SandboxWarmPool",
			Metadata:   k8ssandbox.ObjectMeta{Name: tmpl + "-warm", Namespace: ns},
			Spec:       k8ssandbox.SandboxWarmPoolSpec{SandboxTemplateRef: k8ssandbox.SandboxTemplateRef{Name: tmpl}},
		})
	}
	k.mu.Unlock()
	for _, tmpl := range []string{"agent-sandbox-gvisor", "agent-sandbox-insecure"} {
		if !seen[tmpl] {
			pools = append(pools, k8ssandbox.SandboxWarmPool{
				APIVersion: k8ssandbox.ExtensionsGroupVersion,
				Kind:       "SandboxWarmPool",
				Metadata:   k8ssandbox.ObjectMeta{Name: tmpl + "-warm", Namespace: ns},
				Spec:       k8ssandbox.SandboxWarmPoolSpec{SandboxTemplateRef: k8ssandbox.SandboxTemplateRef{Name: tmpl}},
			})
		}
	}
	_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxWarmPoolList{APIVersion: k8ssandbox.ExtensionsGroupVersion, Kind: "SandboxWarmPoolList", Items: pools})
}

func (k *fakeHatchetK8sAPI) ensurePodRoot(podKey string) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	if dir, ok := k.podRoots[podKey]; ok {
		return dir
	}
	dir := filepath.Join(k.root, strings.ReplaceAll(podKey, "/", "_"))
	_ = os.MkdirAll(filepath.Join(dir, "workspace"), 0o750)
	_ = os.MkdirAll(filepath.Join(dir, "run", "worker"), 0o750)
	k.podRoots[podKey] = dir
	return dir
}

func (k *fakeHatchetK8sAPI) handleClaims(w http.ResponseWriter, r *http.Request, ns, name string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	switch {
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
		tmplName := strings.TrimSuffix(poolName, "-warm")
		claim.Metadata.Namespace = ns
		n := k.seq.Add(1)
		sbName := fmt.Sprintf("warm-%s-%d", poolName, n)
		podName := sbName + "-pod"
		rcVal := k8ssandbox.RuntimeClassGVisor
		rc := &rcVal
		if override, has := k.templateRuntime[tmplName]; has {
			rc = override
		}
		automount := false
		nonRoot := true
		allowPrivEsc := false
		privileged := false
		uid := k8ssandbox.DefaultRunAsUser
		gid := k8ssandbox.DefaultRunAsGroup
		replicas := int32(1)
		sb := k8ssandbox.Sandbox{
			APIVersion: k8ssandbox.GroupVersion,
			Kind:       "Sandbox",
			Metadata: k8ssandbox.ObjectMeta{
				Name:      sbName,
				Namespace: ns,
				Labels:    claim.Metadata.Labels,
				Annotations: map[string]string{
					k8ssandbox.AnnotationClaimName: claim.Metadata.Name,
					k8ssandbox.AnnotationPodName:   podName,
				},
			},
			Spec: k8ssandbox.SandboxSpec{
				Replicas: &replicas,
				PodTemplate: k8ssandbox.PodTemplateSpec{
					Metadata: k8ssandbox.ObjectMeta{Labels: claim.Metadata.Labels},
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
		cpClaim, cpSB := claim, sb
		k.claims[ns+"/"+claim.Metadata.Name] = &cpClaim
		k.sandboxes[ns+"/"+sbName] = &cpSB
		k.createdClaims = append(k.createdClaims, cpClaim)
		k.createdSandboxes = append(k.createdSandboxes, cpSB)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(claim)
	case name != "" && r.Method == http.MethodGet:
		claim, ok := k.claims[ns+"/"+name]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(claim)
	case name != "" && r.Method == http.MethodDelete:
		key := ns + "/" + name
		if _, ok := k.claims[key]; !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		delete(k.claims, key)
		k.deletedClaims = append(k.deletedClaims, key)
		_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *fakeHatchetK8sAPI) handleSandboxes(w http.ResponseWriter, r *http.Request, ns, name string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	switch {
	case name != "" && r.Method == http.MethodGet:
		sb, ok := k.sandboxes[ns+"/"+name]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(sb)
	case name != "" && r.Method == http.MethodPatch:
		key := ns + "/" + name
		sb, ok := k.sandboxes[key]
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
		_ = json.NewDecoder(r.Body).Decode(&patch)
		if patch.Spec.OperatingMode != "" {
			sb.Spec.OperatingMode = patch.Spec.OperatingMode
			if strings.EqualFold(patch.Spec.OperatingMode, k8ssandbox.OperatingModeSuspended) {
				k.stoppedSandboxes = append(k.stoppedSandboxes, key)
			}
		}
		if patch.Spec.Replicas != nil {
			rVal := *patch.Spec.Replicas
			sb.Spec.Replicas = &rVal
			sb.Status.Replicas = rVal
			if rVal == 0 {
				k.stoppedSandboxes = append(k.stoppedSandboxes, key)
			}
		}
		_ = json.NewEncoder(w).Encode(sb)
	case name != "" && r.Method == http.MethodDelete:
		key := ns + "/" + name
		if _, ok := k.sandboxes[key]; !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		delete(k.sandboxes, key)
		k.deletedSandboxes = append(k.deletedSandboxes, key)
		_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (k *fakeHatchetK8sAPI) liveCounts() (claims, sandboxes int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.claims), len(k.sandboxes)
}

func (k *fakeHatchetK8sAPI) snapshot() (claims []k8ssandbox.SandboxClaim, sandboxes []k8ssandbox.Sandbox, stopped, delClaims, delSandboxes []string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Clone(k.createdClaims), slices.Clone(k.createdSandboxes),
		slices.Clone(k.stoppedSandboxes), slices.Clone(k.deletedClaims), slices.Clone(k.deletedSandboxes)
}

// serveHatchetTestExec implements Kubernetes v5.channel.k8s.io WebSocket exec.
func serveHatchetTestExec(w http.ResponseWriter, r *http.Request, podRoot string) {
	wsKey := r.Header.Get("Sec-WebSocket-Key")
	argv := r.URL.Query()["command"]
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

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		for {
			op, _, rerr := readHatchetWSFrame(rw.Reader)
			if rerr != nil || op == 0x8 {
				cancel()
				return
			}
		}
	}()

	mapped := make([]string, len(argv))
	for i, a := range argv {
		a = strings.ReplaceAll(a, machine.GuestWorkspace, filepath.Join(podRoot, "workspace"))
		a = strings.ReplaceAll(a, machine.GuestShare, filepath.Join(podRoot, "run", "worker"))
		mapped[i] = a
	}
	cmd := exec.CommandContext(ctx, mapped[0], mapped[1:]...) // #nosec G204 -- controlled test exec command
	cmd.Dir = filepath.Join(podRoot, "workspace")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + podRoot}
	cmd.Stdout = hatchetWSWriter{ch: 1, send: sendCh}
	cmd.Stderr = hatchetWSWriter{ch: 2, send: sendCh}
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

type hatchetWSWriter struct {
	ch   byte
	send func(byte, []byte) error
}

func (w hatchetWSWriter) Write(p []byte) (int, error) {
	if err := w.send(w.ch, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func readHatchetWSFrame(r *bufio.Reader) (byte, []byte, error) {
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

func buildStepAction(taskRunID, actionID, payload string) *dispatcher.AssignedAction {
	return &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          actionID,
		ActionPayload:     payload,
		TaskRunExternalId: taskRunID,
		WorkflowRunId:     "wf-" + taskRunID,
		JobId:             "job-" + taskRunID,
		JobRunId:          "jobrun-" + taskRunID,
		TaskId:            "task-" + taskRunID,
		TaskName:          actionID,
	}
}

func encodeStepPayload(t *testing.T, env StepEnvelope) string {
	t.Helper()
	raw, err := EncodeEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertNoLeakedHatchetGoroutines(t *testing.T, baseline int) {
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
			"serveHatchetTestExec",
			"internal/hatchet.(*Worker).listenLoop",
			"internal/hatchet.(*Worker).heartbeatLoop",
		} {
			if strings.Contains(lastStacks, marker) {
				leaked = true
				break
			}
		}
		if !leaked && lastN <= baseline+4 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("goroutine leak detected: baseline=%d current=%d\nstacks:\n%s", baseline, lastN, lastStacks)
}

// TestHatchetConcurrentSmolvmAndK8sSandboxCapabilityRoutingE2E runs concurrent
// smolvm (fakemachine, nested=true) and k8s-sandbox (real k8ssandbox.Backend
// with fake K8s API warm SandboxClaims, nested=false) Hatchet workers against
// an in-process mTLS Hatchet engine, proving exclusive capability routing and
// defense-in-depth VerifyAssignment refusal.
func TestHatchetConcurrentSmolvmAndK8sSandboxCapabilityRoutingE2E(t *testing.T) {
	const tenantToken = "hatchet-prod-secret-token-never-in-sandbox"
	eng, issue := newMultiWorkerEngine(t, "prod", "tenant-prod", tenantToken)
	k8sAPI := newFakeHatchetK8sAPI(t, "hatchet-k8s-sa-token")
	smolMB := &fakemachine.Backend{Dir: t.TempDir()}
	k8sBackend := k8sAPI.backend(t, "k8s-gvisor-prod", "sandboxes-prod", "agent-sandbox-gvisor")

	actionName := Action(EngKind, "execute_session")
	makeSandboxStep := func(backendName string, mb machine.Backend) Step {
		return Step{
			Name:        actionName,
			Deliverable: EngKind,
			Step:        "execute_session",
			Run: func(ctx context.Context, in StepInput) (any, error) {
				spec := machine.Spec{
					Name:    "hatchet-" + in.TaskRunExternalID,
					Pack:    "/pack",
					CPUs:    2,
					MemMiB:  2048,
					DiskGiB: 10,
					Nested:  in.Requirements.Nested,
					Labels: map[string]string{
						machine.LabelJob:    in.TaskRunExternalID,
						machine.LabelWorker: in.WorkerID,
					},
				}
				m, err := mb.Create(ctx, spec)
				if err != nil {
					return nil, err
				}
				defer func() {
					dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					defer cancel()
					_ = m.Stop(dctx)
					_ = m.Delete(dctx)
				}()
				var out bytes.Buffer
				code, err := m.Exec(ctx, machine.Exec{
					Argv:    []string{"sh", "-c", "env; echo backend=" + backendName + " task=" + in.TaskRunExternalID},
					Workdir: machine.GuestWorkspace,
					Stdout:  &out,
				})
				if err != nil {
					return nil, err
				}
				if code != 0 {
					return nil, fmt.Errorf("exec exited %d", code)
				}
				return map[string]any{
					"backend": backendName,
					"output":  out.String(),
				}, nil
			},
		}
	}

	smolFix := issue("smolvm-kvm-prod")
	k8sFix := issue("k8s-gvisor-prod")
	smolCfg := eng.workerConfig(smolFix, "smolvm-kvm-prod", config.BackendSmolvm, "prod")
	k8sCfg := eng.workerConfig(k8sFix, "k8s-gvisor-prod", config.BackendK8sSandbox, "prod")

	smolWorker := testWorker(t, smolCfg, smolFix, makeSandboxStep(config.BackendSmolvm, smolMB))
	k8sWorker := testWorker(t, k8sCfg, k8sFix, makeSandboxStep(config.BackendK8sSandbox, k8sBackend))

	stopSmol := runWorker(t, smolWorker)
	stopK8s := runWorker(t, k8sWorker)

	waitFor(t, "both workers to register", func() bool {
		return smolWorker.WorkerID() != "" && k8sWorker.WorkerID() != ""
	})

	// Verify advertised Hatchet labels enforce capability separation.
	smolLabels := smolWorker.Labels()
	k8sLabels := k8sWorker.Labels()
	if smolLabels.Backend != BackendSmolvm || !smolLabels.KVM || !smolLabels.Nested {
		t.Fatalf("smolvm worker labels = %+v, want backend=smolvm kvm=true nested=true", smolLabels)
	}
	if k8sLabels.Backend != BackendK8sSandbox || k8sLabels.KVM || k8sLabels.Nested {
		t.Fatalf("k8s-sandbox worker labels = %+v, want backend=k8s-sandbox kvm=false nested=false", k8sLabels)
	}

	fleet := []HostPlacement{
		{Labels: smolLabels, Slots: smolWorker.Slots()},
		{Labels: k8sLabels, Slots: k8sWorker.Slots()},
	}
	workerByName := map[string]*Worker{
		smolLabels.WorkerID: smolWorker,
		k8sLabels.WorkerID:  k8sWorker,
	}

	nestedReq := StepRequirements{DeployEnv: "prod", Nested: true, MinCPU: 2, MinMemGiB: 4}
	codeReq := StepRequirements{DeployEnv: "prod", MinCPU: 2, MinMemGiB: 4}
	reviewReq := StepRequirements{DeployEnv: "prod", MinCPU: 2, MinMemGiB: 4}

	// Verify deterministic two-phase placement routes nested -> smolvm and coding/review -> k8s-sandbox.
	nestedPlace := SelectWorker(fleet, nestedReq)
	if nestedPlace.Worker != "smolvm-kvm-prod" {
		t.Fatalf("SelectWorker(nested=true) = %+v, want smolvm-kvm-prod", nestedPlace)
	}
	if len(nestedPlace.Refused) != 1 || nestedPlace.Refused[0].Worker != "k8s-gvisor-prod" {
		t.Fatalf("nested placement must refuse k8s-gvisor-prod, got refused=%+v", nestedPlace.Refused)
	}
	codePlace := SelectWorker(fleet, codeReq)
	reviewPlace := SelectWorker(fleet, reviewReq)
	if codePlace.Worker != "k8s-gvisor-prod" || reviewPlace.Worker != "k8s-gvisor-prod" {
		t.Fatalf("SelectWorker(non-nested) = (%q, %q), want k8s-gvisor-prod", codePlace.Worker, reviewPlace.Worker)
	}

	// Dispatch all three steps concurrently across the two live workers.
	eng.dispatchTo(workerByName[nestedPlace.Worker].WorkerID(), buildStepAction("step-nested-kvm", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "prod",
		Nested:    true,
		MinCPU:    json.RawMessage("2"),
		MinMemGiB: json.RawMessage("4"),
		Input:     json.RawMessage(`{"story_id":"ONS-NESTED"}`),
	})))
	eng.dispatchTo(workerByName[codePlace.Worker].WorkerID(), buildStepAction("step-coding-1", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "prod",
		MinCPU:    json.RawMessage("2"),
		MinMemGiB: json.RawMessage("4"),
		Input:     json.RawMessage(`{"story_id":"ONS-CODE"}`),
	})))
	eng.dispatchTo(workerByName[reviewPlace.Worker].WorkerID(), buildStepAction("step-review-1", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "prod",
		MinCPU:    json.RawMessage("2"),
		MinMemGiB: json.RawMessage("4"),
		Input:     json.RawMessage(`{"story_id":"ONS-REVIEW"}`),
	})))

	waitFor(t, "all three concurrent steps to complete", func() bool {
		_, ok1 := eng.hasEvent("step-nested-kvm", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)
		_, ok2 := eng.hasEvent("step-coding-1", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)
		_, ok3 := eng.hasEvent("step-review-1", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)
		return ok1 && ok2 && ok3
	})

	// 1. Nested step ran exclusively on smolvm with Nested=true.
	if ev, _ := eng.hasEvent("step-nested-kvm", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED); ev.GetWorkerId() != smolWorker.WorkerID() {
		t.Fatalf("step-nested-kvm completed on %q, want %q", ev.GetWorkerId(), smolWorker.WorkerID())
	}
	smolMachines := smolMB.Machines()
	if len(smolMachines) != 1 || !smolMachines[0].Spec().Nested || !smolMachines[0].Deleted() {
		t.Fatalf("smolvm machines = %+v, want 1 Nested=true Deleted=true machine", smolMachines)
	}

	// 2. Non-nested coding & review steps ran on k8s-gvisor-prod via warm gVisor SandboxClaims.
	for _, taskID := range []string{"step-coding-1", "step-review-1"} {
		ev, _ := eng.hasEvent(taskID, dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)
		if ev.GetWorkerId() != k8sWorker.WorkerID() {
			t.Fatalf("%s completed on %q, want %q", taskID, ev.GetWorkerId(), k8sWorker.WorkerID())
		}
		if strings.Contains(ev.GetEventPayload(), tenantToken) {
			t.Errorf("Hatchet tenant token leaked into sandbox output for %s", taskID)
		}
	}
	claims, sandboxes, stopped, delClaims, delSandboxes := k8sAPI.snapshot()
	if len(claims) != 2 || len(sandboxes) != 2 {
		t.Fatalf("k8s created claims=%d sandboxes=%d, want 2 and 2", len(claims), len(sandboxes))
	}
	for i := range sandboxes {
		if err := k8ssandbox.ValidateSandboxSecurity(&sandboxes[i]); err != nil {
			t.Errorf("bound sandbox %s failed security validation: %v", sandboxes[i].Metadata.Name, err)
		}
		raw, _ := json.Marshal(sandboxes[i])
		if strings.Contains(string(raw), tenantToken) {
			t.Errorf("Hatchet tenant token leaked into Sandbox manifest %s", sandboxes[i].Metadata.Name)
		}
	}
	if len(stopped) != 2 || len(delClaims) != 2 || len(delSandboxes) != 2 {
		t.Fatalf("k8s teardown counts: stopped=%d delClaims=%d delSandboxes=%d, want 2 each", len(stopped), len(delClaims), len(delSandboxes))
	}
	if liveC, liveS := k8sAPI.liveCounts(); liveC != 0 || liveS != 0 {
		t.Fatalf("orphaned K8s resources remain: claims=%d sandboxes=%d", liveC, liveS)
	}

	// 3. Defense-in-depth: deliberately misrouting a nested: true step to k8s-gvisor-prod
	// must be refused by VerifyAssignment without creating any SandboxClaim.
	eng.dispatchTo(k8sWorker.WorkerID(), buildStepAction("step-nested-misrouted", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "prod",
		Nested:    true,
		MinCPU:    json.RawMessage("2"),
		MinMemGiB: json.RawMessage("4"),
		Input:     json.RawMessage(`{"story_id":"ONS-MISROUTED-NESTED"}`),
	})))
	waitFor(t, "k8s-sandbox nested refusal event", func() bool {
		_, ok := eng.hasEvent("step-nested-misrouted", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
		return ok
	})
	refEv, _ := eng.hasEvent("step-nested-misrouted", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
	if !refEv.GetShouldNotRetry() || !strings.Contains(refEv.GetEventPayload(), `"kind":"refused"`) {
		t.Fatalf("misrouted nested step must be refused non-retryably: %+v", refEv)
	}
	claimsAfter, _, _, _, _ := k8sAPI.snapshot()
	if len(claimsAfter) != 2 {
		t.Fatalf("refused nested step created SandboxClaims: before=2 after=%d", len(claimsAfter))
	}

	if err := stopSmol(); err != nil {
		t.Fatalf("stop smolvm worker: %v", err)
	}
	if err := stopK8s(); err != nil {
		t.Fatalf("stop k8s-sandbox worker: %v", err)
	}
}

// TestHatchetK8sSandboxDeployEnvAndFailClosedIsolationE2E verifies strict
// dev/prod deploy_env isolation (both engine registration rejection and
// client-side VerifyAssignment refusal) plus fail-closed rejection when a
// SandboxTemplate binds a non-gvisor runtimeClassName.
func TestHatchetK8sSandboxDeployEnvAndFailClosedIsolationE2E(t *testing.T) {
	prodEng, issueProd := newMultiWorkerEngine(t, "prod", "tenant-prod", "prod-token")
	devEng, issueDev := newMultiWorkerEngine(t, "dev", "tenant-dev", "dev-token")
	k8sAPI := newFakeHatchetK8sAPI(t, "hatchet-iso-sa-token")

	// 1. Engine rejects a dev k8s-sandbox worker attempting to register on the prod tenant.
	badDevFix := issueProd("k8s-dev-rogue")
	badDevCfg := prodEng.workerConfig(badDevFix, "k8s-dev-rogue", config.BackendK8sSandbox, "dev")
	badDevWorker := testWorker(t, badDevCfg, badDevFix, Step{
		Name: Action(EngKind, "execute_session"), Deliverable: EngKind, Step: "execute_session",
		Run: func(context.Context, StepInput) (any, error) { return map[string]any{"ok": true}, nil },
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := badDevWorker.Run(ctx); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("dev worker registering on prod engine = %v, want PermissionDenied", err)
	}

	// 2. Live dev and prod k8s-sandbox workers refuse cross-env misrouted steps via VerifyAssignment.
	runc := "runc"
	k8sAPI.mu.Lock()
	k8sAPI.templateRuntime["agent-sandbox-insecure"] = &runc
	k8sAPI.mu.Unlock()

	insecureBackend := k8sAPI.backend(t, "k8s-prod-1", "sandboxes-prod", "agent-sandbox-insecure")
	devBackend := k8sAPI.backend(t, "k8s-dev-1", "sandboxes-dev", "agent-sandbox-gvisor")

	actionName := Action(EngKind, "execute_session")
	stepFor := func(mb machine.Backend) Step {
		return Step{
			Name: actionName, Deliverable: EngKind, Step: "execute_session",
			Run: func(ctx context.Context, in StepInput) (any, error) {
				m, err := mb.Create(ctx, machine.Spec{
					Name:    "hatchet-" + in.TaskRunExternalID,
					CPUs:    2,
					MemMiB:  2048,
					DiskGiB: 10,
					Labels:  map[string]string{machine.LabelJob: in.TaskRunExternalID, machine.LabelWorker: in.WorkerID},
				})
				if err != nil {
					return nil, err
				}
				defer func() {
					dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					defer cancel()
					_ = m.Stop(dctx)
					_ = m.Delete(dctx)
				}()
				_, err = m.Exec(ctx, machine.Exec{Argv: []string{"true"}})
				return map[string]any{"ok": err == nil}, err
			},
		}
	}

	devFix := issueDev("k8s-dev-1")
	prodFix := issueProd("k8s-prod-1")
	devWorker := testWorker(t, devEng.workerConfig(devFix, "k8s-dev-1", config.BackendK8sSandbox, "dev"), devFix, stepFor(devBackend))
	prodWorker := testWorker(t, prodEng.workerConfig(prodFix, "k8s-prod-1", config.BackendK8sSandbox, "prod"), prodFix, stepFor(insecureBackend))

	stopDev := runWorker(t, devWorker)
	stopProd := runWorker(t, prodWorker)
	waitFor(t, "dev and prod workers registered", func() bool {
		return devWorker.WorkerID() != "" && prodWorker.WorkerID() != ""
	})

	// Misroute prod step -> dev worker, and dev step -> prod worker.
	devEng.dispatchTo(devWorker.WorkerID(), buildStepAction("cross-prod-on-dev", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "prod", Input: json.RawMessage(`{"story_id":"ONS-PROD"}`),
	})))
	prodEng.dispatchTo(prodWorker.WorkerID(), buildStepAction("cross-dev-on-prod", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "dev", Input: json.RawMessage(`{"story_id":"ONS-DEV"}`),
	})))
	waitFor(t, "both cross-env steps refused", func() bool {
		_, ok1 := devEng.hasEvent("cross-prod-on-dev", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
		_, ok2 := prodEng.hasEvent("cross-dev-on-prod", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
		return ok1 && ok2
	})
	for _, ev := range []*dispatcher.StepActionEvent{
		func() *dispatcher.StepActionEvent {
			e, _ := devEng.hasEvent("cross-prod-on-dev", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
			return e
		}(),
		func() *dispatcher.StepActionEvent {
			e, _ := prodEng.hasEvent("cross-dev-on-prod", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
			return e
		}(),
	} {
		if !ev.GetShouldNotRetry() || !strings.Contains(ev.GetEventPayload(), `"kind":"refused"`) {
			t.Fatalf("cross-env step must be refused fail-closed: %+v", ev)
		}
	}
	if cl, sb, _, _, _ := k8sAPI.snapshot(); len(cl) != 0 || len(sb) != 0 {
		t.Fatalf("cross-env refused steps created K8s resources: claims=%d sandboxes=%d", len(cl), len(sb))
	}

	// 3. Valid prod step on prod worker whose template binds runtimeClassName=runc must fail closed
	// with zero execs and immediate claim+sandbox deletion.
	prodEng.dispatchTo(prodWorker.WorkerID(), buildStepAction("prod-insecure-runc", actionName, encodeStepPayload(t, StepEnvelope{
		DeployEnv: "prod", Input: json.RawMessage(`{"story_id":"ONS-RUNC"}`),
	})))
	waitFor(t, "insecure runtimeClass failure", func() bool {
		_, ok := prodEng.hasEvent("prod-insecure-runc", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
		return ok
	})
	failEv, _ := prodEng.hasEvent("prod-insecure-runc", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
	if !strings.Contains(failEv.GetEventPayload(), k8ssandbox.RuntimeClassGVisor) {
		t.Errorf("insecure runtimeClass error payload = %s, want mention of %q", failEv.GetEventPayload(), k8ssandbox.RuntimeClassGVisor)
	}
	if k8sAPI.execs.Load() != 0 {
		t.Fatalf("insecure runc sandbox executed %d pod execs, want 0", k8sAPI.execs.Load())
	}
	if liveC, liveS := k8sAPI.liveCounts(); liveC != 0 || liveS != 0 {
		t.Fatalf("insecure runc sandbox left orphans: claims=%d sandboxes=%d", liveC, liveS)
	}

	if err := stopDev(); err != nil {
		t.Fatalf("stop dev worker: %v", err)
	}
	if err := stopProd(); err != nil {
		t.Fatalf("stop prod worker: %v", err)
	}
}

// TestHatchetK8sSandboxLifecycleTeardownE2E proves that Hatchet CANCEL_STEP_RUN,
// step context timeout, and worker context cancellation terminate in-flight K8s
// pod exec streams promptly, invoke Stop and Delete on the SandboxClaim and
// Sandbox, and leave zero orphaned claims or leaked goroutines.
func TestHatchetK8sSandboxLifecycleTeardownE2E(t *testing.T) {
	type scenario struct {
		name        string
		stepTimeout time.Duration
		trigger     func(eng *multiWorkerEngine, w *Worker, stop func() error, taskRunID string)
		wantEvent   dispatcher.StepActionEventType
		expectUnsub bool
	}
	scenarios := []scenario{
		{
			name: "EngineCancelStepRun",
			trigger: func(eng *multiWorkerEngine, w *Worker, _ func() error, taskRunID string) {
				cancelAct := buildStepAction(taskRunID, Action(EngKind, "execute_session"), "")
				cancelAct.ActionType = dispatcher.ActionType_CANCEL_STEP_RUN
				eng.dispatchTo(w.WorkerID(), cancelAct)
			},
			wantEvent: dispatcher.StepActionEventType_STEP_EVENT_TYPE_CANCELLED,
		},
		{
			name:        "StepTimeout",
			stepTimeout: 200 * time.Millisecond,
			trigger:     func(*multiWorkerEngine, *Worker, func() error, string) {},
			wantEvent:   dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED,
		},
		{
			name: "WorkerContextCancellation",
			trigger: func(_ *multiWorkerEngine, _ *Worker, stop func() error, _ string) {
				if err := stop(); err != nil {
					t.Errorf("worker stop: %v", err)
				}
			},
			expectUnsub: true,
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			runtime.GC()
			time.Sleep(20 * time.Millisecond)
			baseline := runtime.NumGoroutine()

			eng, issue := newMultiWorkerEngine(t, "prod", "tenant-prod", "teardown-token-"+sc.name)
			k8sAPI := newFakeHatchetK8sAPI(t, "k8s-td-token-"+sc.name)
			k8sBackend := k8sAPI.backend(t, "k8s-td-"+sc.name, "sandboxes-prod", "agent-sandbox-gvisor")

			execStarted := make(chan struct{})
			var startedOnce sync.Once
			actionName := Action(EngKind, "execute_session")
			step := Step{
				Name: actionName, Deliverable: EngKind, Step: "execute_session",
				Run: func(ctx context.Context, in StepInput) (any, error) {
					runCtx := ctx
					var cancelTimeout context.CancelFunc
					if sc.stepTimeout > 0 {
						runCtx, cancelTimeout = context.WithTimeout(ctx, sc.stepTimeout)
						defer cancelTimeout()
					}
					m, err := k8sBackend.Create(runCtx, machine.Spec{
						Name:    "hatchet-" + in.TaskRunExternalID,
						CPUs:    2,
						MemMiB:  2048,
						DiskGiB: 10,
						Labels:  map[string]string{machine.LabelJob: in.TaskRunExternalID, machine.LabelWorker: in.WorkerID},
					})
					if err != nil {
						return nil, err
					}
					defer func() {
						dctx, cancel := context.WithTimeout(context.WithoutCancel(runCtx), 5*time.Second)
						defer cancel()
						_ = m.Stop(dctx)
						_ = m.Delete(dctx)
					}()
					var out bytes.Buffer
					_, err = m.Exec(runCtx, machine.Exec{
						Argv:    []string{"sh", "-c", "echo sleeping; exec sleep 3600"},
						Workdir: machine.GuestWorkspace,
						Stdout: &callbackWriter{w: &out, onWrite: func(p []byte) {
							if bytes.Contains(p, []byte("sleeping")) {
								startedOnce.Do(func() { close(execStarted) })
							}
						}},
					})
					return nil, err
				},
			}

			fix := issue("k8s-td-" + sc.name)
			w := testWorker(t, eng.workerConfig(fix, "k8s-td-"+sc.name, config.BackendK8sSandbox, "prod"), fix, step)
			stop := runWorker(t, w)
			waitFor(t, "worker registration", func() bool { return w.WorkerID() != "" })

			taskID := "task-td-" + sc.name
			eng.dispatchTo(w.WorkerID(), buildStepAction(taskID, actionName, encodeStepPayload(t, StepEnvelope{
				DeployEnv: "prod", Input: json.RawMessage(`{"story_id":"ONS-TD"}`),
			})))

			// Wait until the sleeping command is active inside the claimed gVisor pod.
			select {
			case <-execStarted:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for in-flight K8s exec to start")
			}
			waitFor(t, "live claim and active exec", func() bool {
				liveC, liveS := k8sAPI.liveCounts()
				return liveC == 1 && liveS == 1 && k8sAPI.active.Load() > 0
			})

			startTeardown := time.Now()
			sc.trigger(eng, w, stop, taskID)

			// Verify in-flight K8s exec terminates promptly and SandboxClaim + Sandbox are deleted.
			waitFor(t, "exec termination and claim/sandbox deletion", func() bool {
				liveC, liveS := k8sAPI.liveCounts()
				return k8sAPI.active.Load() == 0 && liveC == 0 && liveS == 0
			})
			if elapsed := time.Since(startTeardown); elapsed > 4*time.Second {
				t.Errorf("teardown took %s, want prompt termination", elapsed)
			}

			claims, sandboxes, stopped, delClaims, delSandboxes := k8sAPI.snapshot()
			if len(claims) != 1 || len(sandboxes) != 1 {
				t.Fatalf("created claims=%d sandboxes=%d, want 1 and 1", len(claims), len(sandboxes))
			}
			if len(stopped) != 1 || len(delClaims) != 1 || len(delSandboxes) != 1 {
				t.Fatalf("teardown calls: stopped=%d delClaims=%d delSandboxes=%d, want 1 each", len(stopped), len(delClaims), len(delSandboxes))
			}
			if sc.wantEvent != 0 {
				waitFor(t, "step terminal event", func() bool {
					_, ok := eng.hasEvent(taskID, sc.wantEvent)
					return ok
				})
			}
			if sc.expectUnsub {
				if !eng.unsubscribed(w.WorkerID()) {
					t.Errorf("expected worker %s to unsubscribe on shutdown", w.WorkerID())
				}
			}

			if err := stop(); err != nil {
				t.Fatalf("stop worker: %v", err)
			}
			k8sAPI.close()
			eng.close()
			assertNoLeakedHatchetGoroutines(t, baseline)
		})
	}
}

type callbackWriter struct {
	w       io.Writer
	onWrite func([]byte)
}

func (c *callbackWriter) Write(p []byte) (int, error) {
	if c.onWrite != nil && len(p) > 0 {
		c.onWrite(p)
	}
	return c.w.Write(p)
}

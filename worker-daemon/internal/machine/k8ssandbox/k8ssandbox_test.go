package k8ssandbox

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// fakeK8sServer is an offline httptest TLS fake Kubernetes API server
// implementing discovery, agents.x-k8s.io/v1beta1 Sandbox CRUD/patch,
// extensions.agents.x-k8s.io/v1beta1 SandboxClaim & SandboxWarmPool CRUD, and
// RFC 6455 WebSocket pod exec (v5.channel.k8s.io).
type fakeK8sServer struct {
	srv      *httptest.Server
	caPEM    []byte
	podRoot  string
	execHook func(ctx context.Context, pod, container string, argv []string, stdin io.Reader, stdout, stderr io.Writer) (int, error)

	mu                sync.Mutex
	expectedToken     string
	discoveryItems    []APIResource
	extDiscoveryItems []APIResource
	discoveryCode     int
	extDiscoveryCode  int
	sandboxes         map[string]*Sandbox
	claims            map[string]*SandboxClaim
	warmPools         map[string]*SandboxWarmPool
	// claimBinder optionally customizes the Sandbox created when a SandboxClaim is posted.
	claimBinder func(claim *SandboxClaim) *Sandbox
	execCalls   [][]string
	deleteCalls []string
	patchCalls  []string
}

func newFakeK8sServer(t *testing.T, expectedToken string) *fakeK8sServer {
	t.Helper()
	f := &fakeK8sServer{
		podRoot:          t.TempDir(),
		expectedToken:    expectedToken,
		discoveryCode:    http.StatusOK,
		extDiscoveryCode: http.StatusOK,
		discoveryItems: []APIResource{
			{Name: "sandboxes", Namespaced: true, Kind: "Sandbox"},
		},
		extDiscoveryItems: []APIResource{
			{Name: "sandboxclaims", Namespaced: true, Kind: "SandboxClaim"},
			{Name: "sandboxtemplates", Namespaced: true, Kind: "SandboxTemplate"},
			{Name: "sandboxwarmpools", Namespaced: true, Kind: "SandboxWarmPool"},
		},
		sandboxes: map[string]*Sandbox{},
		claims:    map[string]*SandboxClaim{},
		warmPools: map[string]*SandboxWarmPool{},
	}
	if err := os.MkdirAll(filepath.Join(f.podRoot, "workspace"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(f.podRoot, "run", "worker"), 0o750); err != nil {
		t.Fatal(err)
	}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.srv.Close)
	f.caPEM = pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: f.srv.Certificate().Raw,
	})
	return f
}

func (f *fakeK8sServer) clientConfig(ns string) ClientConfig {
	return ClientConfig{
		APIServer:   f.srv.URL,
		CAData:      f.caPEM,
		BearerToken: secret.New(f.expectedToken),
		Namespace:   ns,
	}
}

func (f *fakeK8sServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	wantTok := f.expectedToken
	f.mu.Unlock()
	if wantTok != "" {
		if got := r.Header.Get("Authorization"); got != "Bearer "+wantTok {
			writeK8sError(w, http.StatusUnauthorized, "Unauthorized", "missing or invalid bearer token")
			return
		}
	}

	switch {
	case r.URL.Path == "/apis/"+GroupVersion && r.Method == http.MethodGet:
		f.handleDiscovery(w)
	case r.URL.Path == "/apis/"+ExtensionsGroupVersion && r.Method == http.MethodGet:
		f.handleExtDiscovery(w)
	case strings.HasPrefix(r.URL.Path, "/apis/"+GroupVersion+"/namespaces/"):
		f.handleAgentSandbox(w, r)
	case strings.HasPrefix(r.URL.Path, "/apis/"+ExtensionsGroupVersion+"/namespaces/"):
		f.handleAgentSandboxExtensions(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/") && strings.HasSuffix(r.URL.Path, "/exec"):
		f.handleExec(w, r)
	default:
		writeK8sError(w, http.StatusNotFound, "NotFound", "unknown path "+r.URL.Path)
	}
}

func (f *fakeK8sServer) handleDiscovery(w http.ResponseWriter) {
	f.mu.Lock()
	code := f.discoveryCode
	items := slices.Clone(f.discoveryItems)
	f.mu.Unlock()
	if code != http.StatusOK {
		writeK8sError(w, code, "NotFound", "group version unavailable")
		return
	}
	writeJSON(w, http.StatusOK, APIResourceList{
		Kind:         "APIResourceList",
		APIVersion:   "v1",
		GroupVersion: GroupVersion,
		Resources:    items,
	})
}

func (f *fakeK8sServer) handleExtDiscovery(w http.ResponseWriter) {
	f.mu.Lock()
	code := f.extDiscoveryCode
	items := slices.Clone(f.extDiscoveryItems)
	f.mu.Unlock()
	if code != http.StatusOK {
		writeK8sError(w, code, "NotFound", "extensions group version unavailable")
		return
	}
	writeJSON(w, http.StatusOK, APIResourceList{
		Kind:         "APIResourceList",
		APIVersion:   "v1",
		GroupVersion: ExtensionsGroupVersion,
		Resources:    items,
	})
}

func (f *fakeK8sServer) handleAgentSandbox(w http.ResponseWriter, r *http.Request) {
	rel := strings.TrimPrefix(r.URL.Path, "/apis/"+GroupVersion+"/namespaces/")
	parts := strings.Split(rel, "/")
	if len(parts) < 2 {
		writeK8sError(w, http.StatusNotFound, "NotFound", "malformed path")
		return
	}
	ns, resource := parts[0], parts[1]
	name := ""
	if len(parts) >= 3 {
		name = parts[2]
	}

	switch resource {
	case "sandboxes":
		f.handleSandboxes(w, r, ns, name)
	default:
		writeK8sError(w, http.StatusNotFound, "NotFound", "unknown resource "+resource)
	}
}

func (f *fakeK8sServer) handleAgentSandboxExtensions(w http.ResponseWriter, r *http.Request) {
	rel := strings.TrimPrefix(r.URL.Path, "/apis/"+ExtensionsGroupVersion+"/namespaces/")
	parts := strings.Split(rel, "/")
	if len(parts) < 2 {
		writeK8sError(w, http.StatusNotFound, "NotFound", "malformed path")
		return
	}
	ns, resource := parts[0], parts[1]
	name := ""
	if len(parts) >= 3 {
		name = parts[2]
	}

	switch resource {
	case "sandboxclaims":
		f.handleClaims(w, r, ns, name)
	case "sandboxwarmpools":
		f.handleWarmPools(w, r, ns)
	default:
		writeK8sError(w, http.StatusNotFound, "NotFound", "unknown resource "+resource)
	}
}

func (f *fakeK8sServer) handleWarmPools(w http.ResponseWriter, r *http.Request, ns string) {
	if r.Method != http.MethodGet {
		writeK8sError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
		return
	}
	f.mu.Lock()
	items := make([]SandboxWarmPool, 0, len(f.warmPools))
	for k, wp := range f.warmPools {
		if strings.HasPrefix(k, ns+"/") {
			items = append(items, *wp)
		}
	}
	f.mu.Unlock()
	if len(items) == 0 {
		items = []SandboxWarmPool{
			{
				APIVersion: ExtensionsGroupVersion,
				Kind:       "SandboxWarmPool",
				Metadata:   ObjectMeta{Name: "agent-gvisor-warm", Namespace: ns},
				Spec:       SandboxWarmPoolSpec{SandboxTemplateRef: SandboxTemplateRef{Name: "gvisor-restricted-template"}},
			},
			{
				APIVersion: ExtensionsGroupVersion,
				Kind:       "SandboxWarmPool",
				Metadata:   ObjectMeta{Name: "gvisor-restricted-warm", Namespace: ns},
				Spec:       SandboxWarmPoolSpec{SandboxTemplateRef: SandboxTemplateRef{Name: "gvisor-restricted"}},
			},
		}
	}
	writeJSON(w, http.StatusOK, SandboxWarmPoolList{APIVersion: ExtensionsGroupVersion, Kind: "SandboxWarmPoolList", Items: items})
}

func (f *fakeK8sServer) handleSandboxes(w http.ResponseWriter, r *http.Request, ns, name string) {
	key := func(n string) string { return ns + "/" + n }
	switch r.Method {
	case http.MethodPost:
		var sb Sandbox
		if err := json.NewDecoder(r.Body).Decode(&sb); err != nil {
			writeK8sError(w, http.StatusBadRequest, "BadRequest", err.Error())
			return
		}
		sb.Metadata.Namespace = ns
		if sb.Metadata.CreationTimestamp == "" {
			sb.Metadata.CreationTimestamp = time.Now().UTC().Format(time.RFC3339Nano)
		}
		sb.Status = SandboxStatus{
			PodName:  sb.Metadata.Name + "-pod",
			Replicas: 1,
			Conditions: []Condition{
				{Type: "Ready", Status: "True", Reason: "SandboxReady"},
			},
		}
		f.mu.Lock()
		f.sandboxes[key(sb.Metadata.Name)] = &sb
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, sb)

	case http.MethodGet:
		f.mu.Lock()
		defer f.mu.Unlock()
		if name == "" {
			items := make([]Sandbox, 0, len(f.sandboxes))
			for k, sb := range f.sandboxes {
				if strings.HasPrefix(k, ns+"/") {
					items = append(items, *sb)
				}
			}
			writeJSON(w, http.StatusOK, SandboxList{APIVersion: GroupVersion, Kind: "SandboxList", Items: items})
			return
		}
		sb, ok := f.sandboxes[key(name)]
		if !ok {
			writeK8sError(w, http.StatusNotFound, "NotFound", "sandbox "+name+" not found")
			return
		}
		writeJSON(w, http.StatusOK, sb)

	case http.MethodPatch:
		var patch struct {
			Spec struct {
				OperatingMode string `json:"operatingMode"`
				Replicas      *int32 `json:"replicas"`
			} `json:"spec"`
		}
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			writeK8sError(w, http.StatusBadRequest, "BadRequest", err.Error())
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.patchCalls = append(f.patchCalls, key(name))
		sb, ok := f.sandboxes[key(name)]
		if !ok {
			writeK8sError(w, http.StatusNotFound, "NotFound", "sandbox "+name+" not found")
			return
		}
		if patch.Spec.OperatingMode != "" {
			sb.Spec.OperatingMode = patch.Spec.OperatingMode
			if strings.EqualFold(patch.Spec.OperatingMode, OperatingModeSuspended) {
				sb.Status.Conditions = []Condition{{Type: "Ready", Status: "False", Reason: "Suspended"}}
			}
		}
		if patch.Spec.Replicas != nil {
			rep := *patch.Spec.Replicas
			sb.Spec.Replicas = &rep
			sb.Status.Replicas = rep
			if rep == 0 {
				sb.Status.Conditions = []Condition{{Type: "Ready", Status: "False", Reason: "ScaledToZero"}}
			}
		}
		writeJSON(w, http.StatusOK, sb)

	case http.MethodDelete:
		f.mu.Lock()
		defer f.mu.Unlock()
		f.deleteCalls = append(f.deleteCalls, "sandbox/"+key(name))
		if _, ok := f.sandboxes[key(name)]; !ok {
			writeK8sError(w, http.StatusNotFound, "NotFound", "sandbox "+name+" not found")
			return
		}
		delete(f.sandboxes, key(name))
		writeJSON(w, http.StatusOK, Status{Status: "Success"})

	default:
		writeK8sError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
	}
}

func (f *fakeK8sServer) handleClaims(w http.ResponseWriter, r *http.Request, ns, name string) {
	key := func(n string) string { return ns + "/" + n }
	switch r.Method {
	case http.MethodPost:
		var claim SandboxClaim
		if err := json.NewDecoder(r.Body).Decode(&claim); err != nil {
			writeK8sError(w, http.StatusBadRequest, "BadRequest", err.Error())
			return
		}
		claim.Metadata.Namespace = ns
		claim.Metadata.CreationTimestamp = time.Now().UTC().Format(time.RFC3339Nano)

		var bound *Sandbox
		f.mu.Lock()
		binder := f.claimBinder
		f.mu.Unlock()
		if binder != nil {
			bound = binder(&claim)
		} else {
			bound = defaultClaimBoundSandbox(&claim)
		}
		claim.Status = SandboxClaimStatus{
			Sandbox:    &SandboxRef{Name: bound.Metadata.Name},
			Conditions: []Condition{{Type: "Ready", Status: "True", Reason: "Bound"}},
		}
		f.mu.Lock()
		f.claims[key(claim.Metadata.Name)] = &claim
		f.sandboxes[key(bound.Metadata.Name)] = bound
		f.mu.Unlock()
		writeJSON(w, http.StatusCreated, claim)

	case http.MethodGet:
		f.mu.Lock()
		defer f.mu.Unlock()
		if name == "" {
			items := make([]SandboxClaim, 0, len(f.claims))
			for k, cl := range f.claims {
				if strings.HasPrefix(k, ns+"/") {
					items = append(items, *cl)
				}
			}
			writeJSON(w, http.StatusOK, SandboxClaimList{APIVersion: ExtensionsGroupVersion, Kind: "SandboxClaimList", Items: items})
			return
		}
		claim, ok := f.claims[key(name)]
		if !ok {
			writeK8sError(w, http.StatusNotFound, "NotFound", "claim "+name+" not found")
			return
		}
		writeJSON(w, http.StatusOK, claim)

	case http.MethodDelete:
		f.mu.Lock()
		defer f.mu.Unlock()
		f.deleteCalls = append(f.deleteCalls, "claim/"+key(name))
		if _, ok := f.claims[key(name)]; !ok {
			writeK8sError(w, http.StatusNotFound, "NotFound", "claim "+name+" not found")
			return
		}
		delete(f.claims, key(name))
		writeJSON(w, http.StatusOK, Status{Status: "Success"})

	default:
		writeK8sError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
	}
}

func defaultClaimBoundSandbox(claim *SandboxClaim) *Sandbox {
	rc := RuntimeClassGVisor
	automount := false
	nonRoot := true
	noPrivEsc := false
	uid := DefaultRunAsUser
	gid := DefaultRunAsGroup
	replicas := int32(1)
	labels := map[string]string{}
	maps.Copy(labels, claim.Metadata.Labels)
	annotations := map[string]string{}
	maps.Copy(annotations, claim.Metadata.Annotations)
	sbName := claim.Metadata.Name + "-sb"
	return &Sandbox{
		APIVersion: GroupVersion,
		Kind:       "Sandbox",
		Metadata: ObjectMeta{
			Name:              sbName,
			Namespace:         claim.Metadata.Namespace,
			Labels:            labels,
			Annotations:       annotations,
			CreationTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
		},
		Spec: SandboxSpec{
			Replicas: &replicas,
			PodTemplate: PodTemplateSpec{
				Metadata: ObjectMeta{Labels: labels},
				Spec: PodSpec{
					RuntimeClassName:             &rc,
					AutomountServiceAccountToken: &automount,
					SecurityContext: &PodSecurityContext{
						RunAsNonRoot:   &nonRoot,
						RunAsUser:      &uid,
						RunAsGroup:     &gid,
						FSGroup:        &gid,
						SeccompProfile: &SeccompProfile{Type: SeccompRuntimeDefault},
					},
					Containers: []Container{{
						Name:       DefaultContainerName,
						Image:      "ghcr.io/ortusnova/sandbox:latest",
						WorkingDir: machine.GuestWorkspace,
						SecurityContext: &SecurityContext{
							RunAsNonRoot:             &nonRoot,
							AllowPrivilegeEscalation: &noPrivEsc,
							Capabilities:             &Capabilities{Drop: []string{CapabilityAll}},
							SeccompProfile:           &SeccompProfile{Type: SeccompRuntimeDefault},
						},
					}},
				},
			},
		},
		Status: SandboxStatus{
			PodName:    sbName + "-pod",
			Replicas:   1,
			Conditions: []Condition{{Type: "Ready", Status: "True", Reason: "SandboxReady"}},
		},
	}
}

func (f *fakeK8sServer) handleExec(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		writeK8sError(w, http.StatusUpgradeRequired, "UpgradeRequired", "websocket upgrade required")
		return
	}
	wsKey := r.Header.Get("Sec-WebSocket-Key")
	if wsKey == "" {
		writeK8sError(w, http.StatusBadRequest, "BadRequest", "missing Sec-WebSocket-Key")
		return
	}
	q := r.URL.Query()
	argv := q["command"]
	container := q.Get("container")
	wantStdin := q.Get("stdin") == "true"

	rel := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/")
	parts := strings.Split(rel, "/")
	pod := ""
	if len(parts) >= 3 {
		pod = parts[2]
	}

	f.mu.Lock()
	f.execCalls = append(f.execCalls, slices.Clone(argv))
	hook := f.execHook
	f.mu.Unlock()

	proto := wsProtocolV5
	if !strings.Contains(r.Header.Get("Sec-WebSocket-Protocol"), wsProtocolV5) {
		proto = wsProtocolV4
	}

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()

	accept := wsAcceptKey(wsKey)
	_, err = fmt.Fprintf(rw,
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: %s\r\n\r\n",
		accept, proto)
	if err != nil {
		return
	}
	if err := rw.Flush(); err != nil {
		return
	}

	var writeMu sync.Mutex
	sendFrame := func(op byte, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return writeServerWSFrame(conn, op, payload)
	}
	sendChannel := func(ch byte, data []byte) error {
		msg := make([]byte, 1+len(data))
		msg[0] = ch
		copy(msg[1:], data)
		return sendFrame(wsOpBinary, msg)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stdinR io.Reader
	var stdinW *io.PipeWriter
	if wantStdin {
		pr, pw := io.Pipe()
		stdinR, stdinW = pr, pw
	}

	// Read client frames (stdin, close, ping) concurrently until client closes.
	go func() {
		defer func() {
			if stdinW != nil {
				_ = stdinW.Close()
			}
		}()
		for {
			op, payload, rerr := readServerWSFrame(rw.Reader)
			if rerr != nil {
				cancel()
				return
			}
			switch op {
			case wsOpClose:
				cancel()
				return
			case wsOpPing:
				_ = sendFrame(wsOpPong, payload)
			case wsOpBinary:
				if len(payload) == 0 {
					continue
				}
				switch payload[0] {
				case channelStdin:
					if stdinW != nil && len(payload) > 1 {
						_, _ = stdinW.Write(payload[1:])
					}
				case channelClose:
					if len(payload) >= 2 && payload[1] == channelStdin && stdinW != nil {
						_ = stdinW.Close()
					}
				}
			}
		}
	}()

	stdoutW := &wsChannelWriter{ch: channelStdout, send: sendChannel}
	stderrW := &wsChannelWriter{ch: channelStderr, send: sendChannel}

	var (
		exitCode int
		execErr  error
	)
	if hook != nil {
		exitCode, execErr = hook(ctx, pod, container, argv, stdinR, stdoutW, stderrW)
	} else {
		exitCode, execErr = f.runLocalCommand(ctx, argv, stdinR, stdoutW, stderrW)
	}

	var st Status
	switch {
	case execErr != nil:
		st = Status{Status: "Failure", Reason: "InternalError", Message: execErr.Error()}
	case exitCode == 0:
		st = Status{Status: "Success"}
	default:
		st = Status{
			Status:  "Failure",
			Reason:  "NonZeroExitCode",
			Message: fmt.Sprintf("command terminated with exit code %d", exitCode),
			Details: &StatusDetails{
				Causes: []StatusCause{{Type: "ExitCode", Message: strconv.Itoa(exitCode)}},
			},
		}
	}
	b, _ := json.Marshal(st)
	_ = sendChannel(channelError, b)
	_ = sendFrame(wsOpClose, nil)
}

func (f *fakeK8sServer) runLocalCommand(ctx context.Context, argv []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	if len(argv) == 0 {
		return -1, errors.New("empty argv")
	}
	mapped := make([]string, len(argv))
	for i, a := range argv {
		a = strings.ReplaceAll(a, machine.GuestWorkspace, filepath.Join(f.podRoot, "workspace"))
		a = strings.ReplaceAll(a, machine.GuestShare, filepath.Join(f.podRoot, "run", "worker"))
		mapped[i] = a
	}
	cmd := exec.CommandContext(ctx, mapped[0], mapped[1:]...)
	cmd.Dir = filepath.Join(f.podRoot, "workspace")
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := cmd.Run()
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok && ctx.Err() == nil {
		return exitErr.ExitCode(), nil
	}
	if err != nil {
		return -1, err
	}
	return 0, nil
}

type wsChannelWriter struct {
	ch   byte
	send func(byte, []byte) error
}

func (w *wsChannelWriter) Write(p []byte) (int, error) {
	if err := w.send(w.ch, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func writeServerWSFrame(w io.Writer, op byte, payload []byte) error {
	var hdr [10]byte
	hdr[0] = 0x80 | (op & 0x0F)
	n := len(payload)
	hdrLen := 2
	switch {
	case n < 126:
		hdr[1] = byte(n)
	case n <= 0xFFFF:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hdrLen = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hdrLen = 10
	}
	if _, err := w.Write(hdr[:hdrLen]); err != nil {
		return err
	}
	if n > 0 {
		_, err := w.Write(payload)
		return err
	}
	return nil
}

func readServerWSFrame(r *bufio.Reader) (byte, []byte, error) {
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

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeK8sError(w http.ResponseWriter, code int, reason, msg string) {
	writeJSON(w, code, Status{
		APIVersion: "v1",
		Kind:       "Status",
		Status:     "Failure",
		Reason:     reason,
		Message:    msg,
		Code:       code,
	})
}

func TestAvailableDiscoveryAndName(t *testing.T) {
	fake := newFakeK8sServer(t, "sa-token-123")
	b, err := New(Options{
		ClientConfig: fake.clientConfig("agent-sandboxes"),
		Image:        "ghcr.io/ortusnova/sandbox:v1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := b.Name(); got != "k8s-sandbox" {
		t.Fatalf("Name() = %q, want k8s-sandbox", got)
	}
	if err := b.Available(context.Background()); err != nil {
		t.Fatalf("Available() = %v, want nil", err)
	}

	// Missing sandboxes resource fails discovery.
	fake.mu.Lock()
	fake.discoveryItems = []APIResource{{Name: "sandboxtemplates", Kind: "SandboxTemplate"}}
	fake.mu.Unlock()
	if err := b.Available(context.Background()); err == nil || !strings.Contains(err.Error(), "sandboxes") {
		t.Fatalf("Available() with missing sandboxes = %v, want error naming sandboxes", err)
	}

	// Claim mode requires extensions sandboxclaims resource.
	fake.mu.Lock()
	fake.discoveryItems = []APIResource{{Name: "sandboxes", Kind: "Sandbox"}}
	fake.extDiscoveryItems = []APIResource{{Name: "sandboxtemplates", Kind: "SandboxTemplate"}}
	fake.mu.Unlock()
	bt, err := New(Options{
		ClientConfig: fake.clientConfig("agent-sandboxes"),
		Template:     "gvisor-agent",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bt.Available(context.Background()); err == nil || !strings.Contains(err.Error(), "sandboxclaims") {
		t.Fatalf("Available() with missing sandboxclaims = %v, want error naming sandboxclaims", err)
	}
	bw, err := New(Options{
		ClientConfig: fake.clientConfig("agent-sandboxes"),
		WarmPool:     "agent-gvisor-warm",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bw.Available(context.Background()); err == nil || !strings.Contains(err.Error(), "sandboxclaims") {
		t.Fatalf("Available() with WarmPool & missing sandboxclaims = %v, want error naming sandboxclaims", err)
	}

	// 404 on discovery fails Available.
	fake.mu.Lock()
	fake.discoveryCode = http.StatusNotFound
	fake.mu.Unlock()
	if err := b.Available(context.Background()); err == nil {
		t.Fatal("Available() on 404 = nil, want error")
	}
}

func TestInClusterAndKubeconfigTLSAuth(t *testing.T) {
	fake := newFakeK8sServer(t, "incluster-jwt-token")
	u := strings.TrimPrefix(fake.srv.URL, "https://")
	host, port, err := net.SplitHostPort(u)
	if err != nil {
		t.Fatal(err)
	}

	// 1. In-cluster service-account token + CA + namespace.
	saDir := t.TempDir()
	tokPath := filepath.Join(saDir, "token")
	caPath := filepath.Join(saDir, "ca.crt")
	nsPath := filepath.Join(saDir, "namespace")
	if err := os.WriteFile(tokPath, []byte("incluster-jwt-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, fake.caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nsPath, []byte("sandboxes-prod\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	icCfg, err := LoadInClusterConfigFrom(InClusterPaths{
		Host:          host,
		Port:          port,
		TokenFile:     tokPath,
		CAFile:        caPath,
		NamespaceFile: nsPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if icCfg.Namespace != "sandboxes-prod" {
		t.Fatalf("in-cluster namespace = %q, want sandboxes-prod", icCfg.Namespace)
	}
	b, err := New(Options{ClientConfig: icCfg, Image: "img:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Available(context.Background()); err != nil {
		t.Fatalf("in-cluster Available() = %v", err)
	}

	// 2. Untrusted TLS CA fails closed (strict TLS verification).
	badClient, err := NewClient(ClientConfig{APIServer: fake.srv.URL, BearerToken: secret.New("incluster-jwt-token")})
	if err != nil {
		t.Fatal(err)
	}
	if err := badClient.DiscoverAgentSandbox(context.Background(), false); err == nil {
		t.Fatal("expected TLS verification failure without server CA")
	}

	// 3. Plain http:// API server is refused fail-closed.
	if _, err := NewClient(ClientConfig{APIServer: "http://127.0.0.1:8080"}); err == nil {
		t.Fatal("expected http:// api_server to be refused")
	}

	// 4. YAML kubeconfig with client-certificate mTLS verified by server.
	caPEM, clientCertPEM, clientKeyPEM, srvCert := generateMTLSFixture(t)
	var gotClientCN string
	mtlsSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			gotClientCN = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		writeJSON(w, http.StatusOK, APIResourceList{
			GroupVersion: GroupVersion,
			Resources:    []APIResource{{Name: "sandboxes", Kind: "Sandbox"}},
		})
	}))
	clientPool := x509.NewCertPool()
	clientPool.AppendCertsFromPEM(caPEM)
	mtlsSrv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientPool,
	}
	mtlsSrv.StartTLS()
	defer mtlsSrv.Close()

	kcDir := t.TempDir()
	kcPath := filepath.Join(kcDir, "kubeconfig.yaml")
	kcYAML := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: prod-sandboxes
clusters:
- name: talos
  cluster:
    server: %s
    certificate-authority-data: %s
contexts:
- name: prod-sandboxes
  context:
    cluster: talos
    user: worker-daemon
    namespace: k8s-sandboxes
users:
- name: worker-daemon
  user:
    client-certificate-data: %s
    client-key-data: %s
`, mtlsSrv.URL,
		base64.StdEncoding.EncodeToString(caPEM),
		base64.StdEncoding.EncodeToString(clientCertPEM),
		base64.StdEncoding.EncodeToString(clientKeyPEM))
	if err := os.WriteFile(kcPath, []byte(kcYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	kcCfg, err := LoadKubeconfig(kcPath)
	if err != nil {
		t.Fatal(err)
	}
	if kcCfg.Namespace != "k8s-sandboxes" {
		t.Fatalf("kubeconfig namespace = %q, want k8s-sandboxes", kcCfg.Namespace)
	}
	mtlsBackend, err := New(Options{ClientConfig: kcCfg, Image: "img:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := mtlsBackend.Available(context.Background()); err != nil {
		t.Fatalf("mTLS kubeconfig Available() = %v", err)
	}
	if gotClientCN != "worker-daemon-client" {
		t.Fatalf("mTLS peer CN = %q, want worker-daemon-client", gotClientCN)
	}

	// 5. kubectl-style YAML kubeconfig (cluster/context before name) and JSON kubeconfig.
	kubectlYAML := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- cluster:
    certificate-authority-data: %s
    server: %s
  name: talos
contexts:
- context:
    cluster: talos
    namespace: sandboxes-alt
    user: worker-daemon
  name: alt
current-context: alt
users:
- name: worker-daemon
  user:
    client-certificate-data: %s
    client-key-data: %s
`, base64.StdEncoding.EncodeToString(caPEM), mtlsSrv.URL,
		base64.StdEncoding.EncodeToString(clientCertPEM),
		base64.StdEncoding.EncodeToString(clientKeyPEM))
	altCfg, err := ParseKubeconfig([]byte(kubectlYAML), "")
	if err != nil {
		t.Fatalf("ParseKubeconfig(kubectl YAML) = %v", err)
	}
	if altCfg.Namespace != "sandboxes-alt" || altCfg.APIServer != mtlsSrv.URL {
		t.Fatalf("kubectl YAML parsed %+v", altCfg)
	}
	jsonKC, _ := json.Marshal(map[string]any{
		"current-context": "jctx",
		"clusters": []map[string]any{{
			"name": "jc",
			"cluster": map[string]any{
				"server":                     mtlsSrv.URL,
				"certificate-authority-data": base64.StdEncoding.EncodeToString(caPEM),
			},
		}},
		"contexts": []map[string]any{{
			"name": "jctx",
			"context": map[string]any{
				"cluster":   "jc",
				"user":      "ju",
				"namespace": "sandboxes-json",
			},
		}},
		"users": []map[string]any{{
			"name": "ju",
			"user": map[string]any{
				"client-certificate-data": base64.StdEncoding.EncodeToString(clientCertPEM),
				"client-key-data":         base64.StdEncoding.EncodeToString(clientKeyPEM),
			},
		}},
	})
	jsonCfg, err := ParseKubeconfig(jsonKC, "")
	if err != nil || jsonCfg.Namespace != "sandboxes-json" {
		t.Fatalf("ParseKubeconfig(JSON) = (%+v, %v)", jsonCfg, err)
	}

	// 6. Kubeconfig with insecure-skip-tls-verify: true is refused fail-closed.
	insecureYAML := `apiVersion: v1
current-context: bad
clusters:
- name: c
  cluster:
    server: https://127.0.0.1:6443
    insecure-skip-tls-verify: true
contexts:
- name: bad
  context:
    cluster: c
`
	if _, err := ParseKubeconfig([]byte(insecureYAML), ""); err == nil || !strings.Contains(err.Error(), "insecure-skip-tls-verify") {
		t.Fatalf("ParseKubeconfig(insecure) = %v, want refusal", err)
	}
}

func generateMTLSFixture(t *testing.T) (caPEM, clientCertPEM, clientKeyPEM []byte, srvCert tls.Certificate) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-k8s-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	sign := func(cn string, serial int64, isServer bool) ([]byte, []byte) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		if isServer {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	}

	srvCertPEM, srvKeyPEM := sign("127.0.0.1", 2, true)
	srvCert, err = tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientCertPEM, clientKeyPEM = sign("worker-daemon-client", 3, false)
	return caPEM, clientCertPEM, clientKeyPEM, srvCert
}

func TestCreateDirectSandboxEnforcesGVisorPodSecurityAndLabels(t *testing.T) {
	fake := newFakeK8sServer(t, "tok")
	b, err := New(Options{
		ClientConfig:  fake.clientConfig("sandboxes"),
		Image:         "ghcr.io/ortusnova/agent:v1",
		WorkerID:      "k8s-worker-1",
		PollInterval:  5 * time.Millisecond,
		ForwarderHost: "10.244.0.9",
		ForwarderAddrs: map[string]string{
			"egress": "cp-egress.sandboxes.svc:47801",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	shareDir := t.TempDir()
	seedData := []byte("seed-bundle-bytes-0123456789")
	if err := os.WriteFile(filepath.Join(shareDir, "seed.bundle"), seedData, 0o600); err != nil {
		t.Fatal(err)
	}

	spec := machine.Spec{
		Name:    "wd-ONS-42-1",
		Pack:    "ghcr.io/ortusnova/custom-agent:v2",
		CPUs:    2,
		MemMiB:  4096,
		DiskGiB: 20,
		Labels: map[string]string{
			machine.LabelJob:        "ONS-42",
			machine.LabelWorker:     "k8s-worker-1",
			"worker-daemon.attempt": "1",
		},
		Share: shareDir,
		Forwards: []machine.Forward{
			{Name: "egress", HostSocket: "/tmp/egress.sock", GuestPort: 47801},
			{Name: "mcp", HostSocket: "/tmp/mcp.sock", GuestPort: 47802},
			{Name: "llm", HostSocket: "/tmp/llm.sock", GuestPort: 47803},
		},
		HostEnv: []string{"SECRET_HOST_ONLY=must-never-appear-in-pod"},
	}

	m, err := b.Create(context.Background(), spec)
	if err != nil {
		t.Fatalf("Create() = %v", err)
	}
	if m.Name() != "wd-ONS-42-1" {
		t.Fatalf("Name() = %q, want wd-ONS-42-1", m.Name())
	}

	// Verify GuestAddr endpoints for forwarders.
	if got := m.GuestAddr("egress"); got != "cp-egress.sandboxes.svc:47801" {
		t.Errorf("GuestAddr(egress) = %q, want cp-egress.sandboxes.svc:47801", got)
	}
	if got := m.GuestAddr("mcp"); got != "10.244.0.9:47802" {
		t.Errorf("GuestAddr(mcp) = %q, want 10.244.0.9:47802", got)
	}
	if got := m.GuestAddr("llm"); got != "10.244.0.9:47803" {
		t.Errorf("GuestAddr(llm) = %q, want 10.244.0.9:47803", got)
	}

	// Inspect the created Sandbox on the fake K8s API server.
	fake.mu.Lock()
	var sb *Sandbox
	for _, s := range fake.sandboxes {
		sb = s
	}
	fake.mu.Unlock()
	if sb == nil {
		t.Fatal("expected Sandbox to be created on fake API server")
	}
	if err := ValidateSandboxSecurity(sb); err != nil {
		t.Fatalf("ValidateSandboxSecurity() failed: %v", err)
	}
	pod := sb.Spec.PodTemplate.Spec
	if pod.RuntimeClassName == nil || *pod.RuntimeClassName != "gvisor" {
		t.Errorf("runtimeClassName = %v, want gvisor", pod.RuntimeClassName)
	}
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Errorf("automountServiceAccountToken = %v, want false", pod.AutomountServiceAccountToken)
	}
	c := pod.Containers[0]
	if c.Image != "ghcr.io/ortusnova/custom-agent:v2" {
		t.Errorf("container image = %q, want ghcr.io/ortusnova/custom-agent:v2", c.Image)
	}
	if c.WorkingDir != machine.GuestWorkspace {
		t.Errorf("workingDir = %q, want %q", c.WorkingDir, machine.GuestWorkspace)
	}
	if len(c.Env) != 0 {
		t.Errorf("container env = %+v, want empty (no credentials injected into pod)", c.Env)
	}
	if sb.Metadata.Labels[machine.LabelJob] != "ONS-42" || sb.Metadata.Labels[machine.LabelWorker] != "k8s-worker-1" {
		t.Errorf("sandbox labels = %+v, want %s=ONS-42 and %s=k8s-worker-1", sb.Metadata.Labels, machine.LabelJob, machine.LabelWorker)
	}
	if sb.Spec.PodTemplate.Metadata.Labels[machine.LabelJob] != "ONS-42" || sb.Spec.PodTemplate.Metadata.Labels[machine.LabelWorker] != "k8s-worker-1" {
		t.Errorf("podTemplate labels = %+v, want job and worker labels", sb.Spec.PodTemplate.Metadata.Labels)
	}
	rawSB, _ := json.Marshal(sb)
	if strings.Contains(string(rawSB), "must-never-appear-in-pod") {
		t.Fatal("HostEnv leaked into Sandbox manifest")
	}

	// Verify seed.bundle was copied to /run/worker inside the pod during Create.
	gotSeed, err := os.ReadFile(filepath.Join(fake.podRoot, "run", "worker", "seed.bundle"))
	if err != nil {
		t.Fatalf("seed.bundle not copied into pod /run/worker: %v", err)
	}
	if !bytes.Equal(gotSeed, seedData) {
		t.Fatalf("pod seed.bundle = %q, want %q", gotSeed, seedData)
	}
}

func TestCreateViaSandboxClaimAndFailClosedOnInsecureTemplate(t *testing.T) {
	fake := newFakeK8sServer(t, "tok")
	b, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Template:     "gvisor-restricted-template",
		WorkerID:     "k8s-worker-2",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	spec := machine.Spec{
		Name: "wd-claim-1",
		Labels: map[string]string{
			machine.LabelJob:    "ONS-99",
			machine.LabelWorker: "k8s-worker-2",
		},
	}
	m, err := b.Create(context.Background(), spec)
	if err != nil {
		t.Fatalf("Create(SandboxClaim) = %v", err)
	}

	fake.mu.Lock()
	claim := fake.claims["sandboxes/wd-claim-1"]
	fake.mu.Unlock()
	if claim == nil {
		t.Fatal("expected SandboxClaim to be created")
	}
	if claim.APIVersion != ExtensionsGroupVersion {
		t.Errorf("claim apiVersion = %q, want %q", claim.APIVersion, ExtensionsGroupVersion)
	}
	if claim.Spec.WarmPoolRef == nil || claim.Spec.WarmPoolRef.Name != "agent-gvisor-warm" {
		t.Errorf("warmPoolRef = %+v, want agent-gvisor-warm", claim.Spec.WarmPoolRef)
	}
	if claim.Spec.SandboxTemplateRef != nil {
		t.Errorf("sandboxTemplateRef = %+v, want nil in extensions/v1beta1 warmPoolRef mode", claim.Spec.SandboxTemplateRef)
	}
	if claim.Metadata.Labels[machine.LabelJob] != "ONS-99" || claim.Metadata.Labels[machine.LabelWorker] != "k8s-worker-2" {
		t.Errorf("claim labels = %+v", claim.Metadata.Labels)
	}
	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("Delete(claim machine) = %v", err)
	}

	// Explicit WarmPool claims direct warmPoolRef and handles real v1.0.13 bound Sandbox
	// wire format: pod-inherited runAsNonRoot/seccompProfile, operatingMode=Running,
	// no status.podName, and metadata preserved on SandboxClaim rather than Sandbox.
	fake.mu.Lock()
	fake.claimBinder = func(c *SandboxClaim) *Sandbox {
		rc := RuntimeClassGVisor
		automount := false
		nonRoot := true
		noPrivEsc := false
		uid := DefaultRunAsUser
		gid := DefaultRunAsGroup
		return &Sandbox{
			APIVersion: GroupVersion,
			Kind:       "Sandbox",
			Metadata: ObjectMeta{
				Name:              "agent-gvisor-warm-abc12",
				Namespace:         c.Metadata.Namespace,
				Labels:            map[string]string{"agents.x-k8s.io/launch-type": "warm"},
				CreationTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
			},
			Spec: SandboxSpec{
				OperatingMode: OperatingModeRunning,
				PodTemplate: PodTemplateSpec{
					Spec: PodSpec{
						RuntimeClassName:             &rc,
						AutomountServiceAccountToken: &automount,
						SecurityContext: &PodSecurityContext{
							RunAsNonRoot:   &nonRoot,
							RunAsUser:      &uid,
							RunAsGroup:     &gid,
							FSGroup:        &gid,
							SeccompProfile: &SeccompProfile{Type: SeccompRuntimeDefault},
						},
						Containers: []Container{{
							Name:  DefaultContainerName,
							Image: "docker.io/library/python:3.13.18-slim-bookworm@sha256:test",
							SecurityContext: &SecurityContext{
								AllowPrivilegeEscalation: &noPrivEsc,
								Capabilities:             &Capabilities{Drop: []string{CapabilityAll}},
							},
						}},
					},
				},
			},
			Status: SandboxStatus{
				Conditions: []Condition{{Type: "Ready", Status: "True", Reason: "DependenciesReady"}},
			},
		}
	}
	fake.mu.Unlock()
	bw, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Template:     "gvisor-restricted-template",
		WarmPool:     "agent-gvisor-warm",
		WorkerID:     "k8s-worker-2",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bw.Available(context.Background()); err != nil {
		t.Fatalf("WarmPool Available() = %v", err)
	}
	wm, err := bw.Create(context.Background(), machine.Spec{
		Name: "wd-warm-1",
		Labels: map[string]string{
			machine.LabelJob:    "ONS-WARM",
			machine.LabelWorker: "k8s-worker-2",
		},
	})
	if err != nil {
		t.Fatalf("Create(WarmPool) = %v", err)
	}
	if wm.(*Machine).PodName() != "agent-gvisor-warm-abc12" {
		t.Fatalf("PodName() = %q, want agent-gvisor-warm-abc12", wm.(*Machine).PodName())
	}
	listedWarm, err := bw.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(listedWarm) != 1 || listedWarm[0].Name != "wd-warm-1" || listedWarm[0].Labels[machine.LabelJob] != "ONS-WARM" || listedWarm[0].State != "running" {
		t.Fatalf("List(warm claim) = %+v, want Name=wd-warm-1 Job=ONS-WARM State=running", listedWarm)
	}
	if err := wm.Stop(context.Background()); err != nil {
		t.Fatalf("Stop(warm claim) = %v", err)
	}
	listedWarm, err = bw.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(listedWarm) != 1 || listedWarm[0].State != "stopped" {
		t.Fatalf("List(after operatingMode=Suspended) = %+v, want state=stopped", listedWarm)
	}
	reopenedWarm, err := bw.Reopen(context.Background(), machine.Spec{Name: "wd-warm-1"})
	if err != nil || reopenedWarm == nil || reopenedWarm.(*Machine).PodName() != "agent-gvisor-warm-abc12" {
		t.Fatalf("Reopen(warm claim) = (%+v, %v)", reopenedWarm, err)
	}
	if err := wm.Delete(context.Background()); err != nil {
		t.Fatalf("Delete(warm claim) = %v", err)
	}
	fake.mu.Lock()
	fake.claimBinder = nil
	fake.mu.Unlock()

	// Fail closed if the bound Sandbox from a template lacks gvisor or PodSecurity: restricted.
	badCases := map[string]func(sb *Sandbox){
		"wrong runtimeClassName": func(sb *Sandbox) {
			runc := "runc"
			sb.Spec.PodTemplate.Spec.RuntimeClassName = &runc
		},
		"automountServiceAccountToken true": func(sb *Sandbox) {
			tr := true
			sb.Spec.PodTemplate.Spec.AutomountServiceAccountToken = &tr
		},
		"runAsNonRoot false": func(sb *Sandbox) {
			f := false
			sb.Spec.PodTemplate.Spec.Containers[0].SecurityContext.RunAsNonRoot = &f
		},
		"allowPrivilegeEscalation true": func(sb *Sandbox) {
			tr := true
			sb.Spec.PodTemplate.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &tr
		},
		"missing capabilities.drop ALL": func(sb *Sandbox) {
			sb.Spec.PodTemplate.Spec.Containers[0].SecurityContext.Capabilities.Drop = []string{"NET_RAW"}
		},
		"missing seccomp RuntimeDefault": func(sb *Sandbox) {
			sb.Spec.PodTemplate.Spec.Containers[0].SecurityContext.SeccompProfile = &SeccompProfile{Type: "Unconfined"}
		},
	}
	for name, mutate := range badCases {
		t.Run(name, func(t *testing.T) {
			fake.mu.Lock()
			fake.claimBinder = func(c *SandboxClaim) *Sandbox {
				sb := defaultClaimBoundSandbox(c)
				mutate(sb)
				return sb
			}
			fake.mu.Unlock()
			_, err := b.Create(context.Background(), machine.Spec{Name: "wd-bad-" + sanitizeK8sName(name)})
			if err == nil {
				t.Fatalf("expected Create to fail closed for %s", name)
			}
		})
	}
}

func TestNestedRefusedFailClosed(t *testing.T) {
	fake := newFakeK8sServer(t, "tok")
	b, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Image:        "ghcr.io/ortusnova/agent:v1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Create(context.Background(), machine.Spec{Name: "wd-nested-1", Nested: true}); !errors.Is(err, ErrNestedUnsupported) {
		t.Fatalf("Create(Nested=true) = %v, want ErrNestedUnsupported", err)
	}
	if _, err := b.Reopen(context.Background(), machine.Spec{Name: "wd-nested-1", Nested: true}); !errors.Is(err, ErrNestedUnsupported) {
		t.Fatalf("Reopen(Nested=true) = %v, want ErrNestedUnsupported", err)
	}
	fake.mu.Lock()
	created := len(fake.sandboxes) + len(fake.claims)
	fake.mu.Unlock()
	if created != 0 {
		t.Fatalf("nested refusal must not create any K8s resource, got %d", created)
	}
}

func TestExecStreamingWorkdirEnvExitCodeAndCancel(t *testing.T) {
	fake := newFakeK8sServer(t, "tok")
	b, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Image:        "ghcr.io/ortusnova/agent:v1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := b.Create(context.Background(), machine.Spec{Name: "wd-exec-1"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Stdin, stdout, stderr, workdir, env (including shell metacharacters without injection).
	var stdout, stderr bytes.Buffer
	code, err := m.Exec(context.Background(), machine.Exec{
		Argv:    []string{"sh", "-c", `pwd; printf "GREETING=%s\n" "$GREETING"; cat; echo err-line >&2`},
		Workdir: machine.GuestWorkspace,
		Env:     []string{`GREETING=hello $(echo pwned); world`},
		Stdin:   strings.NewReader("stdin-payload\n"),
		Stdout:  &stdout,
		Stderr:  &stderr,
	})
	if err != nil {
		t.Fatalf("Exec() err = %v", err)
	}
	if code != 0 {
		t.Fatalf("Exec() code = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	wantDir := filepath.Join(fake.podRoot, "workspace")
	if !strings.Contains(stdout.String(), wantDir) {
		t.Errorf("stdout %q did not run in workspace %q", stdout.String(), wantDir)
	}
	if !strings.Contains(stdout.String(), `GREETING=hello $(echo pwned); world`) {
		t.Errorf("stdout %q did not preserve literal env value without shell interpolation", stdout.String())
	}
	if !strings.Contains(stdout.String(), "stdin-payload") {
		t.Errorf("stdout %q missing stdin payload", stdout.String())
	}
	if !strings.Contains(stderr.String(), "err-line") {
		t.Errorf("stderr %q missing err-line", stderr.String())
	}

	// 2. Non-zero exit code propagation via channel 3 metav1.Status.
	stdout.Reset()
	stderr.Reset()
	code, err = m.Exec(context.Background(), machine.Exec{
		Argv:   []string{"sh", "-c", "echo boom >&2; exit 42"},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatalf("Exec(exit 42) err = %v, want nil", err)
	}
	if code != 42 {
		t.Fatalf("Exec(exit 42) code = %d, want 42", code)
	}
	if !strings.Contains(stderr.String(), "boom") {
		t.Errorf("stderr = %q, want boom", stderr.String())
	}

	// 3. Invalid env var name is refused fail-closed.
	if _, err := m.Exec(context.Background(), machine.Exec{
		Argv: []string{"true"},
		Env:  []string{"BAD-NAME=1"},
	}); err == nil {
		t.Fatal("expected invalid env name to fail closed")
	}

	// 4. Context cancellation aborts a blocking exec promptly.
	started := make(chan struct{})
	fake.mu.Lock()
	fake.execHook = func(ctx context.Context, _, _ string, _ []string, _ io.Reader, _, _ io.Writer) (int, error) {
		close(started)
		<-ctx.Done()
		return -1, ctx.Err()
	}
	fake.mu.Unlock()

	cancelCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, e := m.Exec(cancelCtx, machine.Exec{Argv: []string{"sleep", "60"}})
		done <- e
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Exec() err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Exec() did not abort promptly on context cancellation")
	}
}

func TestShareFileCopyRoundTripAndPathTraversalRefused(t *testing.T) {
	fake := newFakeK8sServer(t, "tok")
	b, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Image:        "ghcr.io/ortusnova/agent:v1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	shareDir := t.TempDir()
	m, err := b.Create(context.Background(), machine.Spec{
		Name:  "wd-share-1",
		Share: shareDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	km := m.(*Machine)

	// Push seed.bundle to /run/worker inside the pod.
	payload := []byte{0x00, 0x01, 0x02, 'b', 'u', 'n', 'd', 'l', 'e', 0xff}
	if err := os.WriteFile(filepath.Join(shareDir, "seed.bundle"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := km.SyncShareToGuest(context.Background(), "seed.bundle"); err != nil {
		t.Fatalf("SyncShareToGuest() = %v", err)
	}
	gotPodSeed, err := os.ReadFile(filepath.Join(fake.podRoot, "run", "worker", "seed.bundle"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotPodSeed, payload) {
		t.Fatalf("pod seed.bundle = %x, want %x", gotPodSeed, payload)
	}

	// Write result.bundle inside the pod and copy it back to host shareDir.
	resultPayload := []byte("RESULT-BUNDLE-\x00\xfe\xff")
	if err := os.WriteFile(filepath.Join(fake.podRoot, "run", "worker", "result.bundle"), resultPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := km.SyncShareFromGuest(context.Background(), "result.bundle"); err != nil {
		t.Fatalf("SyncShareFromGuest() = %v", err)
	}
	gotHostResult, err := os.ReadFile(filepath.Join(shareDir, "result.bundle"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotHostResult, resultPayload) {
		t.Fatalf("host result.bundle = %x, want %x", gotHostResult, resultPayload)
	}

	// Missing guest file returns os.ErrNotExist.
	if err := km.SyncShareFromGuest(context.Background(), "does-not-exist"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SyncShareFromGuest(missing) = %v, want os.ErrNotExist", err)
	}

	// Path traversal names are refused fail-closed.
	for _, bad := range []string{"", ".", "..", "../escape", "sub/file", `a\b`} {
		if err := km.SyncShareToGuest(context.Background(), bad); err == nil {
			t.Errorf("SyncShareToGuest(%q) = nil, want error", bad)
		}
		if err := km.SyncShareFromGuest(context.Background(), bad); err == nil {
			t.Errorf("SyncShareFromGuest(%q) = nil, want error", bad)
		}
	}
}

func TestReopenListStopDeleteIdempotency(t *testing.T) {
	fake := newFakeK8sServer(t, "tok")
	b, err := New(Options{
		ClientConfig:  fake.clientConfig("sandboxes"),
		Image:         "ghcr.io/ortusnova/agent:v1",
		WorkerID:      "k8s-worker-1",
		PollInterval:  5 * time.Millisecond,
		ForwarderHost: "10.0.0.5",
	})
	if err != nil {
		t.Fatal(err)
	}

	spec := machine.Spec{
		Name: "wd-Job_Mixed.Case-1",
		Labels: map[string]string{
			machine.LabelJob:    "change--story/1",
			machine.LabelWorker: "k8s-worker-1",
		},
		Forwards: []machine.Forward{
			{Name: "egress", GuestPort: 47801},
			{Name: "mcp", GuestPort: 47802},
		},
	}
	m, err := b.Create(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}

	// List returns the sandbox with restored original name and labels.
	listed, err := b.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 {
		t.Fatalf("List() len = %d, want 1", len(listed))
	}
	if listed[0].Name != spec.Name {
		t.Errorf("List()[0].Name = %q, want %q", listed[0].Name, spec.Name)
	}
	if listed[0].Labels[machine.LabelJob] != "change--story/1" || listed[0].Labels[machine.LabelWorker] != "k8s-worker-1" {
		t.Errorf("List()[0].Labels = %+v", listed[0].Labels)
	}
	if listed[0].Unmanaged() {
		t.Error("List()[0].Unmanaged() = true, want false")
	}
	if listed[0].State != "running" || listed[0].Created.IsZero() {
		t.Errorf("List()[0] state=%q created=%v", listed[0].State, listed[0].Created)
	}

	// Reopen returns a handle with the same name and forwarder GuestAddrs.
	reopened, err := b.Reopen(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if reopened == nil || reopened.Name() != spec.Name || reopened.GuestAddr("egress") != "10.0.0.5:47801" {
		t.Fatalf("Reopen() = %+v", reopened)
	}

	// Stop scales replicas to 0 and List reports state="stopped".
	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() = %v", err)
	}
	listed, err = b.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].State != "stopped" {
		t.Fatalf("after Stop, List() = %+v, want state=stopped", listed)
	}

	// Delete removes the sandbox; second Delete and Stop are idempotent (nil).
	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("first Delete() = %v", err)
	}
	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("second Delete() = %v, want idempotent nil", err)
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() after Delete = %v, want idempotent nil", err)
	}

	// Reopen after Delete returns nil, nil.
	gone, err := b.Reopen(context.Background(), spec)
	if err != nil || gone != nil {
		t.Fatalf("Reopen() after Delete = (%v, %v), want (nil, nil)", gone, err)
	}

	// List after Delete is empty.
	listed, err = b.List(context.Background())
	if err != nil || len(listed) != 0 {
		t.Fatalf("List() after Delete = (%+v, %v), want empty", listed, err)
	}
}

func TestRuntimeClassConfigurableWithFailClosedGVisorDefault(t *testing.T) {
	newRestrictedSandbox := func(rc *string) *Sandbox {
		automount := false
		nonRoot := true
		noPrivEsc := false
		privileged := false
		uid := DefaultRunAsUser
		gid := DefaultRunAsGroup
		return &Sandbox{
			APIVersion: GroupVersion,
			Kind:       "Sandbox",
			Metadata: ObjectMeta{
				Name:      "sb-rc-test",
				Namespace: "sandboxes",
			},
			Spec: SandboxSpec{
				OperatingMode: OperatingModeRunning,
				PodTemplate: PodTemplateSpec{
					Spec: PodSpec{
						RuntimeClassName:             rc,
						AutomountServiceAccountToken: &automount,
						SecurityContext: &PodSecurityContext{
							RunAsNonRoot:   &nonRoot,
							RunAsUser:      &uid,
							RunAsGroup:     &gid,
							FSGroup:        &gid,
							SeccompProfile: &SeccompProfile{Type: SeccompRuntimeDefault},
						},
						Containers: []Container{{
							Name:  DefaultContainerName,
							Image: "ghcr.io/ortusnova/ao-sandbox:test",
							SecurityContext: &SecurityContext{
								RunAsNonRoot:             &nonRoot,
								RunAsUser:                &uid,
								RunAsGroup:               &gid,
								AllowPrivilegeEscalation: &noPrivEsc,
								Privileged:               &privileged,
								Capabilities:             &Capabilities{Drop: []string{CapabilityAll}},
								SeccompProfile:           &SeccompProfile{Type: SeccompRuntimeDefault},
							},
						}},
					},
				},
			},
			Status: SandboxStatus{
				PodName:    "sb-rc-test-pod",
				Replicas:   1,
				Conditions: []Condition{{Type: "Ready", Status: "True"}},
			},
		}
	}

	gvisor := RuntimeClassGVisor
	runc := "runc"
	empty := ""

	// Default ValidateSandboxSecurity fails closed without runtimeClassName="gvisor".
	if err := ValidateSandboxSecurity(newRestrictedSandbox(nil)); err == nil {
		t.Fatal("ValidateSandboxSecurity(nil runtimeClassName) succeeded, want fail-closed gvisor error")
	}
	if err := ValidateSandboxSecurity(newRestrictedSandbox(&runc)); err == nil {
		t.Fatal("ValidateSandboxSecurity(runc) succeeded, want fail-closed gvisor error")
	}
	if err := ValidateSandboxSecurity(newRestrictedSandbox(&gvisor)); err != nil {
		t.Fatalf("ValidateSandboxSecurity(gvisor) = %v, want nil", err)
	}

	// Explicit "" and "runc" permit omitted runtimeClassName or "runc" while keeping
	// all PodSecurity: restricted checks strictly enforced.
	for _, allowed := range []string{"", "runc"} {
		if err := ValidateSandboxSecurityWithRuntimeClass(newRestrictedSandbox(nil), allowed); err != nil {
			t.Fatalf("required=%q with nil runtimeClassName: %v", allowed, err)
		}
		if err := ValidateSandboxSecurityWithRuntimeClass(newRestrictedSandbox(&empty), allowed); err != nil {
			t.Fatalf("required=%q with empty runtimeClassName: %v", allowed, err)
		}
		if err := ValidateSandboxSecurityWithRuntimeClass(newRestrictedSandbox(&runc), allowed); err != nil {
			t.Fatalf("required=%q with runc runtimeClassName: %v", allowed, err)
		}
		// PodSecurity: restricted invariants must STILL fail closed!
		noDrop := newRestrictedSandbox(nil)
		noDrop.Spec.PodTemplate.Spec.Containers[0].SecurityContext.Capabilities = &Capabilities{}
		if err := ValidateSandboxSecurityWithRuntimeClass(noDrop, allowed); err == nil {
			t.Fatalf("required=%q accepted container without Capabilities.Drop=ALL", allowed)
		}
		hostNet := newRestrictedSandbox(nil)
		hostNet.Spec.PodTemplate.Spec.HostNetwork = true
		if err := ValidateSandboxSecurityWithRuntimeClass(hostNet, allowed); err == nil {
			t.Fatalf("required=%q accepted hostNetwork=true", allowed)
		}
		rootUID := int64(0)
		asRoot := newRestrictedSandbox(nil)
		asRoot.Spec.PodTemplate.Spec.SecurityContext.RunAsUser = &rootUID
		if err := ValidateSandboxSecurityWithRuntimeClass(asRoot, allowed); err == nil {
			t.Fatalf("required=%q accepted runAsUser=0", allowed)
		}
		automountTrue := true
		withSA := newRestrictedSandbox(nil)
		withSA.Spec.PodTemplate.Spec.AutomountServiceAccountToken = &automountTrue
		if err := ValidateSandboxSecurityWithRuntimeClass(withSA, allowed); err == nil {
			t.Fatalf("required=%q accepted automountServiceAccountToken=true", allowed)
		}
	}

	// Backend with nil RuntimeClass defaults fail-closed to gvisor; explicit "" omits
	// runtimeClassName on direct Sandbox creation and accepts claim sandboxes without it.
	fake := newFakeK8sServer(t, "tok")
	fake.mu.Lock()
	fake.claimBinder = func(c *SandboxClaim) *Sandbox {
		sb := newRestrictedSandbox(nil)
		sb.Metadata.Name = c.Metadata.Name + "-runc"
		sb.Metadata.Namespace = c.Metadata.Namespace
		return sb
	}
	fake.mu.Unlock()

	defaultBackend, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Template:     "gvisor-restricted-template",
		WorkerID:     "k8s-default",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := defaultBackend.Create(context.Background(), machine.Spec{Name: "wd-default-rc"}); err == nil {
		t.Fatal("default nil RuntimeClass accepted claim sandbox without gvisor, want fail-closed error")
	}

	kindBackend, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Template:     "gvisor-restricted-template",
		WorkerID:     "k8s-kind",
		RuntimeClass: &empty,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := kindBackend.Create(context.Background(), machine.Spec{Name: "wd-kind-rc"})
	if err != nil {
		t.Fatalf("explicit empty RuntimeClass Create() = %v, want success", err)
	}
	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("Delete() = %v", err)
	}

	// Direct sandbox creation with explicit "" omits runtimeClassName.
	directKind, err := New(Options{
		ClientConfig: fake.clientConfig("sandboxes"),
		Image:        "ghcr.io/ortusnova/ao-sandbox:test",
		WorkerID:     "k8s-kind-direct",
		RuntimeClass: &empty,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	dm, err := directKind.Create(context.Background(), machine.Spec{Name: "wd-kind-direct"})
	if err != nil {
		t.Fatalf("direct Create() with empty RuntimeClass = %v", err)
	}
	fake.mu.Lock()
	created := fake.sandboxes["sandboxes/wd-kind-direct"]
	fake.mu.Unlock()
	if created == nil || created.Spec.PodTemplate.Spec.RuntimeClassName != nil {
		t.Fatalf("direct sandbox runtimeClassName = %v, want nil", created)
	}
	_ = dm.Delete(context.Background())
}

func TestParseExecStatus_KubernetesReasonJSON(t *testing.T) {
	t.Parallel()
	// Exact metav1.Status JSON emitted by kubelet on WebSocket channel 3 for a
	// non-zero exit code (StatusCause.Type uses JSON tag "reason").
	raw := []byte(`{"metadata":{},"status":"Failure","message":"command terminated with non-zero exit code: command terminated with exit code 3","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"3"}]}}`)
	code, err := parseExecStatus(raw)
	if err != nil {
		t.Fatalf("parseExecStatus() unexpected error: %v", err)
	}
	if code != 3 {
		t.Fatalf("parseExecStatus() code = %d, want 3", code)
	}
}

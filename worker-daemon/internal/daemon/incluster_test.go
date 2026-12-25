package daemon_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// inClusterFakeK8s simulates an in-cluster Kubernetes API server serving
// agents.x-k8s.io/v1beta1 SandboxClaim + gVisor PodSecurity: restricted Sandbox
// resources and pod exec authenticated solely via the pod's ServiceAccount token.
type inClusterFakeK8s struct {
	srv         *httptest.Server
	paths       k8ssandbox.InClusterPaths
	token       string
	namespace   string
	template    string
	podRoot     string
	mu          sync.Mutex
	claims      map[string]*k8ssandbox.SandboxClaim
	sandboxes   map[string]*k8ssandbox.Sandbox
	claimCount  int
	sbCount     int
	deletedClm  int
	deletedSB   int
	authHeaders []string
}

func startInClusterFakeK8s(t *testing.T) *inClusterFakeK8s {
	t.Helper()
	const (
		namespace = "agent-sandboxes"
		template  = "agent-gvisor"
		token     = "incluster-sa-jwt"
	)
	podRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(podRoot, "workspace"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(podRoot, "run", "worker"), 0o750); err != nil {
		t.Fatal(err)
	}

	fk := &inClusterFakeK8s{
		token:     token,
		namespace: namespace,
		template:  template,
		podRoot:   podRoot,
		claims:    map[string]*k8ssandbox.SandboxClaim{},
		sandboxes: map[string]*k8ssandbox.Sandbox{},
	}

	fk.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		fk.mu.Lock()
		fk.authHeaders = append(fk.authHeaders, auth)
		fk.mu.Unlock()
		if auth != "Bearer "+fk.token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Ensure zero client TLS certificates were presented (ServiceAccount bearer auth only).
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			http.Error(w, "unexpected client certificate", http.StatusBadRequest)
			return
		}

		claimsPrefix := "/apis/" + k8ssandbox.ExtensionsGroupVersion + "/namespaces/" + fk.namespace + "/sandboxclaims"
		warmPoolsPrefix := "/apis/" + k8ssandbox.ExtensionsGroupVersion + "/namespaces/" + fk.namespace + "/sandboxwarmpools"
		sandboxesPrefix := "/apis/" + k8ssandbox.GroupVersion + "/namespaces/" + fk.namespace + "/sandboxes"
		podsPrefix := "/api/v1/namespaces/" + fk.namespace + "/pods/"

		switch {
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
				GroupVersion: k8ssandbox.GroupVersion,
				Resources: []k8ssandbox.APIResource{
					{Name: "sandboxes", Namespaced: true, Kind: "Sandbox"},
				},
			})

		case r.URL.Path == "/apis/"+k8ssandbox.ExtensionsGroupVersion && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
				GroupVersion: k8ssandbox.ExtensionsGroupVersion,
				Resources: []k8ssandbox.APIResource{
					{Name: "sandboxclaims", Namespaced: true, Kind: "SandboxClaim"},
					{Name: "sandboxwarmpools", Namespaced: true, Kind: "SandboxWarmPool"},
				},
			})

		case r.URL.Path == warmPoolsPrefix && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxWarmPoolList{
				APIVersion: k8ssandbox.ExtensionsGroupVersion,
				Kind:       "SandboxWarmPoolList",
				Items: []k8ssandbox.SandboxWarmPool{{
					APIVersion: k8ssandbox.ExtensionsGroupVersion,
					Kind:       "SandboxWarmPool",
					Metadata:   k8ssandbox.ObjectMeta{Name: fk.template + "-warm", Namespace: fk.namespace},
					Spec:       k8ssandbox.SandboxWarmPoolSpec{SandboxTemplateRef: k8ssandbox.SandboxTemplateRef{Name: fk.template}},
				}},
			})

		case r.URL.Path == claimsPrefix && r.Method == http.MethodGet:
			fk.mu.Lock()
			items := make([]k8ssandbox.SandboxClaim, 0, len(fk.claims))
			for _, cl := range fk.claims {
				items = append(items, *cl)
			}
			fk.mu.Unlock()
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxClaimList{Items: items})

		case r.URL.Path == claimsPrefix && r.Method == http.MethodPost:
			var claim k8ssandbox.SandboxClaim
			if err := json.NewDecoder(r.Body).Decode(&claim); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			boundName := claim.Metadata.Name + "-sb"
			runtimeClass := k8ssandbox.RuntimeClassGVisor
			automount := false
			runAsNonRoot := true
			allowPrivEsc := false
			privileged := false
			uid := int64(10001)
			gid := int64(10001)
			replicas := int32(1)
			sb := k8ssandbox.Sandbox{
				APIVersion: k8ssandbox.GroupVersion,
				Kind:       "Sandbox",
				Metadata: k8ssandbox.ObjectMeta{
					Name:        boundName,
					Namespace:   fk.namespace,
					Labels:      claim.Metadata.Labels,
					Annotations: claim.Metadata.Annotations,
				},
				Spec: k8ssandbox.SandboxSpec{
					Replicas: &replicas,
					PodTemplate: k8ssandbox.PodTemplateSpec{
						Spec: k8ssandbox.PodSpec{
							RuntimeClassName:             &runtimeClass,
							AutomountServiceAccountToken: &automount,
							SecurityContext: &k8ssandbox.PodSecurityContext{
								RunAsNonRoot:   &runAsNonRoot,
								RunAsUser:      &uid,
								RunAsGroup:     &gid,
								FSGroup:        &gid,
								SeccompProfile: &k8ssandbox.SeccompProfile{Type: k8ssandbox.SeccompRuntimeDefault},
							},
							Containers: []k8ssandbox.Container{
								{
									Name:  k8ssandbox.DefaultContainerName,
									Image: "ghcr.io/ortusnova/agent-sandbox:gvisor",
									SecurityContext: &k8ssandbox.SecurityContext{
										RunAsNonRoot:             &runAsNonRoot,
										RunAsUser:                &uid,
										RunAsGroup:               &gid,
										AllowPrivilegeEscalation: &allowPrivEsc,
										Privileged:               &privileged,
										Capabilities:             &k8ssandbox.Capabilities{Drop: []string{k8ssandbox.CapabilityAll}},
										SeccompProfile:           &k8ssandbox.SeccompProfile{Type: k8ssandbox.SeccompRuntimeDefault},
									},
								},
							},
						},
					},
				},
				Status: k8ssandbox.SandboxStatus{
					PodName:    boundName + "-pod",
					Replicas:   1,
					Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
				},
			}
			claim.Status = k8ssandbox.SandboxClaimStatus{
				Sandbox:    &k8ssandbox.SandboxRef{Name: boundName},
				Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
			}
			fk.mu.Lock()
			fk.claimCount++
			fk.sbCount++
			cpClaim := claim
			cpSB := sb
			fk.claims[claim.Metadata.Name] = &cpClaim
			fk.sandboxes[boundName] = &cpSB
			fk.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(claim)

		case strings.HasPrefix(r.URL.Path, claimsPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, claimsPrefix+"/")
			fk.mu.Lock()
			defer fk.mu.Unlock()
			switch r.Method {
			case http.MethodGet:
				cl, ok := fk.claims[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(cl)
			case http.MethodDelete:
				delete(fk.claims, name)
				fk.deletedClm++
				_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}

		case r.URL.Path == sandboxesPrefix && r.Method == http.MethodPost:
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
			fk.mu.Lock()
			fk.sbCount++
			cpSB := sb
			fk.sandboxes[sb.Metadata.Name] = &cpSB
			fk.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sb)

		case r.URL.Path == sandboxesPrefix && r.Method == http.MethodGet:
			fk.mu.Lock()
			items := make([]k8ssandbox.Sandbox, 0, len(fk.sandboxes))
			for _, sb := range fk.sandboxes {
				items = append(items, *sb)
			}
			fk.mu.Unlock()
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxList{Items: items})

		case strings.HasPrefix(r.URL.Path, sandboxesPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, sandboxesPrefix+"/")
			fk.mu.Lock()
			defer fk.mu.Unlock()
			switch r.Method {
			case http.MethodGet:
				sb, ok := fk.sandboxes[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(sb)
			case http.MethodDelete:
				delete(fk.sandboxes, name)
				fk.deletedSB++
				_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}

		case strings.HasPrefix(r.URL.Path, podsPrefix) && strings.HasSuffix(r.URL.Path, "/exec"):
			serveDaemonTestExec(w, r, fk.podRoot)

		default:
			http.Error(w, "not found: "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(fk.srv.Close)

	// Prepare read-only projected ServiceAccount directory simulating
	// /var/run/secrets/kubernetes.io/serviceaccount under readOnlyRootFilesystem: true.
	saDir := filepath.Join(t.TempDir(), "serviceaccount")
	if err := os.MkdirAll(saDir, 0o700); err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fk.srv.Certificate().Raw})
	tokPath := filepath.Join(saDir, "token")
	caPath := filepath.Join(saDir, "ca.crt")
	nsPath := filepath.Join(saDir, "namespace")
	if err := os.WriteFile(tokPath, []byte(token+"\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, caPEM, 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nsPath, []byte(namespace+"\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(saDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(saDir, 0o700) })

	u, err := url.Parse(fk.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatal(err)
	}
	fk.paths = k8ssandbox.InClusterPaths{
		Host:          host,
		Port:          port,
		TokenFile:     tokPath,
		CAFile:        caPath,
		NamespaceFile: nsPath,
	}
	return fk
}

func (fk *inClusterFakeK8s) counts() (claims, sandboxes, delClaims, delSandboxes int) {
	fk.mu.Lock()
	defer fk.mu.Unlock()
	return fk.claimCount, fk.sbCount, fk.deletedClm, fk.deletedSB
}

// TestInClusterK8sSandboxRegistersWithSortieAndACPGatewayWithoutHostCredentials
// proves Scenario 1 end-to-end:
//   - read-only config & projected ServiceAccount volume (readOnlyRootFilesystem: true)
//   - Kubernetes auth strictly via LoadInClusterConfigFrom (no kubeconfig / api_server / TLS certs)
//   - cluster-internal HTTP Sortie check-in declaring backends=["k8s-sandbox"], kvm=false, nested=false
//   - POD_IP resolved into k8s_sandbox.forwarder_host and advertised to acp-gateway
//   - gVisor SandboxClaim creation, POST /v1/sandbox/register, live sandboxmcp tool call,
//     clean completion, DELETE /v1/sandbox/register, and token purge with zero host credentials.
func TestInClusterK8sSandboxRegistersWithSortieAndACPGatewayWithoutHostCredentials(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	t.Cleanup(fakeCP.Close)

	fk := startInClusterFakeK8s(t)

	type regRecord struct {
		DispatchID   string `json:"dispatch_id"`
		JobID        string `json:"job_id"`
		Attempt      uint64 `json:"attempt"`
		EndpointURL  string `json:"endpoint_url"`
		SandboxToken string `json:"sandbox_token"`
	}
	var (
		gwMu          sync.Mutex
		registered    []regRecord
		regAuths      []string
		deregistered  []string
		mcpCallOK     bool
		mcpCallErr    error
		lastEndpoint  string
		lastToken     string
		registeredSig = make(chan regRecord, 1)
	)
	fakeGateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.SandboxRegisterPath {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if r.TLS != nil {
			http.Error(w, "unexpected TLS on cluster-internal HTTP gateway", http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPost:
			var rec regRecord
			if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			gwMu.Lock()
			registered = append(registered, rec)
			regAuths = append(regAuths, r.Header.Get("Authorization"))
			lastEndpoint = rec.EndpointURL
			lastToken = rec.SandboxToken
			gwMu.Unlock()

			// Exercise the worker's advertised cluster-internal sandboxmcp HTTP endpoint
			// immediately using the freshly minted single-use sandbox_token.
			callBody := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write_file","arguments":{"path":"incluster.txt","content":"zero-host-creds-ok\n"}}}`)
			req, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, rec.EndpointURL, bytes.NewReader(callBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+rec.SandboxToken)
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			gwMu.Lock()
			if err != nil {
				mcpCallErr = err
			} else {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && !strings.Contains(string(body), `"isError":true`) {
					mcpCallOK = true
				} else {
					mcpCallErr = fmt.Errorf("sandboxmcp HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
				}
			}
			gwMu.Unlock()

			select {
			case registeredSig <- rec:
			default:
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "registered", "dispatch_id": rec.DispatchID})

		case http.MethodDelete:
			gwMu.Lock()
			deregistered = append(deregistered, r.URL.RawQuery)
			gwMu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "deleted"})

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(fakeGateway.Close)

	// Mount config.json inside a read-only directory (simulating readOnlyRootFilesystem: true
	// + ConfigMap mount), with state_dir in a separate writable directory (emptyDir /var/lib/worker-daemon).
	roCfgDir := filepath.Join(t.TempDir(), "etc-worker-daemon")
	if err := os.MkdirAll(roCfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stateDir, err := os.MkdirTemp("", "wd-incluster-state-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateDir) })

	cfgPath := filepath.Join(roCfgDir, "config.json")
	cfgDoc := fmt.Sprintf(`{
		"worker_id": "k8s-incluster-0",
		"deploy_env": "prod",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"k8s_sandbox": {
			"template": "agent-gvisor",
			"warm_pool": "agent-gvisor-warm",
			"sandbox_register_url": %q
		},
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 1},
		"state_dir": %q,
		"enable_sortie_polling": true
	}`, fakeCP.URL(), fakeGateway.URL+protocol.SandboxRegisterPath, stateDir)
	if err := os.WriteFile(cfgPath, []byte(cfgDoc), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roCfgDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(roCfgDir, 0o700) })

	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load(%s) = %v", cfgPath, err)
	}

	var logBuf bytes.Buffer
	d, err := daemon.NewInClusterK8sSandboxDaemon(cfg, daemon.InClusterDaemonOptions{
		Getenv: func(k string) string {
			switch k {
			case config.EnvPodIP:
				return "127.0.0.1"
			case config.EnvCapabilityNested:
				return "false"
			default:
				return ""
			}
		},
		Backend: daemon.InClusterBackendOptions{
			InClusterPaths: fk.paths,
			PollInterval:   5 * time.Millisecond,
		},
		// Probe deliberately reports KVM:true, Nested:true to prove the in-cluster
		// k8s-sandbox worker still enforces kvm:false and nested:false.
		Probe: &fakeProbe{s: hostinfo.Snapshot{
			OS:               "linux",
			Arch:             "amd64",
			KVM:              true,
			Nested:           true,
			CPUs:             8,
			MemTotalGiB:      32,
			MemAvailableGiB:  24,
			DiskTotalGiB:     100,
			DiskAvailableGiB: 80,
		}},
		Log: slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatalf("NewInClusterK8sSandboxDaemon() = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		if t.Failed() {
			t.Logf("daemon logs:\n%s", logBuf.String())
		}
	})

	// 1. Verify cluster-internal Sortie check-in declares k8s-sandbox, kvm=false, nested=false.
	var decl protocol.Declaration
	deadline := time.Now().Add(5 * time.Second)
	for {
		var ok bool
		if decl, ok = fakeCP.Declaration("k8s-incluster-0"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for in-cluster k8s-sandbox check-in")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if decl.KVM || decl.Nested {
		t.Fatalf("Declaration = %+v, want kvm=false nested=false", decl)
	}
	if len(decl.Backends) != 1 || decl.Backends[0] != config.BackendK8sSandbox {
		t.Fatalf("Declaration.Backends = %v, want [k8s-sandbox]", decl.Backends)
	}
	if decl.DeployEnv != "prod" {
		t.Fatalf("Declaration.DeployEnv = %q, want prod", decl.DeployEnv)
	}

	// 2. Offer an ACP gateway job with no static credentials (uses Sortie ephemeral flow token).
	fakeCP.Offer(fakecp.Job{
		ID:      "ONS-INCLUSTER-1",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{config.BackendK8sSandbox},
			CPU:          protocol.Min(1),
			MemGiB:       protocol.Min(1),
			DiskGiB:      protocol.Min(1),
		},
		Run: protocol.Run{
			Backend:    config.BackendK8sSandbox,
			Harness:    protocol.HarnessACPGateway,
			DispatchID: "disp-incluster-1",
			Image:      "ghcr.io/ortusnova/agent-sandbox:gvisor",
			Args:       []string{"--acp-gateway-sandbox"},
			Env: map[string]string{
				"SORTIE_ISSUE_IDENTIFIER": "ONS-INCLUSTER-1",
				"SORTIE_ISSUE_BRANCH":     "sortie/ONS-INCLUSTER-1",
			},
		},
		Seed: seedBundle(t, "sortie/ONS-INCLUSTER-1"),
	})

	// Wait for POST /v1/sandbox/register to fire.
	var rec regRecord
	select {
	case rec = <-registeredSig:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for POST /v1/sandbox/register")
	}

	if rec.DispatchID != "disp-incluster-1" || rec.JobID != "ONS-INCLUSTER-1" || rec.Attempt != 1 {
		t.Fatalf("registered record = %+v, want disp-incluster-1 / ONS-INCLUSTER-1 / 1", rec)
	}
	if !strings.HasPrefix(rec.EndpointURL, "http://127.0.0.1:") || !strings.HasSuffix(rec.EndpointURL, "/mcp") {
		t.Fatalf("registered endpoint_url = %q, want http://127.0.0.1:<port>/mcp (from POD_IP)", rec.EndpointURL)
	}
	if len(rec.SandboxToken) < 32 {
		t.Fatalf("sandbox_token length = %d, want 256-bit hex token", len(rec.SandboxToken))
	}

	// Wait for the job report to finish cleanly.
	var rep *protocol.Report
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, e := range fakeCP.Events() {
			if e.Kind == "report" && e.Job == "ONS-INCLUSTER-1" {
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
		t.Fatal("timed out waiting for ONS-INCLUSTER-1 report")
	}
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("report = %+v, want succeeded/deleted", rep)
	}

	// Verify live sandboxmcp tool call wrote into /workspace inside the claimed gVisor sandbox.
	gwMu.Lock()
	gotMCPOK, gotMCPErr := mcpCallOK, mcpCallErr
	gotAuths := append([]string(nil), regAuths...)
	gotDereg := append([]string(nil), deregistered...)
	ep, tok := lastEndpoint, lastToken
	gwMu.Unlock()

	if !gotMCPOK || gotMCPErr != nil {
		t.Fatalf("sandboxmcp call failed: ok=%v err=%v", gotMCPOK, gotMCPErr)
	}
	if len(gotAuths) != 1 || !strings.HasPrefix(gotAuths[0], "Bearer ") {
		t.Fatalf("POST /v1/sandbox/register Authorization headers = %v, want ephemeral Bearer flow token", gotAuths)
	}
	if len(gotDereg) != 1 || !strings.Contains(gotDereg[0], "dispatch_id=disp-incluster-1") {
		t.Fatalf("DELETE /v1/sandbox/register queries = %v, want dispatch_id=disp-incluster-1", gotDereg)
	}

	// Verify the gVisor SandboxClaim & Sandbox were created and deleted cleanly.
	claims, sandboxes, delClaims, delSandboxes := fk.counts()
	if claims != 1 || sandboxes != 1 || delClaims != 1 || delSandboxes != 1 {
		t.Fatalf("k8s counts: claims=%d sandboxes=%d delClaims=%d delSandboxes=%d, want 1/1/1/1",
			claims, sandboxes, delClaims, delSandboxes)
	}

	// Verify the file written via sandboxmcp exists in the pod workspace.
	gotFile, err := os.ReadFile(filepath.Join(fk.podRoot, "workspace", "incluster.txt"))
	if err != nil || string(gotFile) != "zero-host-creds-ok\n" {
		t.Fatalf("pod /workspace/incluster.txt = %q (err=%v), want zero-host-creds-ok", string(gotFile), err)
	}

	// Verify sandbox_token and listener are torn down after completion.
	postReq, _ := http.NewRequest(http.MethodPost, ep, bytes.NewReader([]byte(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)))
	postReq.Header.Set("Authorization", "Bearer "+tok)
	if postResp, err := (&http.Client{Timeout: time.Second}).Do(postReq); err == nil {
		_ = postResp.Body.Close()
		if postResp.StatusCode == http.StatusOK {
			t.Fatal("sandboxmcp endpoint still accepted purged sandbox_token after job teardown")
		}
	}
}

// TestInClusterK8sSandboxRefusesNestedOffersFailClosed proves Scenario 2:
// an in-cluster k8s-sandbox worker refuses offers requiring nested virtualization
// (CapabilityNested or predicates.nested: true) fail-closed without creating any
// SandboxClaim or Sandbox on the Kubernetes API server.
func TestInClusterK8sSandboxRefusesNestedOffersFailClosed(t *testing.T) {
	t.Parallel()
	nestedTrue := true
	cases := map[string]protocol.Requires{
		"CapabilityNested": {
			Capabilities: []string{config.BackendK8sSandbox, daemon.CapabilityNested},
			CPU:          protocol.Min(1),
			MemGiB:       protocol.Min(1),
			DiskGiB:      protocol.Min(1),
		},
		"Predicates.Nested": {
			Capabilities: []string{config.BackendK8sSandbox},
			Predicates:   &protocol.CapabilityPredicates{Nested: &nestedTrue},
			CPU:          protocol.Min(1),
			MemGiB:       protocol.Min(1),
			DiskGiB:      protocol.Min(1),
		},
	}

	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			fakeCP := fakecp.New()
			t.Cleanup(fakeCP.Close)
			fk := startInClusterFakeK8s(t)

			stateDir := t.TempDir()
			cfg, err := config.Parse([]byte(fmt.Sprintf(`{
				"worker_id": "k8s-incluster-nested",
				"deploy_env": "prod",
				"backend": "k8s-sandbox",
				"control_plane": {"url": %q},
				"k8s_sandbox": {
					"template": "agent-gvisor",
					"sandbox_register_url": "http://agent-factory-acp-gateway.agent-factory.svc.cluster.local:8080/v1/sandbox/register"
				},
				"reserve": {"mem_gib": 1},
				"floor": {"disk_gib": 1},
				"state_dir": %q,
				"enable_sortie_polling": true
			}`, fakeCP.URL(), stateDir)))
			if err != nil {
				t.Fatal(err)
			}

			d, err := daemon.NewInClusterK8sSandboxDaemon(cfg, daemon.InClusterDaemonOptions{
				Getenv: func(k string) string {
					switch k {
					case config.EnvPodIP:
						return "127.0.0.1"
					case config.EnvCapabilityNested:
						return "false"
					default:
						return ""
					}
				},
				Backend: daemon.InClusterBackendOptions{
					InClusterPaths: fk.paths,
					PollInterval:   5 * time.Millisecond,
				},
				Probe: &fakeProbe{s: hostinfo.Snapshot{
					OS: "linux", Arch: "amd64", KVM: true, Nested: true,
					CPUs: 8, MemTotalGiB: 32, MemAvailableGiB: 24, DiskTotalGiB: 100, DiskAvailableGiB: 80,
				}},
				Log: slog.New(slog.DiscardHandler),
			})
			if err != nil {
				t.Fatalf("NewInClusterK8sSandboxDaemon() = %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); _ = d.Run(ctx) }()
			t.Cleanup(func() { cancel(); <-done })

			fakeCP.Offer(fakecp.Job{
				ID:       "ONS-NESTED-INCLUSTER",
				Attempt:  1,
				Requires: req,
				Run: protocol.Run{
					Backend: config.BackendK8sSandbox,
					Harness: protocol.HarnessACPGateway,
					Image:   "ghcr.io/ortusnova/agent-sandbox:gvisor",
				},
				Seed: seedBundle(t, "sortie/ONS-NESTED-INCLUSTER"),
			})

			deadline := time.Now().Add(5 * time.Second)
			var rep *protocol.Report
			for time.Now().Before(deadline) {
				for _, e := range fakeCP.Events() {
					if e.Kind == "report" && e.Job == "ONS-NESTED-INCLUSTER" {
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
				t.Fatal("timed out waiting for nested refusal report")
			}
			if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
				t.Fatalf("report = %+v, want failed/deleted", rep)
			}
			if !strings.Contains(strings.ToLower(rep.Reason), "nested") && !strings.Contains(strings.ToLower(rep.Reason), "predicate") {
				t.Errorf("reason = %q, want nested/predicate refusal", rep.Reason)
			}
			claims, sandboxes, _, _ := fk.counts()
			if claims != 0 || sandboxes != 0 {
				t.Fatalf("refused nested offer created claims=%d sandboxes=%d, want 0/0", claims, sandboxes)
			}
		})
	}
}

func TestNewInClusterK8sSandboxDaemonFailClosed(t *testing.T) {
	t.Parallel()
	fk := startInClusterFakeK8s(t)

	baseCfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-incluster-0",
		"deploy_env": "prod",
		"backend": "k8s-sandbox",
		"control_plane": {"url": "http://sortie.agent-factory.svc.cluster.local:7690"},
		"k8s_sandbox": {
			"template": "agent-gvisor",
			"sandbox_register_url": "http://agent-factory-acp-gateway.agent-factory.svc.cluster.local:8080/v1/sandbox/register"
		},
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 1},
		"state_dir": %q
	}`, t.TempDir())))
	if err != nil {
		t.Fatal(err)
	}

	// CAPABILITY_NESTED=true must fail closed.
	if _, err := daemon.NewInClusterK8sSandboxDaemon(baseCfg, daemon.InClusterDaemonOptions{
		Getenv: func(k string) string {
			if k == config.EnvCapabilityNested {
				return "true"
			}
			return ""
		},
		Backend: daemon.InClusterBackendOptions{InClusterPaths: fk.paths},
	}); err == nil || !strings.Contains(err.Error(), "CAPABILITY_NESTED") {
		t.Fatalf("CAPABILITY_NESTED=true err = %v, want CAPABILITY_NESTED error", err)
	}

	// Host TLS certs must fail closed.
	tlsCfg := baseCfg
	tlsCfg.ControlPlane.URL = "https://sortie.example"
	tlsCfg.ControlPlane.TLS = config.TLS{CertFile: "/etc/worker/c.pem", KeyFile: "/etc/worker/k.pem"}
	if _, err := daemon.NewInClusterK8sSandboxDaemon(tlsCfg, daemon.InClusterDaemonOptions{
		Getenv:  func(string) string { return "" },
		Backend: daemon.InClusterBackendOptions{InClusterPaths: fk.paths},
	}); err == nil || !strings.Contains(err.Error(), "control_plane.tls") {
		t.Fatalf("host TLS err = %v, want control_plane.tls error", err)
	}

	// Missing ServiceAccount token file must fail closed.
	badPaths := fk.paths
	badPaths.TokenFile = filepath.Join(t.TempDir(), "missing-token")
	if _, err := daemon.NewInClusterK8sSandboxDaemon(baseCfg, daemon.InClusterDaemonOptions{
		Getenv:  func(string) string { return "" },
		Backend: daemon.InClusterBackendOptions{InClusterPaths: badPaths},
	}); err == nil || !strings.Contains(err.Error(), "service account token") {
		t.Fatalf("missing SA token err = %v, want service account token error", err)
	}
}

// TestInClusterK8sSandboxAcceptsACPGatewayHarnessWithoutSandboxFlow verifies
// that an offer specifying harness="acp-gateway" with no explicit sandbox flow
// or --acp-gateway-sandbox flag still resolves k8s_sandbox.sandbox_register_url
// and registers/deregisters over cluster-internal HTTP using POD_IP.
func TestInClusterK8sSandboxAcceptsACPGatewayHarnessWithoutSandboxFlow(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	t.Cleanup(fakeCP.Close)
	fk := startInClusterFakeK8s(t)

	var (
		mu      sync.Mutex
		posts   int
		deletes int
	)
	fakeGW := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.SandboxRegisterPath {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mu.Lock()
		switch r.Method {
		case http.MethodPost:
			posts++
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"status":"registered"}`))
		case http.MethodDelete:
			deletes++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"deleted"}`))
		default:
			mu.Unlock()
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(fakeGW.Close)

	stateDir, err := os.MkdirTemp("", "wd-incluster-harness-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateDir) })

	cfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-incluster-harness",
		"deploy_env": "prod",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"k8s_sandbox": {
			"template": "agent-gvisor",
			"warm_pool": "agent-gvisor-warm",
			"sandbox_register_url": %q
		},
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 1},
		"state_dir": %q,
		"enable_sortie_polling": true
	}`, fakeCP.URL(), fakeGW.URL, stateDir)))
	if err != nil {
		t.Fatal(err)
	}

	d, err := daemon.NewInClusterK8sSandboxDaemon(cfg, daemon.InClusterDaemonOptions{
		Getenv: func(k string) string {
			switch k {
			case config.EnvPodIP:
				return "127.0.0.1"
			case config.EnvCapabilityNested:
				return "false"
			default:
				return ""
			}
		},
		Backend: daemon.InClusterBackendOptions{
			InClusterPaths: fk.paths,
			PollInterval:   5 * time.Millisecond,
		},
		Probe: &fakeProbe{s: hostinfo.Snapshot{
			OS: "linux", Arch: "amd64", CPUs: 4, MemTotalGiB: 16, MemAvailableGiB: 12, DiskTotalGiB: 50, DiskAvailableGiB: 40,
		}},
		Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	fakeCP.Offer(fakecp.Job{
		ID:      "ONS-INCLUSTER-HARNESS",
		Attempt: 1,
		Requires: protocol.Requires{
			Capabilities: []string{config.BackendK8sSandbox},
			CPU:          protocol.Min(1),
			MemGiB:       protocol.Min(1),
			DiskGiB:      protocol.Min(1),
		},
		Run: protocol.Run{
			Backend:    config.BackendK8sSandbox,
			Harness:    protocol.HarnessACPGateway,
			DispatchID: "disp-harness-1",
			Image:      "ghcr.io/ortusnova/agent-sandbox:gvisor",
		},
		Seed: seedBundle(t, "sortie/ONS-INCLUSTER-HARNESS"),
	})

	deadline := time.Now().Add(10 * time.Second)
	var rep *protocol.Report
	for time.Now().Before(deadline) {
		for _, e := range fakeCP.Events() {
			if e.Kind == "report" && e.Job == "ONS-INCLUSTER-HARNESS" {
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
		t.Fatal("timed out waiting for ONS-INCLUSTER-HARNESS report")
	}
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("report = %+v, want succeeded/deleted", rep)
	}
	mu.Lock()
	gotPosts, gotDeletes := posts, deletes
	mu.Unlock()
	if gotPosts != 1 || gotDeletes != 1 {
		t.Fatalf("acp-gateway register calls: POST=%d DELETE=%d, want 1/1", gotPosts, gotDeletes)
	}
}

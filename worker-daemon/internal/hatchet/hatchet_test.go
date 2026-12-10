package hatchet

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

type testPKI struct {
	caCert     *x509.Certificate
	caKey      *ecdsa.PrivateKey
	caPEM      []byte
	caPool     *x509.CertPool
	caFile     string
	serverCert tls.Certificate
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-pomerium-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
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
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "pomerium.test"},
		DNSNames:     []string{"localhost", "pomerium.test"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	srvCert := tls.Certificate{Certificate: [][]byte{srvDER}, PrivateKey: srvKey}

	return &testPKI{
		caCert:     caCert,
		caKey:      caKey,
		caPEM:      caPEM,
		caPool:     pool,
		caFile:     caFile,
		serverCert: srvCert,
	}
}

func (p *testPKI) issueWorker(t *testing.T, workerDNS string) (certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(10),
		Subject:      pkix.Name{CommonName: workerDNS},
		DNSNames:     []string{workerDNS},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &k.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	certFile = filepath.Join(dir, "worker.crt")
	keyFile = filepath.Join(dir, "worker.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestBuildLabelsAndMatchIsolation(t *testing.T) {
	reserveMem := 16.0
	floorDisk := 50.0
	nestedFalse := false

	prodCfg := config.Config{
		WorkerID:  "taichi-prod",
		DeployEnv: "prod",
		Reserve:   &config.Reserve{MemGiB: &reserveMem, CPU: 4},
		Floor:     &config.Floor{DiskGiB: &floorDisk},
		Hatchet: &config.Hatchet{
			Sticky:      true,
			GPU:         "rtx-4090",
			ExtraLabels: map[string]string{"pool": "bare-metal"},
		},
	}
	snap := hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", KVM: true, Nested: true,
		CPUs: 32, MemTotalGiB: 96, MemAvailableGiB: 80, DiskAvailableGiB: 500,
	}
	prodLabels := BuildLabels(prodCfg, snap)
	if prodLabels.DeployEnv != "prod" || !prodLabels.Nested || prodLabels.GPU != "rtx-4090" ||
		prodLabels.CPU != 28 || prodLabels.MemGiB != 64 || prodLabels.DiskGiB != 450 || !prodLabels.Sticky {
		t.Fatalf("unexpected prod labels: %+v", prodLabels)
	}
	flat := prodLabels.Map()
	if flat["deploy_env"] != "prod" || flat["nested"] != "true" || flat["gpu"] != "rtx-4090" || flat["pool"] != "bare-metal" {
		t.Fatalf("unexpected flat label map: %+v", flat)
	}

	// Dev worker on the same host with Nested explicitly disabled.
	devCfg := prodCfg
	devCfg.WorkerID = "taichi-dev"
	devCfg.DeployEnv = "dev"
	devCfg.Smolvm.Nested = &nestedFalse
	devLabels := BuildLabels(devCfg, snap)
	if devLabels.Nested {
		t.Fatalf("expected smolvm.nested=false override to hold")
	}

	prodStep := Assignment{
		RunID:        "run-1",
		StepID:       "step-build",
		WorkstreamID: "ws-42",
		Action:       "engineering:execute",
		Requirements: StepRequirements{
			DeployEnv:         "prod",
			Nested:            true,
			GPU:               "rtx-4090",
			MinCPU:            8,
			MinMemGiB:         16,
			MinDiskGiB:        40,
			PreferredWorkerID: "taichi-prod",
		},
	}

	// Prod worker matches with sticky hit.
	res, err := VerifyAssignment(prodLabels, prodStep)
	if err != nil || !res.Allowed || !res.StickyHit {
		t.Fatalf("prod worker should match prod step with sticky hit: res=%+v err=%v", res, err)
	}

	// Dev worker MUST be refused for prod step.
	_, err = VerifyAssignment(devLabels, prodStep)
	if !errors.Is(err, ErrStepRefused) || !strings.Contains(err.Error(), "deploy_env mismatch") {
		t.Fatalf("dev worker must refuse prod step, got err=%v", err)
	}

	// Prod worker MUST also refuse dev step and unlabeled step.
	devStep := prodStep
	devStep.Requirements.DeployEnv = "dev"
	if _, err := VerifyAssignment(prodLabels, devStep); !errors.Is(err, ErrStepRefused) {
		t.Fatalf("prod worker must refuse dev step, got err=%v", err)
	}
	unlabeled := prodStep
	unlabeled.Requirements.DeployEnv = ""
	if _, err := VerifyAssignment(prodLabels, unlabeled); !errors.Is(err, ErrStepRefused) {
		t.Fatalf("prod worker must refuse unlabeled step, got err=%v", err)
	}

	// StickyRequired enforces exact worker match.
	stickyStep := prodStep
	stickyStep.Requirements.PreferredWorkerID = "other-prod-worker"
	stickyStep.Requirements.StickyRequired = true
	if _, err := VerifyAssignment(prodLabels, stickyStep); !errors.Is(err, ErrStepRefused) {
		t.Fatalf("sticky_required mismatch must be refused, got err=%v", err)
	}
}

func TestClientMTLSRegisterHeartbeatAndDeployEnvRejection(t *testing.T) {
	pki := newTestPKI(t)
	prodCert, prodKey := pki.issueWorker(t, "taichi-prod")
	devCert, devKey := pki.issueWorker(t, "taichi-dev")
	otherPKI := newTestPKI(t)
	rogueCert, rogueKey := otherPKI.issueWorker(t, "rogue-worker")

	const expectedToken = "hatchet-prod-secret-token"
	tokenFile := filepath.Join(t.TempDir(), "hatchet-token")
	if err := os.WriteFile(tokenFile, []byte(expectedToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var gotReg RegistrationRequest
	var gotHeartbeat HeartbeatRequest
	var unregistered string
	var gotClientSAN string
	var gotProto string

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "client cert required", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+expectedToken {
			http.Error(w, "invalid token", http.StatusUnauthorized)
			return
		}
		san := r.TLS.PeerCertificates[0].DNSNames[0]
		switch r.URL.Path {
		case RegisterPath:
			var req RegistrationRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			// Prod Hatchet tenant refuses non-prod workers.
			if req.DeployEnv != "prod" {
				http.Error(w, "dev worker refused by prod Hatchet tenant", http.StatusForbidden)
				return
			}
			mu.Lock()
			gotReg = req
			gotClientSAN = san
			gotProto = r.Proto
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(RegistrationResponse{
				WorkerID:   "w-" + san,
				TenantID:   "tenant-prod",
				DeployEnv:  "prod",
				Registered: true,
			})
		case HeartbeatPath:
			var req HeartbeatRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			gotHeartbeat = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case UnregisterPath:
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			unregistered = body["worker_id"]
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pki.serverCert},
		ClientCAs:    pki.caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	srv.StartTLS()
	defer srv.Close()

	reserveMem := 16.0
	floorDisk := 50.0
	makeCfg := func(workerID, deployEnv, certFile, keyFile string) config.Config {
		return config.Config{
			WorkerID:  workerID,
			DeployEnv: deployEnv,
			ControlPlane: config.ControlPlane{
				URL: srv.URL,
				TLS: config.TLS{
					CertFile:   certFile,
					KeyFile:    keyFile,
					CAFile:     pki.caFile,
					ServerName: "pomerium.test",
				},
			},
			Reserve: &config.Reserve{MemGiB: &reserveMem, CPU: 4},
			Floor:   &config.Floor{DiskGiB: &floorDisk},
			Hatchet: &config.Hatchet{
				URL:       srv.URL,
				TokenFile: tokenFile,
				TenantID:  "tenant-prod",
				Sticky:    true,
				GPU:       "rtx-4090",
			},
		}
	}

	snap := hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", KVM: true, Nested: true,
		CPUs: 32, MemTotalGiB: 96, MemAvailableGiB: 80, DiskAvailableGiB: 500,
	}

	// 1. Authorized prod worker registers over HTTP/2 mTLS, heartbeats, and unregisters.
	prodCfg := makeCfg("taichi-prod", "prod", prodCert, prodKey)
	client, err := NewClient(prodCfg)
	if err != nil {
		t.Fatal(err)
	}
	labels := BuildLabels(prodCfg, snap)
	regResp, err := client.Register(context.Background(), labels, 4, []string{"engineering:prepare", "engineering:execute"})
	if err != nil {
		t.Fatalf("prod Register failed: %v", err)
	}
	if !regResp.Registered || regResp.WorkerID != "w-taichi-prod" || regResp.DeployEnv != "prod" {
		t.Fatalf("unexpected regResp: %+v", regResp)
	}
	if err := client.Heartbeat(context.Background(), regResp.WorkerID, labels, 4); err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	if err := client.Unregister(context.Background(), regResp.WorkerID); err != nil {
		t.Fatalf("Unregister failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotClientSAN != "taichi-prod" || gotProto != "HTTP/2.0" {
		t.Fatalf("mTLS SAN=%q proto=%q, want taichi-prod HTTP/2.0", gotClientSAN, gotProto)
	}
	if gotReg.DeployEnv != "prod" || gotReg.Labels["nested"] != "true" || gotReg.Labels["gpu"] != "rtx-4090" || gotReg.Labels["sticky"] != "true" {
		t.Fatalf("unexpected registration payload: %+v", gotReg)
	}
	if gotHeartbeat.WorkerID != "w-taichi-prod" || unregistered != "w-taichi-prod" {
		t.Fatalf("heartbeat=%+v unregistered=%q", gotHeartbeat, unregistered)
	}

	// 2. Dev worker is rejected by prod Hatchet tenant.
	devCfg := makeCfg("taichi-dev", "dev", devCert, devKey)
	devClient, err := NewClient(devCfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := devClient.Register(context.Background(), BuildLabels(devCfg, snap), 2, []string{"engineering:execute"}); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("dev worker must be refused by prod Hatchet tenant, got err=%v", err)
	}

	// 3. Rogue worker with untrusted CA cert fails mTLS handshake.
	rogueCfg := makeCfg("rogue", "prod", rogueCert, rogueKey)
	rogueClient, err := NewClient(rogueCfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rogueClient.Register(context.Background(), BuildLabels(rogueCfg, snap), 1, []string{"engineering:execute"}); err == nil {
		t.Fatalf("rogue CA worker must fail mTLS handshake")
	}
}

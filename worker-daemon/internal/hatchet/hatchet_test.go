package hatchet

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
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

	return &testPKI{caCert: caCert, caKey: caKey, caPEM: caPEM, caPool: pool, caFile: caFile, serverCert: srvCert}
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
		WorkerID:  "worker-gpu-1-prod",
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
	devCfg.WorkerID = "worker-gpu-1-dev"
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
			PreferredWorkerID: "worker-gpu-1-prod",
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

// TestMatchEnforcesEachCapability checks every capability label Match applies
// beyond deploy_env: nested, GPU, CPU, mem_gib, disk_gib and the operator's
// extra_labels. A worker short of any one refuses the step, and a worker that
// has them all claims it.
func TestMatchEnforcesEachCapability(t *testing.T) {
	labels := WorkerLabels{
		DeployEnv: "prod", WorkerID: "worker-gpu-1-prod", Nested: true, GPU: "rtx-4090",
		CPU: 28, MemGiB: 64, DiskGiB: 450, Sticky: true,
		PressureGateOpen: true,
		Extra:            map[string]string{"pool": "bare-metal"},
	}
	cases := map[string]struct {
		req     StepRequirements
		allowed bool
	}{
		"within every capability": {req: StepRequirements{DeployEnv: "prod"}, allowed: true},
		"nested":                  {req: StepRequirements{DeployEnv: "prod", Nested: true}, allowed: true},
		"gpu exact":               {req: StepRequirements{DeployEnv: "prod", GPU: "rtx-4090"}, allowed: true},
		"gpu any":                 {req: StepRequirements{DeployEnv: "prod", GPU: "any"}, allowed: true},
		"cpu enough":              {req: StepRequirements{DeployEnv: "prod", MinCPU: 16}, allowed: true},
		"mem enough":              {req: StepRequirements{DeployEnv: "prod", MinMemGiB: 32}, allowed: true},
		"disk enough":             {req: StepRequirements{DeployEnv: "prod", MinDiskGiB: 100}, allowed: true},
		"extra label match":       {req: StepRequirements{DeployEnv: "prod", RequiredLabels: map[string]string{"pool": "bare-metal"}}, allowed: true},

		"gpu mismatch":         {req: StepRequirements{DeployEnv: "prod", GPU: "a100"}},
		"cpu short":            {req: StepRequirements{DeployEnv: "prod", MinCPU: 64}},
		"mem short":            {req: StepRequirements{DeployEnv: "prod", MinMemGiB: 128}},
		"disk short":           {req: StepRequirements{DeployEnv: "prod", MinDiskGiB: 1000}},
		"extra label absent":   {req: StepRequirements{DeployEnv: "prod", RequiredLabels: map[string]string{"pool": "spot"}}},
		"extra label unknown":  {req: StepRequirements{DeployEnv: "prod", RequiredLabels: map[string]string{"zone": "eu"}}},
		"deploy_env mismatch":  {req: StepRequirements{DeployEnv: "dev"}},
		"deploy_env unlabeled": {req: StepRequirements{}},
	}
	for name, c := range cases {
		if got := Match(labels, c.req); got.Allowed != c.allowed {
			t.Fatalf("%s: Match = %+v, want allowed=%v", name, got, c.allowed)
		}
	}

	// A worker without a GPU is not "any" GPU.
	noGPU := labels
	noGPU.GPU = "none"
	if got := Match(noGPU, StepRequirements{DeployEnv: "prod", GPU: "any"}); got.Allowed {
		t.Fatalf("a worker without a GPU cannot claim a GPU step: %+v", got)
	}
	// A worker without nesting cannot claim a nested step.
	notNested := labels
	notNested.Nested = false
	if got := Match(notNested, StepRequirements{DeployEnv: "prod", Nested: true}); got.Allowed || got.Reason != "step requires nested=true" {
		t.Fatalf("a worker without nesting cannot claim a nested step: %+v", got)
	}
}

func TestBuildLabelsHonoursExtraAndReserved(t *testing.T) {
	reserveMem := 4.0
	floorDisk := 10.0
	cfg := config.Config{
		WorkerID: "worker-gpu-1-dev", DeployEnv: "dev",
		Reserve: &config.Reserve{MemGiB: &reserveMem, CPU: 1},
		Floor:   &config.Floor{DiskGiB: &floorDisk},
		Hatchet: &config.Hatchet{
			// An extra label may not override a capability label: config
			// refuses it, and the map keeps the capability's value.
			ExtraLabels: map[string]string{"pool": "dev", "nested": "true"},
		},
	}
	labels := BuildLabels(cfg, hostinfo.Snapshot{OS: "linux", Arch: "arm64", CPUs: 4, MemAvailableGiB: 2, DiskAvailableGiB: 20})
	if labels.GPU != "none" {
		t.Fatalf("a worker without a configured GPU advertises none, got %q", labels.GPU)
	}
	if labels.Map()["pool"] != "dev" || labels.Map()["deploy_env"] != "dev" {
		t.Fatalf("the extra label is advertised beside the capabilities: %v", labels.Map())
	}
	if labels.Map()["nested"] != "false" {
		t.Fatalf("an extra label may never override a capability label: got nested=%v", labels.Map()["nested"])
	}
	if labels.Extra["pool"] != "dev" || len(labels.Extra) != 1 {
		t.Fatalf("reserved keys must be stripped from extra labels: %v", labels.Extra)
	}
}

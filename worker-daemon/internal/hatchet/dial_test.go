package hatchet

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

type plaintextHatchetServer struct {
	dispatcher.UnimplementedDispatcherServer
	v1.UnimplementedAdminServiceServer

	mu            sync.Mutex
	authHeaders   []string
	workerIDs     []string
	deployEnvs    []string
	authorities   []string
	registeredWFs []string
}

func (s *plaintextHatchetServer) captureMetadata(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if vals := md.Get("authorization"); len(vals) > 0 {
		s.authHeaders = append(s.authHeaders, vals[0])
	}
	if vals := md.Get(IdentityHeaderKey); len(vals) > 0 {
		s.workerIDs = append(s.workerIDs, vals[0])
	}
	if vals := md.Get(DeployEnvHeaderKey); len(vals) > 0 {
		s.deployEnvs = append(s.deployEnvs, vals[0])
	}
	if vals := md.Get(":authority"); len(vals) > 0 {
		s.authorities = append(s.authorities, vals[0])
	}
}

func (s *plaintextHatchetServer) Register(ctx context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	s.captureMetadata(ctx)
	return &dispatcher.WorkerRegisterResponse{
		TenantId:   "tenant-vm",
		WorkerId:   "w-" + req.GetWorkerName(),
		WorkerName: req.GetWorkerName(),
	}, nil
}

func (s *plaintextHatchetServer) PutWorkflow(ctx context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	s.captureMetadata(ctx)
	s.mu.Lock()
	s.registeredWFs = append(s.registeredWFs, req.GetName())
	s.mu.Unlock()
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + req.GetName()}, nil
}

func writeTestTokenFile(t *testing.T, tok string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "hatchet-api-token")
	if err := os.WriteFile(path, []byte(tok+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBearerCredentialsRequireTransportSecurityDefault(t *testing.T) {
	tokFile := writeTestTokenFile(t, "secret-hatchet-token")

	defaultCreds := BearerCredentials{TokenFile: tokFile, WorkerID: "steward-worker", DeployEnv: "dev"}
	if !defaultCreds.RequireTransportSecurity() {
		t.Fatal("zero-value BearerCredentials.AllowInsecure must require transport security by default")
	}
	if _, err := grpc.NewClient(
		"127.0.0.1:7070",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(defaultCreds),
	); err == nil {
		t.Fatal("grpc.NewClient must reject insecure transport when BearerCredentials requires transport security")
	}

	insecureCreds := BearerCredentials{
		TokenFile:     tokFile,
		WorkerID:      "steward-worker",
		DeployEnv:     "dev",
		AllowInsecure: true,
	}
	if insecureCreds.RequireTransportSecurity() {
		t.Fatal("BearerCredentials with AllowInsecure=true must report RequireTransportSecurity() == false")
	}
}

func TestAllowedPlaintextHatchetHost(t *testing.T) {
	cases := []struct {
		host string
		want bool
	}{
		{host: "hatchet-engine.homelab.svc", want: true},
		{host: "hatchet-engine.homelab.svc.", want: true},
		{host: "HATCHET-ENGINE.HOMELAB.SVC", want: true},
		{host: "hatchet-engine.homelab.svc.cluster.local", want: true},
		{host: "localhost", want: true},
		{host: "hatchet.localhost", want: true},
		{host: "127.0.0.1", want: true},
		{host: "127.0.0.2", want: true},
		{host: "::1", want: true},
		{host: "", want: false},
		{host: "svc", want: false},
		{host: ".svc", want: false},
		{host: "..svc", want: false},
		{host: "foo..svc", want: false},
		{host: ".svc.cluster.local", want: false},
		{host: ".localhost", want: false},
		{host: "hatchet-engine", want: false},
		{host: "hatchet.example.com", want: false},
		{host: "evil.svc.attacker.com", want: false},
		{host: "10.0.0.5", want: false},
		{host: "192.168.1.10", want: false},
	}
	for _, tc := range cases {
		if got := isAllowedPlaintextHatchetHost(tc.host); got != tc.want {
			t.Errorf("isAllowedPlaintextHatchetHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}

func TestDialOptionsClusterInternalH2CAndHTTPSPolicy(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	hatchetSrv := &plaintextHatchetServer{}
	dispatcher.RegisterDispatcherServer(srv, hatchetSrv)
	v1.RegisterAdminServiceServer(srv, hatchetSrv)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	tokFile := writeTestTokenFile(t, "vm-hatchet-token")

	t.Run("cluster-internal http://hatchet-engine.homelab.svc:7070 dials plaintext h2c", func(t *testing.T) {
		cfg := config.Config{
			WorkerID:  "steward-worker-dev",
			DeployEnv: "dev",
			ControlPlane: config.ControlPlane{
				TLS: config.TLS{ServerName: "pomerium.external.example"},
			},
			Hatchet: &config.Hatchet{
				URL:       "http://hatchet-engine.homelab.svc:7070",
				TokenFile: tokFile,
			},
		}
		opts, err := dialOptions(cfg, &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "pomerium.external.example"})
		if err != nil {
			t.Fatalf("dialOptions failed: %v", err)
		}

		// Verify grpc.NewClient accepts the target directly without dial options override.
		directConn, err := grpc.NewClient(target(cfg.Hatchet.URL), opts...)
		if err != nil {
			t.Fatalf("grpc.NewClient failed for %s: %v", cfg.Hatchet.URL, err)
		}
		if err := directConn.Close(); err != nil {
			t.Fatalf("close directConn: %v", err)
		}

		// Verify end-to-end h2c RPC delivery and headers over the test listener.
		loopbackDialer := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", lis.Addr().String())
		})
		conn, err := grpc.NewClient(
			"passthrough:///"+target(cfg.Hatchet.URL),
			append(opts, loopbackDialer)...,
		)
		if err != nil {
			t.Fatalf("grpc.NewClient(passthrough) failed: %v", err)
		}
		defer func() { _ = conn.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		admin := v1.NewAdminServiceClient(conn)
		if _, err := admin.PutWorkflow(ctx, &v1.CreateWorkflowVersionRequest{Name: "ops-triage"}); err != nil {
			t.Fatalf("PutWorkflow over plaintext h2c failed: %v", err)
		}
		disp := dispatcher.NewDispatcherClient(conn)
		resp, err := disp.Register(ctx, &dispatcher.WorkerRegisterRequest{WorkerName: cfg.WorkerID})
		if err != nil {
			t.Fatalf("Dispatcher.Register over plaintext h2c failed: %v", err)
		}
		if resp.GetWorkerId() != "w-steward-worker-dev" {
			t.Fatalf("unexpected worker id: %q", resp.GetWorkerId())
		}

		hatchetSrv.mu.Lock()
		defer hatchetSrv.mu.Unlock()
		if len(hatchetSrv.authHeaders) != 2 || hatchetSrv.authHeaders[0] != "Bearer vm-hatchet-token" {
			t.Fatalf("unexpected authorization headers: %v", hatchetSrv.authHeaders)
		}
		if len(hatchetSrv.workerIDs) != 2 || hatchetSrv.workerIDs[0] != "steward-worker-dev" {
			t.Fatalf("unexpected worker id headers: %v", hatchetSrv.workerIDs)
		}
		if len(hatchetSrv.deployEnvs) != 2 || hatchetSrv.deployEnvs[0] != "dev" {
			t.Fatalf("unexpected deploy_env headers: %v", hatchetSrv.deployEnvs)
		}
		if len(hatchetSrv.authorities) == 0 || hatchetSrv.authorities[0] != "hatchet-engine.homelab.svc:7070" {
			t.Fatalf("expected authority hatchet-engine.homelab.svc:7070, got %v", hatchetSrv.authorities)
		}
	})

	t.Run("cluster-internal fqdn http://hatchet-engine.homelab.svc.cluster.local:7070 dials plaintext", func(t *testing.T) {
		cfg := config.Config{
			WorkerID:  "steward-worker-dev",
			DeployEnv: "dev",
			Hatchet: &config.Hatchet{
				URL:       "http://hatchet-engine.homelab.svc.cluster.local:7070",
				TokenFile: tokFile,
			},
		}
		opts, err := dialOptions(cfg, nil)
		if err != nil {
			t.Fatalf("dialOptions failed: %v", err)
		}
		conn, err := grpc.NewClient(target(cfg.Hatchet.URL), opts...)
		if err != nil {
			t.Fatalf("grpc.NewClient failed: %v", err)
		}
		if err := conn.Close(); err != nil {
			t.Fatalf("close conn: %v", err)
		}
	})

	t.Run("loopback Worker.Connect dials plaintext tcp without DialOptions override", func(t *testing.T) {
		for _, urlStr := range []string{
			"http://" + lis.Addr().String(),
			"http://localhost:" + strings.Split(lis.Addr().String(), ":")[1],
		} {
			cfg := config.Config{
				WorkerID:  "steward-worker-loopback",
				DeployEnv: "dev",
				Hatchet: &config.Hatchet{
					URL:       urlStr,
					TokenFile: tokFile,
				},
			}
			w, err := NewWorker(Options{
				Config:   cfg,
				Registry: mustRegistry(t, countingSteps(&map[string]int{})...),
				Probe:    staticProbe{snap},
				Log:      discardLogger(),
			})
			if err != nil {
				t.Fatalf("NewWorker(%s): %v", urlStr, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := w.Connect(ctx); err != nil {
				cancel()
				t.Fatalf("Worker.Connect(%s): %v", urlStr, err)
			}
			admin, err := w.Services().AdminService()
			if err != nil {
				cancel()
				_ = w.Conn().Close()
				t.Fatalf("AdminService(%s): %v", urlStr, err)
			}
			if _, err := admin.PutWorkflow(ctx, &v1.CreateWorkflowVersionRequest{Name: "loopback-wf"}); err != nil {
				cancel()
				_ = w.Conn().Close()
				t.Fatalf("PutWorkflow(%s): %v", urlStr, err)
			}
			cancel()
			_ = w.Conn().Close()
		}
	})

	t.Run("external http:// endpoints keep RequireTransportSecurity true and fail closed", func(t *testing.T) {
		for _, rawURL := range []string{
			"http://hatchet.example.com:7070",
			"http://evil.svc.attacker.com:7070",
			"http://10.0.0.5:7070",
			"http://foo..svc:7070",
		} {
			cfg := config.Config{
				WorkerID:  "steward-worker-dev",
				DeployEnv: "dev",
				Hatchet: &config.Hatchet{
					URL:       rawURL,
					TokenFile: tokFile,
				},
			}
			opts, err := dialOptions(cfg, nil)
			if err != nil {
				t.Fatalf("dialOptions(%s) unexpected error: %v", rawURL, err)
			}
			if _, err := grpc.NewClient(target(rawURL), opts...); err == nil {
				t.Fatalf("expected grpc.NewClient(%s) to fail closed when external URL uses plaintext http://", rawURL)
			} else if !strings.Contains(err.Error(), "transport level security") {
				t.Fatalf("expected transport security error for %s, got: %v", rawURL, err)
			}
		}
	})

	t.Run("https:// endpoints always require TLS even for .svc or loopback hosts", func(t *testing.T) {
		for _, rawURL := range []string{
			"https://hatchet-engine.homelab.svc:7070",
			"https://hatchet.example.com:7077",
			"https://" + lis.Addr().String(),
		} {
			cfg := config.Config{
				WorkerID:  "steward-worker-prod",
				DeployEnv: "prod",
				Hatchet: &config.Hatchet{
					URL:       rawURL,
					TokenFile: tokFile,
				},
			}
			opts, err := dialOptions(cfg, nil)
			if err != nil {
				t.Fatalf("dialOptions(%s) failed: %v", rawURL, err)
			}
			// Verify the https:// options themselves construct a valid TLS client.
			tlsConn, err := grpc.NewClient(target(rawURL), opts...)
			if err != nil {
				t.Fatalf("grpc.NewClient(%s) failed: %v", rawURL, err)
			}
			if err := tlsConn.Close(); err != nil {
				t.Fatalf("close tlsConn(%s): %v", rawURL, err)
			}
			// Even if transport were overridden to insecure, BearerCredentials for https://
			// must still require transport security and fail closed.
			if _, err := grpc.NewClient(
				target(rawURL),
				append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))...,
			); err == nil {
				t.Fatalf("expected https:// %s BearerCredentials to reject insecure transport", rawURL)
			} else if !strings.Contains(err.Error(), "transport level security") {
				t.Fatalf("expected transport security error for %s, got: %v", rawURL, err)
			}
		}

		// Dialing a plaintext listener using https:// dialOptions must fail TLS handshake.
		cfg := config.Config{
			WorkerID:  "steward-worker-prod",
			DeployEnv: "prod",
			Hatchet: &config.Hatchet{
				URL:       "https://" + lis.Addr().String(),
				TokenFile: tokFile,
			},
		}
		opts, err := dialOptions(cfg, nil)
		if err != nil {
			t.Fatalf("dialOptions failed: %v", err)
		}
		conn, err := grpc.NewClient(target(cfg.Hatchet.URL), opts...)
		if err != nil {
			t.Fatalf("grpc.NewClient failed: %v", err)
		}
		defer func() { _ = conn.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := dispatcher.NewDispatcherClient(conn).Register(ctx, &dispatcher.WorkerRegisterRequest{WorkerName: cfg.WorkerID}); err == nil {
			t.Fatal("https:// dial against plaintext server must fail TLS handshake")
		}
	})
}

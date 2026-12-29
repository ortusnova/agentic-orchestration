package apihttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type stubWorkerLister struct {
	workers []ports.WorkerInfo
}

func (s *stubWorkerLister) ListWorkers(_ context.Context) ([]ports.WorkerInfo, error) {
	return s.workers, nil
}

func TestWorkspaceCapabilitiesAndTier2LocalCoWPlacement(t *testing.T) {
	t.Parallel()

	// 1. LeasePlacement emits required local_cow + local_cow_host + smolvm + nested labels.
	p := LeasePlacement{
		DeployEnv:    "dev",
		LocalCoWHost: "workstation-01",
	}
	labels := p.DesiredWorkerLabels()
	for k, want := range map[string]string{
		"deploy_env":         "dev",
		"pressure_gate_open": "true",
		"nested":             "true",
		"backend":            LeaseBackendSmolvm,
		"local_cow":          "true",
		"local_cow_host":     "workstation-01",
	} {
		lbl, ok := labels[k]
		if !ok || !lbl.Required || lbl.StrValue == nil || *lbl.StrValue != want {
			t.Fatalf("label %q = %+v, want required=%q", k, lbl, want)
		}
	}

	// 2. GET /api/v1/workspaces/capabilities advertises configured server limits
	//    and reports tier2_available=true strictly for matching online host_id.
	st, err := store.Open(t.Context(), store.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a")

	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatal(err)
	}
	fp, err := filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy:        filespolicy.PolicyConfig{SessionProfiles: filespolicy.DefaultSessionProfiles()},
		Catalog:       cat,
		SigningSecret: "test-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	hatchetCap := &captureHatchetLeaseClient{LocalHatchetLeaseClient: NewLocalHatchetLeaseClient()}
	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:         st,
		FilesPolicy:   fp,
		Catalog:       cat,
		Hatchet:       hatchetCap,
		SnapshotStore: newMemWorkspaceSnapshotStore(),
		DeployEnv:     "dev",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"192.0.2.0/24", "127.0.0.1"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ao-operators"},
		},
		SystemStore: st,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.System(t.Context(), func(sys store.SystemRepos) error {
		_, uerr := sys.Tenants.UpsertMembership(t.Context(), domain.TenantMembership{
			TenantID: "tenant-a",
			Issuer:   ProxyIssuer,
			Subject:  "alice",
			Roles:    []domain.Role{domain.RoleOperator},
		})
		return uerr
	}); err != nil {
		t.Fatal(err)
	}

	lister := &stubWorkerLister{
		workers: []ports.WorkerInfo{
			{
				ID:     "w-remote",
				Name:   "k8s-worker",
				Status: "ACTIVE",
				Labels: []string{"deploy_env=dev", "backend=k8s-sandbox", "pressure_gate_open=true"},
			},
			{
				ID:     "w-local",
				Name:   "ws-smolvm-1",
				Status: "ACTIVE",
				Labels: []string{
					"deploy_env=dev",
					"worker_id=ws-smolvm-1",
					"backend=smolvm",
					"nested=true",
					"pressure_gate_open=true",
					"local_cow=true",
					"local_cow_host=workstation-01",
				},
			},
		},
	}

	mux := http.NewServeMux()
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager:                      mgr,
		FilesPolicy:                  fp,
		SnapshotStore:                newMemWorkspaceSnapshotStore(),
		MaxSnapshotBytes:             250 << 20,
		MaxSnapshotUncompressedBytes: 900 << 20,
		DeployEnv:                    "dev",
		WorkerLister:                 lister,
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/capabilities?host_id=workstation-01", http.NoBody)
	req.RemoteAddr = "192.0.2.10:1234"
	req.Header.Set("X-authentik-username", "alice")
	req.Header.Set("X-authentik-uid", "alice")
	req.Header.Set("X-authentik-groups", "ao-operators")
	req.Header.Set("X-Tenant-ID", "tenant-a")
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET capabilities status=%d body=%s", rr.Code, rr.Body.String())
	}
	var caps WorkspaceCapabilities
	if err := json.Unmarshal(rr.Body.Bytes(), &caps); err != nil {
		t.Fatal(err)
	}
	if caps.Tier1MaxCompressedBytes != 250<<20 || caps.Tier1MaxUncompressedBytes != 900<<20 {
		t.Fatalf("unexpected server limits: %+v", caps)
	}
	if !caps.Tier2Available || caps.Tier2WorkerID != "ws-smolvm-1" {
		t.Fatalf("expected tier2_available=true worker=ws-smolvm-1, got %+v", caps)
	}

	// Non-matching host_id reports tier2_available=false.
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/capabilities?host_id=other-host", http.NoBody)
	req2.RemoteAddr = "192.0.2.10:1234"
	req2.Header.Set("X-authentik-username", "alice")
	req2.Header.Set("X-authentik-uid", "alice")
	req2.Header.Set("X-authentik-groups", "ao-operators")
	req2.Header.Set("X-Tenant-ID", "tenant-a")
	rr2 := httptest.NewRecorder()
	mux.ServeHTTP(rr2, req2)
	if rr2.Code != http.StatusOK {
		t.Fatalf("GET capabilities(other-host) status=%d", rr2.Code)
	}
	var caps2 WorkspaceCapabilities
	if err := json.Unmarshal(rr2.Body.Bytes(), &caps2); err != nil {
		t.Fatal(err)
	}
	if caps2.Tier2Available {
		t.Fatalf("expected tier2_available=false for other-host, got %+v", caps2)
	}

	// 3. CreateSession with local:// fails closed when local_cow_host is omitted,
	//    and succeeds under profile=nested when local_cow_host is provided.
	principal := authtest.NewOperator("tenant-a", "alice")
	nestedTrue := true
	if _, err := mgr.Create(t.Context(), principal, CreateSessionRequest{
		Profile:      "nested",
		WorkspaceURI: "local:///srv/projects/bigrepo",
		Nested:       &nestedTrue,
	}); err == nil {
		t.Fatal("expected local:// CreateSession without local_cow_host to fail closed")
	}

	created, err := mgr.Create(t.Context(), principal, CreateSessionRequest{
		Profile:      "nested",
		WorkspaceURI: "local:///srv/projects/bigrepo",
		LocalCoWHost: "workstation-01",
		Nested:       &nestedTrue,
	})
	if err != nil {
		t.Fatalf("expected local:// CreateSession with local_cow_host to succeed, got: %v", err)
	}
	if !created.Session.Nested || created.Session.Backend != LeaseBackendSmolvm || created.Session.WorkspaceURI != "local:///srv/projects/bigrepo" {
		t.Fatalf("unexpected created Tier 2 session: %+v", created.Session)
	}
	if hatchetCap.lastSpec.Placement.LocalCoWHost != "workstation-01" {
		t.Fatalf("expected hatchet lease placement local_cow_host=workstation-01, got %+v", hatchetCap.lastSpec.Placement)
	}
}

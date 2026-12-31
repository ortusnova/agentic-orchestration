package hatchet

import (
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

func TestBuildCapabilityLabelsEmitsLocalCoWLabels(t *testing.T) {
	t.Parallel()

	cfg := config.Config{
		DeployEnv: "dev",
		WorkerID:  "workstation-1",
		Backend:   config.BackendSmolvm,
		LocalCoW: &config.LocalCoW{
			AllowedRoots: []string{"/srv/projects"},
			HostID:       "workstation-01",
		},
	}
	lbl := BuildCapabilityLabels(cfg, hostinfo.Snapshot{OS: "linux", Arch: "amd64", KVM: true, Nested: true})
	if !lbl.LocalCoW || lbl.LocalCoWHost != "workstation-01" {
		t.Fatalf("expected LocalCoW=true host=workstation-01, got %+v", lbl)
	}
	m := lbl.Map()
	if m["local_cow"] != "true" || m["local_cow_host"] != "workstation-01" {
		t.Fatalf("unexpected label map: local_cow=%v local_cow_host=%v", m["local_cow"], m["local_cow_host"])
	}
}

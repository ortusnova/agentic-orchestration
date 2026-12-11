package machine_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

func TestSmolvmCreateArgsRepoMountsAndTraversalRejection(t *testing.T) {
	base := machine.Spec{
		Name:  "job-multi-1",
		Pack:  "/packs/agent.smolmachine",
		Share: "/tmp/share",
	}

	// Host-staged read-only sibling repo emits -v host:guest:ro.
	s1 := base
	s1.RepoMounts = []machine.RepoMount{
		{
			Name:      "homelab",
			Repo:      "ortusnova/homelab",
			RelPath:   ".repos/homelab",
			GuestPath: "/workspace/.repos/homelab",
			HostPath:  "/tmp/repos/homelab",
			ReadOnly:  true,
		},
	}
	args, err := machine.CreateArgs(s1)
	if err != nil {
		t.Fatalf("CreateArgs with RO host RepoMount: %v", err)
	}
	if !slices.Contains(args, "/tmp/repos/homelab:/workspace/.repos/homelab:ro") {
		t.Fatalf("args = %v, want RO virtiofs mount for sibling repo", args)
	}

	// Host-staged RepoMount with RelPath only (empty GuestPath) resolves to /workspace/<RelPath>.
	sRel := base
	sRel.RepoMounts = []machine.RepoMount{
		{
			Name:     "homelab",
			Repo:     "ortusnova/homelab",
			RelPath:  ".repos/homelab",
			HostPath: "/tmp/repos/homelab",
			ReadOnly: true,
		},
	}
	argsRel, err := machine.CreateArgs(sRel)
	if err != nil {
		t.Fatalf("CreateArgs with RelPath-only host RepoMount: %v", err)
	}
	if !slices.Contains(argsRel, "/tmp/repos/homelab:/workspace/.repos/homelab:ro") {
		t.Fatalf("argsRel = %v, want RO virtiofs mount derived from RelPath", argsRel)
	}

	// Guest-seeded sibling repo (HostPath empty) validates without emitting broken -v flag.
	s2 := base
	s2.RepoMounts = []machine.RepoMount{
		{
			Name:      "homelab",
			Repo:      "ortusnova/homelab",
			RelPath:   ".repos/homelab",
			GuestPath: "/workspace/.repos/homelab",
			ReadOnly:  true,
		},
	}
	args2, err := machine.CreateArgs(s2)
	if err != nil {
		t.Fatalf("CreateArgs with guest-seeded RepoMount: %v", err)
	}
	for _, a := range args2 {
		if strings.Contains(a, ":/workspace/.repos/homelab") {
			t.Fatalf("unexpected empty-host -v mount in args: %v", args2)
		}
	}

	// Invalid/traversal mounts are rejected before smolvm machine create runs.
	badMounts := []machine.RepoMount{
		{GuestPath: "/workspace/../etc", RelPath: "../etc", ReadOnly: true},
		{GuestPath: "/etc/passwd", ReadOnly: true},
		{GuestPath: "/workspace/.git/hooks", RelPath: ".git/hooks", ReadOnly: true},
		{GuestPath: "/workspace/.sortie/x", RelPath: ".sortie/x", ReadOnly: true},
		{GuestPath: "/workspace/.repos/a:ro", HostPath: "/tmp/a", ReadOnly: true},
	}
	for _, bm := range badMounts {
		bad := base
		bad.RepoMounts = []machine.RepoMount{bm}
		if _, err := machine.CreateArgs(bad); err == nil {
			t.Errorf("CreateArgs accepted invalid RepoMount %+v", bm)
		}
	}
}

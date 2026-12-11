package protocol_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestResolveRepositoriesValidAndBackwardCompatible(t *testing.T) {
	// Empty/omitted repositories preserves 100% backward compatibility.
	if res, err := protocol.ResolveRepositories(nil); err != nil || len(res) != 0 {
		t.Fatalf("ResolveRepositories(nil) = (%v, %v), want nil, nil", res, err)
	}
	var run protocol.Run
	if err := json.Unmarshal([]byte(`{"backend":"smolvm","image":"img","command":"agent"}`), &run); err != nil {
		t.Fatalf("legacy Run unmarshal: %v", err)
	}
	if len(run.Repositories) != 0 {
		t.Fatalf("legacy Run.Repositories = %+v, want empty", run.Repositories)
	}

	// Primary + sibling with default mount and env binding hints.
	repos := []protocol.RunRepository{
		{
			Repo:   "ortusnova/homelab-estate",
			Ref:    "main",
			Access: protocol.RepoAccessWrite,
			Mount:  "/workspace",
		},
		{
			Repo:   "ortusnova/homelab",
			Ref:    "main",
			Access: protocol.RepoAccessRead,
			Env:    "HOMELAB_DIR",
			EnvBindings: map[string]string{
				"FLEET_BASELINE_DIR": "lib/fleet-baseline",
			},
		},
		{
			Repo:   "ortusnova/shared-tools",
			Access: protocol.RepoAccessRead,
			Mount:  "deps/shared-tools",
		},
	}
	resolved, err := protocol.ResolveRepositories(repos)
	if err != nil {
		t.Fatalf("ResolveRepositories: %v", err)
	}
	if len(resolved) != 3 {
		t.Fatalf("len(resolved) = %d, want 3", len(resolved))
	}
	if !resolved[0].IsPrimary || resolved[0].GuestPath != "/workspace" || resolved[0].RelMount != "" {
		t.Errorf("resolved[0] = %+v, want primary /workspace", resolved[0])
	}
	if resolved[1].IsPrimary || resolved[1].RelMount != ".repos/homelab" || resolved[1].GuestPath != "/workspace/.repos/homelab" {
		t.Errorf("resolved[1] = %+v, want sibling .repos/homelab", resolved[1])
	}
	if got := resolved[1].ResolvedEnv["HOMELAB_DIR"]; got != "/workspace/.repos/homelab" {
		t.Errorf("HOMELAB_DIR = %q, want /workspace/.repos/homelab", got)
	}
	if got := resolved[1].ResolvedEnv["FLEET_BASELINE_DIR"]; got != "/workspace/.repos/homelab/lib/fleet-baseline" {
		t.Errorf("FLEET_BASELINE_DIR = %q, want /workspace/.repos/homelab/lib/fleet-baseline", got)
	}
	if resolved[2].RelMount != "deps/shared-tools" || resolved[2].GuestPath != "/workspace/deps/shared-tools" {
		t.Errorf("resolved[2] = %+v, want deps/shared-tools", resolved[2])
	}

	// Absolute mount strictly inside /workspace normalizes cleanly.
	absResolved, err := protocol.ResolveRepositories([]protocol.RunRepository{{
		Repo:   "ortusnova/homelab",
		Access: protocol.RepoAccessRead,
		Mount:  "/workspace/.repos/homelab",
	}})
	if err != nil {
		t.Fatalf("absolute /workspace mount: %v", err)
	}
	if absResolved[0].RelMount != ".repos/homelab" || absResolved[0].GuestPath != "/workspace/.repos/homelab" {
		t.Errorf("absResolved[0] = %+v", absResolved[0])
	}
}

func TestResolveRepositoriesRejectsTraversalAndInvalidSpecs(t *testing.T) {
	cases := map[string][]protocol.RunRepository{
		"parent traversal": {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "../escape"}},
		"nested traversal": {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: ".repos/../../etc"}},
		"abs traversal":    {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "/workspace/../etc"}},
		"abs outside":      {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "/etc/passwd"}},
		"abs prefix trick": {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "/workspace2/homelab"}},
		"reserved .git":    {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: ".git/hooks"}},
		"reserved .sortie": {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: ".sortie/sub"}},
		"colon in mount":   {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: ".repos/a:ro"}},
		"backslash mount":  {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: `.repos\..\etc`}},
		"invalid access":   {{Repo: "ortusnova/homelab", Access: "admin"}},
		"missing access":   {{Repo: "ortusnova/homelab"}},
		"invalid repo":     {{Repo: "../evil", Access: protocol.RepoAccessRead}},
		"invalid ref":      {{Repo: "ortusnova/homelab", Ref: "--upload-pack=evil", Access: protocol.RepoAccessRead}},
		"reserved env":     {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Env: "LD_PRELOAD"}},
		"env subpath esc":  {{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, EnvBindings: map[string]string{"HOMELAB_DIR": "../../etc"}}},
		"duplicate mounts": {
			{Repo: "ortusnova/a", Access: protocol.RepoAccessRead, Mount: ".repos/shared"},
			{Repo: "ortusnova/b", Access: protocol.RepoAccessRead, Mount: ".repos/shared"},
		},
		"overlapping mounts": {
			{Repo: "ortusnova/a", Access: protocol.RepoAccessRead, Mount: ".repos/parent"},
			{Repo: "ortusnova/b", Access: protocol.RepoAccessRead, Mount: ".repos/parent/child"},
		},
		"two primaries": {
			{Repo: "ortusnova/a", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
			{Repo: "ortusnova/b", Access: protocol.RepoAccessWrite, Mount: "."},
		},
		"conflicting env binding": {
			{Repo: "ortusnova/a", Access: protocol.RepoAccessRead, Env: "HOMELAB_DIR"},
			{Repo: "ortusnova/b", Access: protocol.RepoAccessRead, Env: "HOMELAB_DIR"},
		},
		"duplicate repo case-insensitive": {
			{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: ".repos/homelab"},
			{Repo: "OrtusNova/HomeLab", Access: protocol.RepoAccessWrite, Mount: ".repos/homelab-rw"},
		},
	}
	for name, repos := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := protocol.ResolveRepositories(repos); err == nil {
				t.Fatalf("%s: expected validation error, got nil", name)
			}
		})
	}
}

func TestRepoSeedPath(t *testing.T) {
	got := protocol.RepoSeedPath("ONS-42", 2, "ortusnova/homelab")
	want := "/jobs/ONS-42/attempts/2/repos/ortusnova/homelab/seed"
	if got != want {
		t.Fatalf("RepoSeedPath = %q, want %q", got, want)
	}
	if strings.Contains(got, "%2F") {
		t.Fatalf("RepoSeedPath must not percent-encode slash: %q", got)
	}
}

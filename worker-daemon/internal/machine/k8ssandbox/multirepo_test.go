package k8ssandbox

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

func TestK8sSandboxMultiRepoMountsPreservePodSecurityRestrictedAndTeardown(t *testing.T) {
	fk := newFakeK8sServer(t, "multi-sa-token")
	b, err := New(Options{
		ClientConfig: fk.clientConfig("sandboxes"),
		Namespace:    "sandboxes",
		Image:        "ghcr.io/ortusnova/agent:v1",
		WorkerID:     "k8s-multi-w1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	shareDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(shareDir, "seed.bundle"), []byte("primary-seed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(shareDir, "repo-0.bundle"), []byte("sibling-seed"), 0o600); err != nil {
		t.Fatal(err)
	}

	spec := machine.Spec{
		Name:   "job-multi-k8s",
		Pack:   "ghcr.io/ortusnova/agent:v1",
		Share:  shareDir,
		Labels: map[string]string{machine.LabelJob: "ONS-MULTI", machine.LabelWorker: "k8s-multi-w1"},
		RepoMounts: []machine.RepoMount{
			{
				Name:      "homelab",
				Repo:      "ortusnova/homelab",
				RelPath:   ".repos/homelab",
				GuestPath: "/workspace/.repos/homelab",
				ReadOnly:  true,
			},
		},
	}

	m, err := b.Create(context.Background(), spec)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	fk.mu.Lock()
	var created *Sandbox
	for _, sb := range fk.sandboxes {
		created = sb
	}
	fk.mu.Unlock()
	if created == nil {
		t.Fatal("expected Sandbox to be created")
	}

	// PodSecurity: restricted MUST remain strictly enforced.
	if err := ValidateSandboxSecurity(created); err != nil {
		t.Fatalf("ValidateSandboxSecurity failed: %v", err)
	}
	pod := created.Spec.PodTemplate.Spec
	if len(pod.Containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(pod.Containers))
	}
	// Verify emptyDir volume and volumeMount for /workspace/.repos/homelab (no hostPath, no env secrets).
	var foundVol, foundMount bool
	for _, v := range pod.Volumes {
		if v.Name == "repo-0" && v.EmptyDir != nil {
			foundVol = true
		}
	}
	for _, vm := range pod.Containers[0].VolumeMounts {
		if vm.Name == "repo-0" && vm.MountPath == "/workspace/.repos/homelab" {
			foundMount = true
		}
	}
	if !foundVol || !foundMount {
		t.Fatalf("expected repo-0 emptyDir volume and /workspace/.repos/homelab mount; volumes=%+v mounts=%+v", pod.Volumes, pod.Containers[0].VolumeMounts)
	}
	if len(pod.Containers[0].Env) != 0 {
		t.Fatalf("pod container env must not contain injected credentials, got %+v", pod.Containers[0].Env)
	}

	// Both seed.bundle and repo-0.bundle must have been synced to /run/worker inside the pod.
	for name, want := range map[string]string{"seed.bundle": "primary-seed", "repo-0.bundle": "sibling-seed"} {
		got, err := os.ReadFile(filepath.Join(fk.podRoot, "run", "worker", name))
		if err != nil || string(got) != want {
			t.Fatalf("pod /run/worker/%s = (%q, %v), want %q", name, string(got), err, want)
		}
	}

	// Clean teardown deletes the Sandbox cleanly.
	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	fk.mu.Lock()
	remaining := len(fk.sandboxes)
	fk.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("remaining sandboxes = %d, want 0", remaining)
	}
}

func TestK8sSandboxRejectsTraversalRepoMountBeforeAPICall(t *testing.T) {
	fk := newFakeK8sServer(t, "multi-sa-token")
	b, err := New(Options{
		ClientConfig: fk.clientConfig("sandboxes"),
		Namespace:    "sandboxes",
		Image:        "ghcr.io/ortusnova/agent:v1",
		Template:     "gvisor-template",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []machine.RepoMount{
		{GuestPath: "/workspace/../etc", RelPath: "../etc", ReadOnly: true},
		{GuestPath: "/etc/passwd", ReadOnly: true},
		{GuestPath: "/workspace/.repos/../../escape", RelPath: ".repos/../../escape", ReadOnly: true},
		{GuestPath: "/workspace/.git/hooks", RelPath: ".git/hooks", ReadOnly: true},
		{GuestPath: "/workspace/.sortie/x", RelPath: ".sortie/x", ReadOnly: true},
	}
	for _, rm := range cases {
		_, err := b.Create(context.Background(), machine.Spec{
			Name:       "job-bad-mount",
			Pack:       "ghcr.io/ortusnova/agent:v1",
			RepoMounts: []machine.RepoMount{rm},
		})
		if err == nil {
			t.Fatalf("Create accepted invalid RepoMount %+v", rm)
		}
	}
	fk.mu.Lock()
	sbCount := len(fk.sandboxes)
	claimCount := len(fk.claims)
	fk.mu.Unlock()
	if sbCount != 0 || claimCount != 0 {
		t.Fatalf("invalid mounts must not create K8s objects: sandboxes=%d claims=%d", sbCount, claimCount)
	}
}

func TestK8sSandboxClaimTeardownDeletesClaimAndSandbox(t *testing.T) {
	fk := newFakeK8sServer(t, "claim-sa-token")
	fk.mu.Lock()
	fk.warmPools["sandboxes/gvisor-restricted-pool"] = &SandboxWarmPool{
		APIVersion: ExtensionsGroupVersion,
		Kind:       "SandboxWarmPool",
		Metadata:   ObjectMeta{Name: "gvisor-restricted-pool", Namespace: "sandboxes"},
		Spec:       SandboxWarmPoolSpec{SandboxTemplateRef: SandboxTemplateRef{Name: "gvisor-restricted"}},
	}
	fk.mu.Unlock()
	b, err := New(Options{
		ClientConfig: fk.clientConfig("sandboxes"),
		Namespace:    "sandboxes",
		Template:     "gvisor-restricted",
		WorkerID:     "k8s-claim-w1",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	m, err := b.Create(context.Background(), machine.Spec{
		Name:   "job-claim-multi",
		Labels: map[string]string{machine.LabelJob: "ONS-CLAIM"},
		RepoMounts: []machine.RepoMount{
			{Name: "homelab", Repo: "ortusnova/homelab", RelPath: ".repos/homelab", GuestPath: "/workspace/.repos/homelab", ReadOnly: true},
		},
	})
	if err != nil {
		t.Fatalf("Create via claim: %v", err)
	}

	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	fk.mu.Lock()
	claimsLeft := len(fk.claims)
	sbsLeft := len(fk.sandboxes)
	deletes := slices.Clone(fk.deleteCalls)
	fk.mu.Unlock()
	if claimsLeft != 0 || sbsLeft != 0 {
		t.Fatalf("expected all claims and sandboxes deleted, got claims=%d sandboxes=%d", claimsLeft, sbsLeft)
	}
	var sawClaimDelete, sawSandboxDelete bool
	for _, d := range deletes {
		if strings.HasPrefix(d, "claim/") {
			sawClaimDelete = true
		}
		if strings.HasPrefix(d, "sandbox/") {
			sawSandboxDelete = true
		}
	}
	if !sawClaimDelete || !sawSandboxDelete {
		t.Fatalf("expected both claim and sandbox delete calls, got %v", deletes)
	}
}

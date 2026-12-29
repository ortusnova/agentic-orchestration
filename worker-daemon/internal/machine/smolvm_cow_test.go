package machine

import (
	"strings"
	"testing"
)

func TestSmolvmCreateArgsCopyOnWriteMount(t *testing.T) {
	t.Parallel()

	args, err := CreateArgs(Spec{
		Name: "wd-cow-1",
		Pack: "/packs/agent.smolmachine",
		User: "builder",
		Mounts: []Mount{
			{Host: "/home/dev/monorepo", Guest: "/workspace", CopyOnWrite: true},
			{Host: "/home/dev/docs", Guest: "/docs", ReadOnly: true, CopyOnWrite: true},
		},
	})
	if err != nil {
		t.Fatalf("CreateArgs: %v", err)
	}
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "-v /home/dev/monorepo:/mnt/ao-cow-lower-0:ro") {
		t.Fatalf("expected RO virtiofs lowerdir mount for CoW workspace, got: %s", joined)
	}
	if !strings.Contains(joined, "mount -t overlay overlay -o lowerdir=/mnt/ao-cow-lower-0,upperdir=/tmp/ao-cow-upper-0,workdir=/tmp/ao-cow-work-0 /workspace && chown builder /workspace") {
		t.Fatalf("expected guest overlayfs --init command, got: %s", joined)
	}
	// ReadOnly=true ignores CopyOnWrite and keeps direct :ro bind mount.
	if !strings.Contains(joined, "-v /home/dev/docs:/docs:ro") {
		t.Fatalf("expected ReadOnly mount to stay direct :ro, got: %s", joined)
	}

	// Unsafe guest path with shell metacharacters or traversal MUST fail closed.
	for _, bad := range []string{"/", "/workspace;rm -rf /", "/workspace/../etc", "relative/path"} {
		if _, err := CreateArgs(Spec{
			Name:   "wd-cow-bad",
			Pack:   "/packs/agent.smolmachine",
			Mounts: []Mount{{Host: "/tmp/src", Guest: bad, CopyOnWrite: true}},
		}); err == nil {
			t.Errorf("expected CreateArgs to reject unsafe CoW guest path %q", bad)
		}
	}
}

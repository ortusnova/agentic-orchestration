package engineering

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// SandboxExecutor is the SessionExecutor over worker-daemon's Git workspace
// and the agent's own sandbox: the daemon seeds the story's branch into the
// workspace before the step, the agent's session runs in its smolvm machine
// (through cp-egress, nono and acp-broker), and this executor commits what
// the agent changed, reads the stop word it wrote, and exports the branch.
//
// It runs no command of its own: every command is the one the sandbox ran,
// so the Hatchet token and every provider credential stay outside the guest.
type SandboxExecutor struct {
	// Git is the git command this host uses. Default: git on PATH.
	Git string
	// Timeout bounds one read, commit or export. Default: 2 minutes.
	Timeout time.Duration
	// Commit stages and commits what the agent changed and returns the
	// branch's head, for a sandbox whose machine the engine already
	// committed. Nil commits here.
	Commit func(ctx context.Context, spec StorySpec, root, branch string) (string, error)
	// Export writes the branch's bundle and returns where it went, for a
	// result bundle the engine takes. Nil exports nothing.
	Export func(ctx context.Context, spec StorySpec, root, branch string) (string, error)
}

// ErrSandboxStopped is a sandbox that stopped before producing a commit.
var ErrSandboxStopped = errors.New("engineering: the sandbox stopped before it produced a commit")

var quotaWord = regexp.MustCompile(`(?i)quota|runaway`)

// RunSession commits the agent's work, reads its .sortie/status, exports
// the branch when a store takes it, and returns the session's outcome.
func (e *SandboxExecutor) RunSession(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (ExecutionOutput, error) {
	if space.RootDir == "" {
		return ExecutionOutput{}, errors.New("engineering: the workspace is not prepared")
	}
	if spec.Branch != "" && !validBranchName(spec.Branch) {
		return ExecutionOutput{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if err := ctx.Err(); err != nil {
		return ExecutionOutput{}, err
	}
	out := ExecutionOutput{
		SessionID: fmt.Sprintf("%s-%s", firstNonEmpty(ws.WorkstreamID, ws.RunID), spec.Branch),
		Branch:    spec.Branch,
		Summary:   firstNonEmpty(spec.Title, spec.StoryID),
	}
	status, err := e.status(ctx, space.RootDir)
	if err != nil {
		return out, err
	}
	reason := stopReason(status)
	if reason != "" && reason != "stopped" {
		out.StopReason = reason
		return out, nil
	}
	head, err := e.head(ctx, spec, space.RootDir)
	if err != nil {
		return out, err
	}
	out.HeadSHA = head
	if reason != "" {
		return out, fmt.Errorf("%w: the sandbox reported %q", ErrSandboxStopped, status)
	}
	if e.Export != nil {
		ref, err := e.Export(ctx, spec, space.RootDir, spec.Branch)
		if err != nil {
			return out, err
		}
		out.SnapshotRef = ref
	}
	return out, nil
}

// stopReason maps the agent's status to a stop: a quota or runaway cutoff,
// a stop word that is not "done", or nothing when it finished.
func stopReason(status string) string {
	word := strings.ToLower(strings.TrimSpace(status))
	switch {
	case word == "" || strings.HasPrefix(word, "done"):
		return ""
	case strings.HasPrefix(word, "quota"):
		return "quota_exceeded"
	case strings.Contains(word, "runaway"):
		return "runaway_loop"
	case quotaWord.MatchString(word):
		return "quota_exceeded"
	}
	return "stopped"
}

func (e *SandboxExecutor) head(ctx context.Context, spec StorySpec, root string) (string, error) {
	if e.Commit != nil {
		return e.Commit(ctx, spec, root, spec.Branch)
	}
	out, err := e.git(ctx, root, "add", "-A")
	if err != nil {
		return "", err
	}
	_ = out
	if _, err := e.git(ctx, root, "diff", "--cached", "--quiet"); err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			return "", err
		}
		if _, err := e.git(ctx, root, "commit", "--quiet", "--no-verify", "-m", firstNonEmpty(spec.Title, spec.StoryID, spec.Branch)); err != nil {
			return "", err
		}
	}
	out, err = e.git(ctx, root, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// status reads the agent's .sortie/status: checking the workspace's
// working tree first (through an open root so symlinks cannot escape to host
// files) before falling back to HEAD:.sortie/status.
func (e *SandboxExecutor) status(ctx context.Context, root string) (string, error) {
	dirInfo, err := os.Lstat(filepath.Join(root, ".sortie"))
	if err == nil {
		if !dirInfo.IsDir() {
			return "", errors.New("engineering: .sortie is not a directory")
		}
		r, oerr := os.OpenRoot(root)
		if oerr != nil {
			return "", fmt.Errorf("engineering: open workspace root: %w", oerr)
		}
		defer func() { _ = r.Close() }()
		statusRel := filepath.Join(".sortie", "status")
		info, serr := r.Lstat(statusRel)
		if serr == nil {
			if !info.Mode().IsRegular() {
				return "", errors.New("engineering: .sortie/status is not a regular file")
			}
			f, ferr := r.Open(statusRel)
			if ferr != nil {
				return "", fmt.Errorf("engineering: read .sortie/status: %w", ferr)
			}
			b, rerr := io.ReadAll(io.LimitReader(f, 4096))
			_ = f.Close()
			if rerr != nil {
				return "", fmt.Errorf("engineering: read .sortie/status: %w", rerr)
			}
			return strings.TrimSpace(string(b)), nil
		}
		if !errors.Is(serr, os.ErrNotExist) {
			return "", fmt.Errorf("engineering: stat .sortie/status: %w", serr)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("engineering: stat .sortie: %w", err)
	}
	if out, err := e.git(ctx, root, "show", "HEAD:.sortie/status"); err == nil {
		return strings.TrimSpace(out), nil
	}
	return "", nil
}

func (e *SandboxExecutor) git(ctx context.Context, root string, argv ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()
	git := e.Git
	if git == "" {
		git = "git"
	}
	cmd := exec.CommandContext(ctx, git, append(hostGitArgs(root), argv...)...) // #nosec G204 -- the executor's operator sets the workspace
	out, err := cmd.Output()
	if err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok && exitErr != nil {
			return string(out), fmt.Errorf("git %s: %w: %s", argv[0], err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return string(out), fmt.Errorf("git %s: %w", argv[0], err)
	}
	return string(out), nil
}

func (e *SandboxExecutor) timeout() time.Duration {
	if e.Timeout <= 0 {
		return 2 * time.Minute
	}
	return e.Timeout
}

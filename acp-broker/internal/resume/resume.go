// Package resume implements v1 cross-machine session resumption: checkpointing
// workspace Git bundles + uncommitted diffs to shared central storage and
// rehydrating on a different worker host via ACP session/load (when supported)
// or deterministic canonical-transcript handoff replay fallback
// (openspec hatchet-durable-deliverable-layer, design D4).
package resume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

// Rehydration modes recorded on cross-host handoff.
const (
	ModeSessionLoad   = "acp_session_load"
	ModeHandoffReplay = "canonical_handoff_replay"
)

// ErrSnapshotNotFound is returned when a referenced workspace snapshot does not exist.
var ErrSnapshotNotFound = errors.New("resume: workspace snapshot not found")

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func checkID(name, value string) error {
	if !safeID.MatchString(value) {
		return fmt.Errorf("resume: invalid %s %q", name, value)
	}
	return nil
}

// Snapshot describes one checkpointed workspace Git bundle and working-tree diff.
type Snapshot struct {
	Ref          string    `json:"ref"`
	WorkstreamID string    `json:"workstream_id"`
	SessionID    string    `json:"session_id"`
	WorkerID     string    `json:"worker_id"`
	Branch       string    `json:"branch"`
	HeadSHA      string    `json:"head_sha"`
	HasDirtyDiff bool      `json:"has_dirty_diff"`
	DiffSummary  string    `json:"diff_summary,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// SnapshotStore persists and retrieves workspace Git bundles and dirty diffs
// (backed by MinIO or shared object storage in production, local disk in tests).
type SnapshotStore interface {
	Put(ctx context.Context, snap Snapshot, bundleBytes, dirtyPatch []byte) (ref string, err error)
	Get(ctx context.Context, ref string) (snap Snapshot, bundleBytes, dirtyPatch []byte, err error)
}

// FileSnapshotStore implements SnapshotStore on a local/shared directory.
type FileSnapshotStore struct {
	root string
}

// NewFileSnapshotStore creates a FileSnapshotStore rooted at dir.
func NewFileSnapshotStore(dir string) (*FileSnapshotStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &FileSnapshotStore{root: dir}, nil
}

func (s *FileSnapshotStore) resolveRef(ref string) (string, error) {
	parts, err := validateRef(ref)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.root, parts[0], parts[1], parts[2]), nil
}

func atomicWriteFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil { // #nosec G703 -- path validated by resolveRef
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName) // #nosec G703 -- temp file created in validated dir
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName) // #nosec G703 -- temp file created in validated dir
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil { // #nosec G703 -- temp file created in validated dir
		_ = os.Remove(tmpName) // #nosec G703 -- temp file created in validated dir
		return err
	}
	return os.Rename(tmpName, path) // #nosec G703 -- path validated by sessionDir/resolveRef
}

// Put stores a Git bundle, optional dirty diff patch, and JSON metadata.
func (s *FileSnapshotStore) Put(_ context.Context, snap Snapshot, bundleBytes, dirtyPatch []byte) (string, error) {
	if err := checkID("workstream_id", snap.WorkstreamID); err != nil {
		return "", err
	}
	if err := checkID("session_id", snap.SessionID); err != nil {
		return "", err
	}
	if len(bundleBytes) == 0 {
		return "", errors.New("resume: empty git bundle")
	}
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC()
	}
	id := fmt.Sprintf("snap-%d", snap.CreatedAt.UnixNano())
	ref := fmt.Sprintf("%s/%s/%s", snap.WorkstreamID, snap.SessionID, id)
	snap.Ref = ref
	snap.HasDirtyDiff = len(dirtyPatch) > 0

	dir, err := s.resolveRef(ref)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	if err := atomicWriteFile(filepath.Join(dir, "repo.bundle"), bundleBytes); err != nil {
		return "", err
	}
	if len(dirtyPatch) > 0 {
		if err := atomicWriteFile(filepath.Join(dir, "dirty.patch"), dirtyPatch); err != nil {
			return "", err
		}
	}
	meta, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return "", err
	}
	if err := atomicWriteFile(filepath.Join(dir, "snapshot.json"), meta); err != nil {
		return "", err
	}
	return ref, nil
}

// Get retrieves a previously stored snapshot by ref.
func (s *FileSnapshotStore) Get(_ context.Context, ref string) (Snapshot, []byte, []byte, error) {
	dir, err := s.resolveRef(ref)
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	rawMeta, err := os.ReadFile(filepath.Join(dir, "snapshot.json")) // #nosec G304,G703 -- validated ref segments
	if errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, nil, nil, ErrSnapshotNotFound
	}
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	var snap Snapshot
	if err := json.Unmarshal(rawMeta, &snap); err != nil {
		return Snapshot{}, nil, nil, err
	}
	bundleBytes, err := os.ReadFile(filepath.Join(dir, "repo.bundle")) // #nosec G304,G703 -- validated ref segments
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	var dirtyPatch []byte
	if snap.HasDirtyDiff {
		dirtyPatch, err = os.ReadFile(filepath.Join(dir, "dirty.patch")) // #nosec G304,G703 -- validated ref segments
		if err != nil {
			return Snapshot{}, nil, nil, err
		}
	}
	return snap, bundleBytes, dirtyPatch, nil
}

func runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...) // #nosec G204 -- fixed git binary
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// GitRepository reports the path of the Git work tree containing dir,
// following a work tree to its common directory when dir is a linked
// worktree or a submodule, and "" when dir is not in a Git repository.
func GitRepository(ctx context.Context, dir string) string {
	out, err := runGit(ctx, dir, "rev-parse", "--show-toplevel")
	if err != nil {
		return ""
	}
	top := strings.TrimSpace(string(out))
	common, err := runGit(ctx, dir, "rev-parse", "--git-common-dir")
	if err != nil {
		return ""
	}
	commonDir := strings.TrimSpace(string(common))
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(top, commonDir)
	}
	return filepath.Dir(filepath.Clean(commonDir))
}

// Capture bundles the Git repository at repoDir and records its working-tree
// diff, without touching any store. It reads the repository only, so it may
// run beside a broker loop that is still relaying.
func Capture(ctx context.Context, workstreamID, sessionID, workerID, repoDir string) (Snapshot, []byte, []byte, error) {
	headOut, err := runGit(ctx, repoDir, "rev-parse", "HEAD")
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	headSHA := strings.TrimSpace(string(headOut))

	branchOut, err := runGit(ctx, repoDir, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	branch := strings.TrimSpace(string(branchOut))

	tmpDir, err := os.MkdirTemp("", "acp-checkpoint-*")
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	bundlePath := filepath.Join(tmpDir, "repo.bundle")
	if _, err := runGit(ctx, repoDir, "bundle", "create", bundlePath, "--all"); err != nil {
		return Snapshot{}, nil, nil, err
	}
	bundleBytes, err := os.ReadFile(bundlePath) // #nosec G304 -- temp file created above
	if err != nil {
		return Snapshot{}, nil, nil, err
	}

	dirtyPatch, err := runGit(ctx, repoDir, "--no-optional-locks", "diff", "--binary", "HEAD")
	if err != nil {
		return Snapshot{}, nil, nil, err
	}
	statusOut, err := runGit(ctx, repoDir, "--no-optional-locks", "status", "--short")
	if err != nil {
		return Snapshot{}, nil, nil, err
	}

	snap := Snapshot{
		WorkstreamID: workstreamID,
		SessionID:    sessionID,
		WorkerID:     workerID,
		Branch:       branch,
		HeadSHA:      headSHA,
		DiffSummary:  strings.TrimSpace(string(statusOut)),
		CreatedAt:    time.Now().UTC(),
	}
	return snap, bundleBytes, dirtyPatch, nil
}

// Store writes snap, with its bundle and dirty diff, to snapshots and points
// the session's central transcript metadata at it. kind is the transcript
// event kind recording the checkpoint, such as KindCheckpoint or
// KindCheckpointInterrupted.
func Store(ctx context.Context, transcripts transcript.Store, snapshots SnapshotStore, snap Snapshot, bundleBytes, dirtyPatch []byte, kind string) (Snapshot, error) {
	ref, err := snapshots.Put(ctx, snap, bundleBytes, dirtyPatch)
	if err != nil {
		return Snapshot{}, err
	}
	snap.Ref = ref
	snap.HasDirtyDiff = len(dirtyPatch) > 0

	sess, err := transcripts.Load(ctx, snap.WorkstreamID, snap.SessionID)
	if err != nil && !errors.Is(err, transcript.ErrNotFound) {
		return Snapshot{}, err
	}
	meta := sess.Metadata
	if meta.WorkstreamID == "" {
		meta = transcript.Metadata{
			SchemaVersion: transcript.SchemaVersion,
			WorkstreamID:  snap.WorkstreamID,
			SessionID:     snap.SessionID,
		}
	}
	meta.LastWorkerID = snap.WorkerID
	meta.WorkspaceSnapshotRef = ref
	meta.WorkspaceHeadSHA = snap.HeadSHA
	if err := transcripts.SaveMetadata(ctx, meta); err != nil {
		return Snapshot{}, err
	}
	summary := fmt.Sprintf("workspace checkpoint %s at %s (%s)", ref, snap.HeadSHA, snap.Branch)
	if kind != transcript.KindCheckpoint {
		summary = fmt.Sprintf("%s %s at %s (%s)", strings.TrimPrefix(kind, "checkpoint_"), ref, snap.HeadSHA, snap.Branch)
	}
	if err := transcripts.Append(ctx, snap.WorkstreamID, snap.SessionID, transcript.Event{
		Kind:     kind,
		WorkerID: snap.WorkerID,
		Summary:  summary,
	}); err != nil {
		return Snapshot{}, err
	}
	return snap, nil
}

// Checkpoint captures the current Git repository bundle and working-tree diff
// on workerID, stores it in snapshots, and updates the central transcript store.
func Checkpoint(ctx context.Context, transcripts transcript.Store, snapshots SnapshotStore, workstreamID, sessionID, workerID, repoDir string) (Snapshot, error) {
	snap, bundleBytes, dirtyPatch, err := Capture(ctx, workstreamID, sessionID, workerID, repoDir)
	if err != nil {
		return Snapshot{}, err
	}
	return Store(ctx, transcripts, snapshots, snap, bundleBytes, dirtyPatch, transcript.KindCheckpoint)
}

// HarnessDriver abstracts the harness-specific session resumption mechanism on
// the destination worker.
type HarnessDriver interface {
	SupportsSessionLoad() bool
	LoadSession(ctx context.Context, sessionID, workspaceDir string) error
	StartFreshWithHandoff(ctx context.Context, workstreamID, workspaceDir, handoffPrompt string) (newSessionID string, err error)
}

// Result summarizes how a session was rehydrated on the destination worker.
type Result struct {
	Mode             string
	SessionID        string
	PreviousWorkerID string
	TargetWorkerID   string
	WorkspaceDir     string
	SnapshotRef      string
	HeadSHA          string
	HandoffPrompt    string
}

var safeHeadSHA = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

func validateGitRefArgs(ctx context.Context, dir string, snap Snapshot) error {
	if snap.HeadSHA != "" && !safeHeadSHA.MatchString(snap.HeadSHA) {
		return fmt.Errorf("resume: invalid head_sha %q", snap.HeadSHA)
	}
	if snap.Branch != "" && snap.Branch != "HEAD" {
		if strings.HasPrefix(snap.Branch, "-") || strings.ContainsRune(snap.Branch, 0) {
			return fmt.Errorf("resume: invalid branch %q", snap.Branch)
		}
		if _, err := runGit(ctx, dir, "check-ref-format", "refs/heads/"+snap.Branch); err != nil {
			return fmt.Errorf("resume: invalid branch %q: %w", snap.Branch, err)
		}
	}
	return nil
}

func validatePatchPath(p string) error {
	if p == "" || strings.HasPrefix(p, "/") || strings.HasPrefix(p, `\`) || filepath.IsAbs(p) {
		return fmt.Errorf("resume: unsafe patch path %q", p)
	}
	if len(p) >= 2 && p[1] == ':' {
		return fmt.Errorf("resume: unsafe patch path %q", p)
	}
	for seg := range strings.FieldsFuncSeq(p, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == "." || seg == ".." || strings.EqualFold(seg, ".git") {
			return fmt.Errorf("resume: unsafe patch path %q", p)
		}
	}
	return nil
}

func validatePatch(ctx context.Context, repoDir, patchPath string) error {
	out, err := runGit(ctx, repoDir, "apply", "--numstat", "-z", "--", patchPath)
	if err != nil {
		return err
	}
	tokens := bytes.Split(out, []byte{0})
	for i := 0; i < len(tokens); i++ {
		if len(tokens[i]) == 0 {
			continue
		}
		parts := bytes.SplitN(tokens[i], []byte{'\t'}, 3)
		if len(parts) != 3 {
			return fmt.Errorf("resume: unexpected patch stat line %q", tokens[i])
		}
		if len(parts[2]) == 0 {
			if i+2 >= len(tokens) {
				return errors.New("resume: truncated rename in patch stat")
			}
			if err := validatePatchPath(string(tokens[i+1])); err != nil {
				return err
			}
			if err := validatePatchPath(string(tokens[i+2])); err != nil {
				return err
			}
			i += 2
			continue
		}
		if err := validatePatchPath(string(parts[2])); err != nil {
			return err
		}
	}
	return nil
}

// Rehydrate restores the checkpointed workspace snapshot onto targetWorkspaceDir
// on targetWorkerID and resumes via ACP session/load when both the original
// session and target harness support it, or falls back to deterministic
// canonical-transcript handoff replay. A snapshotRef other than "" restores
// that checkpoint; otherwise the session's latest one is used.
func Rehydrate(ctx context.Context, transcripts transcript.Store, snapshots SnapshotStore, workstreamID, sessionID, targetWorkerID, snapshotRef, targetWorkspaceDir string, driver HarnessDriver) (Result, error) {
	if driver == nil {
		return Result{}, errors.New("resume: harness driver is required")
	}
	if err := checkID("workstream_id", workstreamID); err != nil {
		return Result{}, err
	}
	if err := checkID("session_id", sessionID); err != nil {
		return Result{}, err
	}
	sess, err := transcripts.Load(ctx, workstreamID, sessionID)
	if err != nil {
		return Result{}, err
	}
	ref := snapshotRef
	if ref == "" {
		ref = sess.Metadata.WorkspaceSnapshotRef
	}
	if ref == "" {
		return Result{}, errors.New("resume: session has no workspace snapshot checkpoint")
	}
	parts, err := validateRef(ref)
	if err != nil {
		return Result{}, err
	}
	if parts[0] != workstreamID || parts[1] != sessionID {
		return Result{}, fmt.Errorf("resume: snapshot ref %q is outside %s/%s", ref, workstreamID, sessionID)
	}
	snap, bundleBytes, dirtyPatch, err := snapshots.Get(ctx, ref)
	if err != nil {
		return Result{}, err
	}
	if snap.Ref == "" {
		snap.Ref = ref
	} else if snap.Ref != ref {
		return Result{}, fmt.Errorf("resume: snapshot ref %q does not match requested %q", snap.Ref, ref)
	}
	if snap.WorkstreamID != "" && snap.WorkstreamID != workstreamID {
		return Result{}, fmt.Errorf("resume: snapshot workstream %q does not match %q", snap.WorkstreamID, workstreamID)
	}
	if snap.SessionID != "" && snap.SessionID != sessionID {
		return Result{}, fmt.Errorf("resume: snapshot session %q does not match %q", snap.SessionID, sessionID)
	}

	tmpDir, err := os.MkdirTemp("", "acp-rehydrate-*")
	if err != nil {
		return Result{}, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if err := validateGitRefArgs(ctx, tmpDir, snap); err != nil {
		return Result{}, err
	}

	bundlePath := filepath.Join(tmpDir, "repo.bundle")
	if err := os.WriteFile(bundlePath, bundleBytes, 0o600); err != nil {
		return Result{}, err
	}
	if err := os.MkdirAll(filepath.Dir(targetWorkspaceDir), 0o700); err != nil {
		return Result{}, err
	}
	if _, err := runGit(ctx, tmpDir, "clone", "--", bundlePath, targetWorkspaceDir); err != nil {
		return Result{}, err
	}
	if snap.Branch != "" && snap.Branch != "HEAD" {
		if _, err := runGit(ctx, targetWorkspaceDir, "checkout", snap.Branch); err != nil {
			if snap.HeadSHA == "" {
				return Result{}, err
			}
			if _, err2 := runGit(ctx, targetWorkspaceDir, "checkout", "-B", snap.Branch, snap.HeadSHA); err2 != nil {
				return Result{}, err2
			}
		}
		if snap.HeadSHA != "" {
			headOut, err := runGit(ctx, targetWorkspaceDir, "rev-parse", "HEAD")
			if err != nil {
				return Result{}, err
			}
			if strings.TrimSpace(string(headOut)) != snap.HeadSHA {
				if _, err := runGit(ctx, targetWorkspaceDir, "checkout", "-B", snap.Branch, snap.HeadSHA); err != nil {
					return Result{}, err
				}
			}
		}
	} else if snap.HeadSHA != "" {
		if _, err := runGit(ctx, targetWorkspaceDir, "checkout", "--detach", snap.HeadSHA); err != nil {
			return Result{}, err
		}
	}
	if len(dirtyPatch) > 0 {
		patchPath := filepath.Join(tmpDir, "dirty.patch")
		if err := os.WriteFile(patchPath, dirtyPatch, 0o600); err != nil {
			return Result{}, err
		}
		if err := validatePatch(ctx, targetWorkspaceDir, patchPath); err != nil {
			return Result{}, err
		}
		if _, err := runGit(ctx, targetWorkspaceDir, "apply", "--whitespace=nowarn", "--", patchPath); err != nil {
			return Result{}, err
		}
	}

	res := Result{
		PreviousWorkerID: sess.Metadata.LastWorkerID,
		TargetWorkerID:   targetWorkerID,
		WorkspaceDir:     targetWorkspaceDir,
		SnapshotRef:      snap.Ref,
		HeadSHA:          snap.HeadSHA,
	}

	if sess.Metadata.SupportsSessionLoad && driver.SupportsSessionLoad() {
		if err := driver.LoadSession(ctx, sessionID, targetWorkspaceDir); err != nil {
			return Result{}, err
		}
		res.Mode = ModeSessionLoad
		res.SessionID = sessionID
	} else {
		handoff := transcript.RenderHandoffPrompt(sess, snap.DiffSummary)
		newID, err := driver.StartFreshWithHandoff(ctx, workstreamID, targetWorkspaceDir, handoff)
		if err != nil {
			return Result{}, err
		}
		res.Mode = ModeHandoffReplay
		res.SessionID = newID
		res.HandoffPrompt = handoff
	}

	sess.Metadata.LastWorkerID = targetWorkerID
	if err := transcripts.SaveMetadata(ctx, sess.Metadata); err != nil {
		return Result{}, err
	}
	if err := transcripts.Append(ctx, workstreamID, sessionID, transcript.Event{
		Kind:     transcript.KindCheckpoint,
		WorkerID: targetWorkerID,
		Summary:  fmt.Sprintf("rehydrated from %s onto %s via %s", res.PreviousWorkerID, targetWorkerID, res.Mode),
	}); err != nil {
		return Result{}, err
	}
	return res, nil
}

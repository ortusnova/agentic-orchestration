package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// ErrCheckpointNotFound is returned when a referenced checkpoint blob does not exist.
var ErrCheckpointNotFound = errors.New("workspace: checkpoint not found")

var checkpointRefRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

// CheckpointStore persists opaque workspace checkpoint blobs (git bundles,
// dirty diffs, scratch tarballs) across idle hibernation and transparent resume.
type CheckpointStore interface {
	Put(ctx context.Context, key string, data []byte) (ref string, err error)
	Get(ctx context.Context, ref string) ([]byte, error)
}

// DirCheckpointStore is a filesystem-backed atomic CheckpointStore.
type DirCheckpointStore struct {
	Dir string
}

// Put writes data atomically into Dir under a content-addressed filename and
// returns the canonical checkpoint reference.
func (s *DirCheckpointStore) Put(ctx context.Context, key string, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s == nil || strings.TrimSpace(s.Dir) == "" {
		return "", fmt.Errorf("%w: checkpoint store directory is empty", ErrInvalidURI)
	}
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return "", fmt.Errorf("workspace: create checkpoint dir: %w", err)
	}
	sum := sha256.Sum256(data)
	prefix := sanitizeKeyPrefix(key)
	ref := fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(sum[:12]))
	dst := filepath.Join(s.Dir, ref+".ckpt")

	tmp, err := os.CreateTemp(s.Dir, ".ckpt-*")
	if err != nil {
		return "", fmt.Errorf("workspace: create temp checkpoint: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("workspace: write checkpoint: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("workspace: chmod checkpoint: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("workspace: close checkpoint: %w", err)
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("workspace: commit checkpoint: %w", err)
	}
	return ref, nil
}

// Get reads the checkpoint blob identified by ref.
func (s *DirCheckpointStore) Get(ctx context.Context, ref string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || strings.TrimSpace(s.Dir) == "" {
		return nil, ErrCheckpointNotFound
	}
	clean := strings.TrimSpace(ref)
	if !checkpointRefRe.MatchString(clean) || strings.Contains(clean, "..") {
		return nil, fmt.Errorf("%w: invalid checkpoint ref %q", ErrPathTraversal, ref)
	}
	data, err := os.ReadFile(filepath.Join(s.Dir, clean+".ckpt")) // #nosec G304 -- ref validated by strict regex
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrCheckpointNotFound, clean)
		}
		return nil, fmt.Errorf("workspace: read checkpoint %q: %w", clean, err)
	}
	return data, nil
}

func sanitizeKeyPrefix(key string) string {
	var b strings.Builder
	for i := 0; i < len(key) && b.Len() < 32; i++ {
		c := key[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return "ckpt"
	}
	return out
}

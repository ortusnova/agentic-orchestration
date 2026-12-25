package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

// HTTPCheckpointStore is a cross-worker CheckpointStore backed by ao-control's
// /api/v1/checkpoints/ HTTP endpoint so interactive sessions can hibernate on
// one worker and resume transparently on any other worker in the pool.
type HTTPCheckpointStore struct {
	Client   *cp.BundleClient
	TenantID string
	MaxBytes int64
}

// Put uploads data to ao-control's /api/v1/checkpoints/{ref} endpoint with
// X-Content-SHA256 verification and returns the content-addressed ref.
func (s *HTTPCheckpointStore) Put(ctx context.Context, key string, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s == nil || s.Client == nil {
		return "", errors.New("workspace: http checkpoint store client is required")
	}
	sum := sha256.Sum256(data)
	prefix := sanitizeKeyPrefix(key)
	ref := fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(sum[:12]))
	if s.TenantID != "" && cp.TenantIDFromContext(ctx) == "" {
		ctx = cp.WithTenantID(ctx, s.TenantID)
	}
	if _, err := s.Client.Put(ctx, cp.BundleNamespaceCheckpoints, ref, data, "application/octet-stream"); err != nil {
		return "", fmt.Errorf("workspace: upload checkpoint %q: %w", ref, err)
	}
	return ref, nil
}

// Get downloads the checkpoint blob identified by ref from ao-control's
// /api/v1/checkpoints/{ref} endpoint, verifying its SHA-256 digest fail-closed.
func (s *HTTPCheckpointStore) Get(ctx context.Context, ref string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || s.Client == nil {
		return nil, ErrCheckpointNotFound
	}
	clean := strings.TrimSpace(ref)
	if !checkpointRefRe.MatchString(clean) || strings.Contains(clean, "..") {
		return nil, fmt.Errorf("%w: invalid checkpoint ref %q", ErrPathTraversal, ref)
	}
	if s.TenantID != "" && cp.TenantIDFromContext(ctx) == "" {
		ctx = cp.WithTenantID(ctx, s.TenantID)
	}
	data, _, err := s.Client.GetBytes(ctx, cp.BundleNamespaceCheckpoints, clean, s.MaxBytes)
	if err != nil {
		if errors.Is(err, cp.ErrBundleNotFound) {
			return nil, fmt.Errorf("%w: %s", ErrCheckpointNotFound, clean)
		}
		return nil, fmt.Errorf("workspace: download checkpoint %q: %w", clean, err)
	}
	return data, nil
}

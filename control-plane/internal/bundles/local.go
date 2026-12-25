package bundles

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// LocalStoreConfig configures a filesystem-backed [LocalStore].
type LocalStoreConfig struct {
	// RootDir is the base directory holding bundles/ and checkpoints/ subtrees.
	RootDir string
	// MaxBytes bounds a single uploaded object (defaults to DefaultMaxObjectBytes).
	MaxBytes int64
	// RequireTenant fails closed with ErrInvalidKey when ContextWithTenant is
	// missing or empty on Store operations.
	RequireTenant bool
	// Now optionally overrides the clock for deterministic tests.
	Now func() time.Time
}

// LocalStore stores bundles and checkpoints atomically on a local or shared
// filesystem using os.Root for kernel-enforced directory containment, sidecar
// SHA-256 metadata, and atomic rename commits.
type LocalStore struct {
	rootDir       string
	root          *os.Root
	maxBytes      int64
	requireTenant bool
	nowFn         func() time.Time
}

// NewLocalStore validates cfg, creates RootDir (0700), opens an os.Root handle,
// and returns a ready LocalStore.
func NewLocalStore(cfg LocalStoreConfig) (*LocalStore, error) {
	rootPath := strings.TrimSpace(cfg.RootDir)
	if rootPath == "" {
		return nil, errors.New("bundles: local store root_dir is required")
	}
	absRoot, err := filepath.Abs(rootPath)
	if err != nil {
		return nil, fmt.Errorf("bundles: resolve root_dir: %w", err)
	}
	if err := os.MkdirAll(absRoot, 0o700); err != nil {
		return nil, fmt.Errorf("bundles: create root_dir: %w", err)
	}
	root, err := os.OpenRoot(absRoot)
	if err != nil {
		return nil, fmt.Errorf("bundles: open root_dir: %w", err)
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxObjectBytes
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &LocalStore{
		rootDir:       absRoot,
		root:          root,
		maxBytes:      maxBytes,
		requireTenant: cfg.RequireTenant,
		nowFn:         nowFn,
	}, nil
}

// Close releases the underlying os.Root directory handle.
func (s *LocalStore) Close() error {
	if s == nil || s.root == nil {
		return nil
	}
	return s.root.Close()
}

func (s *LocalStore) objectRelPaths(ctx context.Context, ns Namespace, rawKey string) (cleanKey, dataRel, metaRel string, err error) {
	if err := ValidateNamespace(ns); err != nil {
		return "", "", "", err
	}
	key, err := SanitizeKey(rawKey)
	if err != nil {
		return "", "", "", err
	}
	base := string(ns) + "/" + key
	if rawTenant, hasTenant := TenantFromContext(ctx); hasTenant || s.requireTenant {
		cleanTenant, terr := SanitizeTenantID(rawTenant)
		if terr != nil {
			return "", "", "", terr
		}
		base = "tenants/" + cleanTenant + "/" + base
	}
	return key, base + ".blob", base + ".meta.json", nil
}

func (s *LocalStore) createTempInRoot(parentRel, prefix string) (*os.File, string, error) {
	var suffix [12]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return nil, "", err
	}
	rel := path.Join(parentRel, prefix+hex.EncodeToString(suffix[:])+".tmp")
	f, err := s.root.OpenFile(rel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, "", err
	}
	return f, rel, nil
}

// Put streams r through a bounded SHA-256 hasher into a 0600 temporary file
// confined within s.root, verifies ExpectedSHA256 when provided, and commits
// both blob and metadata atomically via rename.
func (s *LocalStore) Put(ctx context.Context, ns Namespace, key string, r io.Reader, opts PutOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if r == nil {
		return ObjectMeta{}, errors.New("bundles: reader is nil")
	}
	cleanKey, dataRel, metaRel, err := s.objectRelPaths(ctx, ns, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	expectedSHA, err := NormalizeSHA256(opts.ExpectedSHA256)
	if err != nil {
		return ObjectMeta{}, err
	}
	limit := effectiveMaxBytes(s.maxBytes, opts.MaxBytes)

	parentRel := path.Dir(dataRel)
	if err := s.root.MkdirAll(parentRel, 0o700); err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: create parent dir: %w", err)
	}

	tmp, tmpRel, err := s.createTempInRoot(parentRel, ".bundle-")
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: create temp file: %w", err)
	}
	cleanup := func() { _ = s.root.Remove(tmpRel) }

	hasher := sha256.New()
	limited := io.LimitReader(r, limit+1)
	written, copyErr := io.Copy(io.MultiWriter(tmp, hasher), limited)
	if copyErr != nil {
		_ = tmp.Close()
		cleanup()
		return ObjectMeta{}, fmt.Errorf("bundles: write temp blob: %w", copyErr)
	}
	if written > limit {
		_ = tmp.Close()
		cleanup()
		return ObjectMeta{}, fmt.Errorf("%w: limit %d bytes", ErrTooLarge, limit)
	}
	if err := ctx.Err(); err != nil {
		_ = tmp.Close()
		cleanup()
		return ObjectMeta{}, err
	}

	gotSHA := hex.EncodeToString(hasher.Sum(nil))
	if expectedSHA != "" && gotSHA != expectedSHA {
		_ = tmp.Close()
		cleanup()
		return ObjectMeta{}, fmt.Errorf("%w: got %s, want %s", ErrIntegrityMismatch, gotSHA, expectedSHA)
	}

	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return ObjectMeta{}, fmt.Errorf("bundles: sync temp blob: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return ObjectMeta{}, fmt.Errorf("bundles: close temp blob: %w", err)
	}

	contentType := strings.TrimSpace(opts.ContentType)
	if contentType == "" {
		contentType = DefaultContentType
	}
	meta := ObjectMeta{
		Namespace:   ns,
		Key:         cleanKey,
		Size:        written,
		SHA256:      gotSHA,
		ContentType: contentType,
		UpdatedAt:   s.nowFn().UTC(),
	}

	if err := s.root.Rename(tmpRel, dataRel); err != nil {
		cleanup()
		return ObjectMeta{}, fmt.Errorf("bundles: commit blob: %w", err)
	}
	if err := s.writeMetaAtomic(metaRel, meta); err != nil {
		return ObjectMeta{}, fmt.Errorf("bundles: commit metadata: %w", err)
	}
	return meta, nil
}

// Get opens the stored object and returns an integrity-verifying ReadCloser
// alongside its ObjectMeta.
func (s *LocalStore) Get(ctx context.Context, ns Namespace, key string) (io.ReadCloser, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	cleanKey, dataRel, metaRel, err := s.objectRelPaths(ctx, ns, key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	f, err := s.root.Open(dataRel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ObjectMeta{}, ErrNotFound
		}
		return nil, ObjectMeta{}, fmt.Errorf("bundles: open blob: %w", err)
	}
	meta, err := s.readOrSynthesizeMeta(metaRel, dataRel, ns, cleanKey)
	if err != nil {
		_ = f.Close()
		return nil, ObjectMeta{}, err
	}
	return newVerifyingReadCloser(f, meta.SHA256), meta, nil
}

// Head returns metadata for a stored object without reading its body.
func (s *LocalStore) Head(ctx context.Context, ns Namespace, key string) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	cleanKey, dataRel, metaRel, err := s.objectRelPaths(ctx, ns, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	if _, err := s.root.Stat(dataRel); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ObjectMeta{}, ErrNotFound
		}
		return ObjectMeta{}, fmt.Errorf("bundles: stat blob: %w", err)
	}
	return s.readOrSynthesizeMeta(metaRel, dataRel, ns, cleanKey)
}

// Delete removes both the stored blob and its metadata file.
func (s *LocalStore) Delete(ctx context.Context, ns Namespace, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, dataRel, metaRel, err := s.objectRelPaths(ctx, ns, key)
	if err != nil {
		return err
	}
	if err := s.root.Remove(dataRel); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ErrNotFound
		}
		return fmt.Errorf("bundles: delete blob: %w", err)
	}
	if err := s.root.Remove(metaRel); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("bundles: delete metadata: %w", err)
	}
	return nil
}

func (s *LocalStore) writeMetaAtomic(metaRel string, meta ObjectMeta) error {
	b, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmp, tmpRel, err := s.createTempInRoot(path.Dir(metaRel), ".meta-")
	if err != nil {
		return err
	}
	cleanup := func() { _ = s.root.Remove(tmpRel) }
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := s.root.Rename(tmpRel, metaRel); err != nil {
		cleanup()
		return err
	}
	return nil
}

func (s *LocalStore) readOrSynthesizeMeta(metaRel, dataRel string, ns Namespace, key string) (ObjectMeta, error) {
	b, err := s.root.ReadFile(metaRel)
	if err == nil {
		var meta ObjectMeta
		if uerr := json.Unmarshal(b, &meta); uerr != nil {
			return ObjectMeta{}, fmt.Errorf("bundles: decode metadata: %w", uerr)
		}
		return meta, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ObjectMeta{}, fmt.Errorf("bundles: read metadata: %w", err)
	}
	fi, statErr := s.root.Stat(dataRel)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return ObjectMeta{}, ErrNotFound
		}
		return ObjectMeta{}, statErr
	}
	return ObjectMeta{
		Namespace:   ns,
		Key:         key,
		Size:        fi.Size(),
		ContentType: DefaultContentType,
		UpdatedAt:   fi.ModTime().UTC(),
	}, nil
}

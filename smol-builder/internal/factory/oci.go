package factory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"time"
)

// OCIArchiveName is the canonical registry name for OCIArchiveTarget.
const OCIArchiveName = "oci-archive"

// OCIArchiveMeta is written to <output>.meta.json alongside an oci-archive
// sandbox artifact so downstream OCI runtimes (e.g., gVisor / k8s-sandbox)
// can verify archive integrity and preserve image Env and WorkingDir.
type OCIArchiveMeta struct {
	Target     string   `json:"target"`
	Platform   string   `json:"platform,omitempty"`
	ImageTag   string   `json:"image_tag"`
	Env        []string `json:"env"`
	WorkingDir string   `json:"working_dir"`
	SHA256     string   `json:"sha256"`
	Bytes      int64    `json:"bytes"`
}

// OCIArchiveTarget packages a built OCI/docker-archive tarball and sibling
// metadata JSON without requiring smolvm or any hypervisor binary on PATH.
type OCIArchiveTarget struct{}

var _ Target = OCIArchiveTarget{}

// Name returns the canonical target name ("oci-archive").
func (OCIArchiveTarget) Name() string { return OCIArchiveName }

// Detect always succeeds because packaging an OCI archive requires no extra
// runtime-specific binary beyond the container engine.
func (OCIArchiveTarget) Detect(func(string) (string, error)) error { return nil }

// Package atomically writes the built OCI/docker-archive tarball to
// req.OutputPath (computing SHA-256 and byte count) plus a sibling
// <output>.meta.json describing image_tag, env, working_dir, sha256, bytes,
// and target. On any failure, temporary files are removed and existing outputs
// are left untouched.
func (OCIArchiveTarget) Package(ctx context.Context, req PackageRequest) (*PackageResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}

	start := time.Now()
	outDir := filepath.Dir(req.OutputPath)
	metaPath := req.OutputPath + ".meta.json"

	if info, err := os.Stat(outDir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("oci-archive: output directory %s does not exist", outDir)
	}
	if info, err := os.Stat(req.OutputPath); err == nil && info.IsDir() {
		return nil, fmt.Errorf("oci-archive: output path %s is a directory", req.OutputPath)
	}
	if info, err := os.Stat(metaPath); err == nil && info.IsDir() {
		return nil, fmt.Errorf("oci-archive: metadata path %s is a directory", metaPath)
	}

	src, err := os.Open(req.ArchivePath) //nolint:gosec // archive path produced by the build step
	if err != nil {
		return nil, fmt.Errorf("oci-archive: opening archive %s: %w", req.ArchivePath, err)
	}
	defer src.Close() //nolint:errcheck // read-only

	tmpArchive, err := os.CreateTemp(outDir, "."+filepath.Base(req.OutputPath)+".*.tmp")
	if err != nil {
		return nil, fmt.Errorf("oci-archive: creating temp archive: %w", err)
	}
	tmpArchivePath := tmpArchive.Name()
	committedArchive := false
	defer func() {
		if !committedArchive {
			_ = os.Remove(tmpArchivePath)
		}
	}()

	hasher := sha256.New()
	size, copyErr := copyWithContext(ctx, io.MultiWriter(tmpArchive, hasher), src)
	if copyErr != nil {
		_ = tmpArchive.Close()
		return nil, fmt.Errorf("oci-archive: copying archive: %w", copyErr)
	}
	if err := tmpArchive.Sync(); err != nil {
		_ = tmpArchive.Close()
		return nil, fmt.Errorf("oci-archive: syncing archive: %w", err)
	}
	if err := tmpArchive.Close(); err != nil {
		return nil, fmt.Errorf("oci-archive: closing archive: %w", err)
	}

	sum := hex.EncodeToString(hasher.Sum(nil))
	env := req.ImageConfig.Env
	if env == nil {
		env = []string{}
	}
	meta := OCIArchiveMeta{
		Target:     OCIArchiveName,
		Platform:   req.Platform,
		ImageTag:   req.ImageTag,
		Env:        env,
		WorkingDir: req.ImageConfig.WorkingDir,
		SHA256:     sum,
		Bytes:      size,
	}
	metaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("oci-archive: marshaling metadata: %w", err)
	}
	metaBytes = append(metaBytes, '\n')

	tmpMeta, err := os.CreateTemp(outDir, "."+filepath.Base(metaPath)+".*.tmp")
	if err != nil {
		return nil, fmt.Errorf("oci-archive: creating temp metadata: %w", err)
	}
	tmpMetaPath := tmpMeta.Name()
	committedMeta := false
	defer func() {
		if !committedMeta {
			_ = os.Remove(tmpMetaPath)
		}
	}()

	if _, err := tmpMeta.Write(metaBytes); err != nil {
		_ = tmpMeta.Close()
		return nil, fmt.Errorf("oci-archive: writing metadata: %w", err)
	}
	if err := tmpMeta.Sync(); err != nil {
		_ = tmpMeta.Close()
		return nil, fmt.Errorf("oci-archive: syncing metadata: %w", err)
	}
	if err := tmpMeta.Close(); err != nil {
		return nil, fmt.Errorf("oci-archive: closing metadata: %w", err)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Preserve any existing output archive so the two-file (archive + meta)
	// commit can roll back atomically if committing metadata fails.
	var backupArchivePath string
	if _, statErr := os.Lstat(req.OutputPath); statErr == nil {
		backupFile, berr := os.CreateTemp(outDir, "."+filepath.Base(req.OutputPath)+".*.bak")
		if berr != nil {
			return nil, fmt.Errorf("oci-archive: preparing atomic rollback slot: %w", berr)
		}
		backupArchivePath = backupFile.Name()
		_ = backupFile.Close()
		_ = os.Remove(backupArchivePath)
		if err := os.Link(req.OutputPath, backupArchivePath); err != nil {
			// Fallback to copy when hardlinks are unsupported on the filesystem.
			if cerr := copyFileExact(backupArchivePath, req.OutputPath); cerr != nil {
				return nil, fmt.Errorf("oci-archive: snapshot previous archive for atomic commit: %w", cerr)
			}
		}
		defer func() {
			if backupArchivePath != "" {
				_ = os.Remove(backupArchivePath)
			}
		}()
	}

	if err := os.Rename(tmpArchivePath, req.OutputPath); err != nil {
		return nil, fmt.Errorf("oci-archive: committing archive %s: %w", req.OutputPath, err)
	}
	committedArchive = true

	if err := commitMetaRename(tmpMetaPath, metaPath); err != nil {
		// Roll back req.OutputPath atomically so archive and meta never diverge.
		if backupArchivePath != "" {
			_ = os.Rename(backupArchivePath, req.OutputPath)
			backupArchivePath = ""
		} else {
			_ = os.Remove(req.OutputPath)
		}
		return nil, fmt.Errorf("oci-archive: committing metadata %s: %w", metaPath, err)
	}
	committedMeta = true

	if req.Log != nil {
		fmt.Fprintf(req.Log, "smol-builder: packaged oci-archive %s (%d bytes)\n", req.OutputPath, size)
	}

	return &PackageResult{
		TargetName:   OCIArchiveName,
		ArtifactPath: req.OutputPath,
		SHA256:       sum,
		Bytes:        size,
		PackageSecs:  math.Round(time.Since(start).Seconds()*10) / 10,
	}, nil
}

// commitMetaRename is a test hook over os.Rename for verifying atomic
// rollback when metadata commit fails after archive commit.
var commitMetaRename = os.Rename

func copyFileExact(dstPath, srcPath string) error {
	src, err := os.Open(srcPath) //nolint:gosec // operator output path
	if err != nil {
		return err
	}
	defer src.Close()                                                          //nolint:errcheck // read-only
	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // temp backup path in outDir
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = os.Remove(dstPath)
		return err
	}
	return dst.Close()
}

// copyWithContext streams from src to dst while checking ctx cancellation
// between reads so long copies abort promptly on shutdown.
func copyWithContext(ctx context.Context, dst io.Writer, src io.Reader) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		nr, rerr := src.Read(buf)
		if nr > 0 {
			nw, werr := dst.Write(buf[:nr])
			total += int64(nw)
			if werr != nil {
				return total, werr
			}
			if nw != nr {
				return total, io.ErrShortWrite
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return total, nil
			}
			return total, rerr
		}
	}
}

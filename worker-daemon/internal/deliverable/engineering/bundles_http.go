package engineering

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// ControlPlaneBundles fetches Git seed bundles, declarative sibling bundles,
// and cross-worker resume snapshots from ao-control's /api/v1/bundles/ and
// /api/v1/checkpoints/ endpoints via cp.BundleClient.
type ControlPlaneBundles struct {
	Client *cp.BundleClient
	// Cache optionally backs immutable snapshot bundle fetches with the Track 4
	// fabric TieredCache (L1 reflink/LRU + optional authenticated L2).
	Cache *fabric.TieredCache
}

// FetchBundle implements BundleFetcher. When snapshotRef is non-empty, it
// fetches that snapshot (routing "checkpoints/<key>" to the checkpoints
// namespace and everything else to the bundles namespace). When snapshotRef is
// empty, it fetches the workstream's primary seed bundle.
func (b *ControlPlaneBundles) FetchBundle(ctx context.Context, ws WorkstreamKey, snapshotRef string, w io.Writer) error {
	if b == nil || b.Client == nil {
		return errors.New("engineering: bundle HTTP client is not configured")
	}
	ns, key, err := bundleTargetForFetch(ws, snapshotRef)
	if err != nil {
		return err
	}
	if strings.TrimSpace(snapshotRef) == "" {
		query := seedBundleQuery(firstNonEmpty(ws.Repository, ws.SourceRepo), ws.BaseBranch)
		return b.streamToWithQuery(ctx, ns, key, query, w)
	}
	if b.Cache != nil {
		return b.fetchCachedSnapshot(ctx, ns, key, w)
	}
	return b.streamToWithQuery(ctx, ns, key, nil, w)
}

func (b *ControlPlaneBundles) fetchCachedSnapshot(ctx context.Context, ns cp.BundleNamespace, key string, w io.Writer) error {
	// Enforce live Control-Plane authorization + tenant ownership and obtain
	// the authoritative X-Content-SHA256 digest before consulting any cache tier.
	meta, err := b.Client.Head(ctx, ns, key)
	if err != nil {
		if errors.Is(err, cp.ErrBundleMethodNotAllowed) {
			return b.streamToWithQuery(ctx, ns, key, nil, w)
		}
		return err
	}
	if meta.SHA256 == "" {
		return b.streamToWithQuery(ctx, ns, key, nil, w)
	}

	tenantID := cmp.Or(cp.TenantIDFromContext(ctx), strings.TrimSpace(b.Client.TenantID))
	sum := sha256.Sum256([]byte(tenantID + "\x00" + string(ns) + "\x00" + key))
	cacheKey := fabric.CacheKey{
		Namespace: "bundles",
		Name:      hex.EncodeToString(sum[:16]),
		Digest:    meta.SHA256,
	}

	// Stage through a temporary *os.File so a failing Resolve never leaves
	// partial bytes in w, RAM stays bounded, and Linux FICLONE reflink works
	// end-to-end on both Resolve and Publish.
	stage, err := os.CreateTemp("", "ao-bundle-stage-*")
	if err != nil {
		return fmt.Errorf("engineering: create bundle cache staging file: %w", err)
	}
	stagePath := stage.Name()
	defer func() {
		_ = stage.Close()
		_ = os.Remove(stagePath)
	}()

	if _, rerr := b.Cache.Resolve(ctx, cacheKey, stage); rerr == nil {
		if _, err := stage.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("engineering: rewind cached bundle staging file: %w", err)
		}
		_, err = io.Copy(w, stage)
		return err
	}

	// Clear any partial bytes written by a failed Resolve before streaming from Control Plane.
	if err := stage.Truncate(0); err != nil {
		return fmt.Errorf("engineering: truncate bundle staging file: %w", err)
	}
	if _, err := stage.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("engineering: rewind bundle staging file: %w", err)
	}

	if err := b.streamToWithQuery(ctx, ns, key, nil, stage); err != nil {
		return err
	}
	if err := stage.Sync(); err != nil {
		return fmt.Errorf("engineering: sync bundle staging file: %w", err)
	}
	_, _ = b.Cache.Publish(ctx, cacheKey, func() (io.ReadCloser, error) {
		return os.Open(stagePath) // #nosec G304 -- private temp staging file created by os.CreateTemp above
	})
	if _, err := stage.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("engineering: rewind fetched bundle staging file: %w", err)
	}
	_, err = io.Copy(w, stage)
	return err
}

// FetchSiblingBundle implements SiblingBundleFetcher for declarative sibling
// repositories stored under <workstream>/siblings/<owner>/<repo>.bundle.
func (b *ControlPlaneBundles) FetchSiblingBundle(ctx context.Context, ws WorkstreamKey, repo protocol.RunRepository, w io.Writer) error {
	if b == nil || b.Client == nil {
		return errors.New("engineering: bundle HTTP client is not configured")
	}
	if !validRepository(repo.Repo) {
		return fmt.Errorf("engineering: invalid sibling repository %q", repo.Repo)
	}
	wsSeg := safeBundleSegment(firstNonEmpty(ws.WorkstreamID, ws.RunID, "workstream"))
	owner, name, _ := strings.Cut(repo.Repo, "/")
	key := fmt.Sprintf("%s/siblings/%s/%s.bundle", wsSeg, safeBundleSegment(owner), safeBundleSegment(name))
	return b.streamToWithQuery(ctx, cp.BundleNamespaceBundles, key, seedBundleQuery(repo.Repo, repo.Ref), w)
}

// UploadSnapshot uploads a local Git bundle file to ao-control's shared bundle
// store so another worker can resume the workstream seamlessly.
func (b *ControlPlaneBundles) UploadSnapshot(ctx context.Context, ws WorkstreamKey, snapshotName, bundlePath string) (string, error) {
	if b == nil || b.Client == nil {
		return "", errors.New("engineering: bundle HTTP client is not configured")
	}
	data, err := os.ReadFile(bundlePath) // #nosec G304 -- worker-exported bundle path
	if err != nil {
		return "", fmt.Errorf("engineering: read exported bundle: %w", err)
	}
	wsSeg := safeBundleSegment(firstNonEmpty(ws.WorkstreamID, ws.RunID, "workstream"))
	snapSeg := safeBundleSegment(firstNonEmpty(snapshotName, ws.Branch, "snapshot"))
	key := fmt.Sprintf("%s/snapshots/%s.bundle", wsSeg, snapSeg)
	if _, err := b.Client.Put(ctx, cp.BundleNamespaceBundles, key, data, "application/octet-stream"); err != nil {
		return "", fmt.Errorf("engineering: upload snapshot %q: %w", key, err)
	}
	return key, nil
}

func seedBundleQuery(repo, baseBranch string) url.Values {
	q := url.Values{}
	if r := strings.TrimSpace(repo); r != "" {
		q.Set("repo", r)
	}
	if b := strings.TrimSpace(baseBranch); b != "" {
		q.Set("base_branch", b)
	}
	if len(q) == 0 {
		return nil
	}
	return q
}

func (b *ControlPlaneBundles) streamToWithQuery(ctx context.Context, ns cp.BundleNamespace, key string, query url.Values, w io.Writer) error {
	rc, _, err := b.Client.GetWithQuery(ctx, ns, key, query)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(w, rc)
	closeErr := rc.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func bundleTargetForFetch(ws WorkstreamKey, snapshotRef string) (cp.BundleNamespace, string, error) {
	ref := strings.TrimSpace(snapshotRef)
	if ref != "" {
		switch {
		case strings.HasPrefix(ref, cp.CheckpointsPrefix):
			return cp.BundleNamespaceCheckpoints, strings.TrimPrefix(ref, cp.CheckpointsPrefix), nil
		case strings.HasPrefix(ref, "checkpoints/"):
			return cp.BundleNamespaceCheckpoints, strings.TrimPrefix(ref, "checkpoints/"), nil
		case strings.HasPrefix(ref, cp.BundlesPrefix):
			return cp.BundleNamespaceBundles, strings.TrimPrefix(ref, cp.BundlesPrefix), nil
		case strings.HasPrefix(ref, "bundles/"):
			return cp.BundleNamespaceBundles, strings.TrimPrefix(ref, "bundles/"), nil
		default:
			return cp.BundleNamespaceBundles, ref, nil
		}
	}
	wsSeg := safeBundleSegment(firstNonEmpty(ws.WorkstreamID, ws.RunID))
	if wsSeg == "" {
		return "", "", errors.New("engineering: workstream_id or run_id is required to fetch seed bundle")
	}
	if ws.Repository != "" {
		if !validRepository(ws.Repository) {
			return "", "", fmt.Errorf("engineering: invalid repository %q", ws.Repository)
		}
		owner, name, _ := strings.Cut(ws.Repository, "/")
		return cp.BundleNamespaceBundles, fmt.Sprintf("%s/siblings/%s/%s.bundle", wsSeg, safeBundleSegment(owner), safeBundleSegment(name)), nil
	}
	return cp.BundleNamespaceBundles, wsSeg + "/seed.bundle", nil
}

func safeBundleSegment(raw string) string {
	s := safe(strings.TrimSpace(raw))
	s = strings.TrimLeft(s, "._-")
	if s == "" {
		return "item"
	}
	if len(s) > 120 {
		s = s[:120]
	}
	return s
}

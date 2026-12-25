package hostinfo

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	// packFileSuffix is the file extension of smolvm machine pack files.
	packFileSuffix = ".smolmachine"
	// baselineMetadataFile is the metadata file inside each cached warm
	// baseline directory (<baselinesDir>/<name>/baseline.json).
	baselineMetadataFile = "baseline.json"
	// BaselinePresentValue is advertised when a valid warm baseline has an
	// empty or omitted storage_compat_hash field.
	BaselinePresentValue = "present"
	// maxBaselineMetadataBytes bounds reads of baseline.json so a corrupt
	// or oversized file cannot exhaust daemon memory.
	maxBaselineMetadataBytes = 1 << 20
)

// WarmBaseline describes a cached fast-vm-sandboxes warm baseline discovered
// on disk from <baselinesDir>/<name>/baseline.json.
type WarmBaseline struct {
	Name              string `json:"name"`
	OSLayerHash       string `json:"os_layer_hash,omitempty"`
	StorageCompatHash string `json:"storage_compat_hash,omitempty"`
}

// LabelValue returns the scalar Hatchet label value advertised for this warm
// baseline: its StorageCompatHash when present, or BaselinePresentValue
// ("present") when empty.
func (b WarmBaseline) LabelValue() string {
	if h := strings.TrimSpace(b.StorageCompatHash); h != "" {
		return h
	}
	return BaselinePresentValue
}

// DiscoverPacks returns the sorted, deduplicated list of installed smolvm pack
// names from configured smolvm.packs mappings and an optional packDir holding
// *.smolmachine files. Always returns a non-nil slice so callers can
// distinguish an actively scanned empty result from an unpopulated snapshot.
func DiscoverPacks(configured map[string]string, packDir string) []string {
	seen := make(map[string]struct{}, len(configured))
	for name := range configured {
		n := strings.TrimSpace(name)
		if n != "" {
			seen[n] = struct{}{}
		}
	}
	for _, name := range DiscoverPacksInDir(packDir) {
		seen[name] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// DiscoverPacksInDir scans dir for readable non-directory *.smolmachine files
// (following symlinks) and returns their sorted base names. Missing or
// unreadable directories degrade cleanly to an empty slice.
func DiscoverPacksInDir(dir string) []string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return []string{}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return []string{}
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if name == "" || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, packFileSuffix) {
			continue
		}
		if strings.ContainsAny(name, `/\`) {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil || info.IsDir() {
			continue
		}
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// DefaultBaselinesDirs returns the default host directories scanned for cached
// warm VM baselines: $VMHOST_CACHE/baselines (when VMHOST_CACHE is set),
// $AO_SANDBOX_CACHE/baselines (when AO_SANDBOX_CACHE is set), followed by
// $HOME/.cache/ao-sandbox/baselines.
func DefaultBaselinesDirs() []string {
	var dirs []string
	seen := map[string]struct{}{}
	add := func(p string) {
		if p == "" {
			return
		}
		cleaned := filepath.Clean(p)
		if _, ok := seen[cleaned]; ok {
			return
		}
		seen[cleaned] = struct{}{}
		dirs = append(dirs, cleaned)
	}
	if cacheDir := strings.TrimSpace(os.Getenv("VMHOST_CACHE")); cacheDir != "" {
		add(filepath.Join(cacheDir, "baselines"))
	}
	if sandboxCache := strings.TrimSpace(os.Getenv("AO_SANDBOX_CACHE")); sandboxCache != "" {
		add(filepath.Join(sandboxCache, "baselines"))
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		add(filepath.Join(home, ".cache", "ao-sandbox", "baselines"))
	}
	return dirs
}

// DiscoverBaselines scans dir for <dir>/<name>/baseline.json warm baseline
// metadata files and returns all valid baselines sorted by Name. Missing,
// unreadable, or malformed JSON files are skipped fail-safe so a partial write
// or corrupt metadata file is never advertised as a healthy baseline.
func DiscoverBaselines(dir string) []WarmBaseline {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return []WarmBaseline{}
	}
	return DiscoverBaselinesFromDirs(dir)
}

// DiscoverBaselinesFromDirs scans dirs in priority order and returns all valid
// warm baselines sorted by Name. When the same baseline name appears in more
// than one directory, the first valid entry wins.
func DiscoverBaselinesFromDirs(dirs ...string) []WarmBaseline {
	byName := make(map[string]WarmBaseline)
	for _, dir := range dirs {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			name := entry.Name()
			if name == "" || name == "." || name == ".." || strings.HasPrefix(name, ".") || strings.ContainsAny(name, `/\`) {
				continue
			}
			if _, exists := byName[name]; exists {
				continue
			}
			metaPath := filepath.Join(dir, name, baselineMetadataFile)
			b, ok := readBaselineMetadata(name, metaPath)
			if !ok {
				continue
			}
			byName[name] = b
		}
	}
	out := make([]WarmBaseline, 0, len(byName))
	for _, b := range byName {
		out = append(out, b)
	}
	slices.SortFunc(out, func(a, b WarmBaseline) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func readBaselineMetadata(name, path string) (WarmBaseline, bool) {
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return WarmBaseline{}, false
	}
	f, err := os.Open(path) // #nosec G304 -- path is bounded to <baselinesDir>/<entryName>/baseline.json after traversal checks
	if err != nil {
		return WarmBaseline{}, false
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, maxBaselineMetadataBytes+1))
	if err != nil || len(raw) == 0 || len(raw) > maxBaselineMetadataBytes {
		return WarmBaseline{}, false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return WarmBaseline{}, false
	}
	var doc struct {
		OSLayerHash       string `json:"os_layer_hash"`
		InputsHash        string `json:"inputs_hash"`
		StorageCompatHash string `json:"storage_compat_hash"`
	}
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return WarmBaseline{}, false
	}
	osHash := strings.TrimSpace(doc.OSLayerHash)
	if osHash == "" {
		if legacy := strings.TrimSpace(doc.InputsHash); strings.HasPrefix(legacy, "vm-") {
			osHash = strings.TrimSpace(strings.TrimPrefix(legacy, "vm-"))
		}
	}
	return WarmBaseline{
		Name:              name,
		OSLayerHash:       osHash,
		StorageCompatHash: strings.TrimSpace(doc.StorageCompatHash),
	}, true
}

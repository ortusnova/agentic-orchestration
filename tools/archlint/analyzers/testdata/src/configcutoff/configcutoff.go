package configcutoff

import "flag"

const (
	DefaultMaxSnapshotBytes int64 = 100 << 20
	DefaultCutoffBytes      int64 = 500 << 20
)

func pack(maxBytes int64) int64 {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxSnapshotBytes
	}
	return maxBytes
}

func parseInt64EnvOr(_ string, fallback int64) int64 {
	return fallback
}

func goodFlagAndFallback(fs *flag.FlagSet) int64 {
	var maxBytes int64
	fs.Int64Var(&maxBytes, "max-bytes", parseInt64EnvOr("MAX_BYTES", DefaultMaxSnapshotBytes), "max bytes")
	eff := max(maxBytes, DefaultMaxSnapshotBytes)
	return pack(eff)
}

func badDirectPass() int64 {
	_ = pack(DefaultCutoffBytes) // want "hardcoded operational default constant DefaultCutoffBytes"
	return pack(DefaultMaxSnapshotBytes) // want "hardcoded operational default constant DefaultMaxSnapshotBytes"
}

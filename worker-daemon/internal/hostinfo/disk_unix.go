//go:build unix

package hostinfo

import (
	"fmt"
	"math"
	"syscall"
)

// diskSpace returns the file system holding path: its total bytes, and
// the bytes available to an unprivileged writer.
func diskSpace(path string) (total, available uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, fmt.Errorf("hostinfo: disk at %s: %w", path, err)
	}
	if st.Bsize <= 0 {
		return 0, 0, fmt.Errorf("hostinfo: disk at %s: invalid block size %d", path, st.Bsize)
	}
	bsize := uint64(st.Bsize) //nolint:gosec,unconvert // checked > 0 above; signedness differs by OS
	bavail := st.Bavail
	if bavail > math.MaxInt64 { // guard wrapped negative f_bavail from filesystems below root reserve
		bavail = 0
	}
	return mulSatUint64(st.Blocks, bsize), mulSatUint64(bavail, bsize), nil
}

func mulSatUint64(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > math.MaxUint64/b {
		return math.MaxUint64
	}
	return a * b
}

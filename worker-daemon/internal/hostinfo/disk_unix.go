//go:build unix

package hostinfo

import (
	"fmt"
	"syscall"
)

// diskSpace returns the file system holding path: its total bytes, and
// the bytes available to an unprivileged writer.
func diskSpace(path string) (total, available uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, fmt.Errorf("hostinfo: disk at %s: %w", path, err)
	}
	return uint64(st.Blocks) * uint64(st.Bsize), //nolint:gosec,unconvert // field types differ by OS; neither is negative
		uint64(st.Bavail) * uint64(st.Bsize), nil //nolint:gosec,unconvert // as above
}

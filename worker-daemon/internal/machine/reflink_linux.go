//go:build linux

package machine

import (
	"errors"
	"os"
	"syscall"
)

// ficloneIoctl is the Linux FICLONE ioctl request code (_IOW(0x94, 9, int)).
const ficloneIoctl = 0x40049409

// tryReflink attempts a zero-copy Linux CoW reflink clone from src into dst
// using the FICLONE ioctl. Callers fall back to streaming io.Copy on error.
func tryReflink(dst, src *os.File) error {
	if dst == nil || src == nil {
		return errors.New("machine: nil file for reflink")
	}
	srcConn, err := src.SyscallConn()
	if err != nil {
		return err
	}
	dstConn, err := dst.SyscallConn()
	if err != nil {
		return err
	}
	var ioctlErr error
	srcErr := srcConn.Control(func(srcFD uintptr) {
		dstErr := dstConn.Control(func(dstFD uintptr) {
			_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, dstFD, ficloneIoctl, srcFD)
			if errno != 0 {
				ioctlErr = errno
			}
		})
		if ioctlErr == nil && dstErr != nil {
			ioctlErr = dstErr
		}
	})
	if srcErr != nil {
		return srcErr
	}
	return ioctlErr
}

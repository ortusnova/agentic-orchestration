//go:build !linux

package machine

import (
	"errors"
	"os"
)

var errReflinkUnsupported = errors.New("machine: reflink ioctl unsupported on this platform")

func tryReflink(_, _ *os.File) error {
	return errReflinkUnsupported
}

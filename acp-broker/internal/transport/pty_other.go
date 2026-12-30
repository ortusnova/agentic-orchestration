//go:build !linux

package transport

import (
	"errors"
	"os"
	"os/exec"
)

var errPTYUnsupported = errors.New("interactive PTY is only supported on Linux")

func openPTY(_, _ uint16) (*os.File, *os.File, error) {
	return nil, nil, errPTYUnsupported
}

func setPTYSize(_ *os.File, _, _ uint16) error {
	return errPTYUnsupported
}

func startPTYCommand(_ *exec.Cmd, _ *os.File) error {
	return errPTYUnsupported
}

func terminatePTYProcessGroup(cmd *exec.Cmd) {
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

func killPTYProcessGroup(cmd *exec.Cmd) {
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

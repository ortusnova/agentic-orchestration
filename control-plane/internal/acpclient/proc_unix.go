//go:build unix

package acpclient

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// newGroup places cmd in its own process group so stopping the client
// also stops child processes spawned by agy acp.
func newGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// signalGroup sends SIGTERM, or SIGKILL when kill is true, to the
// process group led by proc. ESRCH is ignored because the group may
// already be gone.
func signalGroup(proc *os.Process, kill bool) error {
	if proc == nil || proc.Pid <= 0 {
		return nil
	}
	sig := syscall.SIGTERM
	if kill {
		sig = syscall.SIGKILL
	}
	if err := syscall.Kill(-proc.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

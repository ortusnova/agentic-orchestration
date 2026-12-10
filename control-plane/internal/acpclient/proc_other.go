//go:build !unix

package acpclient

import (
	"os"
	"os/exec"
)

func newGroup(*exec.Cmd) {}

func signalGroup(proc *os.Process, _ bool) error {
	if proc == nil {
		return nil
	}
	return proc.Kill()
}

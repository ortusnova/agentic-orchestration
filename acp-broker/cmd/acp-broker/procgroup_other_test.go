//go:build !unix

package main

import "os/exec"

// setProcessGroup leaves cmd as it is: only Unix has process groups here.
func setProcessGroup(*exec.Cmd) {}

// killProcessGroup kills cmd's process alone.
func killProcessGroup(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

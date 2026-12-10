//go:build !linux

package daemon_test

import "testing"

func snapshotTCPListenerCount(*testing.T) int { return 0 }

func assertZeroInboundHostPorts(*testing.T, int, int) {}

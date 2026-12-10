package daemon_test

import "testing"

func snapshotTCPListenerCount(t *testing.T) int {
	t.Helper()
	return len(tcpListeners(t, socketInodes(t)))
}

func assertZeroInboundHostPorts(t *testing.T, beforeTCP, expectedFakeMachineForwards int) {
	t.Helper()
	mine := socketInodes(t)
	tcp := tcpListeners(t, mine)
	for _, ip := range tcp {
		if !ip.IsLoopback() {
			t.Errorf("non-loopback TCP listener %s opened during reverse tunnel mode", ip)
		}
	}
	if got := len(tcp); got != beforeTCP+expectedFakeMachineForwards {
		t.Errorf("TCP listeners = %d, want %d (baseline %d + %d fakemachine loopback forwards; zero sandboxmcp TCP listeners)",
			got, beforeTCP+expectedFakeMachineForwards, beforeTCP, expectedFakeMachineForwards)
	}
}

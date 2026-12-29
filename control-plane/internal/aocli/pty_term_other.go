//go:build !linux

package aocli

import "os"

func isTerminalFD(_ uintptr) bool {
	return false
}

func getTermSize(_ uintptr) (uint16, uint16, bool) {
	return 80, 24, false
}

func makeRawTerm(_ uintptr) (func(), error) {
	return func() {}, nil
}

func notifyWindowResize(_ chan<- os.Signal) {}

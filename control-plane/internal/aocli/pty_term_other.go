//go:build !linux && !darwin

package aocli

import (
	"bufio"
	"errors"
	"io"
	"os"
	"strings"
)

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

func readNoEchoLine(r io.Reader) (string, error) {
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}
